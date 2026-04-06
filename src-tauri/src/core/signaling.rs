use futures_util::{SinkExt, StreamExt};
use local_ip_address::local_ip;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tauri::{AppHandle, Manager};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, Mutex};
use tokio_tungstenite::accept_async;
use webrtc::ice_transport::ice_candidate::RTCIceCandidateInit;
use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;

use super::webrtc::create_peer_connection;

pub struct WebRtcManager {
    pub active_pc: Mutex<Option<Arc<webrtc::peer_connection::RTCPeerConnection>>>,
    pub ws_sender: Mutex<Option<mpsc::Sender<SignalingMessage>>>, 
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct FileMetadata {
    pub file_name: String,
    pub file_size_bytes: u64,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(tag = "type")]
pub enum SignalingMessage {
    #[serde(rename = "WEBRTC_OFFER")]
    Offer { sdp: String, file_meta: FileMetadata },
    #[serde(rename = "WEBRTC_ANSWER")]
    Answer { sdp: String },
    #[serde(rename = "ICE_CANDIDATE")]
    IceCandidate { candidate: String, sdp_mid: Option<String>, sdp_mline_index: Option<u16> },
}

pub async fn start_server(app_handle: AppHandle) {
    let my_ip = local_ip().expect("Failed IP");
    let addr = format!("{}:8080", my_ip);
    let listener = TcpListener::bind(&addr).await.expect("Bind failed");
    println!("WebSocket Server listening on ws://{}", addr);

    while let Ok((stream, _)) = listener.accept().await {
        tokio::spawn(handle_connection(stream, app_handle.clone()));
    }
}

async fn handle_connection(stream: TcpStream, app_handle: AppHandle) {
    let ws_stream = accept_async(stream).await.unwrap();
    let (mut ws_tx, mut ws_rx) = ws_stream.split();
    let (mpsc_tx, mut mpsc_rx) = mpsc::channel::<SignalingMessage>(32);

    {
        let state = app_handle.state::<WebRtcManager>();
        let mut ws_lock = state.ws_sender.lock().await;
        *ws_lock = Some(mpsc_tx.clone());
    }

    tokio::spawn(async move {
        while let Some(msg) = mpsc_rx.recv().await {
            if let Ok(text) = serde_json::to_string(&msg) {
                if ws_tx.send(tokio_tungstenite::tungstenite::Message::Text(text)).await.is_err() { break; }
            }
        }
    });

    while let Some(msg) = ws_rx.next().await {
        if let Ok(tokio_tungstenite::tungstenite::Message::Text(text)) = msg {
            if let Ok(parsed_message) = serde_json::from_str::<SignalingMessage>(&text) {
                match parsed_message {
                    SignalingMessage::Offer { sdp, file_meta } => {
                        // FIX: Pass app_handle.clone() as the 3rd argument
                        let pc = create_peer_connection(mpsc_tx.clone(), file_meta, app_handle.clone()).await.unwrap();
                        let remote_desc = RTCSessionDescription::offer(sdp).unwrap();
                        let _ = pc.set_remote_description(remote_desc).await;
                        let answer = pc.create_answer(None).await.unwrap();
                        let _ = pc.set_local_description(answer.clone()).await;
                        let _ = mpsc_tx.send(SignalingMessage::Answer { sdp: answer.sdp }).await;

                        let state = app_handle.state::<WebRtcManager>();
                        let mut pc_lock = state.active_pc.lock().await;
                        *pc_lock = Some(pc);
                    }
                    SignalingMessage::Answer { sdp } => {
                        println!("Received WEBRTC_ANSWER from Android");
                        let state = app_handle.state::<WebRtcManager>();
                        let pc_lock = state.active_pc.lock().await;
                        if let Some(pc) = &*pc_lock {
                            let remote_desc = RTCSessionDescription::answer(sdp).unwrap();
                            let _ = pc.set_remote_description(remote_desc).await;
                        }
                    }
                    SignalingMessage::IceCandidate { candidate, sdp_mid, sdp_mline_index } => {
                        let state = app_handle.state::<WebRtcManager>();
                        let pc_lock = state.active_pc.lock().await;
                        if let Some(pc) = &*pc_lock {
                            let init = RTCIceCandidateInit { candidate, sdp_mid, sdp_mline_index, username_fragment: None };
                            let _ = pc.add_ice_candidate(init).await;
                        }
                    }
                }
            }
        }
    }
    
    let state = app_handle.state::<WebRtcManager>();
    let mut ws_lock = state.ws_sender.lock().await;
    *ws_lock = None;
}