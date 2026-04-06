use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;
use webrtc::api::APIBuilder;
use webrtc::data_channel::data_channel_message::DataChannelMessage;
use webrtc::data_channel::RTCDataChannel;
use webrtc::ice_transport::ice_server::RTCIceServer;
use webrtc::peer_connection::configuration::RTCConfiguration;
use webrtc::peer_connection::RTCPeerConnection;
use tauri::{AppHandle, Emitter};

use super::signaling::{FileMetadata, SignalingMessage};

#[derive(serde::Serialize, Clone)]
pub struct ProgressPayload {
    pub filename: String,
    pub bytes_transferred: u64,
    pub total_bytes: u64,
}

pub async fn create_peer_connection(
    ws_sender: mpsc::Sender<SignalingMessage>,
    file_meta: FileMetadata,
    app_handle: AppHandle,
) -> Result<Arc<RTCPeerConnection>, webrtc::Error> {
    let api = APIBuilder::new().build();
    let config = RTCConfiguration {
        ice_servers: vec![RTCIceServer { urls: vec!["stun:stun.l.google.com:19302".to_owned()], ..Default::default() }],
        ..Default::default()
    };
    let pc = Arc::new(api.new_peer_connection(config).await?);

    // ICE Gathering
    let ws_sender_clone = ws_sender.clone();
    pc.on_ice_candidate(Box::new(move |candidate| {
        let sender = ws_sender_clone.clone();
        Box::pin(async move {
            if let Some(c) = candidate {
                if let Ok(json) = c.to_json() {
                    let _ = sender.send(SignalingMessage::IceCandidate {
                        candidate: json.candidate, sdp_mid: json.sdp_mid, sdp_mline_index: json.sdp_mline_index,
                    }).await;
                }
            }
        })
    }));

    pc.on_data_channel(Box::new(move |data_channel: Arc<RTCDataChannel>| {
        let label = data_channel.label().to_string();
        let meta_clone = file_meta.clone();
        let app = app_handle.clone();

        if label == "file-transfer-channel" {
            let (disk_tx, mut disk_rx) = mpsc::channel::<bytes::Bytes>(100);
            data_channel.on_open(Box::new(move || {
                let meta = meta_clone.clone();
                let app_inner = app.clone();
                tokio::spawn(async move {
                    let download_dir = dirs::download_dir().unwrap_or_else(|| PathBuf::from("/tmp"));
                    let file_path = download_dir.join(&meta.file_name);
                    let mut file = tokio::fs::OpenOptions::new().create(true).write(true).truncate(true).open(&file_path).await.unwrap();
                    let mut received: u64 = 0;
                    while let Some(chunk) = disk_rx.recv().await {
                        let _ = file.write_all(&chunk).await;
                        received += chunk.len() as u64;
                        let _ = app_inner.emit("transfer-progress", ProgressPayload {
                            filename: meta.file_name.clone(), bytes_transferred: received, total_bytes: meta.file_size_bytes,
                        });
                        if received >= meta.file_size_bytes { break; }
                    }
                    let _ = file.flush().await;
                });
                Box::pin(async {})
            }));
            data_channel.on_message(Box::new(move |msg: DataChannelMessage| {
                let disk_tx = disk_tx.clone();
                Box::pin(async move { if !msg.is_string { let _ = disk_tx.send(msg.data).await; } })
            }));
        }
        Box::pin(async {})
    }));
    Ok(pc)
}

pub async fn create_sender_peer_connection(
    ws_sender: mpsc::Sender<SignalingMessage>,
    file_path: String,
    file_meta: FileMetadata,
    app_handle: AppHandle,
) -> Result<Arc<RTCPeerConnection>, webrtc::Error> {
    let api = APIBuilder::new().build();
    let config = RTCConfiguration {
        ice_servers: vec![RTCIceServer { urls: vec!["stun:stun.l.google.com:19302".to_owned()], ..Default::default() }],
        ..Default::default()
    };
    let pc = Arc::new(api.new_peer_connection(config).await?);

    let ws_sender_clone = ws_sender.clone();
    pc.on_ice_candidate(Box::new(move |candidate| {
        let sender = ws_sender_clone.clone();
        Box::pin(async move {
            if let Some(c) = candidate {
                if let Ok(json) = c.to_json() {
                    let _ = sender.send(SignalingMessage::IceCandidate {
                        candidate: json.candidate, sdp_mid: json.sdp_mid, sdp_mline_index: json.sdp_mline_index,
                    }).await;
                }
            }
        })
    }));

    let data_channel = pc.create_data_channel("file-transfer-channel", None).await?;
    let dc_clone = Arc::clone(&data_channel);
    let path_clone = file_path.clone();
    let meta_clone = file_meta.clone();

    data_channel.on_open(Box::new(move || {
        let dc = Arc::clone(&dc_clone);
        let path = path_clone.clone();
        let app = app_handle.clone();
        let meta = meta_clone.clone();
        Box::pin(async move {
            let mut file = tokio::fs::File::open(&path).await.unwrap();
            let mut buffer = [0u8; 16384];
            let mut sent: u64 = 0;
            loop {
                while dc.buffered_amount().await > 1024 * 1024 { tokio::time::sleep(std::time::Duration::from_millis(5)).await; }
                match file.read(&mut buffer).await {
                    Ok(0) => break,
                    Ok(n) => {
                        let _ = dc.send(&bytes::Bytes::copy_from_slice(&buffer[..n])).await;
                        sent += n as u64;
                        let _ = app.emit("transfer-progress", ProgressPayload {
                            filename: meta.file_name.clone(), bytes_transferred: sent, total_bytes: meta.file_size_bytes,
                        });
                    }
                    Err(_) => break,
                }
            }
        })
    }));

    let offer = pc.create_offer(None).await?;
    pc.set_local_description(offer.clone()).await?;
    let _ = ws_sender.send(SignalingMessage::Offer { sdp: offer.sdp, file_meta }).await;
    Ok(pc)
}