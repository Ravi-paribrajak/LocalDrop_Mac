#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use tauri::Manager;
use tokio::sync::Mutex;

mod core {
    pub mod mdns;
    pub mod signaling;
    pub mod webrtc;
}

#[tauri::command]
async fn send_file_to_android(
    app_handle: tauri::AppHandle, // FIX: We inject the AppHandle here
    file_path: String,
    state: tauri::State<'_, core::signaling::WebRtcManager>,
) -> Result<(), String> {
    let path = std::path::Path::new(&file_path);
    
    let file_name = path.file_name().ok_or("Invalid file name")?.to_str().unwrap().to_string();
    let file_size_bytes = std::fs::metadata(&path).map_err(|e| e.to_string())?.len();

    let file_meta = core::signaling::FileMetadata { file_name, file_size_bytes };

    let ws_lock = state.ws_sender.lock().await;
    let ws_sender = ws_lock.as_ref().ok_or("No Android device connected")?.clone();
    drop(ws_lock); 

    // FIX: Pass the app_handle as the 4th argument
    let pc = core::webrtc::create_sender_peer_connection(ws_sender, file_path, file_meta, app_handle)
        .await.map_err(|e| e.to_string())?;

    let mut pc_lock = state.active_pc.lock().await;
    *pc_lock = Some(pc);

    Ok(())
}

fn main() {
    tauri::Builder::default()
        .plugin(tauri_plugin_opener::init())
        .plugin(tauri_plugin_dialog::init()) 
        .setup(|app| {
            let mut mdns = core::mdns::MdnsBroadcaster::new().expect("Failed mDNS");
            let _ = mdns.start();
            app.manage(StdMutex::new(mdns));

            app.manage(core::signaling::WebRtcManager {
                active_pc: Mutex::new(None),
                ws_sender: Mutex::new(None), 
            });

            let app_handle = app.handle().clone();
            tauri::async_runtime::spawn(async move {
                core::signaling::start_server(app_handle).await;
            });

            Ok(())
        })
        .invoke_handler(tauri::generate_handler![send_file_to_android])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}