import { useState, useEffect } from "react";
import { invoke } from "@tauri-apps/api/core";
import { open } from "@tauri-apps/plugin-dialog";
import { listen } from "@tauri-apps/api/event";
import "./App.css";

interface Progress {
  filename: string;
  bytes_transferred: number;
  total_bytes: number;
}

function App() {
  const [status, setStatus] = useState("Waiting for Android...");
  const [progress, setProgress] = useState<Progress | null>(null);

  useEffect(() => {
    const unlisten = listen<Progress>("transfer-progress", (event) => {
      setProgress(event.payload);
      if (event.payload.bytes_transferred >= event.payload.total_bytes) {
        setStatus(`Done: ${event.payload.filename} 🎉`);
        setTimeout(() => setProgress(null), 3000);
      }
    });
    return () => { unlisten.then(f => f()); };
  }, []);

  const handleSendFile = async () => {
    const selected = await open({ multiple: false, directory: false });
    if (selected && typeof selected === 'string') {
      setStatus(`Sending ${selected.split('/').pop()}...`);
      await invoke('send_file_to_android', { filePath: selected });
    }
  };

  const percentage = progress ? Math.round((progress.bytes_transferred / progress.total_bytes) * 100) : 0;

  return (
    <main className="container">
      <h1>LocalDrop</h1>
      <div className="card">
        <p className="status">{status}</p>
        {progress && (
          <div className="progress-container">
            <div className="progress-bar" style={{ width: `${percentage}%` }}></div>
            <p>{percentage}% - {progress.filename}</p>
          </div>
        )}
        <button onClick={handleSendFile} disabled={!!progress}>Select File to Send</button>
      </div>
    </main>
  );
}

export default App;