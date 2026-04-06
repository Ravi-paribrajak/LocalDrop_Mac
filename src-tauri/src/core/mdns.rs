use mdns_sd::{ServiceDaemon, ServiceInfo};
use std::collections::HashMap;
use uuid::Uuid;
use gethostname::gethostname;
use local_ip_address::local_ip;

pub struct MdnsBroadcaster {
    daemon: ServiceDaemon,
    service_fullname: Option<String>,
}

impl MdnsBroadcaster {
    /// Initializes the mDNS daemon.
    pub fn new() -> Result<Self, String> {
        let daemon = ServiceDaemon::new().map_err(|e| e.to_string())?;
        Ok(Self {
            daemon,
            service_fullname: None,
        })
    }

    /// Constructs the payload and starts broadcasting the mDNS service.
    pub fn start(&mut self) -> Result<(), String> {
        let service_type = "_localdrop._tcp.local.";
        
        // Generate a unique instance name to avoid collisions on the network
        let instance_name = Uuid::new_v4().to_string();
        
        // Get the actual local IP address to bind the service
        let my_ip = local_ip().map_err(|e| format!("Failed to get local IP: {}", e))?;
        
        // Dynamically fetch the macOS device name, with a safe fallback
        let device_name = gethostname()
            .into_string()
            .unwrap_or_else(|_| "Ravi's Mac".to_string());

        // Construct the TXT Record Payload according to the strict spec
        let mut properties = HashMap::new();
        properties.insert("id".to_string(), Uuid::new_v4().to_string());
        properties.insert("name".to_string(), device_name);
        properties.insert("os".to_string(), "macOS".to_string());
        properties.insert("port".to_string(), "8080".to_string()); // Hardcoded for Phase 2
        properties.insert("v".to_string(), "1".to_string());

        // Create the service host name (must end with .local.)
        let host_name = format!("{}.local.", instance_name);

        let service_info = ServiceInfo::new(
            service_type,
            &instance_name,
            &host_name,
            my_ip.to_string(),
            8080, // Target port
            Some(properties),
        ).map_err(|e| e.to_string())?;

        // Store the fully qualified name so we can unregister it later
        self.service_fullname = Some(service_info.get_fullname().to_string());

        // Register the service with the daemon
        self.daemon
            .register(service_info)
            .map_err(|e| format!("Failed to register mDNS service: {}", e))?;

        println!("mDNS Broadcaster started on port 8080");
        Ok(())
    }

    /// Stops the mDNS broadcast gracefully.
    pub fn stop(&mut self) -> Result<(), String> {
        if let Some(fullname) = &self.service_fullname {
            self.daemon
                .unregister(fullname)
                .map_err(|e| format!("Failed to unregister mDNS service: {}", e))?;
            
            println!("mDNS Broadcaster stopped.");
            self.service_fullname = None;
        }
        Ok(())
    }
}