#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::preset::AcpPreset;
use crate::process::{AcpClientConfig, AcpError, AcpProcess, EventHandler, PermissionHandler};
use crate::protocol::ClientInfo;

/// Isolation key separating ACP child processes by agent preset and working directory.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PoolKey {
    pub server_key: String,
    pub cwd: PathBuf,
}

impl PoolKey {
    #[must_use]
    pub fn new(server_key: impl Into<String>, cwd: &Path) -> Self {
        let normalized = cwd.canonicalize().unwrap_or_else(|_| cwd.to_path_buf());
        Self {
            server_key: server_key.into(),
            cwd: normalized,
        }
    }
}

/// Process pool that reuses live ACP child processes per `(server_key, cwd)`.
pub struct AcpPool {
    client_info: ClientInfo,
    request_timeout: Duration,
    entries: Mutex<HashMap<PoolKey, Arc<AcpProcess>>>,
}

impl AcpPool {
    #[must_use]
    pub fn new(client_info: ClientInfo, request_timeout: Duration) -> Self {
        Self {
            client_info,
            request_timeout,
            entries: Mutex::new(HashMap::new()),
        }
    }

    /// Return a live pooled process for `(preset.key, cwd)`, spawning lazily if needed.
    pub fn get_or_spawn(
        &self,
        preset: AcpPreset,
        cwd: PathBuf,
        on_event: Option<EventHandler>,
        on_permission: Option<PermissionHandler>,
    ) -> Result<Arc<AcpProcess>, AcpError> {
        let key = PoolKey::new(&preset.key, &cwd);

        let stale = {
            let mut guard = self
                .entries
                .lock()
                .map_err(|_| AcpError::Protocol("ACP pool lock poisoned".to_owned()))?;
            if let Some(existing) = guard.get(&key) {
                if existing.is_alive() {
                    return Ok(Arc::clone(existing));
                }
                guard.remove(&key)
            } else {
                None
            }
        };
        drop(stale);

        let config = AcpClientConfig {
            preset,
            cwd: key.cwd.clone(),
            client_info: self.client_info.clone(),
            request_timeout: self.request_timeout,
            prompt_timeout: None,
        };
        let spawned = Arc::new(AcpProcess::spawn(config, on_event, on_permission)?);

        let (selected, discarded) = {
            let mut guard = self
                .entries
                .lock()
                .map_err(|_| AcpError::Protocol("ACP pool lock poisoned".to_owned()))?;
            if let Some(existing) = guard.get(&key) {
                if existing.is_alive() {
                    (Arc::clone(existing), Some(spawned))
                } else {
                    let prev = guard.insert(key, Arc::clone(&spawned));
                    (spawned, prev)
                }
            } else {
                guard.insert(key, Arc::clone(&spawned));
                (spawned, None)
            }
        };
        if let Some(extra) = discarded {
            drop(extra.shutdown());
            drop(extra);
        }
        Ok(selected)
    }

    /// Look up an already-running process for `(server_key, cwd)`.
    #[must_use]
    pub fn get(&self, server_key: &str, cwd: &Path) -> Option<Arc<AcpProcess>> {
        let key = PoolKey::new(server_key, cwd);
        let guard = self.entries.lock().ok()?;
        let proc_ref = guard.get(&key)?;
        if proc_ref.is_alive() {
            Some(Arc::clone(proc_ref))
        } else {
            None
        }
    }

    /// Shut down any existing process for `(preset.key, cwd)` and spawn a fresh one.
    pub fn restart(
        &self,
        preset: AcpPreset,
        cwd: PathBuf,
        on_event: Option<EventHandler>,
        on_permission: Option<PermissionHandler>,
    ) -> Result<Arc<AcpProcess>, AcpError> {
        self.shutdown_one(&preset.key, &cwd)?;
        self.get_or_spawn(preset, cwd, on_event, on_permission)
    }

    /// Return all currently registered pool keys.
    #[must_use]
    pub fn active_keys(&self) -> Vec<PoolKey> {
        match self.entries.lock() {
            Ok(guard) => guard.keys().cloned().collect(),
            Err(_) => Vec::new(),
        }
    }

    /// Shut down and remove one pooled process identified by `(server_key, cwd)`.
    pub fn shutdown_one(&self, server_key: &str, cwd: &Path) -> Result<(), AcpError> {
        let key = PoolKey::new(server_key, cwd);
        let removed = self
            .entries
            .lock()
            .map_err(|_| AcpError::Protocol("ACP pool lock poisoned".to_owned()))?
            .remove(&key);
        if let Some(proc_ref) = removed {
            proc_ref.shutdown()?;
        }
        Ok(())
    }

    /// Shut down all pooled processes belonging to one `server_key`.
    pub fn shutdown_server(&self, server_key: &str) -> Result<(), AcpError> {
        let to_stop: Vec<Arc<AcpProcess>> = {
            let mut guard = self
                .entries
                .lock()
                .map_err(|_| AcpError::Protocol("ACP pool lock poisoned".to_owned()))?;
            let keys: Vec<PoolKey> = guard
                .keys()
                .filter(|k| k.server_key == server_key)
                .cloned()
                .collect();
            keys.into_iter().filter_map(|k| guard.remove(&k)).collect()
        };

        let mut first_err: Option<AcpError> = None;
        for proc_ref in to_stop {
            if let Err(err) = proc_ref.shutdown()
                && first_err.is_none()
            {
                first_err = Some(err);
            }
        }
        match first_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    /// Shut down every pooled ACP child process.
    pub fn shutdown_all(&self) -> Result<(), AcpError> {
        let to_stop: Vec<Arc<AcpProcess>> = self
            .entries
            .lock()
            .map_err(|_| AcpError::Protocol("ACP pool lock poisoned".to_owned()))?
            .drain()
            .map(|(_, proc_ref)| proc_ref)
            .collect();

        let mut first_err: Option<AcpError> = None;
        for proc_ref in to_stop {
            if let Err(err) = proc_ref.shutdown()
                && first_err.is_none()
            {
                first_err = Some(err);
            }
        }
        match first_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}
