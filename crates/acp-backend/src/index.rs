use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::process::AcpError;
use crate::protocol::SessionSummary;

/// Lightweight local metadata record for an ACP session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionIndexEntry {
    pub session_id: String,
    pub title: Option<String>,
    pub cwd: String,
    pub updated_at: u64,
    pub server_key: String,
}

/// Local JSON-backed session metadata index with atomic persistence.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SessionIndex {
    #[serde(default)]
    entries: Vec<SessionIndexEntry>,
}

impl SessionIndex {
    #[must_use]
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    /// Load index entries from a JSON file, returning an empty index if missing.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, AcpError> {
        let path = path.as_ref();
        match fs::read_to_string(path) {
            Ok(content) => {
                if content.trim().is_empty() {
                    return Ok(Self::new());
                }
                let index: Self = serde_json::from_str(&content)?;
                Ok(index)
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(Self::new()),
            Err(err) => Err(AcpError::Io(err)),
        }
    }

    /// Atomically persist the index by writing to a sibling `.tmp` file then renaming.
    pub fn save_atomic(&self, path: impl AsRef<Path>) -> Result<(), AcpError> {
        let path = path.as_ref();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }

        let tmp_name = match path.file_name().and_then(|n| n.to_str()) {
            Some(name) => format!("{name}.tmp"),
            None => "acp-session-index.json.tmp".to_owned(),
        };
        let tmp_path = path.with_file_name(tmp_name);
        let serialized = serde_json::to_vec_pretty(self)?;

        {
            let mut file = File::create(&tmp_path)?;
            file.write_all(&serialized)?;
            file.sync_all()?;
        }

        if let Err(err) = fs::rename(&tmp_path, path) {
            if let Err(_rm_err) = fs::remove_file(&tmp_path) {
                return Err(AcpError::Io(err));
            }
            return Err(AcpError::Io(err));
        }
        Ok(())
    }

    #[must_use]
    pub fn entries(&self) -> &[SessionIndexEntry] {
        &self.entries
    }

    #[must_use]
    pub fn entries_for_server(&self, server_key: &str) -> Vec<&SessionIndexEntry> {
        self.entries
            .iter()
            .filter(|entry| entry.server_key == server_key)
            .collect()
    }

    /// Insert or update an entry keyed by `(server_key, session_id)`.
    pub fn upsert(&mut self, entry: SessionIndexEntry) {
        if let Some(existing) = self
            .entries
            .iter_mut()
            .find(|e| e.server_key == entry.server_key && e.session_id == entry.session_id)
        {
            *existing = entry;
        } else {
            self.entries.push(entry);
        }
        self.entries.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
    }

    /// Remove an entry keyed by `(server_key, session_id)`.
    pub fn remove(&mut self, server_key: &str, session_id: &str) -> Option<SessionIndexEntry> {
        let pos = self
            .entries
            .iter()
            .position(|e| e.server_key == server_key && e.session_id == session_id)?;
        Some(self.entries.remove(pos))
    }

    /// Merge remote `session/list` summaries into this index, deduplicating by
    /// `(server_key, session_id)`.
    pub fn merge_remote_list(&mut self, server_key: &str, remote: &[SessionSummary]) {
        let now = unix_timestamp_secs();
        let mut by_id: HashMap<String, SessionIndexEntry> = HashMap::new();
        let mut others: Vec<SessionIndexEntry> = Vec::new();

        for entry in self.entries.drain(..) {
            if entry.server_key == server_key {
                by_id.insert(entry.session_id.clone(), entry);
            } else {
                others.push(entry);
            }
        }

        for summary in remote {
            let parsed_ts = summary
                .updated_at
                .as_deref()
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(now);

            match by_id.get_mut(&summary.session_id) {
                Some(existing) => {
                    if let Some(title) = &summary.title
                        && !title.trim().is_empty()
                    {
                        existing.title = Some(title.clone());
                    }
                    if let Some(cwd) = &summary.cwd
                        && !cwd.trim().is_empty()
                    {
                        existing.cwd = cwd.clone();
                    }
                    if parsed_ts > existing.updated_at {
                        existing.updated_at = parsed_ts;
                    }
                }
                None => {
                    by_id.insert(
                        summary.session_id.clone(),
                        SessionIndexEntry {
                            session_id: summary.session_id.clone(),
                            title: summary.title.clone(),
                            cwd: summary.cwd.clone().unwrap_or_default(),
                            updated_at: parsed_ts,
                            server_key: server_key.to_owned(),
                        },
                    );
                }
            }
        }

        others.extend(by_id.into_values());
        others.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
        self.entries = others;
    }
}

fn unix_timestamp_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}
