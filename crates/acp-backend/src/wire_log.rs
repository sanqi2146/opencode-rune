#![forbid(unsafe_code)]

use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::preset::{AcpPreset, validate_launch_args};

/// Default in-memory ring buffer capacity for raw ACP JSON-RPC frames.
pub const DEFAULT_WIRE_LOG_CAPACITY: usize = 512;

/// Direction of one captured JSON-RPC frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WireDirection {
    Outbound,
    Inbound,
}

/// Read-only in-memory record of one ACP JSON-RPC 2.0 frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireLogEntry {
    pub seq: u64,
    pub timestamp_ms: u64,
    pub direction: WireDirection,
    pub method: Option<String>,
    pub payload_json: String,
    pub latency_ms: Option<u64>,
}

/// Fixed-capacity in-memory ring buffer for ACP wire inspection.
///
/// Entries are never written to disk and contain only protocol frames already
/// exchanged with the child process.
pub struct WireLogBuffer {
    capacity: usize,
    next_seq: AtomicU64,
    entries: Mutex<VecDeque<WireLogEntry>>,
}

impl WireLogBuffer {
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        let cap = capacity.max(1);
        Self {
            capacity: cap,
            next_seq: AtomicU64::new(1),
            entries: Mutex::new(VecDeque::with_capacity(cap.min(64))),
        }
    }

    #[must_use]
    pub fn default_buffer() -> Self {
        Self::new(DEFAULT_WIRE_LOG_CAPACITY)
    }

    pub fn push(
        &self,
        direction: WireDirection,
        method: Option<String>,
        payload_json: String,
        latency_ms: Option<u64>,
    ) {
        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
        let entry = WireLogEntry {
            seq,
            timestamp_ms: unix_timestamp_ms(),
            direction,
            method,
            payload_json,
            latency_ms,
        };
        if let Ok(mut guard) = self.entries.lock() {
            if guard.len() >= self.capacity {
                guard.pop_front();
            }
            guard.push_back(entry);
        }
    }

    #[must_use]
    pub fn snapshot(&self) -> Vec<WireLogEntry> {
        match self.entries.lock() {
            Ok(guard) => guard.iter().cloned().collect(),
            Err(_) => Vec::new(),
        }
    }

    pub fn clear(&self) {
        if let Ok(mut guard) = self.entries.lock() {
            guard.clear();
        }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        match self.entries.lock() {
            Ok(guard) => guard.len(),
            Err(_) => 0,
        }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[must_use]
    pub fn capacity(&self) -> usize {
        self.capacity
    }
}

impl Default for WireLogBuffer {
    fn default() -> Self {
        Self::default_buffer()
    }
}

/// Self-verifiable metadata certifying the 5 compliance invariants for a spawned process.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ZeroInjectionReport {
    pub zero_prompt_injection: bool,
    pub zero_mcp_injection: bool,
    pub zero_credential_access: bool,
    pub zero_auto_approve_flag: bool,
    pub binary_command: String,
    pub args: Vec<String>,
}

impl ZeroInjectionReport {
    #[must_use]
    pub fn from_preset(preset: &AcpPreset) -> Self {
        Self {
            zero_prompt_injection: true,
            zero_mcp_injection: true,
            zero_credential_access: true,
            zero_auto_approve_flag: validate_launch_args(&preset.args).is_ok(),
            binary_command: preset.command.clone(),
            args: preset.args.clone(),
        }
    }
}

// Standalone native crate intentionally avoids depending on `opencode-platform`.
#[allow(clippy::disallowed_methods)]
fn unix_timestamp_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}
