//! Lightweight runtime bridge and preset registry helpers for ACP servers (`agy acp`, custom
//! stdio JSON-RPC 2.0 ACP binaries).
//!
//! Compliance invariants:
//! - User prompts and attachments are forwarded verbatim (zero instruction injection).
//! - No tools or MCP servers are injected or hijacked.
//! - Credentials/tokens are never read or rewritten; process env is inherited as-is.
//! - Permission requests are surfaced verbatim to the UI handler.
//! - Strictly isolated from OpenCode's HTTP server controllers and LLM provider loop.

use opencode_kit::servers::ServerKey;
use opencode_servers::ServerConn;

use crate::App;

/// Saved ACP server record stored in `opencode.global.dat` under `server.list`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcpServer {
    pub key: String,
    pub command: String,
    pub args: Vec<String>,
    pub preset: Option<String>,
    pub name: Option<String>,
    pub label: Option<String>,
}

impl AcpServer {
    /// Built-in official Antigravity ACP preset (`agy acp`).
    pub fn antigravity_preset() -> Self {
        Self {
            key: "acp:antigravity".to_owned(),
            command: "agy".to_owned(),
            args: vec!["acp".to_owned()],
            preset: Some("antigravity".to_owned()),
            name: Some("Antigravity (agy)".to_owned()),
            label: Some("ACP".to_owned()),
        }
    }

    pub fn into_conn(self) -> ServerConn {
        ServerConn::acp_server(
            ServerKey::new(self.key),
            self.command,
            self.args,
            self.preset,
            self.name,
            self.label,
        )
    }

    /// Display label matching `opencode_servers::registry::server_name`.
    pub fn display_label(&self) -> String {
        if let Some(name) = self.name.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            return name.to_owned();
        }
        if let Some(preset) = self.preset.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            return preset.to_owned();
        }
        let cmd = self.command.trim();
        if cmd.is_empty() { "ACP".to_owned() } else { cmd.to_owned() }
    }

    pub fn command_summary(&self) -> String {
        if self.args.is_empty() {
            self.command.clone()
        } else {
            format!("{} {}", self.command, self.args.join(" "))
        }
    }
}

/// Validates ACP launch args, rejecting forbidden permission-bypass flags on all targets.
pub fn validate_args(args: &[String]) -> Result<(), String> {
    #[cfg(not(target_arch = "wasm32"))]
    {
        acp_backend::validate_launch_args(args).map_err(|e| e.to_string())
    }
    #[cfg(target_arch = "wasm32")]
    {
        for arg in args {
            let normalized = arg.trim();
            if normalized == "--dangerously-skip-permissions"
                || normalized
                    .strip_prefix("--dangerously-skip-permissions")
                    .is_some_and(|rest| rest.starts_with('='))
            {
                return Err(format!("ACP launch args must not include forbidden flag: {normalized}"));
            }
        }
        Ok(())
    }
}

/// Lightweight cross-target descriptor for read-only CLI discovery in UI dialogs.
#[cfg(target_arch = "wasm32")]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiscoveredCli {
    pub command: String,
    pub available: bool,
}

#[cfg(not(target_arch = "wasm32"))]
pub use acp_backend::DiscoveredCli;

/// Scans `PATH` read-only for known ACP CLIs (returns empty on `wasm32`).
pub fn discover_local_clis() -> Vec<DiscoveredCli> {
    #[cfg(not(target_arch = "wasm32"))]
    {
        acp_backend::discover_local_clis()
    }
    #[cfg(target_arch = "wasm32")]
    {
        Vec::new()
    }
}

/// Whether `agy` was detected in the current process `PATH`.
pub fn is_antigravity_cli_available() -> bool {
    #[cfg(not(target_arch = "wasm32"))]
    {
        acp_backend::discover_local_clis()
            .into_iter()
            .any(|cli| cli.available && cli.preset.command == "agy")
    }
    #[cfg(target_arch = "wasm32")]
    {
        false
    }
}

/// Adds or replaces the official `Antigravity (agy acp)` ACP preset in `server.list`.
pub fn add_antigravity_preset(_s: &mut App) -> Result<(), String> {
    let entry = AcpServer::antigravity_preset();
    validate_args(&entry.args)?;
    super::add_acp(entry);
    Ok(())
}

/// Validates and persists a custom ACP server entry in `server.list`.
pub fn add_custom_acp(
    _s: &mut App,
    key: Option<String>,
    display_name: Option<String>,
    command: String,
    args: Vec<String>,
) -> Result<(), String> {
    let command = command.trim().to_owned();
    if command.is_empty() {
        return Err("ACP command must not be empty".to_owned());
    }
    validate_args(&args)?;
    let key = key
        .map(|k| k.trim().to_owned())
        .filter(|k| !k.is_empty())
        .unwrap_or_else(|| format!("acp:{command}"));
    let name = display_name
        .map(|n| n.trim().to_owned())
        .filter(|n| !n.is_empty());
    let entry = AcpServer {
        key,
        command,
        args,
        preset: None,
        name,
        label: Some("ACP".to_owned()),
    };
    super::add_acp(entry);
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
mod native {
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex, OnceLock};
    use std::time::Duration;

    use acp_backend::{
        AcpError, AcpEvent, AcpPool, AcpPreset, AcpProcess, AgentCapabilities, ClientInfo,
        EventHandler, PermissionHandler, PromptContentBlock, PromptQueue, QueuedPrompt,
        SessionBoardSummary, SessionForkResult, SessionIndex, SessionIndexEntry, SessionNewResult,
        SessionPromptParams, SessionPromptResult, SessionRunState, WireLogEntry,
        ZeroInjectionReport,
    };

    use super::AcpServer;

    const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);
    const SESSION_INDEX_FILE: &str = "acp-session-index.json";

    static POOL: OnceLock<Arc<AcpPool>> = OnceLock::new();
    static SESSION_INDEX: OnceLock<Mutex<SessionIndex>> = OnceLock::new();
    static PROMPT_QUEUE: OnceLock<Mutex<PromptQueue>> = OnceLock::new();

    /// Returns the process-wide lazy ACP subprocess pool.
    pub fn pool() -> Arc<AcpPool> {
        Arc::clone(POOL.get_or_init(|| {
            Arc::new(AcpPool::new(
                ClientInfo {
                    name: "opencode-rune".to_owned(),
                    version: env!("CARGO_PKG_VERSION").to_owned(),
                    title: Some("OpenCode".to_owned()),
                },
                DEFAULT_TIMEOUT,
            ))
        }))
    }

    fn session_index_path() -> Option<PathBuf> {
        crate::dirs::data().map(|d| d.join(SESSION_INDEX_FILE))
    }

    fn session_index() -> &'static Mutex<SessionIndex> {
        SESSION_INDEX.get_or_init(|| {
            let mut idx = session_index_path()
                .and_then(|p| SessionIndex::load(p).ok())
                .unwrap_or_else(SessionIndex::new);
            let repaired = idx.reconcile_orphaned_running();
            if repaired > 0
                && let Some(path) = session_index_path()
            {
                let _ = idx.save_atomic(path);
            }
            Mutex::new(idx)
        })
    }

    fn prompt_queue() -> &'static Mutex<PromptQueue> {
        PROMPT_QUEUE.get_or_init(|| Mutex::new(PromptQueue::new()))
    }

    // Background ACP event callbacks run outside the UI thread and have no `&App` handle for
    // `App::now_ms`, so read Unix epoch seconds directly for `SessionIndexEntry::updated_at`.
    #[allow(clippy::disallowed_methods)]
    fn unix_timestamp_secs() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs())
    }

    fn persist_session_index(idx: &SessionIndex) {
        if let Some(path) = session_index_path() {
            let _ = idx.save_atomic(path);
        }
    }

    fn upsert_session_status(
        server_key: &str,
        session_id: &str,
        cwd: &str,
        status: SessionRunState,
        parent_session_id: Option<String>,
    ) {
        if session_id.trim().is_empty() {
            return;
        }
        let now = unix_timestamp_secs();
        if let Ok(mut idx) = session_index().lock() {
            let existing = idx
                .entries_for_server(server_key)
                .into_iter()
                .find(|entry| entry.session_id == session_id)
                .cloned();
            let entry = SessionIndexEntry {
                session_id: session_id.to_owned(),
                title: existing.as_ref().and_then(|e| e.title.clone()),
                cwd: if cwd.is_empty() {
                    existing.as_ref().map_or_else(String::new, |e| e.cwd.clone())
                } else {
                    cwd.to_owned()
                },
                updated_at: now,
                server_key: server_key.to_owned(),
                status,
                parent_session_id: parent_session_id
                    .or_else(|| existing.and_then(|e| e.parent_session_id)),
            };
            idx.upsert(entry);
            persist_session_index(&idx);
        }
    }

    fn interrupt_active_sessions(server_key: &str, cwd: &str) {
        let now = unix_timestamp_secs();
        if let Ok(mut idx) = session_index().lock() {
            let to_update: Vec<SessionIndexEntry> = idx
                .entries_for_server(server_key)
                .into_iter()
                .filter(|entry| {
                    entry.cwd == cwd
                        && matches!(
                            entry.status,
                            SessionRunState::Running | SessionRunState::WaitingForApproval
                        )
                })
                .cloned()
                .collect();
            if to_update.is_empty() {
                return;
            }
            for mut entry in to_update {
                entry.status = SessionRunState::Interrupted;
                entry.updated_at = now;
                idx.upsert(entry);
            }
            persist_session_index(&idx);
        }
    }

    fn wrap_event_handler(
        server_key: String,
        cwd: String,
        downstream: Option<EventHandler>,
    ) -> EventHandler {
        Arc::new(move |event: AcpEvent| {
            match &event {
                AcpEvent::PermissionRequested { params, .. } => {
                    upsert_session_status(
                        &server_key,
                        &params.session_id,
                        &cwd,
                        SessionRunState::WaitingForApproval,
                        None,
                    );
                }
                AcpEvent::TurnCompleted { session_id, .. } => {
                    upsert_session_status(
                        &server_key,
                        session_id,
                        &cwd,
                        SessionRunState::Idle,
                        None,
                    );
                }
                AcpEvent::ProcessExited { .. } => {
                    interrupt_active_sessions(&server_key, &cwd);
                }
                _ => {}
            }
            if let Some(handler) = &downstream {
                handler(event);
            }
        })
    }

    fn to_preset(server: &AcpServer) -> Result<AcpPreset, AcpError> {
        let preset = AcpPreset::custom(
            server.key.clone(),
            server.display_label(),
            server.command.clone(),
            server.args.clone(),
        )?;
        Ok(preset)
    }

    /// Lazily spawns/reuses the ACP process for `(server.key, cwd)` and opens a session using
    /// the agent's negotiated capabilities (`resume` -> `load` -> `new`).
    pub fn open_session(
        server: &AcpServer,
        session_id: Option<&str>,
        cwd: PathBuf,
        on_event: Option<EventHandler>,
        on_permission: Option<PermissionHandler>,
    ) -> Result<(Arc<AcpProcess>, SessionNewResult), AcpError> {
        let preset = to_preset(server)?;
        let cwd_str = cwd.to_string_lossy().into_owned();
        let wrapped_event = wrap_event_handler(server.key.clone(), cwd_str.clone(), on_event);
        let proc_ref = pool().get_or_spawn(preset, cwd, Some(wrapped_event), on_permission)?;
        let _ = proc_ref.initialize()?;
        let created = proc_ref.open_session_smart(session_id, cwd_str.clone())?;
        upsert_session_status(
            &server.key,
            &created.session_id,
            &cwd_str,
            SessionRunState::Idle,
            None,
        );
        Ok((proc_ref, created))
    }

    /// Returns the negotiated [`AgentCapabilities`] for a live `(server_key, cwd)` process.
    pub fn capabilities(server_key: &str, cwd: &Path) -> Option<AgentCapabilities> {
        pool().get(server_key, cwd).map(|proc_ref| proc_ref.capabilities())
    }

    /// Returns a snapshot of the in-memory raw JSON-RPC wire log for `(server_key, cwd)`.
    pub fn wire_log_snapshot(server_key: &str, cwd: &Path) -> Vec<WireLogEntry> {
        pool()
            .get(server_key, cwd)
            .map_or_else(Vec::new, |proc_ref| proc_ref.wire_log_snapshot())
    }

    /// Clears the in-memory raw JSON-RPC wire log for `(server_key, cwd)`.
    pub fn clear_wire_log(server_key: &str, cwd: &Path) {
        if let Some(proc_ref) = pool().get(server_key, cwd) {
            proc_ref.clear_wire_log();
        }
    }

    /// Returns a self-verifiable [`ZeroInjectionReport`] for `server_key` if saved or active.
    pub fn zero_injection_report(server_key: &str) -> Option<ZeroInjectionReport> {
        let pool_ref = pool();
        for key in pool_ref.active_keys() {
            if key.server_key == server_key
                && let Some(proc_ref) = pool_ref.get(server_key, &key.cwd)
            {
                return Some(proc_ref.zero_injection_report());
            }
        }
        let saved = super::super::acp_list()
            .into_iter()
            .find(|entry| entry.key == server_key)?;
        let preset = to_preset(&saved).ok()?;
        Some(ZeroInjectionReport::from_preset(&preset))
    }

    /// Returns aggregate session counts across `idle / running / waiting_for_approval / errored / interrupted`.
    pub fn board_summary() -> SessionBoardSummary {
        session_index()
            .lock()
            .map_or_else(|_| SessionBoardSummary::default(), |idx| idx.board_summary())
    }

    /// Lists child sessions whose `parent_session_id` matches the given session ID.
    pub fn children_of(parent_session_id: &str) -> Vec<SessionIndexEntry> {
        session_index().lock().map_or_else(
            |_| Vec::new(),
            |idx| idx.children_of(parent_session_id).into_iter().cloned().collect(),
        )
    }

    /// Enqueues a user-authored follow-up prompt for `session_id`.
    pub fn enqueue_prompt(session_id: &str, text: &str) -> Option<QueuedPrompt> {
        let mut guard = prompt_queue().lock().ok()?;
        Some(guard.enqueue(session_id, text))
    }

    /// Pops the next queued follow-up prompt for `session_id`, if any.
    pub fn pop_next_prompt(session_id: &str) -> Option<QueuedPrompt> {
        let mut guard = prompt_queue().lock().ok()?;
        guard.pop_next(session_id)
    }

    /// Clears all queued follow-up prompts for `session_id`.
    pub fn clear_prompt_queue(session_id: &str) {
        if let Ok(mut guard) = prompt_queue().lock() {
            guard.clear_session(session_id);
        }
    }

    /// Rewinds a session by forking at an optional `message_id` when supported by the agent.
    pub fn rewind_via_fork(
        server_key: &str,
        cwd: &Path,
        session_id: &str,
        message_id: Option<&str>,
    ) -> Result<SessionForkResult, String> {
        let proc_ref = pool()
            .get(server_key, cwd)
            .ok_or_else(|| "ACP process is not running".to_owned())?;
        let forked = proc_ref
            .rewind_via_fork(session_id, message_id)
            .map_err(|err| err.to_string())?;
        let cwd_str = cwd.to_string_lossy().into_owned();
        upsert_session_status(
            server_key,
            &forked.session_id,
            &cwd_str,
            SessionRunState::Idle,
            Some(session_id.to_owned()),
        );
        Ok(forked)
    }

    /// Forwards user-authored prompt blocks verbatim to an active ACP session.
    pub fn send_prompt(
        server_key: &str,
        cwd: &Path,
        session_id: impl Into<String>,
        prompt: Vec<PromptContentBlock>,
    ) -> Result<SessionPromptResult, AcpError> {
        let session_id = session_id.into();
        let cwd_str = cwd.to_string_lossy().into_owned();
        let proc_ref = pool()
            .get(server_key, cwd)
            .ok_or_else(|| AcpError::ProcessExited("ACP process is not running".to_owned()))?;
        upsert_session_status(server_key, &session_id, &cwd_str, SessionRunState::Running, None);
        let result = proc_ref.session_prompt(SessionPromptParams {
            session_id: session_id.clone(),
            prompt,
        });
        let next_status = if result.is_ok() {
            SessionRunState::Idle
        } else {
            SessionRunState::Errored
        };
        upsert_session_status(server_key, &session_id, &cwd_str, next_status, None);
        result
    }

    /// Sends a cooperative `session/cancel` notification for an active ACP session.
    pub fn cancel(server_key: &str, cwd: &Path, session_id: impl Into<String>) -> Result<(), AcpError> {
        let proc_ref = pool()
            .get(server_key, cwd)
            .ok_or_else(|| AcpError::ProcessExited("ACP process is not running".to_owned()))?;
        proc_ref.session_cancel(session_id)
    }

    /// Shuts down all pooled ACP subprocesses associated with `server_key`.
    pub fn shutdown_server(server_key: &str) -> Result<(), AcpError> {
        pool().shutdown_server(server_key)
    }
}

#[cfg(not(target_arch = "wasm32"))]
pub use native::{
    board_summary, cancel, capabilities, children_of, clear_prompt_queue, clear_wire_log,
    enqueue_prompt, open_session, pool, pop_next_prompt, rewind_via_fork, send_prompt,
    shutdown_server, wire_log_snapshot, zero_injection_report,
};
