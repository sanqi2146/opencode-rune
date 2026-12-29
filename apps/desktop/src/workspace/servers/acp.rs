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
    use std::sync::{Arc, OnceLock};
    use std::time::Duration;

    use acp_backend::{
        AcpError, AcpPool, AcpPreset, AcpProcess, ClientInfo, EventHandler, PermissionHandler,
        PromptContentBlock, SessionNewParams, SessionNewResult, SessionPromptParams,
        SessionPromptResult,
    };

    use super::AcpServer;

    const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);

    static POOL: OnceLock<Arc<AcpPool>> = OnceLock::new();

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

    fn to_preset(server: &AcpServer) -> Result<AcpPreset, AcpError> {
        let preset = AcpPreset::custom(
            server.key.clone(),
            server.display_label(),
            server.command.clone(),
            server.args.clone(),
        )?;
        Ok(preset)
    }

    /// Lazily spawns/reuses the ACP process for `(server.key, cwd)` and creates a new session.
    pub fn open_session(
        server: &AcpServer,
        cwd: PathBuf,
        on_event: Option<EventHandler>,
        on_permission: Option<PermissionHandler>,
    ) -> Result<(Arc<AcpProcess>, SessionNewResult), AcpError> {
        let preset = to_preset(server)?;
        let proc_ref = pool().get_or_spawn(preset, cwd.clone(), on_event, on_permission)?;
        let _ = proc_ref.initialize()?;
        let cwd_str = cwd.to_string_lossy().into_owned();
        let created = proc_ref.session_new(SessionNewParams { cwd: cwd_str, mcp_servers: Vec::new() })?;
        Ok((proc_ref, created))
    }

    /// Forwards user-authored prompt blocks verbatim to an active ACP session.
    pub fn send_prompt(
        server_key: &str,
        cwd: &Path,
        session_id: impl Into<String>,
        prompt: Vec<PromptContentBlock>,
    ) -> Result<SessionPromptResult, AcpError> {
        let proc_ref = pool()
            .get(server_key, cwd)
            .ok_or_else(|| AcpError::ProcessExited("ACP process is not running".to_owned()))?;
        proc_ref.session_prompt(SessionPromptParams {
            session_id: session_id.into(),
            prompt,
        })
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
pub use native::{cancel, open_session, pool, send_prompt, shutdown_server};
