#![forbid(unsafe_code)]

use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub use crate::protocol_types::*;

pub const JSONRPC_VERSION: &str = "2.0";

pub const METHOD_INITIALIZE: &str = "initialize";
pub const METHOD_SESSION_NEW: &str = "session/new";
pub const METHOD_SESSION_LOAD: &str = "session/load";
pub const METHOD_SESSION_RESUME: &str = "session/resume";
pub const METHOD_SESSION_FORK: &str = "session/fork";
pub const METHOD_SESSION_LIST: &str = "session/list";
pub const METHOD_SESSION_PROMPT: &str = "session/prompt";
pub const METHOD_SESSION_CANCEL: &str = "session/cancel";
pub const METHOD_SESSION_SET_MODEL: &str = "session/set_model";
pub const METHOD_SESSION_SET_MODE: &str = "session/set_mode";
pub const METHOD_SESSION_SET_CONFIG_OPTION: &str = "session/set_config_option";
pub const METHOD_SESSION_UPDATE: &str = "session/update";
pub const METHOD_SESSION_REQUEST_PERMISSION: &str = "session/request_permission";
pub const METHOD_URL_ELICITATION: &str = "session/url_elicitation";

/// JSON-RPC 2.0 request identifier.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RequestId {
    Number(u64),
    Signed(i64),
    String(String),
    Null,
}

impl fmt::Display for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Number(n) => write!(f, "{n}"),
            Self::Signed(n) => write!(f, "{n}"),
            Self::String(s) => f.write_str(s),
            Self::Null => f.write_str("null"),
        }
    }
}

/// JSON-RPC 2.0 error object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JsonRpcError {
    pub code: i64,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

impl fmt::Display for JsonRpcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "JSON-RPC error {}: {}", self.code, self.message)
    }
}

/// Outbound or inbound JSON-RPC 2.0 request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcRequest {
    pub jsonrpc: String,
    pub id: RequestId,
    pub method: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub params: Option<Value>,
}

impl JsonRpcRequest {
    #[must_use]
    pub fn new(id: RequestId, method: impl Into<String>, params: Option<Value>) -> Self {
        Self {
            jsonrpc: JSONRPC_VERSION.to_owned(),
            id,
            method: method.into(),
            params,
        }
    }
}

/// Outbound or inbound JSON-RPC 2.0 notification.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcNotification {
    pub jsonrpc: String,
    pub method: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub params: Option<Value>,
}

impl JsonRpcNotification {
    #[must_use]
    pub fn new(method: impl Into<String>, params: Option<Value>) -> Self {
        Self {
            jsonrpc: JSONRPC_VERSION.to_owned(),
            method: method.into(),
            params,
        }
    }
}

/// Outbound or inbound JSON-RPC 2.0 response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcResponse {
    pub jsonrpc: String,
    pub id: RequestId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
}

impl JsonRpcResponse {
    #[must_use]
    pub fn ok(id: RequestId, result: Value) -> Self {
        Self {
            jsonrpc: JSONRPC_VERSION.to_owned(),
            id,
            result: Some(result),
            error: None,
        }
    }

    #[must_use]
    pub fn err(id: RequestId, error: JsonRpcError) -> Self {
        Self {
            jsonrpc: JSONRPC_VERSION.to_owned(),
            id,
            result: None,
            error: Some(error),
        }
    }
}

/// Classified inbound JSON-RPC 2.0 message decoded from one stdout line.
#[derive(Debug, Clone)]
pub enum IncomingMessage {
    Response(JsonRpcResponse),
    Request(JsonRpcRequest),
    Notification(JsonRpcNotification),
}

/// Encode any serializable JSON-RPC message as a single NDJSON line.
pub fn encode_json_line<T: Serialize>(value: &T) -> Result<String, serde_json::Error> {
    let mut line = serde_json::to_string(value)?;
    line.push('\n');
    Ok(line)
}

/// Parse one NDJSON line into a classified [`IncomingMessage`].
pub fn parse_incoming_line(line: &str) -> Result<IncomingMessage, serde_json::Error> {
    let value: Value = serde_json::from_str(line)?;
    let has_id = value.get("id").is_some();
    let has_method = value.get("method").is_some();

    if has_method && has_id {
        let req: JsonRpcRequest = serde_json::from_value(value)?;
        Ok(IncomingMessage::Request(req))
    } else if has_method {
        let notif: JsonRpcNotification = serde_json::from_value(value)?;
        Ok(IncomingMessage::Notification(notif))
    } else {
        let resp: JsonRpcResponse = serde_json::from_value(value)?;
        Ok(IncomingMessage::Response(resp))
    }
}

/// Client identity sent during `initialize`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientInfo {
    pub name: String,
    pub version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

/// Client capabilities advertised during `initialize`.
///
/// Intentionally minimal: no hidden tools or MCP servers are injected.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ClientCapabilities {}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitializeParams {
    pub protocol_version: u32,
    #[serde(default)]
    pub client_capabilities: ClientCapabilities,
    pub client_info: ClientInfo,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AgentInfo {
    pub name: Option<String>,
    pub version: Option<String>,
    pub title: Option<String>,
}

/// Routing strategy for opening an existing ACP session based on negotiated capabilities.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SessionOpenStrategy {
    LoadWithReplay,
    ResumeHotAttach,
    NewOnly,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentCapabilities {
    #[serde(default)]
    pub load_session: bool,
    #[serde(default)]
    pub resume_session: bool,
    #[serde(default)]
    pub list_sessions: bool,
    #[serde(default)]
    pub fork_session: bool,
    #[serde(default)]
    pub url_elicitation: bool,
    #[serde(default)]
    pub model_selection: bool,
    #[serde(default)]
    pub mode_selection: bool,
    #[serde(default)]
    pub config_options: bool,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, Value>,
}

impl AgentCapabilities {
    fn has_nested_session_capability(&self, key: &str) -> bool {
        self.extra
            .get("sessionCapabilities")
            .and_then(Value::as_object)
            .and_then(|map| map.get(key))
            .is_some_and(|val| !val.is_null() && val.as_bool() != Some(false))
    }

    /// True if the agent advertises `loadSession` or nested `sessionCapabilities.load`.
    #[must_use]
    pub fn supports_load_session(&self) -> bool {
        self.load_session || self.has_nested_session_capability("load")
    }

    /// True if the agent advertises `resumeSession` or nested `sessionCapabilities.resume`.
    #[must_use]
    pub fn supports_resume_session(&self) -> bool {
        self.resume_session || self.has_nested_session_capability("resume")
    }

    /// True if the agent advertises `listSessions` or nested `sessionCapabilities.list`.
    #[must_use]
    pub fn supports_list_sessions(&self) -> bool {
        self.list_sessions || self.has_nested_session_capability("list")
    }

    /// True if the agent advertises `forkSession` or nested `sessionCapabilities.fork`.
    #[must_use]
    pub fn supports_fork_session(&self) -> bool {
        self.fork_session || self.has_nested_session_capability("fork")
    }

    /// Choose the safest supported strategy for opening an existing session.
    #[must_use]
    pub fn open_strategy(&self) -> SessionOpenStrategy {
        if self.supports_resume_session() {
            SessionOpenStrategy::ResumeHotAttach
        } else if self.supports_load_session() {
            SessionOpenStrategy::LoadWithReplay
        } else {
            SessionOpenStrategy::NewOnly
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitializeResult {
    pub protocol_version: Option<u32>,
    #[serde(default)]
    pub agent_capabilities: AgentCapabilities,
    pub agent_info: Option<AgentInfo>,
    #[serde(default)]
    pub auth_methods: Vec<Value>,
}
