#![forbid(unsafe_code)]

use serde_json::Value;

use crate::protocol::{
    JsonRpcNotification, METHOD_SESSION_UPDATE, METHOD_URL_ELICITATION, PermissionRequestParams,
    RequestId, UrlElicitationParams,
};

/// Normalized in-memory event mapped from ACP notifications and lifecycle signals.
#[derive(Debug, Clone)]
pub enum AcpEvent {
    TextDelta {
        session_id: String,
        text: String,
    },
    ThoughtDelta {
        session_id: String,
        text: String,
    },
    ToolCall {
        session_id: String,
        tool_call_id: String,
        title: Option<String>,
        kind: Option<String>,
        status: Option<String>,
        raw_input: Option<Value>,
    },
    ToolCallUpdate {
        session_id: String,
        tool_call_id: String,
        title: Option<String>,
        status: Option<String>,
        content: Option<Value>,
        raw_output: Option<Value>,
    },
    PermissionRequested {
        request_id: RequestId,
        params: PermissionRequestParams,
    },
    UrlElicitationRequested {
        request_id: Option<RequestId>,
        params: UrlElicitationParams,
    },
    ModelChanged {
        session_id: String,
        model_id: String,
    },
    ModeChanged {
        session_id: String,
        mode_id: String,
    },
    ConfigOptionUpdated {
        session_id: String,
        config_id: Option<String>,
        value: Option<Value>,
    },
    TurnCompleted {
        session_id: String,
        stop_reason: Option<String>,
    },
    SessionUpdateRaw {
        session_id: Option<String>,
        update_type: Option<String>,
        payload: Value,
    },
    ProtocolError {
        message: String,
    },
    ProcessExited {
        status: Option<i32>,
        reason: String,
    },
}

fn str_field(value: &Value, key: &str) -> Option<String> {
    value.get(key).and_then(Value::as_str).map(str::to_owned)
}

fn extract_chunk_text(update: &Value) -> Option<String> {
    let content = update.get("content")?;
    if let Some(text) = str_field(content, "text") {
        return Some(text);
    }
    if let Some(items) = content.as_array() {
        let mut combined = String::new();
        for item in items {
            if let Some(text) = str_field(item, "text") {
                combined.push_str(&text);
            }
        }
        if !combined.is_empty() {
            return Some(combined);
        }
    }
    None
}

/// Map an inbound JSON-RPC notification into an [`AcpEvent`].
#[must_use]
pub fn map_notification(notification: &JsonRpcNotification) -> Option<AcpEvent> {
    if notification.method == METHOD_URL_ELICITATION {
        let params = map_url_elicitation(None, notification.params.as_ref()).ok()?;
        return Some(AcpEvent::UrlElicitationRequested {
            request_id: None,
            params,
        });
    }
    if notification.method != METHOD_SESSION_UPDATE {
        return Some(AcpEvent::SessionUpdateRaw {
            session_id: notification
                .params
                .as_ref()
                .and_then(|p| str_field(p, "sessionId")),
            update_type: Some(notification.method.clone()),
            payload: notification.params.clone().unwrap_or(Value::Null),
        });
    }

    let params = notification.params.as_ref()?;
    let session_id = str_field(params, "sessionId").unwrap_or_default();
    let update = params.get("update").unwrap_or(params);
    let update_type = str_field(update, "sessionUpdate");

    match update_type.as_deref() {
        Some("agent_message_chunk") => {
            let text = extract_chunk_text(update)?;
            Some(AcpEvent::TextDelta { session_id, text })
        }
        Some("agent_thought_chunk") => {
            let text = extract_chunk_text(update)?;
            Some(AcpEvent::ThoughtDelta { session_id, text })
        }
        Some("tool_call") => {
            let tool_call_id = str_field(update, "toolCallId").unwrap_or_default();
            Some(AcpEvent::ToolCall {
                session_id,
                tool_call_id,
                title: str_field(update, "title"),
                kind: str_field(update, "kind"),
                status: str_field(update, "status"),
                raw_input: update.get("rawInput").cloned(),
            })
        }
        Some("tool_call_update") => {
            let tool_call_id = str_field(update, "toolCallId").unwrap_or_default();
            Some(AcpEvent::ToolCallUpdate {
                session_id,
                tool_call_id,
                title: str_field(update, "title"),
                status: str_field(update, "status"),
                content: update.get("content").cloned(),
                raw_output: update.get("rawOutput").cloned(),
            })
        }
        Some("current_mode_update") => {
            let mode_id =
                str_field(update, "currentModeId").or_else(|| str_field(update, "modeId"))?;
            Some(AcpEvent::ModeChanged {
                session_id,
                mode_id,
            })
        }
        Some("current_model_update") => {
            let model_id =
                str_field(update, "currentModelId").or_else(|| str_field(update, "modelId"))?;
            Some(AcpEvent::ModelChanged {
                session_id,
                model_id,
            })
        }
        Some("config_option_update") => Some(AcpEvent::ConfigOptionUpdated {
            session_id,
            config_id: str_field(update, "configId"),
            value: update.get("configOptions").cloned().or_else(|| {
                update.get("value").cloned()
            }),
        }),
        _ => Some(AcpEvent::SessionUpdateRaw {
            session_id: if session_id.is_empty() {
                None
            } else {
                Some(session_id)
            },
            update_type,
            payload: update.clone(),
        }),
    }
}

/// Decode a `session/request_permission` request into [`AcpEvent::PermissionRequested`].
pub fn map_permission_request(
    request_id: RequestId,
    params: Option<&Value>,
) -> Result<PermissionRequestParams, String> {
    let raw = params.cloned().unwrap_or(Value::Null);
    serde_json::from_value(raw).map_err(|err| format!("invalid permission request {request_id}: {err}"))
}

/// Decode a `session/url_elicitation` payload into [`UrlElicitationParams`].
pub fn map_url_elicitation(
    request_id: Option<RequestId>,
    params: Option<&Value>,
) -> Result<UrlElicitationParams, String> {
    let raw = params.cloned().unwrap_or(Value::Null);
    serde_json::from_value(raw).map_err(|err| match request_id {
        Some(id) => format!("invalid url elicitation request {id}: {err}"),
        None => format!("invalid url elicitation notification: {err}"),
    })
}
