#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::process::{ChildStderr, ChildStdin, ChildStdout};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::SyncSender;
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use serde::Serialize;
use serde_json::Value;

use crate::events::{AcpEvent, map_notification, map_permission_request, map_url_elicitation};
use crate::process::{AcpError, EventHandler, PermissionHandler};
use crate::protocol::{
    IncomingMessage, JsonRpcError, JsonRpcRequest, JsonRpcResponse,
    METHOD_SESSION_REQUEST_PERMISSION, METHOD_URL_ELICITATION, PermissionOutcome,
    PermissionResponseResult, RequestId, encode_json_line, parse_incoming_line,
};
use crate::wire_log::{WireDirection, WireLogBuffer};

const JSONRPC_INVALID_PARAMS: i64 = -32602;
const JSONRPC_METHOD_NOT_FOUND: i64 = -32601;

pub(crate) type PendingMap = Arc<Mutex<HashMap<u64, SyncSender<Result<Value, AcpError>>>>>;
pub(crate) type PendingStartedMap = Arc<Mutex<HashMap<u64, Instant>>>;
pub(crate) type SharedWriter = Arc<Mutex<Option<BufWriter<ChildStdin>>>>;

pub(crate) struct ReaderContext {
    pub(crate) writer: SharedWriter,
    pub(crate) pending: PendingMap,
    pub(crate) pending_started: PendingStartedMap,
    pub(crate) wire_log: Arc<WireLogBuffer>,
    pub(crate) alive: Arc<AtomicBool>,
    pub(crate) on_event: Option<EventHandler>,
    pub(crate) on_permission: Option<PermissionHandler>,
}

pub(crate) fn write_json_message<T: Serialize>(
    writer: &SharedWriter,
    wire_log: &WireLogBuffer,
    method: Option<&str>,
    msg: &T,
) -> Result<(), AcpError> {
    let line = encode_json_line(msg)?;
    let trimmed = line.trim_end_matches('\n').to_owned();
    let mut guard = writer
        .lock()
        .map_err(|_| AcpError::Protocol("stdin writer lock poisoned".to_owned()))?;
    let Some(stdin) = guard.as_mut() else {
        return Err(AcpError::ProcessExited("stdin pipe closed".to_owned()));
    };
    stdin.write_all(line.as_bytes())?;
    stdin.flush()?;
    wire_log.push(
        WireDirection::Outbound,
        method.map(str::to_owned),
        trimmed,
        None,
    );
    Ok(())
}

pub(crate) fn remove_pending(
    pending: &PendingMap,
    pending_started: &PendingStartedMap,
    id: u64,
) {
    if let Ok(mut map) = pending.lock() {
        map.remove(&id);
    }
    if let Ok(mut started) = pending_started.lock() {
        started.remove(&id);
    }
}

pub(crate) fn fail_all_pending(
    pending: &PendingMap,
    pending_started: &PendingStartedMap,
    reason: &str,
) {
    let waiters: Vec<SyncSender<Result<Value, AcpError>>> = match pending.lock() {
        Ok(mut map) => map.drain().map(|(_, tx)| tx).collect(),
        Err(_) => return,
    };
    if let Ok(mut started) = pending_started.lock() {
        started.clear();
    }
    for tx in waiters {
        if let Err(_err) = tx.send(Err(AcpError::ProcessExited(reason.to_owned()))) {
            continue;
        }
    }
}

pub(crate) fn join_thread(slot: &Mutex<Option<JoinHandle<()>>>) {
    let handle = match slot.lock() {
        Ok(mut guard) => guard.take(),
        Err(_) => None,
    };
    if let Some(join) = handle {
        let current = thread::current().id();
        if join.thread().id() != current && join.join().is_err() {
            return;
        }
    }
}

pub(crate) fn spawn_reader_thread(
    stdout: ChildStdout,
    ctx: ReaderContext,
) -> Result<JoinHandle<()>, AcpError> {
    let handle = thread::Builder::new()
        .name("acp-stdout-reader".to_owned())
        .spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            let mut exit_reason = "stdout EOF".to_owned();

            loop {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) => break,
                    Ok(_) => {
                        let trimmed = line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        match parse_incoming_line(trimmed) {
                            Ok(IncomingMessage::Response(resp)) => {
                                let latency_ms = take_latency_ms(&ctx.pending_started, &resp.id);
                                ctx.wire_log.push(
                                    WireDirection::Inbound,
                                    None,
                                    trimmed.to_owned(),
                                    latency_ms,
                                );
                                dispatch_response(&ctx.pending, resp);
                            }
                            Ok(IncomingMessage::Notification(notif)) => {
                                ctx.wire_log.push(
                                    WireDirection::Inbound,
                                    Some(notif.method.clone()),
                                    trimmed.to_owned(),
                                    None,
                                );
                                if let Some(handler) = &ctx.on_event
                                    && let Some(event) = map_notification(&notif)
                                {
                                    handler(event);
                                }
                            }
                            Ok(IncomingMessage::Request(req)) => {
                                ctx.wire_log.push(
                                    WireDirection::Inbound,
                                    Some(req.method.clone()),
                                    trimmed.to_owned(),
                                    None,
                                );
                                handle_server_request(
                                    req,
                                    &ctx.writer,
                                    &ctx.wire_log,
                                    ctx.on_event.as_ref(),
                                    ctx.on_permission.as_ref(),
                                );
                            }
                            Err(err) => {
                                ctx.wire_log.push(
                                    WireDirection::Inbound,
                                    None,
                                    trimmed.to_owned(),
                                    None,
                                );
                                if let Some(handler) = &ctx.on_event {
                                    handler(AcpEvent::ProtocolError {
                                        message: format!("failed to parse ACP stdout line: {err}"),
                                    });
                                }
                            }
                        }
                    }
                    Err(err) => {
                        exit_reason = format!("stdout read error: {err}");
                        break;
                    }
                }
            }

            ctx.alive.store(false, Ordering::Release);
            fail_all_pending(&ctx.pending, &ctx.pending_started, &exit_reason);
            if let Some(handler) = &ctx.on_event {
                handler(AcpEvent::ProcessExited {
                    status: None,
                    reason: exit_reason,
                });
            }
        })?;
    Ok(handle)
}

pub(crate) fn spawn_stderr_thread(
    stderr: ChildStderr,
    on_event: Option<EventHandler>,
) -> Result<JoinHandle<()>, AcpError> {
    let handle = thread::Builder::new()
        .name("acp-stderr-reader".to_owned())
        .spawn(move || {
            let mut reader = BufReader::new(stderr);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        let trimmed = line.trim();
                        if !trimmed.is_empty()
                            && let Some(handler) = &on_event
                        {
                            handler(AcpEvent::ProtocolError {
                                message: format!("acp stderr: {trimmed}"),
                            });
                        }
                    }
                }
            }
        })?;
    Ok(handle)
}

fn take_latency_ms(pending_started: &PendingStartedMap, id: &RequestId) -> Option<u64> {
    let RequestId::Number(num_id) = id else {
        return None;
    };
    let started = pending_started.lock().ok()?.remove(num_id)?;
    Some(u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX))
}

fn dispatch_response(pending: &PendingMap, resp: JsonRpcResponse) {
    let RequestId::Number(id) = resp.id else {
        return;
    };
    let sender = match pending.lock() {
        Ok(mut map) => map.remove(&id),
        Err(_) => None,
    };
    let Some(tx) = sender else {
        return;
    };
    let outcome = match resp.error {
        Some(err) => Err(AcpError::Rpc(err)),
        None => Ok(resp.result.unwrap_or(Value::Null)),
    };
    if let Err(_err) = tx.send(outcome) {
        return;
    }
}

fn handle_server_request(
    req: JsonRpcRequest,
    writer: &SharedWriter,
    wire_log: &WireLogBuffer,
    on_event: Option<&EventHandler>,
    on_permission: Option<&PermissionHandler>,
) {
    if req.method == METHOD_URL_ELICITATION {
        match map_url_elicitation(Some(req.id.clone()), req.params.as_ref()) {
            Ok(params) => {
                if let Some(handler) = on_event {
                    handler(AcpEvent::UrlElicitationRequested {
                        request_id: Some(req.id.clone()),
                        params,
                    });
                }
                let resp = JsonRpcResponse::ok(req.id, Value::Null);
                send_best_effort(writer, wire_log, Some(METHOD_URL_ELICITATION), &resp, on_event);
            }
            Err(msg) => {
                let resp = JsonRpcResponse::err(
                    req.id,
                    JsonRpcError {
                        code: JSONRPC_INVALID_PARAMS,
                        message: msg,
                        data: None,
                    },
                );
                send_best_effort(writer, wire_log, Some(METHOD_URL_ELICITATION), &resp, on_event);
            }
        }
        return;
    }

    if req.method != METHOD_SESSION_REQUEST_PERMISSION {
        let method = req.method.clone();
        let resp = JsonRpcResponse::err(
            req.id,
            JsonRpcError {
                code: JSONRPC_METHOD_NOT_FOUND,
                message: format!("unsupported client method: {method}"),
                data: None,
            },
        );
        send_best_effort(writer, wire_log, Some(&method), &resp, on_event);
        return;
    }

    let params = match map_permission_request(req.id.clone(), req.params.as_ref()) {
        Ok(p) => p,
        Err(msg) => {
            let resp = JsonRpcResponse::err(
                req.id,
                JsonRpcError {
                    code: JSONRPC_INVALID_PARAMS,
                    message: msg,
                    data: None,
                },
            );
            send_best_effort(
                writer,
                wire_log,
                Some(METHOD_SESSION_REQUEST_PERMISSION),
                &resp,
                on_event,
            );
            return;
        }
    };

    if let Some(handler) = on_event {
        handler(AcpEvent::PermissionRequested {
            request_id: req.id.clone(),
            params: params.clone(),
        });
    }

    // Without an explicit UI permission handler, always cancel instead of auto-approving.
    let outcome = match on_permission {
        Some(handler) => handler(req.id.clone(), params),
        None => PermissionOutcome::Cancelled,
    };

    let result_value = match serde_json::to_value(PermissionResponseResult { outcome }) {
        Ok(val) => val,
        Err(err) => {
            if let Some(handler) = on_event {
                handler(AcpEvent::ProtocolError {
                    message: format!("failed to serialize permission outcome: {err}"),
                });
            }
            return;
        }
    };

    let resp = JsonRpcResponse::ok(req.id, result_value);
    send_best_effort(
        writer,
        wire_log,
        Some(METHOD_SESSION_REQUEST_PERMISSION),
        &resp,
        on_event,
    );
}

fn send_best_effort<T: Serialize>(
    writer: &SharedWriter,
    wire_log: &WireLogBuffer,
    method: Option<&str>,
    msg: &T,
    on_event: Option<&EventHandler>,
) {
    if let Err(err) = write_json_message(writer, wire_log, method, msg)
        && let Some(handler) = on_event
    {
        handler(AcpEvent::ProtocolError {
            message: format!("failed to send JSON-RPC response: {err}"),
        });
    }
}
