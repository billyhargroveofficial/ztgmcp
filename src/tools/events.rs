use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::context::{
    AccountHandle, AppContext, IncomingEvent, ToolResult, arg_i32, arg_i64, arg_str, rand_i64,
};

const MAX_WATCH_EVENTS: usize = 128;

pub async fn dispatch(ctx: &Arc<AppContext>, name: &str, args: &Value) -> Option<ToolResult> {
    match name {
        "wait_for_new_message" => Some(wait_for_new_message(ctx, args).await),
        "wait_for_settled_message" => Some(wait_for_settled_message(ctx, args).await),
        "start_presentation_watch" => Some(start_presentation_watch(ctx, args).await),
        "wait_presentation_watch" => Some(wait_presentation_watch(ctx, args).await),
        "stop_presentation_watch" => Some(stop_presentation_watch(ctx, args).await),
        _ => None,
    }
}

fn event_to_json(ev: &IncomingEvent) -> Value {
    json!({
        "account": ev.account,
        "chat_id": ev.chat_id,
        "message_id": ev.message_id,
        "sender_id": ev.sender_id,
        "text": ev.text,
        "date": ev.date,
        "is_outgoing": ev.is_outgoing,
    })
}

fn spawn_merged_event_rx(accounts: Vec<Arc<AccountHandle>>) -> mpsc::Receiver<IncomingEvent> {
    let (tx, rx) = mpsc::channel(256);
    for acct in accounts {
        let mut sub = acct.event_tx.subscribe();
        let tx = tx.clone();
        tokio::spawn(async move {
            loop {
                match sub.recv().await {
                    Ok(ev) => {
                        if tx.send(ev).await.is_err() {
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        });
    }
    rx
}

fn select_accounts(ctx: &Arc<AppContext>, args: &Value) -> Result<Vec<Arc<AccountHandle>>, String> {
    if let Some(label) = arg_str(args, "account")
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let acct = ctx
            .accounts
            .get(label)
            .cloned()
            .ok_or_else(|| format!("Unknown account '{label}'"))?;
        return Ok(vec![acct]);
    }
    if ctx.accounts.is_empty() {
        return Err("No Telegram accounts connected".to_string());
    }
    Ok(ctx.accounts.values().cloned().collect())
}

fn is_incoming_private(ev: &IncomingEvent) -> bool {
    !ev.is_outgoing && ev.chat_id > 0
}

async fn wait_for_new_message(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let timeout_secs = args
        .get("timeout")
        .and_then(|v| {
            v.as_f64()
                .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
        })
        .unwrap_or(50.0)
        .clamp(0.1, 300.0);

    let accounts = select_accounts(ctx, args)?;
    let mut rx = spawn_merged_event_rx(accounts);
    let deadline = tokio::time::Instant::now() + Duration::from_secs_f64(timeout_secs);

    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Ok(json!({
                "event": false,
                "reason": "timeout",
            })
            .to_string());
        }

        match tokio::time::timeout(remaining, rx.recv()).await {
            Ok(Some(ev)) if is_incoming_private(&ev) => {
                return Ok(serde_json::to_string_pretty(&json!({
                    "event": true,
                    "chats": [event_to_json(&ev)],
                }))
                .unwrap_or_else(|_| "{}".into()));
            }
            Ok(Some(_)) => continue,
            Ok(None) | Err(_) => {
                return Ok(json!({
                    "event": false,
                    "reason": "timeout",
                })
                .to_string());
            }
        }
    }
}

struct PendingBurst {
    account: String,
    chat_id: i64,
    last_event_at: Instant,
    events: Vec<IncomingEvent>,
}

async fn wait_for_settled_message(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let settle_ms = arg_i64(args, "settle_ms").unwrap_or(6000).clamp(100, 120_000) as u64;
    let max_wait_ms = arg_i64(args, "max_wait_ms")
        .unwrap_or(50_000)
        .clamp(200, 300_000) as u64;

    let accounts = select_accounts(ctx, args)?;
    let mut rx = spawn_merged_event_rx(accounts);

    let settle_dur = Duration::from_millis(settle_ms);
    let max_deadline = Instant::now() + Duration::from_millis(max_wait_ms);
    let mut pending: HashMap<(String, i64), PendingBurst> = HashMap::new();

    loop {
        let now = Instant::now();

        // Check if any pending chat has been quiet for at least settle_dur.
        let settled_key = pending
            .iter()
            .filter(|(_, b)| now.duration_since(b.last_event_at) >= settle_dur)
            .min_by_key(|(_, b)| b.last_event_at)
            .map(|(k, _)| k.clone());

        if let Some(key) = settled_key {
            if let Some(burst) = pending.remove(&key) {
                let last_message_id = burst.events.last().map(|e| e.message_id).unwrap_or(0);
                let messages: Vec<Value> = burst.events.iter().map(event_to_json).collect();
                return Ok(serde_json::to_string_pretty(&json!({
                    "event": true,
                    "account": burst.account,
                    "chat_id": burst.chat_id,
                    "message_count": messages.len(),
                    "last_message_id": last_message_id,
                    "messages": messages,
                }))
                .unwrap_or_else(|_| "{}".into()));
            }
        }

        if now >= max_deadline {
            return Ok(json!({
                "event": false,
                "reason": "timeout",
            })
            .to_string());
        }

        let next_settle_at = pending
            .values()
            .map(|b| b.last_event_at + settle_dur)
            .min();
        let next_wake = match next_settle_at {
            Some(t) if t < max_deadline => t,
            _ => max_deadline,
        };
        let wait_dur = next_wake.saturating_duration_since(now);

        match tokio::time::timeout(wait_dur, rx.recv()).await {
            Ok(Some(ev)) if is_incoming_private(&ev) => {
                let key = (ev.account.clone(), ev.chat_id);
                let entry = pending.entry(key).or_insert_with(|| PendingBurst {
                    account: ev.account.clone(),
                    chat_id: ev.chat_id,
                    last_event_at: Instant::now(),
                    events: Vec::new(),
                });
                entry.last_event_at = Instant::now();
                entry.events.push(ev);
            }
            Ok(Some(_)) => continue,
            Ok(None) => {
                return Ok(json!({
                    "event": false,
                    "reason": "timeout",
                })
                .to_string());
            }
            Err(_) => {
                // Timer woke up: loop around to check settled bursts or max_deadline.
            }
        }
    }
}

async fn start_presentation_watch(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let raw_chat = args
        .get("chat_id")
        .ok_or_else(|| "chat_id is required".to_string())?;
    let expected_bot_id = arg_i64(args, "expected_bot_id")
        .ok_or_else(|| "expected_bot_id is required".to_string())?;
    let ttl_seconds = arg_i32(args, "ttl_seconds").unwrap_or(120).clamp(5, 300) as u64;

    let peer = acct.resolve_peer(raw_chat).await?;
    let watch_id = format!("watch-{:016x}", rand_i64() as u64);

    ctx.presentation_watches
        .write()
        .await
        .insert(watch_id.clone(), Vec::new());

    let ctx_bg = Arc::clone(ctx);
    let watch_id_bg = watch_id.clone();
    let chat_id = peer.id;
    let mut sub = acct.event_tx.subscribe();

    tokio::spawn(async move {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(ttl_seconds);
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            match tokio::time::timeout(remaining, sub.recv()).await {
                Ok(Ok(ev)) => {
                    if ev.chat_id != chat_id {
                        continue;
                    }
                    if expected_bot_id > 0 && ev.sender_id != expected_bot_id && ev.sender_id != 0 {
                        continue;
                    }
                    let mut watches = ctx_bg.presentation_watches.write().await;
                    let Some(buf) = watches.get_mut(&watch_id_bg) else {
                        break;
                    };
                    if buf.len() < MAX_WATCH_EVENTS {
                        buf.push(ev);
                    }
                }
                Ok(Err(tokio::sync::broadcast::error::RecvError::Lagged(_))) => continue,
                Ok(Err(tokio::sync::broadcast::error::RecvError::Closed)) => break,
                Err(_) => break,
            }
        }
    });

    Ok(serde_json::to_string_pretty(&json!({
        "watch_id": watch_id,
        "chat_id": peer.id,
        "expected_bot_id": expected_bot_id,
        "ttl_seconds": ttl_seconds,
    }))
    .unwrap_or_else(|_| "{}".into()))
}

async fn wait_presentation_watch(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let watch_id = arg_str(args, "watch_id")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "watch_id is required".to_string())?;
    let after_sequence = arg_i64(args, "after_sequence").unwrap_or(0).max(0) as usize;
    let timeout_seconds = arg_i32(args, "timeout_seconds").unwrap_or(30).clamp(1, 50) as u64;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_seconds);
    let mut sub = acct.event_tx.subscribe();

    loop {
        let snapshot = {
            let watches = ctx.presentation_watches.read().await;
            let Some(buf) = watches.get(watch_id) else {
                return Err(format!("Unknown or stopped watch_id '{watch_id}'"));
            };
            if buf.len() > after_sequence {
                Some(
                    buf[after_sequence..]
                        .iter()
                        .enumerate()
                        .map(|(i, ev)| {
                            let seq = after_sequence + i + 1;
                            json!({
                                "sequence": seq,
                                "chat_id": ev.chat_id,
                                "message_id": ev.message_id,
                                "sender_id": ev.sender_id,
                                "text": ev.text,
                                "date": ev.date,
                                "is_outgoing": ev.is_outgoing,
                            })
                        })
                        .collect::<Vec<_>>(),
                )
            } else {
                None
            }
        };

        if let Some(events) = snapshot {
            let last_sequence = after_sequence + events.len();
            return Ok(serde_json::to_string_pretty(&json!({
                "watch_id": watch_id,
                "events": events,
                "last_sequence": last_sequence,
            }))
            .unwrap_or_else(|_| "{}".into()));
        }

        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Ok(serde_json::to_string_pretty(&json!({
                "watch_id": watch_id,
                "events": [],
                "last_sequence": after_sequence,
                "timed_out": true,
            }))
            .unwrap_or_else(|_| "{}".into()));
        }

        let step = remaining.min(Duration::from_millis(150));
        let _ = tokio::time::timeout(step, sub.recv()).await;
    }
}

async fn stop_presentation_watch(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let watch_id = arg_str(args, "watch_id")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "watch_id is required".to_string())?;

    let removed = ctx.presentation_watches.write().await.remove(watch_id);
    Ok(serde_json::to_string_pretty(&json!({
        "stopped": removed.is_some(),
        "watch_id": watch_id,
        "discarded_events": removed.map(|v| v.len()).unwrap_or(0),
    }))
    .unwrap_or_else(|_| "{}".into()))
}
