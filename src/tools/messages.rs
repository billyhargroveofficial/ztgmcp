use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use grammers_client::Client;
use grammers_client::media::{Media, Uploaded};
use grammers_tl_types as tl;
use serde_json::{Value, json};
use tokio::fs;

use crate::context::{
    AccountHandle, AppContext, CachedPeer, PeerKind, ToolResult, arg_bool, arg_i32, arg_str,
    marked_channel_id, marked_chat_id, rand_i64,
};

pub async fn dispatch(ctx: &Arc<AppContext>, name: &str, args: &Value) -> Option<ToolResult> {
    let res = match name {
        "get_messages" => get_messages(ctx, args).await,
        "list_messages" => list_messages(ctx, args).await,
        "get_history" => get_history(ctx, args).await,
        "get_message_details" => get_message_details(ctx, args).await,
        "get_message_context" => get_message_context(ctx, args).await,
        "get_message_link" => get_message_link(ctx, args).await,
        "get_message_read_by" => get_message_read_by(ctx, args).await,
        "get_pinned_messages" => get_pinned_messages(ctx, args).await,
        "search_messages" => search_messages(ctx, args).await,
        "search_global" => search_global(ctx, args).await,
        "send_message" => send_message(ctx, args).await,
        "reply_to_message" => reply_to_message(ctx, args).await,
        "edit_message" => edit_message(ctx, args).await,
        "delete_message" => delete_message(ctx, args).await,
        "delete_messages_bulk" => delete_messages_bulk(ctx, args).await,
        "delete_chat_history" => delete_chat_history(ctx, args).await,
        "forward_message" => forward_message(ctx, args).await,
        "forward_messages" => forward_messages(ctx, args).await,
        "pin_message" => pin_message(ctx, args).await,
        "unpin_message" => unpin_message(ctx, args).await,
        "unpin_all_messages" => unpin_all_messages(ctx, args).await,
        "mark_as_read" => mark_as_read(ctx, args).await,
        "list_inline_buttons" => list_inline_buttons(ctx, args).await,
        "press_inline_button" => press_inline_button(ctx, args).await,
        "send_scheduled_message" => send_scheduled_message(ctx, args).await,
        "get_scheduled_messages" => get_scheduled_messages(ctx, args).await,
        "delete_scheduled_message" => delete_scheduled_message(ctx, args).await,
        "create_poll" => create_poll(ctx, args).await,
        "send_reaction" => send_reaction(ctx, args).await,
        "remove_reaction" => remove_reaction(ctx, args).await,
        "get_message_reactions" => get_message_reactions(ctx, args).await,
        "save_draft" => save_draft(ctx, args).await,
        "get_drafts" => get_drafts(ctx, args).await,
        "clear_draft" => clear_draft(ctx, args).await,
        _ => return None,
    };
    Some(res)
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

fn require_arg<'a>(args: &'a Value, key: &str) -> Result<&'a Value, String> {
    args.get(key)
        .filter(|v| !v.is_null())
        .ok_or_else(|| format!("missing required argument '{key}'"))
}

fn require_str<'a>(args: &'a Value, key: &str) -> Result<&'a str, String> {
    arg_str(args, key).ok_or_else(|| format!("missing required string argument '{key}'"))
}

fn require_i32(args: &Value, key: &str) -> Result<i32, String> {
    arg_i32(args, key).ok_or_else(|| format!("missing required integer argument '{key}'"))
}

fn parse_i32_list(val: &Value, key: &str) -> Result<Vec<i32>, String> {
    match val {
        Value::Array(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                let n = item
                    .as_i64()
                    .or_else(|| item.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
                    .and_then(|v| i32::try_from(v).ok())
                    .ok_or_else(|| format!("invalid integer in '{key}'"))?;
                out.push(n);
            }
            Ok(out)
        }
        Value::Number(_) | Value::String(_) => {
            let n = val
                .as_i64()
                .or_else(|| val.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
                .and_then(|v| i32::try_from(v).ok())
                .ok_or_else(|| format!("invalid integer in '{key}'"))?;
            Ok(vec![n])
        }
        _ => Err(format!("expected integer or array of integers for '{key}'")),
    }
}

fn peer_to_marked_id(peer: &tl::enums::Peer) -> i64 {
    match peer {
        tl::enums::Peer::User(u) => u.user_id,
        tl::enums::Peer::Chat(c) => marked_chat_id(c.chat_id),
        tl::enums::Peer::Channel(ch) => marked_channel_id(ch.channel_id),
    }
}

fn format_unix_iso(ts: i64) -> String {
    if ts <= 0 {
        return "1970-01-01T00:00:00Z".to_string();
    }
    let days = ts.div_euclid(86_400);
    let secs_of_day = ts.rem_euclid(86_400);
    let hour = secs_of_day / 3600;
    let minute = (secs_of_day % 3600) / 60;
    let second = secs_of_day % 60;

    // Howard Hinnant civil_from_days
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}-{m:02}-{d:02}T{hour:02}:{minute:02}:{second:02}Z")
}

fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = m as u64;
    let d = d as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + (doe as i64) - 719_468
}

/// Parses unix timestamp (int or numeric string), relative offset (`+10m`, `+2h`, `+1d`, `+30s`),
/// or ISO-8601 (`YYYY-MM-DD` / `YYYY-MM-DDTHH:MM:SS[Z|±HH:MM]`).
fn parse_datetime_to_unix(val: &Value) -> Result<i32, String> {
    if let Some(n) = val.as_i64() {
        return i32::try_from(n).map_err(|_| format!("timestamp out of range: {n}"));
    }
    let raw = val
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "invalid date/time value".to_string())?;

    if let Ok(n) = raw.parse::<i64>() {
        return i32::try_from(n).map_err(|_| format!("timestamp out of range: {n}"));
    }

    if let Some(rest) = raw.strip_prefix('+') {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        let (num_str, mult) = if let Some(s) = rest.strip_suffix('s') {
            (s, 1i64)
        } else if let Some(s) = rest.strip_suffix('m') {
            (s, 60i64)
        } else if let Some(s) = rest.strip_suffix('h') {
            (s, 3600i64)
        } else if let Some(s) = rest.strip_suffix('d') {
            (s, 86_400i64)
        } else {
            (rest, 60i64)
        };
        let qty = num_str
            .trim()
            .parse::<i64>()
            .map_err(|_| format!("invalid relative time '{raw}'"))?;
        let target = now.saturating_add(qty.saturating_mul(mult));
        return i32::try_from(target).map_err(|_| format!("timestamp out of range: {target}"));
    }

    // Parse YYYY-MM-DD[T| HH:MM[:SS]][Z|+HH:MM|-HH:MM]
    let (date_part, time_part) = match raw.find(['T', ' ']) {
        Some(idx) => (&raw[..idx], Some(&raw[idx + 1..])),
        None => (raw, None),
    };
    let dp: Vec<&str> = date_part.split('-').collect();
    if dp.len() != 3 {
        return Err(format!("unrecognized date format '{raw}'"));
    }
    let year: i64 = dp[0]
        .parse()
        .map_err(|_| format!("invalid year in '{raw}'"))?;
    let month: u32 = dp[1]
        .parse()
        .map_err(|_| format!("invalid month in '{raw}'"))?;
    let day: u32 = dp[2]
        .parse()
        .map_err(|_| format!("invalid day in '{raw}'"))?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return Err(format!("out-of-range calendar date '{raw}'"));
    }

    let mut hour: i64 = 0;
    let mut minute: i64 = 0;
    let mut second: i64 = 0;
    let mut tz_offset_secs: i64 = 0;

    if let Some(tp) = time_part {
        let tp = tp.trim();
        let tp = tp.strip_suffix('Z').or_else(|| tp.strip_suffix('z')).unwrap_or(tp);
        let (hms, tz) = if let Some(pos) = tp.rfind(['+', '-']) {
            (&tp[..pos], Some(&tp[pos..]))
        } else {
            (tp, None)
        };
        let hms = hms.split('.').next().unwrap_or(hms);
        let parts: Vec<&str> = hms.split(':').collect();
        if !parts.is_empty() && !parts[0].is_empty() {
            hour = parts[0]
                .parse()
                .map_err(|_| format!("invalid hour in '{raw}'"))?;
        }
        if parts.len() >= 2 {
            minute = parts[1]
                .parse()
                .map_err(|_| format!("invalid minute in '{raw}'"))?;
        }
        if parts.len() >= 3 {
            second = parts[2]
                .parse()
                .map_err(|_| format!("invalid second in '{raw}'"))?;
        }
        if let Some(tz_str) = tz {
            let sign = if tz_str.starts_with('-') { -1i64 } else { 1i64 };
            let tz_body = &tz_str[1..];
            let tz_parts: Vec<&str> = tz_body.split(':').collect();
            let tzh: i64 = tz_parts[0]
                .parse()
                .map_err(|_| format!("invalid timezone hour in '{raw}'"))?;
            let tzm: i64 = if tz_parts.len() >= 2 {
                tz_parts[1]
                    .parse()
                    .map_err(|_| format!("invalid timezone minute in '{raw}'"))?
            } else {
                0
            };
            tz_offset_secs = sign * (tzh * 3600 + tzm * 60);
        }
    }

    let days = days_from_civil(year, month, day);
    let ts = days * 86_400 + hour * 3600 + minute * 60 + second - tz_offset_secs;
    i32::try_from(ts).map_err(|_| format!("timestamp out of range: {ts}"))
}

fn parse_text_and_entities(
    text: &str,
    parse_mode: Option<&str>,
) -> (String, Option<Vec<tl::enums::MessageEntity>>) {
    let Some(mode) = parse_mode.map(str::trim).filter(|s| !s.is_empty()) else {
        return (text.to_string(), None);
    };
    let (clean, entities) = match mode.to_ascii_lowercase().as_str() {
        "html" => grammers_client::parsers::parse_html_message(text),
        "markdown" | "md" | "markdownv2" => grammers_client::parsers::parse_markdown_message(text),
        _ => (text.to_string(), Vec::new()),
    };
    let entities = if entities.is_empty() {
        None
    } else {
        Some(entities)
    };
    (clean, entities)
}

fn media_type_label(media: &tl::enums::MessageMedia) -> &'static str {
    match media {
        tl::enums::MessageMedia::Empty => "none",
        tl::enums::MessageMedia::Photo(_) => "photo",
        tl::enums::MessageMedia::Geo(_) => "geo",
        tl::enums::MessageMedia::Contact(_) => "contact",
        tl::enums::MessageMedia::Unsupported => "unsupported",
        tl::enums::MessageMedia::Document(d) => {
            if d.voice {
                return "voice";
            }
            if d.round {
                return "video_note";
            }
            if let Some(tl::enums::Document::Document(doc)) = &d.document {
                for attr in &doc.attributes {
                    match attr {
                        tl::enums::DocumentAttribute::Sticker(_) => return "sticker",
                        tl::enums::DocumentAttribute::Animated => return "gif",
                        tl::enums::DocumentAttribute::Audio(a) if a.voice => return "voice",
                        tl::enums::DocumentAttribute::Audio(_) => return "audio",
                        tl::enums::DocumentAttribute::Video(v) if v.round_message => {
                            return "video_note";
                        }
                        tl::enums::DocumentAttribute::Video(_) => return "video",
                        _ => {}
                    }
                }
            }
            if d.video {
                "video"
            } else {
                "document"
            }
        }
        tl::enums::MessageMedia::WebPage(_) => "webpage",
        tl::enums::MessageMedia::Venue(_) => "venue",
        tl::enums::MessageMedia::Game(_) => "game",
        tl::enums::MessageMedia::Invoice(_) => "invoice",
        tl::enums::MessageMedia::GeoLive(_) => "geo_live",
        tl::enums::MessageMedia::Poll(_) => "poll",
        tl::enums::MessageMedia::Dice(_) => "dice",
        tl::enums::MessageMedia::Story(_) => "story",
        tl::enums::MessageMedia::Giveaway(_) => "giveaway",
        tl::enums::MessageMedia::GiveawayResults(_) => "giveaway_results",
        tl::enums::MessageMedia::PaidMedia(_) => "paid_media",
        tl::enums::MessageMedia::ToDo(_) => "todo",
        tl::enums::MessageMedia::VideoStream(_) => "video_stream",
        tl::enums::MessageMedia::Widget(_) => "widget",
    }
}

fn unpack_messages(
    res: tl::enums::messages::Messages,
) -> (Vec<tl::enums::Message>, Vec<tl::enums::User>, Vec<tl::enums::Chat>, Option<i32>) {
    match res {
        tl::enums::messages::Messages::Messages(m) => (m.messages, m.users, m.chats, None),
        tl::enums::messages::Messages::Slice(m) => (m.messages, m.users, m.chats, m.next_rate),
        tl::enums::messages::Messages::ChannelMessages(m) => (m.messages, m.users, m.chats, None),
        tl::enums::messages::Messages::NotModified(_) => (Vec::new(), Vec::new(), Vec::new(), None),
    }
}

fn build_name_map(users: &[tl::enums::User], chats: &[tl::enums::Chat]) -> HashMap<i64, String> {
    let mut map = HashMap::new();
    for u in users {
        if let tl::enums::User::User(u) = u {
            let mut name = u.first_name.clone().unwrap_or_default();
            if let Some(last) = &u.last_name {
                if !last.is_empty() {
                    if !name.is_empty() {
                        name.push(' ');
                    }
                    name.push_str(last);
                }
            }
            if let Some(uname) = &u.username {
                if !uname.is_empty() {
                    if name.is_empty() {
                        name = format!("@{uname}");
                    } else {
                        name = format!("{name} (@{uname})");
                    }
                }
            }
            if name.is_empty() {
                name = u.id.to_string();
            }
            map.insert(u.id, name);
        }
    }
    for c in chats {
        match c {
            tl::enums::Chat::Chat(c) => {
                map.insert(marked_chat_id(c.id), c.title.clone());
            }
            tl::enums::Chat::Channel(ch) => {
                map.insert(marked_channel_id(ch.id), ch.title.clone());
            }
            _ => {}
        }
    }
    map
}

async fn resolve_display_name(
    acc: &AccountHandle,
    names: &HashMap<i64, String>,
    peer_id: i64,
) -> String {
    if let Some(n) = names.get(&peer_id) {
        return n.clone();
    }
    if let Some(cached) = acc.peers_by_id.read().await.get(&peer_id) {
        if !cached.title.is_empty() {
            return cached.title.clone();
        }
        if let Some(u) = &cached.username {
            return format!("@{u}");
        }
    }
    peer_id.to_string()
}

async fn format_message_line(
    acc: &AccountHandle,
    names: &HashMap<i64, String>,
    msg: &tl::enums::Message,
    include_chat: bool,
) -> Option<String> {
    match msg {
        tl::enums::Message::Empty(_) => None,
        tl::enums::Message::Service(s) => {
            let sender_id = s
                .from_id
                .as_ref()
                .map(peer_to_marked_id)
                .unwrap_or_else(|| peer_to_marked_id(&s.peer_id));
            let sender = resolve_display_name(acc, names, sender_id).await;
            let date_iso = format_unix_iso(s.date as i64);
            let chat_part = if include_chat {
                let cid = peer_to_marked_id(&s.peer_id);
                let cname = resolve_display_name(acc, names, cid).await;
                format!(" chat={cname}({cid})")
            } else {
                String::new()
            };
            Some(format!(
                "[id={}]{chat_part} {sender} ({sender_id}) @ {date_iso} ({}) [service: {:?}]",
                s.id, s.date, s.action
            ))
        }
        tl::enums::Message::Message(m) => {
            let sender_id = m
                .from_id
                .as_ref()
                .map(peer_to_marked_id)
                .unwrap_or_else(|| peer_to_marked_id(&m.peer_id));
            let sender = resolve_display_name(acc, names, sender_id).await;
            let date_iso = format_unix_iso(m.date as i64);
            let mut tags = Vec::new();
            if include_chat {
                let cid = peer_to_marked_id(&m.peer_id);
                let cname = resolve_display_name(acc, names, cid).await;
                tags.push(format!("chat={cname}({cid})"));
            }
            if let Some(tl::enums::MessageReplyHeader::Header(h)) = &m.reply_to {
                if let Some(rid) = h.reply_to_msg_id {
                    tags.push(format!("reply_to={rid}"));
                }
            }
            if let Some(media) = &m.media {
                let label = media_type_label(media);
                if label != "none" {
                    tags.push(format!("media={label}"));
                }
            }
            if let Some(gid) = m.grouped_id {
                tags.push(format!("album={gid}"));
            }
            if m.pinned {
                tags.push("pinned".to_string());
            }
            let meta = if tags.is_empty() {
                String::new()
            } else {
                format!(" [{}]", tags.join(", "))
            };
            let body = if m.message.is_empty() {
                "(no text)".to_string()
            } else {
                m.message.replace('\n', "\\n")
            };
            Some(format!(
                "[id={}] {sender} ({sender_id}) @ {date_iso} ({}){meta}: {body}",
                m.id, m.date
            ))
        }
    }
}

async fn fetch_single_message(
    acc: &AccountHandle,
    peer: &CachedPeer,
    message_id: i32,
) -> Result<(tl::types::Message, HashMap<i64, String>), String> {
    let res = if peer.kind == PeerKind::Channel {
        acc.client
            .invoke(&tl::functions::channels::GetMessages {
                channel: peer.to_input_channel()?,
                id: vec![tl::enums::InputMessage::Id(tl::types::InputMessageId {
                    id: message_id,
                })],
            })
            .await
            .map_err(|e| format!("channels.getMessages failed: {e}"))?
    } else {
        acc.client
            .invoke(&tl::functions::messages::GetMessages {
                id: vec![tl::enums::InputMessage::Id(tl::types::InputMessageId {
                    id: message_id,
                })],
            })
            .await
            .map_err(|e| format!("messages.getMessages failed: {e}"))?
    };

    let (msgs, users, chats, _) = unpack_messages(res);
    acc.remember_users_and_chats(&users, &chats).await;
    let names = build_name_map(&users, &chats);

    for m in msgs {
        if let tl::enums::Message::Message(msg) = m {
            if msg.id == message_id {
                return Ok((msg, names));
            }
        }
    }
    Err(format!(
        "message {message_id} not found in chat {}",
        peer.id
    ))
}

fn extract_message_ids_from_updates(updates: &tl::enums::Updates) -> Vec<i32> {
    let mut ids = Vec::new();
    match updates {
        tl::enums::Updates::UpdateShortSentMessage(u) => ids.push(u.id),
        tl::enums::Updates::UpdateShortMessage(u) => ids.push(u.id),
        tl::enums::Updates::UpdateShortChatMessage(u) => ids.push(u.id),
        tl::enums::Updates::UpdateShort(u) => collect_update_msg_id(&u.update, &mut ids),
        tl::enums::Updates::Updates(u) => {
            for upd in &u.updates {
                collect_update_msg_id(upd, &mut ids);
            }
        }
        tl::enums::Updates::Combined(u) => {
            for upd in &u.updates {
                collect_update_msg_id(upd, &mut ids);
            }
        }
        tl::enums::Updates::TooLong => {}
    }
    ids.sort_unstable();
    ids.dedup();
    ids
}

fn collect_update_msg_id(upd: &tl::enums::Update, ids: &mut Vec<i32>) {
    match upd {
        tl::enums::Update::MessageId(u) => ids.push(u.id),
        tl::enums::Update::NewMessage(u) => {
            if let tl::enums::Message::Message(m) = &u.message {
                ids.push(m.id);
            }
        }
        tl::enums::Update::NewChannelMessage(u) => {
            if let tl::enums::Message::Message(m) = &u.message {
                ids.push(m.id);
            }
        }
        tl::enums::Update::NewScheduledMessage(u) => {
            if let tl::enums::Message::Message(m) = &u.message {
                ids.push(m.id);
            }
        }
        tl::enums::Update::EditMessage(u) => {
            if let tl::enums::Message::Message(m) = &u.message {
                ids.push(m.id);
            }
        }
        tl::enums::Update::EditChannelMessage(u) => {
            if let tl::enums::Message::Message(m) = &u.message {
                ids.push(m.id);
            }
        }
        _ => {}
    }
}

async fn remember_updates_peers(acc: &AccountHandle, updates: &tl::enums::Updates) {
    match updates {
        tl::enums::Updates::Updates(u) => acc.remember_users_and_chats(&u.users, &u.chats).await,
        tl::enums::Updates::Combined(u) => acc.remember_users_and_chats(&u.users, &u.chats).await,
        _ => {}
    }
}

async fn upload_local_file(client: &Client, path: &Path) -> Result<Uploaded, String> {
    let mut file = fs::File::open(path)
        .await
        .map_err(|e| format!("failed to open '{}': {e}", path.display()))?;
    let meta = file
        .metadata()
        .await
        .map_err(|e| format!("failed to stat '{}': {e}", path.display()))?;
    let size = usize::try_from(meta.len()).map_err(|_| "file too large".to_string())?;
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("file.bin")
        .to_string();
    client
        .upload_stream(&mut file, size, name)
        .await
        .map_err(|e| format!("upload failed for '{}': {e}", path.display()))
}

fn make_reply_to(msg_id: i32) -> tl::enums::InputReplyTo {
    tl::enums::InputReplyTo::Message(tl::types::InputReplyToMessage {
        reply_to_msg_id: msg_id,
        top_msg_id: None,
        reply_to_peer_id: None,
        quote_text: None,
        quote_entities: None,
        quote_offset: None,
        monoforum_peer_id: None,
        todo_item_id: None,
        poll_option: None,
        quote_rich: None,
    })
}

fn reaction_label(r: &tl::enums::Reaction) -> String {
    match r {
        tl::enums::Reaction::Empty => "(empty)".to_string(),
        tl::enums::Reaction::Emoji(e) => e.emoticon.clone(),
        tl::enums::Reaction::CustomEmoji(c) => format!("custom_emoji:{}", c.document_id),
        tl::enums::Reaction::Paid => "paid".to_string(),
    }
}

fn entity_to_json(e: &tl::enums::MessageEntity) -> Value {
    match e {
        tl::enums::MessageEntity::Unknown(x) => {
            json!({"type": "unknown", "offset": x.offset, "length": x.length})
        }
        tl::enums::MessageEntity::Mention(x) => {
            json!({"type": "mention", "offset": x.offset, "length": x.length})
        }
        tl::enums::MessageEntity::Hashtag(x) => {
            json!({"type": "hashtag", "offset": x.offset, "length": x.length})
        }
        tl::enums::MessageEntity::BotCommand(x) => {
            json!({"type": "bot_command", "offset": x.offset, "length": x.length})
        }
        tl::enums::MessageEntity::Url(x) => {
            json!({"type": "url", "offset": x.offset, "length": x.length})
        }
        tl::enums::MessageEntity::Email(x) => {
            json!({"type": "email", "offset": x.offset, "length": x.length})
        }
        tl::enums::MessageEntity::Bold(x) => {
            json!({"type": "bold", "offset": x.offset, "length": x.length})
        }
        tl::enums::MessageEntity::Italic(x) => {
            json!({"type": "italic", "offset": x.offset, "length": x.length})
        }
        tl::enums::MessageEntity::Code(x) => {
            json!({"type": "code", "offset": x.offset, "length": x.length})
        }
        tl::enums::MessageEntity::Pre(x) => {
            json!({"type": "pre", "offset": x.offset, "length": x.length, "language": x.language})
        }
        tl::enums::MessageEntity::TextUrl(x) => {
            json!({"type": "text_url", "offset": x.offset, "length": x.length, "url": x.url})
        }
        tl::enums::MessageEntity::MentionName(x) => {
            json!({"type": "mention_name", "offset": x.offset, "length": x.length, "user_id": x.user_id})
        }
        tl::enums::MessageEntity::InputMessageEntityMentionName(x) => {
            json!({"type": "input_mention_name", "offset": x.offset, "length": x.length})
        }
        tl::enums::MessageEntity::Phone(x) => {
            json!({"type": "phone", "offset": x.offset, "length": x.length})
        }
        tl::enums::MessageEntity::Cashtag(x) => {
            json!({"type": "cashtag", "offset": x.offset, "length": x.length})
        }
        tl::enums::MessageEntity::Underline(x) => {
            json!({"type": "underline", "offset": x.offset, "length": x.length})
        }
        tl::enums::MessageEntity::Strike(x) => {
            json!({"type": "strike", "offset": x.offset, "length": x.length})
        }
        tl::enums::MessageEntity::BankCard(x) => {
            json!({"type": "bank_card", "offset": x.offset, "length": x.length})
        }
        tl::enums::MessageEntity::Spoiler(x) => {
            json!({"type": "spoiler", "offset": x.offset, "length": x.length})
        }
        tl::enums::MessageEntity::CustomEmoji(x) => {
            json!({"type": "custom_emoji", "offset": x.offset, "length": x.length, "document_id": x.document_id})
        }
        tl::enums::MessageEntity::Blockquote(x) => {
            json!({"type": "blockquote", "offset": x.offset, "length": x.length})
        }
        tl::enums::MessageEntity::FormattedDate(x) => {
            json!({"type": "formatted_date", "offset": x.offset, "length": x.length})
        }
        tl::enums::MessageEntity::DiffInsert(x) => {
            json!({"type": "diff_insert", "offset": x.offset, "length": x.length})
        }
        tl::enums::MessageEntity::DiffReplace(x) => {
            json!({"type": "diff_replace", "offset": x.offset, "length": x.length})
        }
        tl::enums::MessageEntity::DiffDelete(x) => {
            json!({"type": "diff_delete", "offset": x.offset, "length": x.length})
        }
        tl::enums::MessageEntity::TonAddress(x) => {
            json!({"type": "ton_address", "offset": x.offset, "length": x.length})
        }
    }
}

struct InlineButtonInfo {
    index: usize,
    row: usize,
    col: usize,
    text: String,
    kind: &'static str,
    url: Option<String>,
    callback_data: Option<Vec<u8>>,
}

fn extract_inline_buttons(msg: &tl::types::Message) -> Vec<InlineButtonInfo> {
    let mut out = Vec::new();
    let Some(tl::enums::ReplyMarkup::ReplyInlineMarkup(markup)) = &msg.reply_markup else {
        return out;
    };
    let mut flat_idx = 0usize;
    for (r_idx, row_enum) in markup.rows.iter().enumerate() {
        let tl::enums::KeyboardInlineButtonRow::Row(row) = row_enum;
        for (c_idx, btn_enum) in row.buttons.iter().enumerate() {
            let tl::enums::KeyboardInlineButton::Button(btn) = btn_enum;
            let (kind, url, callback_data) = match &btn.r#type {
                tl::enums::InlineButtonType::Callback(cb) => {
                    ("callback", None, Some(cb.data.clone()))
                }
                tl::enums::InlineButtonType::Url(u) => ("url", Some(u.url.clone()), None),
                tl::enums::InlineButtonType::UrlAuth(u) => ("url_auth", Some(u.url.clone()), None),
                tl::enums::InlineButtonType::WebView(w) => ("web_view", Some(w.url.clone()), None),
                tl::enums::InlineButtonType::SwitchInline(s) => {
                    ("switch_inline", Some(s.query.clone()), None)
                }
                tl::enums::InlineButtonType::Copy(c) => ("copy", Some(c.copy_text.clone()), None),
                tl::enums::InlineButtonType::Game => ("game", None, None),
                tl::enums::InlineButtonType::Buy => ("buy", None, None),
                tl::enums::InlineButtonType::UserProfile(_)
                | tl::enums::InlineButtonType::InputInlineButtonTypeUserProfile(_) => {
                    ("user_profile", None, None)
                }
                tl::enums::InlineButtonType::InputInlineButtonTypeUrlAuth(_) => {
                    ("url_auth", None, None)
                }
                tl::enums::InlineButtonType::Disabled => ("disabled", None, None),
            };
            out.push(InlineButtonInfo {
                index: flat_idx,
                row: r_idx,
                col: c_idx,
                text: btn.text.clone(),
                kind,
                url,
                callback_data,
            });
            flat_idx += 1;
        }
    }
    out
}

async fn find_message_with_buttons(
    acc: &AccountHandle,
    peer: &CachedPeer,
    message_id: Option<i32>,
    limit: i32,
) -> Result<tl::types::Message, String> {
    if let Some(mid) = message_id {
        let (msg, _) = fetch_single_message(acc, peer, mid).await?;
        return Ok(msg);
    }
    let res = acc
        .client
        .invoke(&tl::functions::messages::GetHistory {
            peer: peer.to_input_peer(),
            offset_id: 0,
            offset_date: 0,
            add_offset: 0,
            limit: limit.clamp(1, 100),
            max_id: 0,
            min_id: 0,
            hash: 0,
        })
        .await
        .map_err(|e| format!("messages.getHistory failed: {e}"))?;
    let (msgs, users, chats, _) = unpack_messages(res);
    acc.remember_users_and_chats(&users, &chats).await;
    for m in msgs {
        if let tl::enums::Message::Message(msg) = m {
            if matches!(
                msg.reply_markup,
                Some(tl::enums::ReplyMarkup::ReplyInlineMarkup(_))
            ) {
                return Ok(msg);
            }
        }
    }
    Err(format!(
        "no message with inline buttons found in recent {limit} messages of chat {}",
        peer.id
    ))
}

// ---------------------------------------------------------------------------
// Tool implementations (34 tools)
// ---------------------------------------------------------------------------

async fn get_messages(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let page = arg_i32(args, "page").unwrap_or(1).max(1);
    let page_size = arg_i32(args, "page_size").unwrap_or(20).clamp(1, 100);
    let add_offset = page.saturating_sub(1).saturating_mul(page_size);

    let res = acc
        .client
        .invoke(&tl::functions::messages::GetHistory {
            peer: peer.to_input_peer(),
            offset_id: 0,
            offset_date: 0,
            add_offset,
            limit: page_size,
            max_id: 0,
            min_id: 0,
            hash: 0,
        })
        .await
        .map_err(|e| format!("messages.getHistory failed: {e}"))?;

    let (msgs, users, chats, _) = unpack_messages(res);
    acc.remember_users_and_chats(&users, &chats).await;
    let names = build_name_map(&users, &chats);

    let mut lines = Vec::new();
    for m in &msgs {
        if let Some(line) = format_message_line(&acc, &names, m, false).await {
            lines.push(line);
        }
    }
    if lines.is_empty() {
        return Ok(format!(
            "No messages found in chat {} (page {page}, page_size {page_size}).",
            peer.id
        ));
    }
    Ok(format!(
        "Messages in {} ({}) [page {page}, count={}]:\n{}",
        peer.title,
        peer.id,
        lines.len(),
        lines.join("\n")
    ))
}

async fn list_messages(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let limit = arg_i32(args, "limit").unwrap_or(20).clamp(1, 100);
    let search_query = arg_str(args, "search_query")
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let from_ts = match args.get("from_date").filter(|v| !v.is_null()) {
        Some(v) => Some(parse_datetime_to_unix(v)?),
        None => None,
    };
    let to_ts = match args.get("to_date").filter(|v| !v.is_null()) {
        Some(v) => Some(parse_datetime_to_unix(v)?),
        None => None,
    };

    let res = if let Some(q) = search_query {
        acc.client
            .invoke(&tl::functions::messages::Search {
                peer: peer.to_input_peer(),
                q: q.to_string(),
                from_id: None,
                saved_peer_id: None,
                saved_reaction: None,
                top_msg_id: None,
                filter: tl::enums::MessagesFilter::InputMessagesFilterEmpty,
                min_date: from_ts.unwrap_or(0),
                max_date: to_ts.unwrap_or(0),
                offset_id: 0,
                add_offset: 0,
                limit,
                max_id: 0,
                min_id: 0,
                hash: 0,
            })
            .await
            .map_err(|e| format!("messages.search failed: {e}"))?
    } else {
        acc.client
            .invoke(&tl::functions::messages::GetHistory {
                peer: peer.to_input_peer(),
                offset_id: 0,
                offset_date: to_ts.unwrap_or(0),
                add_offset: 0,
                limit,
                max_id: 0,
                min_id: 0,
                hash: 0,
            })
            .await
            .map_err(|e| format!("messages.getHistory failed: {e}"))?
    };

    let (msgs, users, chats, _) = unpack_messages(res);
    acc.remember_users_and_chats(&users, &chats).await;
    let names = build_name_map(&users, &chats);

    let mut lines = Vec::new();
    for m in &msgs {
        let msg_date = match m {
            tl::enums::Message::Message(x) => x.date,
            tl::enums::Message::Service(x) => x.date,
            tl::enums::Message::Empty(_) => continue,
        };
        if let Some(min_d) = from_ts {
            if msg_date < min_d {
                continue;
            }
        }
        if let Some(max_d) = to_ts {
            if msg_date > max_d {
                continue;
            }
        }
        if let Some(line) = format_message_line(&acc, &names, m, false).await {
            lines.push(line);
        }
    }
    if lines.is_empty() {
        return Ok(format!("No messages matched in chat {}.", peer.id));
    }
    Ok(format!(
        "Messages in {} ({}) [count={}]:\n{}",
        peer.title,
        peer.id,
        lines.len(),
        lines.join("\n")
    ))
}

async fn get_history(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let total_limit = arg_i32(args, "limit").unwrap_or(100).clamp(1, 500) as usize;

    let mut lines = Vec::new();
    let mut offset_id = 0i32;

    while lines.len() < total_limit {
        let batch_limit = (total_limit - lines.len()).min(100) as i32;
        let res = acc
            .client
            .invoke(&tl::functions::messages::GetHistory {
                peer: peer.to_input_peer(),
                offset_id,
                offset_date: 0,
                add_offset: 0,
                limit: batch_limit,
                max_id: 0,
                min_id: 0,
                hash: 0,
            })
            .await
            .map_err(|e| format!("messages.getHistory failed: {e}"))?;

        let (msgs, users, chats, _) = unpack_messages(res);
        acc.remember_users_and_chats(&users, &chats).await;
        if msgs.is_empty() {
            break;
        }
        let names = build_name_map(&users, &chats);
        let mut last_id = offset_id;
        for m in &msgs {
            let id = match m {
                tl::enums::Message::Message(x) => x.id,
                tl::enums::Message::Service(x) => x.id,
                tl::enums::Message::Empty(x) => x.id,
            };
            last_id = id;
            if let Some(line) = format_message_line(&acc, &names, m, false).await {
                lines.push(line);
                if lines.len() >= total_limit {
                    break;
                }
            }
        }
        if last_id == offset_id || (msgs.len() as i32) < batch_limit {
            break;
        }
        offset_id = last_id;
    }

    if lines.is_empty() {
        return Ok(format!("No history found in chat {}.", peer.id));
    }
    Ok(format!(
        "History of {} ({}) [count={}]:\n{}",
        peer.title,
        peer.id,
        lines.len(),
        lines.join("\n")
    ))
}

async fn get_message_details(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let message_id = require_i32(args, "message_id")?;

    let (msg, names) = fetch_single_message(&acc, &peer, message_id).await?;
    let sender_id = msg
        .from_id
        .as_ref()
        .map(peer_to_marked_id)
        .unwrap_or_else(|| peer_to_marked_id(&msg.peer_id));
    let sender = resolve_display_name(&acc, &names, sender_id).await;
    let reply_to_msg_id = match &msg.reply_to {
        Some(tl::enums::MessageReplyHeader::Header(h)) => h.reply_to_msg_id,
        _ => None,
    };
    let entities: Vec<Value> = msg
        .entities
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .map(entity_to_json)
        .collect();
    let media_type = msg.media.as_ref().map(media_type_label).unwrap_or("none");

    let details = json!({
        "message_id": msg.id,
        "chat_id": peer.id,
        "sender_id": sender_id,
        "sender": sender,
        "date": msg.date,
        "date_iso": format_unix_iso(msg.date as i64),
        "edit_date": msg.edit_date,
        "out": msg.out,
        "pinned": msg.pinned,
        "grouped_id": msg.grouped_id,
        "reply_to_msg_id": reply_to_msg_id,
        "views": msg.views,
        "forwards": msg.forwards,
        "post_author": msg.post_author,
        "text": msg.message,
        "entities": entities,
        "media_type": media_type,
        "has_inline_buttons": matches!(msg.reply_markup, Some(tl::enums::ReplyMarkup::ReplyInlineMarkup(_))),
    });
    serde_json::to_string_pretty(&details).map_err(|e| format!("json serialization failed: {e}"))
}

async fn get_message_context(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let message_id = require_i32(args, "message_id")?;
    let context_size = arg_i32(args, "context_size").unwrap_or(3).clamp(0, 50);

    let res = acc
        .client
        .invoke(&tl::functions::messages::GetHistory {
            peer: peer.to_input_peer(),
            offset_id: message_id,
            offset_date: 0,
            add_offset: -(context_size + 1),
            limit: context_size * 2 + 1,
            max_id: 0,
            min_id: 0,
            hash: 0,
        })
        .await
        .map_err(|e| format!("messages.getHistory failed: {e}"))?;

    let (mut msgs, users, chats, _) = unpack_messages(res);
    acc.remember_users_and_chats(&users, &chats).await;
    let names = build_name_map(&users, &chats);

    msgs.sort_by_key(|m| match m {
        tl::enums::Message::Message(x) => x.id,
        tl::enums::Message::Service(x) => x.id,
        tl::enums::Message::Empty(x) => x.id,
    });

    let mut lines = Vec::new();
    for m in &msgs {
        let id = match m {
            tl::enums::Message::Message(x) => x.id,
            tl::enums::Message::Service(x) => x.id,
            tl::enums::Message::Empty(_) => continue,
        };
        if let Some(line) = format_message_line(&acc, &names, m, false).await {
            let prefix = if id == message_id { ">>> " } else { "    " };
            lines.push(format!("{prefix}{line}"));
        }
    }
    if lines.is_empty() {
        return Ok(format!(
            "No context messages found around {message_id} in chat {}.",
            peer.id
        ));
    }
    Ok(format!(
        "Context around message {message_id} in {} ({}):\n{}",
        peer.title,
        peer.id,
        lines.join("\n")
    ))
}

async fn get_message_link(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let message_id = require_i32(args, "message_id")?;
    let thread = arg_bool(args, "thread", false);

    let channel = peer.to_input_channel().map_err(|_| {
        "get_message_link only works on channels and supergroups (not private chats or basic groups)"
            .to_string()
    })?;

    let res = acc
        .client
        .invoke(&tl::functions::channels::ExportMessageLink {
            grouped: false,
            thread,
            channel,
            id: message_id,
        })
        .await
        .map_err(|e| format!("channels.exportMessageLink failed: {e}"))?;

    let tl::enums::ExportedMessageLink::Link(link) = res;
    Ok(link.link)
}

async fn get_message_read_by(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let message_id = require_i32(args, "message_id")?;

    let readers = acc
        .client
        .invoke(&tl::functions::messages::GetMessageReadParticipants {
            peer: peer.to_input_peer(),
            msg_id: message_id,
        })
        .await
        .map_err(|e| format!("messages.getMessageReadParticipants failed: {e}"))?;

    if readers.is_empty() {
        return Ok(format!(
            "No read receipts returned for message {message_id} in chat {}.",
            peer.id
        ));
    }
    let empty_map = HashMap::new();
    let mut lines = Vec::with_capacity(readers.len());
    for r in readers {
        let tl::enums::ReadParticipantDate::Date(d) = r;
        let name = resolve_display_name(&acc, &empty_map, d.user_id).await;
        lines.push(format!(
            "- {name} (user_id={}) read at {} ({})",
            d.user_id,
            format_unix_iso(d.date as i64),
            d.date
        ));
    }
    Ok(format!(
        "Read receipts for message {message_id} in {} ({}) [count={}]:\n{}",
        peer.title,
        peer.id,
        lines.len(),
        lines.join("\n")
    ))
}

async fn get_pinned_messages(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;

    let res = acc
        .client
        .invoke(&tl::functions::messages::Search {
            peer: peer.to_input_peer(),
            q: String::new(),
            from_id: None,
            saved_peer_id: None,
            saved_reaction: None,
            top_msg_id: None,
            filter: tl::enums::MessagesFilter::InputMessagesFilterPinned,
            min_date: 0,
            max_date: 0,
            offset_id: 0,
            add_offset: 0,
            limit: 100,
            max_id: 0,
            min_id: 0,
            hash: 0,
        })
        .await
        .map_err(|e| format!("messages.search(pinned) failed: {e}"))?;

    let (msgs, users, chats, _) = unpack_messages(res);
    acc.remember_users_and_chats(&users, &chats).await;
    let names = build_name_map(&users, &chats);

    let mut lines = Vec::new();
    for m in &msgs {
        if let Some(line) = format_message_line(&acc, &names, m, false).await {
            lines.push(line);
        }
    }
    if lines.is_empty() {
        return Ok(format!("No pinned messages in chat {}.", peer.id));
    }
    Ok(format!(
        "Pinned messages in {} ({}) [count={}]:\n{}",
        peer.title,
        peer.id,
        lines.len(),
        lines.join("\n")
    ))
}

async fn search_messages(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let query = require_str(args, "query")?;
    let limit = arg_i32(args, "limit").unwrap_or(20).clamp(1, 100);

    let res = acc
        .client
        .invoke(&tl::functions::messages::Search {
            peer: peer.to_input_peer(),
            q: query.to_string(),
            from_id: None,
            saved_peer_id: None,
            saved_reaction: None,
            top_msg_id: None,
            filter: tl::enums::MessagesFilter::InputMessagesFilterEmpty,
            min_date: 0,
            max_date: 0,
            offset_id: 0,
            add_offset: 0,
            limit,
            max_id: 0,
            min_id: 0,
            hash: 0,
        })
        .await
        .map_err(|e| format!("messages.search failed: {e}"))?;

    let (msgs, users, chats, _) = unpack_messages(res);
    acc.remember_users_and_chats(&users, &chats).await;
    let names = build_name_map(&users, &chats);

    let mut lines = Vec::new();
    for m in &msgs {
        if let Some(line) = format_message_line(&acc, &names, m, false).await {
            lines.push(line);
        }
    }
    if lines.is_empty() {
        return Ok(format!(
            "No messages matching '{query}' in chat {}.",
            peer.id
        ));
    }
    Ok(format!(
        "Search results for '{query}' in {} ({}) [count={}]:\n{}",
        peer.title,
        peer.id,
        lines.len(),
        lines.join("\n")
    ))
}

async fn search_global(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let query = require_str(args, "query")?;
    let page = arg_i32(args, "page").unwrap_or(1).max(1);
    let page_size = arg_i32(args, "page_size").unwrap_or(20).clamp(1, 100);

    let mut offset_rate = 0i32;
    let mut offset_peer = tl::enums::InputPeer::Empty;
    let mut offset_id = 0i32;
    let mut last_msgs = Vec::new();
    let mut last_names = HashMap::new();

    for p in 1..=page {
        let res = acc
            .client
            .invoke(&tl::functions::messages::SearchGlobal {
                broadcasts_only: false,
                groups_only: false,
                users_only: false,
                folder_id: None,
                community: None,
                q: query.to_string(),
                filter: tl::enums::MessagesFilter::InputMessagesFilterEmpty,
                min_date: 0,
                max_date: 0,
                offset_rate,
                offset_peer: offset_peer.clone(),
                offset_id,
                limit: page_size,
            })
            .await
            .map_err(|e| format!("messages.searchGlobal failed: {e}"))?;

        let (msgs, users, chats, next_rate) = unpack_messages(res);
        acc.remember_users_and_chats(&users, &chats).await;
        let names = build_name_map(&users, &chats);

        if p == page {
            last_msgs = msgs;
            last_names = names;
            break;
        }
        if msgs.is_empty() {
            last_msgs.clear();
            break;
        }
        if let Some(last) = msgs.last() {
            let (lid, lpeer_id) = match last {
                tl::enums::Message::Message(m) => (m.id, peer_to_marked_id(&m.peer_id)),
                tl::enums::Message::Service(s) => (s.id, peer_to_marked_id(&s.peer_id)),
                tl::enums::Message::Empty(e) => (e.id, 0),
            };
            offset_id = lid;
            offset_rate = next_rate.unwrap_or(0);
            if let Some(cp) = acc.peers_by_id.read().await.get(&lpeer_id) {
                offset_peer = cp.to_input_peer();
            } else {
                break;
            }
        } else {
            break;
        }
    }

    let mut lines = Vec::new();
    for m in &last_msgs {
        if let Some(line) = format_message_line(&acc, &last_names, m, true).await {
            lines.push(line);
        }
    }
    if lines.is_empty() {
        return Ok(format!(
            "No global search results for '{query}' (page {page})."
        ));
    }
    Ok(format!(
        "Global search results for '{query}' [page {page}, count={}]:\n{}",
        lines.len(),
        lines.join("\n")
    ))
}

async fn send_message(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let raw_message = require_str(args, "message")?;
    let parse_mode = arg_str(args, "parse_mode");
    let (body, entities) = parse_text_and_entities(raw_message, parse_mode);

    let image_paths: Vec<String> = match args.get("image_paths") {
        Some(Value::Array(arr)) => arr
            .iter()
            .filter_map(|v| v.as_str().map(str::trim))
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .collect(),
        _ => Vec::new(),
    };

    if !image_paths.is_empty() {
        let mut validated = Vec::with_capacity(image_paths.len());
        for raw_p in &image_paths {
            validated.push(ctx.validate_path(raw_p, true)?);
        }

        if validated.len() == 1 {
            let uploaded = upload_local_file(&acc.client, &validated[0]).await?;
            let media = tl::enums::InputMedia::UploadedPhoto(tl::types::InputMediaUploadedPhoto {
                spoiler: false,
                live_photo: false,
                file: uploaded.raw,
                stickers: None,
                ttl_seconds: None,
                video: None,
            });
            let updates = acc
                .client
                .invoke(&tl::functions::messages::SendMedia {
                    silent: false,
                    background: false,
                    clear_draft: false,
                    noforwards: false,
                    update_stickersets_order: false,
                    invert_media: false,
                    allow_paid_floodskip: false,
                    peer: peer.to_input_peer(),
                    reply_to: None,
                    media,
                    message: body,
                    random_id: rand_i64(),
                    reply_markup: None,
                    entities,
                    schedule_date: None,
                    schedule_repeat_period: None,
                    send_as: None,
                    quick_reply_shortcut: None,
                    effect: None,
                    allow_paid_stars: None,
                    suggested_post: None,
                })
                .await
                .map_err(|e| format!("messages.sendMedia failed: {e}"))?;
            remember_updates_peers(&acc, &updates).await;
            let ids = extract_message_ids_from_updates(&updates);
            return Ok(format!(
                "Message with photo sent to {} ({}). message_ids={ids:?}",
                peer.title, peer.id
            ));
        }

        // Multiple images -> upload via messages.uploadMedia then sendMultiMedia
        let mut multi_media = Vec::with_capacity(validated.len());
        for (idx, path) in validated.iter().enumerate() {
            let uploaded = upload_local_file(&acc.client, path).await?;
            let raw_uploaded =
                tl::enums::InputMedia::UploadedPhoto(tl::types::InputMediaUploadedPhoto {
                    spoiler: false,
                    live_photo: false,
                    file: uploaded.raw,
                    stickers: None,
                    ttl_seconds: None,
                    video: None,
                });
            let mm = acc
                .client
                .invoke(&tl::functions::messages::UploadMedia {
                    business_connection_id: None,
                    peer: peer.to_input_peer(),
                    media: raw_uploaded,
                })
                .await
                .map_err(|e| format!("messages.uploadMedia failed: {e}"))?;
            let input_media = Media::from_raw(mm)
                .and_then(|m| m.to_raw_input_media())
                .ok_or_else(|| format!("failed to prepare album photo '{}'", path.display()))?;
            multi_media.push(tl::enums::InputSingleMedia::Media(
                tl::types::InputSingleMedia {
                    media: input_media,
                    random_id: rand_i64(),
                    message: if idx == 0 {
                        body.clone()
                    } else {
                        String::new()
                    },
                    entities: if idx == 0 { entities.clone() } else { None },
                },
            ));
        }
        let updates = acc
            .client
            .invoke(&tl::functions::messages::SendMultiMedia {
                silent: false,
                background: false,
                clear_draft: false,
                noforwards: false,
                update_stickersets_order: false,
                invert_media: false,
                allow_paid_floodskip: false,
                peer: peer.to_input_peer(),
                reply_to: None,
                multi_media,
                schedule_date: None,
                send_as: None,
                quick_reply_shortcut: None,
                effect: None,
                allow_paid_stars: None,
            })
            .await
            .map_err(|e| format!("messages.sendMultiMedia failed: {e}"))?;
        remember_updates_peers(&acc, &updates).await;
        let ids = extract_message_ids_from_updates(&updates);
        return Ok(format!(
            "Message with {} photos sent to {} ({}). message_ids={ids:?}",
            validated.len(),
            peer.title,
            peer.id
        ));
    }

    let updates = acc
        .client
        .invoke(&tl::functions::messages::SendMessage {
            no_webpage: false,
            silent: false,
            background: false,
            clear_draft: false,
            noforwards: false,
            update_stickersets_order: false,
            invert_media: false,
            allow_paid_floodskip: false,
            peer: peer.to_input_peer(),
            reply_to: None,
            message: body,
            random_id: rand_i64(),
            reply_markup: None,
            entities,
            schedule_date: None,
            schedule_repeat_period: None,
            send_as: None,
            quick_reply_shortcut: None,
            effect: None,
            allow_paid_stars: None,
            suggested_post: None,
            rich_message: None,
        })
        .await
        .map_err(|e| format!("messages.sendMessage failed: {e}"))?;

    remember_updates_peers(&acc, &updates).await;
    let ids = extract_message_ids_from_updates(&updates);
    Ok(format!(
        "Message sent to {} ({}). message_ids={ids:?}",
        peer.title, peer.id
    ))
}

async fn reply_to_message(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let message_id = require_i32(args, "message_id")?;
    let raw_text = require_str(args, "text")?;
    let parse_mode = arg_str(args, "parse_mode");
    let (body, entities) = parse_text_and_entities(raw_text, parse_mode);

    let updates = acc
        .client
        .invoke(&tl::functions::messages::SendMessage {
            no_webpage: false,
            silent: false,
            background: false,
            clear_draft: false,
            noforwards: false,
            update_stickersets_order: false,
            invert_media: false,
            allow_paid_floodskip: false,
            peer: peer.to_input_peer(),
            reply_to: Some(make_reply_to(message_id)),
            message: body,
            random_id: rand_i64(),
            reply_markup: None,
            entities,
            schedule_date: None,
            schedule_repeat_period: None,
            send_as: None,
            quick_reply_shortcut: None,
            effect: None,
            allow_paid_stars: None,
            suggested_post: None,
            rich_message: None,
        })
        .await
        .map_err(|e| format!("messages.sendMessage(reply) failed: {e}"))?;

    remember_updates_peers(&acc, &updates).await;
    let ids = extract_message_ids_from_updates(&updates);
    Ok(format!(
        "Reply sent to message {message_id} in {} ({}). message_ids={ids:?}",
        peer.title, peer.id
    ))
}

async fn edit_message(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let message_id = require_i32(args, "message_id")?;
    let raw_text = require_str(args, "new_text")?;
    let parse_mode = arg_str(args, "parse_mode");
    let (body, entities) = parse_text_and_entities(raw_text, parse_mode);

    let updates = acc
        .client
        .invoke(&tl::functions::messages::EditMessage {
            no_webpage: false,
            invert_media: false,
            peer: peer.to_input_peer(),
            id: message_id,
            message: Some(body),
            media: None,
            reply_markup: None,
            entities,
            schedule_date: None,
            schedule_repeat_period: None,
            quick_reply_shortcut_id: None,
            rich_message: None,
        })
        .await
        .map_err(|e| format!("messages.editMessage failed: {e}"))?;

    remember_updates_peers(&acc, &updates).await;
    Ok(format!(
        "Edited message {message_id} in {} ({}).",
        peer.title, peer.id
    ))
}

async fn delete_message(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let message_id = require_i32(args, "message_id")?;

    let affected = if peer.kind == PeerKind::Channel {
        acc.client
            .invoke(&tl::functions::channels::DeleteMessages {
                channel: peer.to_input_channel()?,
                id: vec![message_id],
            })
            .await
            .map_err(|e| format!("channels.deleteMessages failed: {e}"))?
    } else {
        acc.client
            .invoke(&tl::functions::messages::DeleteMessages {
                revoke: true,
                id: vec![message_id],
            })
            .await
            .map_err(|e| format!("messages.deleteMessages failed: {e}"))?
    };

    let tl::enums::messages::AffectedMessages::Messages(am) = affected;
    Ok(format!(
        "Deleted message {message_id} in {} ({}) (pts_count={}).",
        peer.title, peer.id, am.pts_count
    ))
}

async fn delete_messages_bulk(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let ids = parse_i32_list(require_arg(args, "message_ids")?, "message_ids")?;
    if ids.is_empty() {
        return Err("message_ids must not be empty".to_string());
    }
    let revoke = arg_bool(args, "revoke", true);

    let affected = if peer.kind == PeerKind::Channel {
        acc.client
            .invoke(&tl::functions::channels::DeleteMessages {
                channel: peer.to_input_channel()?,
                id: ids.clone(),
            })
            .await
            .map_err(|e| format!("channels.deleteMessages failed: {e}"))?
    } else {
        acc.client
            .invoke(&tl::functions::messages::DeleteMessages {
                revoke,
                id: ids.clone(),
            })
            .await
            .map_err(|e| format!("messages.deleteMessages failed: {e}"))?
    };

    let tl::enums::messages::AffectedMessages::Messages(am) = affected;
    Ok(format!(
        "Deleted {} messages in {} ({}) (pts_count={}).",
        ids.len(),
        peer.title,
        peer.id,
        am.pts_count
    ))
}

async fn delete_chat_history(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let max_id = arg_i32(args, "max_id").unwrap_or(0);
    let revoke = arg_bool(args, "revoke", false);

    if peer.kind == PeerKind::Channel {
        let updates = acc
            .client
            .invoke(&tl::functions::channels::DeleteHistory {
                for_everyone: revoke,
                channel: peer.to_input_channel()?,
                max_id,
            })
            .await
            .map_err(|e| format!("channels.deleteHistory failed: {e}"))?;
        remember_updates_peers(&acc, &updates).await;
        return Ok(format!(
            "Cleared history in channel/supergroup {} ({}) up to max_id={max_id} (for_everyone={revoke}).",
            peer.title, peer.id
        ));
    }

    let mut total_pts = 0i32;
    for _ in 0..50 {
        let res = acc
            .client
            .invoke(&tl::functions::messages::DeleteHistory {
                just_clear: false,
                revoke,
                peer: peer.to_input_peer(),
                max_id,
                min_date: None,
                max_date: None,
            })
            .await
            .map_err(|e| format!("messages.deleteHistory failed: {e}"))?;
        let tl::enums::messages::AffectedHistory::History(h) = res;
        total_pts += h.pts_count;
        if h.offset == 0 {
            break;
        }
    }
    Ok(format!(
        "Cleared chat history for {} ({}) up to max_id={max_id} (revoke={revoke}, pts_count={total_pts}).",
        peer.title, peer.id
    ))
}

async fn forward_message(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let from_peer = acc.resolve_peer(require_arg(args, "from_chat_id")?).await?;
    let to_peer = acc.resolve_peer(require_arg(args, "to_chat_id")?).await?;
    let mut ids = parse_i32_list(require_arg(args, "message_id")?, "message_id")?;
    if ids.is_empty() {
        return Err("message_id must not be empty".to_string());
    }
    let expand_album = arg_bool(args, "expand_album", true);

    if ids.len() == 1 && expand_album {
        let target_id = ids[0];
        if let Ok((msg, _)) = fetch_single_message(&acc, &from_peer, target_id).await {
            if let Some(gid) = msg.grouped_id {
                if let Ok(res) = acc
                    .client
                    .invoke(&tl::functions::messages::GetHistory {
                        peer: from_peer.to_input_peer(),
                        offset_id: target_id,
                        offset_date: 0,
                        add_offset: -10,
                        limit: 21,
                        max_id: 0,
                        min_id: 0,
                        hash: 0,
                    })
                    .await
                {
                    let (neighbors, users, chats, _) = unpack_messages(res);
                    acc.remember_users_and_chats(&users, &chats).await;
                    let mut album_ids: Vec<i32> = neighbors
                        .into_iter()
                        .filter_map(|m| match m {
                            tl::enums::Message::Message(x) if x.grouped_id == Some(gid) => {
                                Some(x.id)
                            }
                            _ => None,
                        })
                        .collect();
                    if !album_ids.is_empty() {
                        album_ids.sort_unstable();
                        album_ids.dedup();
                        ids = album_ids;
                    }
                }
            }
        }
    }

    let random_ids: Vec<i64> = ids.iter().map(|_| rand_i64()).collect();
    let updates = acc
        .client
        .invoke(&tl::functions::messages::ForwardMessages {
            silent: false,
            background: false,
            with_my_score: false,
            drop_author: false,
            drop_media_captions: false,
            noforwards: false,
            allow_paid_floodskip: false,
            from_ephemeral: false,
            from_peer: from_peer.to_input_peer(),
            id: ids.clone(),
            random_id: random_ids,
            to_peer: to_peer.to_input_peer(),
            top_msg_id: None,
            reply_to: None,
            schedule_date: None,
            schedule_repeat_period: None,
            send_as: None,
            quick_reply_shortcut: None,
            effect: None,
            video_timestamp: None,
            allow_paid_stars: None,
            suggested_post: None,
        })
        .await
        .map_err(|e| format!("messages.forwardMessages failed: {e}"))?;

    remember_updates_peers(&acc, &updates).await;
    let new_ids = extract_message_ids_from_updates(&updates);
    Ok(format!(
        "Forwarded {:?} from {} ({}) to {} ({}). new_message_ids={new_ids:?}",
        ids, from_peer.title, from_peer.id, to_peer.title, to_peer.id
    ))
}

async fn forward_messages(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let from_peer = acc.resolve_peer(require_arg(args, "from_chat_id")?).await?;
    let to_peer = acc.resolve_peer(require_arg(args, "to_chat_id")?).await?;
    let ids = parse_i32_list(require_arg(args, "message_ids")?, "message_ids")?;
    if ids.is_empty() {
        return Err("message_ids must not be empty".to_string());
    }

    let random_ids: Vec<i64> = ids.iter().map(|_| rand_i64()).collect();
    let updates = acc
        .client
        .invoke(&tl::functions::messages::ForwardMessages {
            silent: false,
            background: false,
            with_my_score: false,
            drop_author: false,
            drop_media_captions: false,
            noforwards: false,
            allow_paid_floodskip: false,
            from_ephemeral: false,
            from_peer: from_peer.to_input_peer(),
            id: ids.clone(),
            random_id: random_ids,
            to_peer: to_peer.to_input_peer(),
            top_msg_id: None,
            reply_to: None,
            schedule_date: None,
            schedule_repeat_period: None,
            send_as: None,
            quick_reply_shortcut: None,
            effect: None,
            video_timestamp: None,
            allow_paid_stars: None,
            suggested_post: None,
        })
        .await
        .map_err(|e| format!("messages.forwardMessages failed: {e}"))?;

    remember_updates_peers(&acc, &updates).await;
    let new_ids = extract_message_ids_from_updates(&updates);
    Ok(format!(
        "Forwarded {} messages ({:?}) from {} ({}) to {} ({}). new_message_ids={new_ids:?}",
        ids.len(),
        ids,
        from_peer.title,
        from_peer.id,
        to_peer.title,
        to_peer.id
    ))
}

async fn pin_message(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let message_id = require_i32(args, "message_id")?;
    let silent = arg_bool(args, "silent", false);

    let updates = acc
        .client
        .invoke(&tl::functions::messages::UpdatePinnedMessage {
            silent,
            unpin: false,
            pm_oneside: false,
            peer: peer.to_input_peer(),
            id: message_id,
        })
        .await
        .map_err(|e| format!("messages.updatePinnedMessage(pin) failed: {e}"))?;

    remember_updates_peers(&acc, &updates).await;
    Ok(format!(
        "Pinned message {message_id} in {} ({}).",
        peer.title, peer.id
    ))
}

async fn unpin_message(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let message_id = require_i32(args, "message_id")?;

    let updates = acc
        .client
        .invoke(&tl::functions::messages::UpdatePinnedMessage {
            silent: false,
            unpin: true,
            pm_oneside: false,
            peer: peer.to_input_peer(),
            id: message_id,
        })
        .await
        .map_err(|e| format!("messages.updatePinnedMessage(unpin) failed: {e}"))?;

    remember_updates_peers(&acc, &updates).await;
    Ok(format!(
        "Unpinned message {message_id} in {} ({}).",
        peer.title, peer.id
    ))
}

async fn unpin_all_messages(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;

    let res = acc
        .client
        .invoke(&tl::functions::messages::UnpinAllMessages {
            peer: peer.to_input_peer(),
            top_msg_id: None,
            saved_peer_id: None,
        })
        .await
        .map_err(|e| format!("messages.unpinAllMessages failed: {e}"))?;

    let tl::enums::messages::AffectedHistory::History(h) = res;
    Ok(format!(
        "Unpinned all messages in {} ({}) (pts_count={}).",
        peer.title, peer.id, h.pts_count
    ))
}

async fn mark_as_read(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;

    if peer.kind == PeerKind::Channel {
        acc.client
            .invoke(&tl::functions::channels::ReadHistory {
                channel: peer.to_input_channel()?,
                max_id: 0,
            })
            .await
            .map_err(|e| format!("channels.readHistory failed: {e}"))?;
    } else {
        acc.client
            .invoke(&tl::functions::messages::ReadHistory {
                peer: peer.to_input_peer(),
                max_id: 0,
            })
            .await
            .map_err(|e| format!("messages.readHistory failed: {e}"))?;
    }

    Ok(format!(
        "Marked messages as read in {} ({}).",
        peer.title, peer.id
    ))
}

async fn list_inline_buttons(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let message_id = arg_i32(args, "message_id");
    let limit = arg_i32(args, "limit").unwrap_or(20).clamp(1, 100);

    let msg = find_message_with_buttons(&acc, &peer, message_id, limit).await?;
    let buttons = extract_inline_buttons(&msg);
    if buttons.is_empty() {
        return Ok(format!(
            "Message {} in {} ({}) has no inline buttons.",
            msg.id, peer.title, peer.id
        ));
    }

    let mut lines = Vec::with_capacity(buttons.len());
    for b in &buttons {
        let detail = if let Some(url) = &b.url {
            format!(" url={url}")
        } else if let Some(data) = &b.callback_data {
            format!(" data={}", String::from_utf8_lossy(data))
        } else {
            String::new()
        };
        lines.push(format!(
            "[{}] (row={}, col={}) type={} text={:?}{detail}",
            b.index, b.row, b.col, b.kind, b.text
        ));
    }
    Ok(format!(
        "Inline buttons on message {} in {} ({}) [count={}]:\n{}",
        msg.id,
        peer.title,
        peer.id,
        lines.len(),
        lines.join("\n")
    ))
}

async fn press_inline_button(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let message_id = arg_i32(args, "message_id");
    let button_text = arg_str(args, "button_text").map(str::trim);
    let button_index = arg_i32(args, "button_index");

    if button_text.is_none() && button_index.is_none() {
        return Err("provide either 'button_index' or 'button_text'".to_string());
    }

    let msg = find_message_with_buttons(&acc, &peer, message_id, 20).await?;
    let buttons = extract_inline_buttons(&msg);
    if buttons.is_empty() {
        return Err(format!("message {} has no inline buttons", msg.id));
    }

    let selected = if let Some(idx) = button_index {
        let idx = usize::try_from(idx).map_err(|_| format!("invalid button_index {idx}"))?;
        buttons
            .get(idx)
            .ok_or_else(|| format!("button_index {idx} out of range (count={})", buttons.len()))?
    } else {
        let needle = button_text.unwrap();
        let needle_lower = needle.to_lowercase();
        buttons
            .iter()
            .find(|b| b.text == needle)
            .or_else(|| {
                buttons
                    .iter()
                    .find(|b| b.text.to_lowercase().contains(&needle_lower))
            })
            .ok_or_else(|| format!("no inline button matching '{needle}' on message {}", msg.id))?
    };

    if let Some(data) = &selected.callback_data {
        let res = acc
            .client
            .invoke(&tl::functions::messages::GetBotCallbackAnswer {
                game: false,
                peer: peer.to_input_peer(),
                msg_id: msg.id,
                data: Some(data.clone()),
                password: None,
            })
            .await
            .map_err(|e| format!("messages.getBotCallbackAnswer failed: {e}"))?;

        let tl::enums::messages::BotCallbackAnswer::Answer(ans) = res;
        return Ok(format!(
            "Pressed button [{}] {:?} on message {}: alert={}, message={:?}, url={:?}",
            selected.index, selected.text, msg.id, ans.alert, ans.message, ans.url
        ));
    }

    if let Some(url) = &selected.url {
        return Ok(format!(
            "Button [{}] {:?} on message {} is a '{}' button (not a callback). target={url}",
            selected.index, selected.text, msg.id, selected.kind
        ));
    }

    Err(format!(
        "button [{}] {:?} of type '{}' does not support callback press",
        selected.index, selected.text, selected.kind
    ))
}

async fn send_scheduled_message(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let raw_message = require_str(args, "message")?;
    let schedule_ts = parse_datetime_to_unix(require_arg(args, "schedule_date")?)?;
    let (body, entities) = parse_text_and_entities(raw_message, arg_str(args, "parse_mode"));

    let updates = acc
        .client
        .invoke(&tl::functions::messages::SendMessage {
            no_webpage: false,
            silent: false,
            background: false,
            clear_draft: false,
            noforwards: false,
            update_stickersets_order: false,
            invert_media: false,
            allow_paid_floodskip: false,
            peer: peer.to_input_peer(),
            reply_to: None,
            message: body,
            random_id: rand_i64(),
            reply_markup: None,
            entities,
            schedule_date: Some(schedule_ts),
            schedule_repeat_period: None,
            send_as: None,
            quick_reply_shortcut: None,
            effect: None,
            allow_paid_stars: None,
            suggested_post: None,
            rich_message: None,
        })
        .await
        .map_err(|e| format!("messages.sendMessage(scheduled) failed: {e}"))?;

    remember_updates_peers(&acc, &updates).await;
    let ids = extract_message_ids_from_updates(&updates);
    Ok(format!(
        "Scheduled message in {} ({}) for {} ({schedule_ts}). message_ids={ids:?}",
        peer.title,
        peer.id,
        format_unix_iso(schedule_ts as i64)
    ))
}

async fn get_scheduled_messages(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;

    let res = acc
        .client
        .invoke(&tl::functions::messages::GetScheduledHistory {
            peer: peer.to_input_peer(),
            hash: 0,
        })
        .await
        .map_err(|e| format!("messages.getScheduledHistory failed: {e}"))?;

    let (msgs, users, chats, _) = unpack_messages(res);
    acc.remember_users_and_chats(&users, &chats).await;
    let names = build_name_map(&users, &chats);

    let mut lines = Vec::new();
    for m in &msgs {
        if let Some(line) = format_message_line(&acc, &names, m, false).await {
            lines.push(line);
        }
    }
    if lines.is_empty() {
        return Ok(format!("No scheduled messages in chat {}.", peer.id));
    }
    Ok(format!(
        "Scheduled messages in {} ({}) [count={}]:\n{}",
        peer.title,
        peer.id,
        lines.len(),
        lines.join("\n")
    ))
}

async fn delete_scheduled_message(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let ids = parse_i32_list(require_arg(args, "message_ids")?, "message_ids")?;
    if ids.is_empty() {
        return Err("message_ids must not be empty".to_string());
    }

    let updates = acc
        .client
        .invoke(&tl::functions::messages::DeleteScheduledMessages {
            peer: peer.to_input_peer(),
            id: ids.clone(),
        })
        .await
        .map_err(|e| format!("messages.deleteScheduledMessages failed: {e}"))?;

    remember_updates_peers(&acc, &updates).await;
    Ok(format!(
        "Deleted {} scheduled messages ({:?}) from {} ({}).",
        ids.len(),
        ids,
        peer.title,
        peer.id
    ))
}

async fn create_poll(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let question = require_str(args, "question")?;
    let options_arr = args
        .get("options")
        .and_then(Value::as_array)
        .ok_or_else(|| "missing required array argument 'options'".to_string())?;
    if options_arr.len() < 2 || options_arr.len() > 10 {
        return Err("poll 'options' must contain between 2 and 10 choices".to_string());
    }

    let multiple_choice = arg_bool(args, "multiple_choice", false);
    let quiz_mode = arg_bool(args, "quiz_mode", false);
    let public_votes = arg_bool(args, "public_votes", true);
    let close_date = match args.get("close_date").filter(|v| !v.is_null()) {
        Some(v) => Some(parse_datetime_to_unix(v)?),
        None => None,
    };

    let mut answers = Vec::with_capacity(options_arr.len());
    for (idx, opt) in options_arr.iter().enumerate() {
        let text = opt
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| format!("poll option #{idx} must be a non-empty string"))?;
        answers.push(tl::enums::PollAnswer::InputPollAnswer(
            tl::types::InputPollAnswer {
                text: tl::enums::TextWithEntities::Entities(tl::types::TextWithEntities {
                    text: text.to_string(),
                    entities: Vec::new(),
                }),
                media: None,
            },
        ));
    }

    let poll = tl::enums::Poll::Poll(tl::types::Poll {
        id: 0,
        closed: false,
        public_voters: public_votes,
        multiple_choice,
        quiz: quiz_mode,
        open_answers: false,
        revoting_disabled: false,
        shuffle_answers: false,
        hide_results_until_close: false,
        creator: false,
        subscribers_only: false,
        question: tl::enums::TextWithEntities::Entities(tl::types::TextWithEntities {
            text: question.to_string(),
            entities: Vec::new(),
        }),
        answers,
        close_period: None,
        close_date,
        countries_iso2: None,
        hash: 0,
    });

    let correct_answers = if quiz_mode {
        Some(vec![arg_i32(args, "correct_option").unwrap_or(0)])
    } else {
        None
    };

    let media = tl::enums::InputMedia::Poll(Box::new(tl::types::InputMediaPoll {
        poll,
        correct_answers,
        attached_media: None,
        solution: None,
        solution_entities: None,
        solution_media: None,
    }));

    let updates = acc
        .client
        .invoke(&tl::functions::messages::SendMedia {
            silent: false,
            background: false,
            clear_draft: false,
            noforwards: false,
            update_stickersets_order: false,
            invert_media: false,
            allow_paid_floodskip: false,
            peer: peer.to_input_peer(),
            reply_to: None,
            media,
            message: String::new(),
            random_id: rand_i64(),
            reply_markup: None,
            entities: None,
            schedule_date: None,
            schedule_repeat_period: None,
            send_as: None,
            quick_reply_shortcut: None,
            effect: None,
            allow_paid_stars: None,
            suggested_post: None,
        })
        .await
        .map_err(|e| format!("messages.sendMedia(poll) failed: {e}"))?;

    remember_updates_peers(&acc, &updates).await;
    let ids = extract_message_ids_from_updates(&updates);
    Ok(format!(
        "Poll created in {} ({}): {:?} ({} options). message_ids={ids:?}",
        peer.title,
        peer.id,
        question,
        options_arr.len()
    ))
}

async fn send_reaction(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let message_id = require_i32(args, "message_id")?;
    let emoji = require_str(args, "emoji")?.trim();
    if emoji.is_empty() {
        return Err("emoji must not be empty".to_string());
    }
    let big = arg_bool(args, "big", false);

    let reaction = if let Ok(custom_id) = emoji.parse::<i64>() {
        tl::enums::Reaction::CustomEmoji(tl::types::ReactionCustomEmoji {
            document_id: custom_id,
        })
    } else {
        tl::enums::Reaction::Emoji(tl::types::ReactionEmoji {
            emoticon: emoji.to_string(),
        })
    };

    let updates = acc
        .client
        .invoke(&tl::functions::messages::SendReaction {
            big,
            add_to_recent: true,
            peer: peer.to_input_peer(),
            msg_id: message_id,
            reaction: Some(vec![reaction]),
        })
        .await
        .map_err(|e| format!("messages.sendReaction failed: {e}"))?;

    remember_updates_peers(&acc, &updates).await;
    Ok(format!(
        "Sent reaction '{emoji}' to message {message_id} in {} ({}).",
        peer.title, peer.id
    ))
}

async fn remove_reaction(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let message_id = require_i32(args, "message_id")?;

    let updates = acc
        .client
        .invoke(&tl::functions::messages::SendReaction {
            big: false,
            add_to_recent: false,
            peer: peer.to_input_peer(),
            msg_id: message_id,
            reaction: Some(Vec::new()),
        })
        .await
        .map_err(|e| format!("messages.sendReaction(clear) failed: {e}"))?;

    remember_updates_peers(&acc, &updates).await;
    Ok(format!(
        "Removed reaction from message {message_id} in {} ({}).",
        peer.title, peer.id
    ))
}

async fn get_message_reactions(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let message_id = require_i32(args, "message_id")?;
    let limit = arg_i32(args, "limit").unwrap_or(50).clamp(1, 100);

    match acc
        .client
        .invoke(&tl::functions::messages::GetMessageReactionsList {
            peer: peer.to_input_peer(),
            id: message_id,
            reaction: None,
            offset: None,
            limit,
        })
        .await
    {
        Ok(tl::enums::messages::MessageReactionsList::List(list)) => {
            acc.remember_users_and_chats(&list.users, &list.chats).await;
            let names = build_name_map(&list.users, &list.chats);
            if list.reactions.is_empty() {
                return Ok(format!(
                    "No reactions on message {message_id} in {} ({}).",
                    peer.title, peer.id
                ));
            }
            let mut lines = Vec::with_capacity(list.reactions.len());
            for r in &list.reactions {
                let tl::enums::MessagePeerReaction::Reaction(pr) = r;
                let pid = peer_to_marked_id(&pr.peer_id);
                let pname = resolve_display_name(&acc, &names, pid).await;
                let emoji = reaction_label(&pr.reaction);
                lines.push(format!(
                    "- {emoji} by {pname} ({pid}) @ {} ({})",
                    format_unix_iso(pr.date as i64),
                    pr.date
                ));
            }
            Ok(format!(
                "Reactions on message {message_id} in {} ({}) [total={}]:\n{}",
                peer.title,
                peer.id,
                list.count,
                lines.join("\n")
            ))
        }
        Err(_) => {
            // Fallback: read summary counts from the message itself (works in channels/PMs)
            let (msg, _) = fetch_single_message(&acc, &peer, message_id).await?;
            let Some(tl::enums::MessageReactions::Reactions(r)) = msg.reactions else {
                return Ok(format!(
                    "No reactions on message {message_id} in {} ({}).",
                    peer.title, peer.id
                ));
            };
            let mut lines = Vec::with_capacity(r.results.len());
            for rc in &r.results {
                let tl::enums::ReactionCount::Count(c) = rc;
                let chosen = if c.chosen_order.is_some() {
                    " (yours)"
                } else {
                    ""
                };
                lines.push(format!(
                    "- {}: {}{chosen}",
                    reaction_label(&c.reaction),
                    c.count
                ));
            }
            if lines.is_empty() {
                return Ok(format!(
                    "No reactions on message {message_id} in {} ({}).",
                    peer.title, peer.id
                ));
            }
            Ok(format!(
                "Reaction summary for message {message_id} in {} ({}):\n{}",
                peer.title,
                peer.id,
                lines.join("\n")
            ))
        }
    }
}

async fn save_draft(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let message = require_str(args, "message")?;
    let reply_to = arg_i32(args, "reply_to_msg_id").map(make_reply_to);
    let no_webpage = arg_bool(args, "no_webpage", false);

    acc.client
        .invoke(&tl::functions::messages::SaveDraft {
            no_webpage,
            invert_media: false,
            reply_to,
            peer: peer.to_input_peer(),
            message: message.to_string(),
            entities: None,
            media: None,
            effect: None,
            suggested_post: None,
            rich_message: None,
        })
        .await
        .map_err(|e| format!("messages.saveDraft failed: {e}"))?;

    Ok(format!(
        "Draft saved for {} ({}) ({} chars).",
        peer.title,
        peer.id,
        message.chars().count()
    ))
}

async fn get_drafts(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let updates = acc
        .client
        .invoke(&tl::functions::messages::GetAllDrafts {})
        .await
        .map_err(|e| format!("messages.getAllDrafts failed: {e}"))?;

    let (upd_list, users, chats) = match updates {
        tl::enums::Updates::Updates(u) => (u.updates, u.users, u.chats),
        tl::enums::Updates::Combined(u) => (u.updates, u.users, u.chats),
        tl::enums::Updates::UpdateShort(u) => (vec![u.update], Vec::new(), Vec::new()),
        _ => (Vec::new(), Vec::new(), Vec::new()),
    };
    acc.remember_users_and_chats(&users, &chats).await;
    let names = build_name_map(&users, &chats);

    let mut lines = Vec::new();
    for upd in upd_list {
        if let tl::enums::Update::DraftMessage(d) = upd {
            if let tl::enums::DraftMessage::Message(dm) = d.draft {
                let cid = peer_to_marked_id(&d.peer);
                let cname = resolve_display_name(&acc, &names, cid).await;
                let reply_str = match dm.reply_to {
                    Some(tl::enums::InputReplyTo::Message(r)) => {
                        format!(" [reply_to={}]", r.reply_to_msg_id)
                    }
                    _ => String::new(),
                };
                lines.push(format!(
                    "- {cname} ({cid}) @ {} ({}){reply_str}: {}",
                    format_unix_iso(dm.date as i64),
                    dm.date,
                    dm.message.replace('\n', "\\n")
                ));
            }
        }
    }

    if lines.is_empty() {
        return Ok("No drafts found.".to_string());
    }
    Ok(format!(
        "Drafts [count={}]:\n{}",
        lines.len(),
        lines.join("\n")
    ))
}

async fn clear_draft(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;

    acc.client
        .invoke(&tl::functions::messages::SaveDraft {
            no_webpage: false,
            invert_media: false,
            reply_to: None,
            peer: peer.to_input_peer(),
            message: String::new(),
            entities: None,
            media: None,
            effect: None,
            suggested_post: None,
            rich_message: None,
        })
        .await
        .map_err(|e| format!("messages.saveDraft(clear) failed: {e}"))?;

    Ok(format!("Cleared draft for {} ({}).", peer.title, peer.id))
}
