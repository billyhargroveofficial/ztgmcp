use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use grammers_client::Client;
use grammers_client::media::Uploaded;
use grammers_tl_types as tl;
use serde_json::Value;
use tokio::fs;

use crate::context::{
    AccountHandle, AppContext, PeerKind, ToolResult, arg_bool, arg_i32, arg_i64, arg_str,
    marked_channel_id, marked_chat_id, rand_i64,
};

pub async fn dispatch(ctx: &Arc<AppContext>, name: &str, args: &Value) -> Option<ToolResult> {
    let res = match name {
        "create_group" => create_group(ctx, args).await,
        "invite_to_group" => invite_to_group(ctx, args).await,
        "leave_chat" => leave_chat(ctx, args).await,
        "get_participants" => get_participants(ctx, args).await,
        "create_channel" => create_channel(ctx, args).await,
        "edit_chat_title" => edit_chat_title(ctx, args).await,
        "edit_chat_photo" => edit_chat_photo(ctx, args).await,
        "edit_chat_about" => edit_chat_about(ctx, args).await,
        "delete_chat_photo" => delete_chat_photo(ctx, args).await,
        "promote_admin" => promote_admin(ctx, args).await,
        "demote_admin" => demote_admin(ctx, args).await,
        "ban_user" => ban_user(ctx, args).await,
        "unban_user" => unban_user(ctx, args).await,
        "set_default_chat_permissions" => set_default_chat_permissions(ctx, args).await,
        "toggle_slow_mode" => toggle_slow_mode(ctx, args).await,
        "edit_admin_rights" => edit_admin_rights(ctx, args).await,
        "get_admins" => get_admins(ctx, args).await,
        "get_banned_users" => get_banned_users(ctx, args).await,
        "get_invite_link" => get_invite_link(ctx, args).await,
        "join_chat_by_link" => join_chat_by_link(ctx, args).await,
        "export_chat_invite" => export_chat_invite(ctx, args).await,
        "import_chat_invite" => import_chat_invite(ctx, args).await,
        "get_recent_actions" => get_recent_actions(ctx, args).await,
        "subscribe_public_channel" => subscribe_public_channel(ctx, args).await,
        "list_topics" => list_topics(ctx, args).await,
        "enable_forum_topics" => enable_forum_topics(ctx, args).await,
        "create_forum_topic" => create_forum_topic(ctx, args).await,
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

fn require_arg_either<'a>(args: &'a Value, primary: &str, fallback: &str) -> Result<&'a Value, String> {
    args.get(primary)
        .filter(|v| !v.is_null())
        .or_else(|| args.get(fallback).filter(|v| !v.is_null()))
        .ok_or_else(|| format!("missing required argument '{primary}'"))
}

fn require_str<'a>(args: &'a Value, key: &str) -> Result<&'a str, String> {
    arg_str(args, key).ok_or_else(|| format!("missing required string argument '{key}'"))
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

fn build_user_name_map(users: &[tl::enums::User]) -> HashMap<i64, String> {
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
    map
}

async fn remember_updates_peers(acc: &AccountHandle, updates: &tl::enums::Updates) -> Vec<String> {
    let mut created_chats = Vec::new();
    let (users, chats) = match updates {
        tl::enums::Updates::Updates(u) => (&u.users[..], &u.chats[..]),
        tl::enums::Updates::Combined(u) => (&u.users[..], &u.chats[..]),
        _ => return created_chats,
    };
    acc.remember_users_and_chats(users, chats).await;
    for c in chats {
        match c {
            tl::enums::Chat::Chat(c) => {
                created_chats.push(format!("{} ({})", c.title, marked_chat_id(c.id)));
            }
            tl::enums::Chat::Channel(ch) => {
                created_chats.push(format!("{} ({})", ch.title, marked_channel_id(ch.id)));
            }
            _ => {}
        }
    }
    created_chats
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
        .unwrap_or("photo.jpg")
        .to_string();
    client
        .upload_stream(&mut file, size, name)
        .await
        .map_err(|e| format!("upload failed for '{}': {e}", path.display()))
}

fn empty_admin_rights() -> tl::types::ChatAdminRights {
    tl::types::ChatAdminRights {
        change_info: false,
        post_messages: false,
        edit_messages: false,
        delete_messages: false,
        ban_users: false,
        invite_users: false,
        pin_messages: false,
        add_admins: false,
        anonymous: false,
        manage_call: false,
        other: false,
        manage_topics: false,
        post_stories: false,
        edit_stories: false,
        delete_stories: false,
        manage_direct_messages: false,
        manage_ranks: false,
        manage_linked_peers: false,
        manage_welcome_messages: false,
    }
}

fn empty_banned_rights(until_date: i32) -> tl::types::ChatBannedRights {
    tl::types::ChatBannedRights {
        view_messages: false,
        send_messages: false,
        send_media: false,
        send_stickers: false,
        send_gifs: false,
        send_games: false,
        send_inline: false,
        embed_links: false,
        send_polls: false,
        change_info: false,
        invite_users: false,
        pin_messages: false,
        manage_topics: false,
        send_photos: false,
        send_videos: false,
        send_roundvideos: false,
        send_audios: false,
        send_voices: false,
        send_docs: false,
        send_plain: false,
        edit_rank: false,
        send_reactions: false,
        manage_linked_peers: false,
        until_date,
    }
}

fn extract_invite_hash(raw: &str) -> Option<String> {
    let s = raw.trim();
    if let Some(idx) = s.find("joinchat/") {
        let rest = &s[idx + "joinchat/".len()..];
        let hash = rest.split(['?', '#', '/']).next().unwrap_or("").trim();
        if !hash.is_empty() {
            return Some(hash.to_string());
        }
    }
    if let Some(idx) = s.find("t.me/+") {
        let rest = &s[idx + "t.me/+".len()..];
        let hash = rest.split(['?', '#', '/']).next().unwrap_or("").trim();
        if !hash.is_empty() {
            return Some(hash.to_string());
        }
    }
    if let Some(idx) = s.find("telegram.me/+") {
        let rest = &s[idx + "telegram.me/+".len()..];
        let hash = rest.split(['?', '#', '/']).next().unwrap_or("").trim();
        if !hash.is_empty() {
            return Some(hash.to_string());
        }
    }
    if let Some(rest) = s.strip_prefix('+') {
        let hash = rest.split(['?', '#', '/']).next().unwrap_or("").trim();
        if !hash.is_empty() {
            return Some(hash.to_string());
        }
    }
    None
}

fn extract_public_username_from_link(raw: &str) -> Option<String> {
    let s = raw.trim();
    for prefix in [
        "https://t.me/",
        "http://t.me/",
        "t.me/",
        "https://telegram.me/",
        "http://telegram.me/",
        "telegram.me/",
    ] {
        if let Some(rest) = s.strip_prefix(prefix) {
            if !rest.starts_with('+') && !rest.starts_with("joinchat/") {
                let uname = rest.split(['?', '#', '/']).next().unwrap_or("").trim();
                if !uname.is_empty() {
                    return Some(uname.to_string());
                }
            }
        }
    }
    None
}

// ---------------------------------------------------------------------------
// Tool implementations (27 tools)
// ---------------------------------------------------------------------------

async fn create_group(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let title = require_str(args, "title")?.trim();
    if title.is_empty() {
        return Err("title must not be empty".to_string());
    }
    let user_ids = args
        .get("user_ids")
        .and_then(Value::as_array)
        .ok_or_else(|| "missing required array argument 'user_ids'".to_string())?;
    if user_ids.is_empty() {
        return Err("user_ids must contain at least one user".to_string());
    }

    let mut input_users = Vec::with_capacity(user_ids.len());
    for uid_val in user_ids {
        let peer = acc.resolve_peer(uid_val).await?;
        input_users.push(peer.to_input_user()?);
    }

    let res = acc
        .client
        .invoke(&tl::functions::messages::CreateChat {
            users: input_users,
            title: title.to_string(),
            ttl_period: None,
        })
        .await
        .map_err(|e| format!("messages.createChat failed: {e}"))?;

    let tl::enums::messages::InvitedUsers::Users(invited) = res;
    let chats = remember_updates_peers(&acc, &invited.updates).await;
    let missing_count = invited.missing_invitees.len();
    Ok(format!(
        "Created group '{title}'. chats={chats:?}, missing_invitees={missing_count}"
    ))
}

async fn invite_to_group(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let group_peer = acc
        .resolve_peer(require_arg_either(args, "group_id", "chat_id")?)
        .await?;
    let user_ids = args
        .get("user_ids")
        .and_then(Value::as_array)
        .ok_or_else(|| "missing required array argument 'user_ids'".to_string())?;
    if user_ids.is_empty() {
        return Err("user_ids must not be empty".to_string());
    }

    let mut input_users = Vec::with_capacity(user_ids.len());
    for uid_val in user_ids {
        let peer = acc.resolve_peer(uid_val).await?;
        input_users.push(peer.to_input_user()?);
    }

    match group_peer.kind {
        PeerKind::Channel => {
            let res = acc
                .client
                .invoke(&tl::functions::channels::InviteToChannel {
                    channel: group_peer.to_input_channel()?,
                    users: input_users,
                })
                .await
                .map_err(|e| format!("channels.inviteToChannel failed: {e}"))?;
            let tl::enums::messages::InvitedUsers::Users(invited) = res;
            remember_updates_peers(&acc, &invited.updates).await;
            Ok(format!(
                "Invited {} user(s) to {} ({}). missing_invitees={}",
                user_ids.len(),
                group_peer.title,
                group_peer.id,
                invited.missing_invitees.len()
            ))
        }
        PeerKind::Chat => {
            let mut invited_ok = 0usize;
            for iu in input_users {
                let res = acc
                    .client
                    .invoke(&tl::functions::messages::AddChatUser {
                        chat_id: group_peer.id.abs(),
                        user_id: iu,
                        fwd_limit: 50,
                    })
                    .await
                    .map_err(|e| format!("messages.addChatUser failed: {e}"))?;
                let tl::enums::messages::InvitedUsers::Users(invited) = res;
                remember_updates_peers(&acc, &invited.updates).await;
                invited_ok += 1;
            }
            Ok(format!(
                "Invited {invited_ok} user(s) to basic group {} ({}).",
                group_peer.title, group_peer.id
            ))
        }
        PeerKind::User => Err("cannot invite users to a private user chat".to_string()),
    }
}

async fn leave_chat(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;

    match peer.kind {
        PeerKind::Channel => {
            let updates = acc
                .client
                .invoke(&tl::functions::channels::LeaveChannel {
                    channel: peer.to_input_channel()?,
                })
                .await
                .map_err(|e| format!("channels.leaveChannel failed: {e}"))?;
            remember_updates_peers(&acc, &updates).await;
            Ok(format!("Left channel/supergroup {} ({}).", peer.title, peer.id))
        }
        PeerKind::Chat => {
            let updates = acc
                .client
                .invoke(&tl::functions::messages::DeleteChatUser {
                    revoke_history: false,
                    chat_id: peer.id.abs(),
                    user_id: tl::enums::InputUser::UserSelf,
                })
                .await
                .map_err(|e| format!("messages.deleteChatUser(self) failed: {e}"))?;
            remember_updates_peers(&acc, &updates).await;
            Ok(format!("Left basic group {} ({}).", peer.title, peer.id))
        }
        PeerKind::User => Err("cannot leave a private user chat".to_string()),
    }
}

async fn get_participants(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let page = arg_i32(args, "page").unwrap_or(1).max(1);
    let page_size = arg_i32(args, "page_size").unwrap_or(200).clamp(1, 200);
    let offset = page.saturating_sub(1).saturating_mul(page_size);

    match peer.kind {
        PeerKind::Channel => {
            let res = acc
                .client
                .invoke(&tl::functions::channels::GetParticipants {
                    channel: peer.to_input_channel()?,
                    filter: tl::enums::ChannelParticipantsFilter::ChannelParticipantsRecent,
                    offset,
                    limit: page_size,
                    hash: 0,
                })
                .await
                .map_err(|e| format!("channels.getParticipants failed: {e}"))?;

            let tl::enums::channels::ChannelParticipants::Participants(cp) = res else {
                return Ok("Participants not modified.".to_string());
            };
            acc.remember_users_and_chats(&cp.users, &cp.chats).await;
            let names = build_user_name_map(&cp.users);
            let mut lines = Vec::with_capacity(cp.participants.len());
            for p in &cp.participants {
                let (uid, role) = match p {
                    tl::enums::ChannelParticipant::Creator(x) => (x.user_id, "creator"),
                    tl::enums::ChannelParticipant::Admin(x) => (x.user_id, "admin"),
                    tl::enums::ChannelParticipant::Participant(x) => (x.user_id, "member"),
                    tl::enums::ChannelParticipant::ParticipantSelf(x) => (x.user_id, "member(self)"),
                    tl::enums::ChannelParticipant::Banned(x) => (peer_to_marked_id(&x.peer), "banned"),
                    tl::enums::ChannelParticipant::Left(x) => (peer_to_marked_id(&x.peer), "left"),
                };
                let label = names
                    .get(&uid)
                    .cloned()
                    .unwrap_or_else(|| uid.to_string());
                lines.push(format!("- {label} (id={uid}, role={role})"));
            }
            if lines.is_empty() {
                return Ok(format!(
                    "No participants found for {} ({}) on page {page}.",
                    peer.title, peer.id
                ));
            }
            Ok(format!(
                "Participants of {} ({}) [total={}, page={page}, shown={}]:\n{}",
                peer.title,
                peer.id,
                cp.count,
                lines.len(),
                lines.join("\n")
            ))
        }
        PeerKind::Chat => {
            let res = acc
                .client
                .invoke(&tl::functions::messages::GetFullChat {
                    chat_id: peer.id.abs(),
                })
                .await
                .map_err(|e| format!("messages.getFullChat failed: {e}"))?;
            let tl::enums::messages::ChatFull::Full(cf) = res;
            acc.remember_users_and_chats(&cf.users, &cf.chats).await;
            let names = build_user_name_map(&cf.users);
            let tl::enums::ChatFull::Full(full) = cf.full_chat else {
                return Err("unexpected chat full response".to_string());
            };
            let tl::enums::ChatParticipants::Participants(ps) = full.participants else {
                return Err("participant list is forbidden for this chat".to_string());
            };
            let total = ps.participants.len();
            let slice = ps
                .participants
                .iter()
                .skip(offset as usize)
                .take(page_size as usize);
            let mut lines = Vec::new();
            for p in slice {
                let (uid, role) = match p {
                    tl::enums::ChatParticipant::Creator(x) => (x.user_id, "creator"),
                    tl::enums::ChatParticipant::Admin(x) => (x.user_id, "admin"),
                    tl::enums::ChatParticipant::Participant(x) => (x.user_id, "member"),
                };
                let label = names
                    .get(&uid)
                    .cloned()
                    .unwrap_or_else(|| uid.to_string());
                lines.push(format!("- {label} (id={uid}, role={role})"));
            }
            Ok(format!(
                "Participants of {} ({}) [total={total}, page={page}, shown={}]:\n{}",
                peer.title,
                peer.id,
                lines.len(),
                lines.join("\n")
            ))
        }
        PeerKind::User => Err("get_participants requires a group or channel".to_string()),
    }
}

async fn create_channel(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let title = require_str(args, "title")?.trim();
    if title.is_empty() {
        return Err("title must not be empty".to_string());
    }
    let about = arg_str(args, "about").unwrap_or("").to_string();
    let megagroup = arg_bool(args, "megagroup", false);

    let updates = acc
        .client
        .invoke(&tl::functions::channels::CreateChannel {
            broadcast: !megagroup,
            megagroup,
            for_import: false,
            forum: false,
            title: title.to_string(),
            about,
            geo_point: None,
            address: None,
            ttl_period: None,
        })
        .await
        .map_err(|e| format!("channels.createChannel failed: {e}"))?;

    let chats = remember_updates_peers(&acc, &updates).await;
    let kind = if megagroup { "supergroup" } else { "channel" };
    Ok(format!("Created {kind} '{title}'. chats={chats:?}"))
}

async fn edit_chat_title(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let title = require_str(args, "title")?.trim();
    if title.is_empty() {
        return Err("title must not be empty".to_string());
    }

    let updates = match peer.kind {
        PeerKind::Channel => acc
            .client
            .invoke(&tl::functions::channels::EditTitle {
                channel: peer.to_input_channel()?,
                title: title.to_string(),
            })
            .await
            .map_err(|e| format!("channels.editTitle failed: {e}"))?,
        PeerKind::Chat => acc
            .client
            .invoke(&tl::functions::messages::EditChatTitle {
                chat_id: peer.id.abs(),
                title: title.to_string(),
            })
            .await
            .map_err(|e| format!("messages.editChatTitle failed: {e}"))?,
        PeerKind::User => return Err("cannot edit title of a private user chat".to_string()),
    };

    remember_updates_peers(&acc, &updates).await;
    Ok(format!("Updated title of chat {} to '{title}'.", peer.id))
}

async fn edit_chat_photo(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let raw_path = require_str(args, "file_path")?;
    let canon = ctx.validate_path(raw_path, true)?;

    let uploaded = upload_local_file(&acc.client, &canon).await?;
    let photo = tl::enums::InputChatPhoto::InputChatUploadedPhoto(
        tl::types::InputChatUploadedPhoto {
            file: Some(uploaded.raw),
            video: None,
            video_start_ts: None,
            video_emoji_markup: None,
        },
    );

    let updates = match peer.kind {
        PeerKind::Channel => acc
            .client
            .invoke(&tl::functions::channels::EditPhoto {
                channel: peer.to_input_channel()?,
                photo,
            })
            .await
            .map_err(|e| format!("channels.editPhoto failed: {e}"))?,
        PeerKind::Chat => acc
            .client
            .invoke(&tl::functions::messages::EditChatPhoto {
                chat_id: peer.id.abs(),
                photo,
            })
            .await
            .map_err(|e| format!("messages.editChatPhoto failed: {e}"))?,
        PeerKind::User => return Err("cannot edit chat photo of a private user chat".to_string()),
    };

    remember_updates_peers(&acc, &updates).await;
    Ok(format!(
        "Updated photo of {} ({}) from '{}'.",
        peer.title,
        peer.id,
        canon.display()
    ))
}

async fn edit_chat_about(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let about = require_str(args, "about")?;

    acc.client
        .invoke(&tl::functions::messages::EditChatAbout {
            peer: peer.to_input_peer(),
            about: about.to_string(),
        })
        .await
        .map_err(|e| format!("messages.editChatAbout failed: {e}"))?;

    Ok(format!("Updated description of {} ({}).", peer.title, peer.id))
}

async fn delete_chat_photo(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;

    let updates = match peer.kind {
        PeerKind::Channel => acc
            .client
            .invoke(&tl::functions::channels::EditPhoto {
                channel: peer.to_input_channel()?,
                photo: tl::enums::InputChatPhoto::Empty,
            })
            .await
            .map_err(|e| format!("channels.editPhoto(delete) failed: {e}"))?,
        PeerKind::Chat => acc
            .client
            .invoke(&tl::functions::messages::EditChatPhoto {
                chat_id: peer.id.abs(),
                photo: tl::enums::InputChatPhoto::Empty,
            })
            .await
            .map_err(|e| format!("messages.editChatPhoto(delete) failed: {e}"))?,
        PeerKind::User => return Err("cannot delete chat photo of a private user chat".to_string()),
    };

    remember_updates_peers(&acc, &updates).await;
    Ok(format!("Deleted photo of {} ({}).", peer.title, peer.id))
}

async fn promote_admin(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let group = acc
        .resolve_peer(require_arg_either(args, "group_id", "chat_id")?)
        .await?;
    let user = acc.resolve_peer(require_arg(args, "user_id")?).await?;
    let input_user = user.to_input_user()?;

    match group.kind {
        PeerKind::Channel => {
            let mut r = empty_admin_rights();
            if let Some(obj) = args.get("rights").and_then(Value::as_object) {
                let flag = |k: &str, def: bool| -> bool {
                    obj.get(k).and_then(Value::as_bool).unwrap_or(def)
                };
                r.change_info = flag("change_info", false);
                r.post_messages = flag("post_messages", false);
                r.edit_messages = flag("edit_messages", false);
                r.delete_messages = flag("delete_messages", false);
                r.ban_users = flag("ban_users", false);
                r.invite_users = flag("invite_users", false);
                r.pin_messages = flag("pin_messages", false);
                r.add_admins = flag("add_admins", false);
                r.anonymous = flag("anonymous", false);
                r.manage_call = flag("manage_call", false);
                r.manage_topics = flag("manage_topics", false);
                r.other = flag("other", false);
            } else {
                r.change_info = true;
                r.post_messages = true;
                r.edit_messages = true;
                r.delete_messages = true;
                r.ban_users = true;
                r.invite_users = true;
                r.pin_messages = true;
                r.manage_call = true;
            }
            let updates = acc
                .client
                .invoke(&tl::functions::channels::EditAdmin {
                    channel: group.to_input_channel()?,
                    user_id: input_user,
                    admin_rights: tl::enums::ChatAdminRights::Rights(r),
                    rank: None,
                })
                .await
                .map_err(|e| format!("channels.editAdmin(promote) failed: {e}"))?;
            remember_updates_peers(&acc, &updates).await;
            Ok(format!(
                "Promoted {} ({}) to admin in {} ({}).",
                user.title, user.id, group.title, group.id
            ))
        }
        PeerKind::Chat => {
            acc.client
                .invoke(&tl::functions::messages::EditChatAdmin {
                    chat_id: group.id.abs(),
                    user_id: input_user,
                    is_admin: true,
                })
                .await
                .map_err(|e| format!("messages.editChatAdmin(promote) failed: {e}"))?;
            Ok(format!(
                "Promoted {} ({}) to admin in basic group {} ({}).",
                user.title, user.id, group.title, group.id
            ))
        }
        PeerKind::User => Err("promote_admin requires a group or channel".to_string()),
    }
}

async fn demote_admin(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let group = acc
        .resolve_peer(require_arg_either(args, "group_id", "chat_id")?)
        .await?;
    let user = acc.resolve_peer(require_arg(args, "user_id")?).await?;
    let input_user = user.to_input_user()?;

    match group.kind {
        PeerKind::Channel => {
            let updates = acc
                .client
                .invoke(&tl::functions::channels::EditAdmin {
                    channel: group.to_input_channel()?,
                    user_id: input_user,
                    admin_rights: tl::enums::ChatAdminRights::Rights(empty_admin_rights()),
                    rank: None,
                })
                .await
                .map_err(|e| format!("channels.editAdmin(demote) failed: {e}"))?;
            remember_updates_peers(&acc, &updates).await;
            Ok(format!(
                "Demoted {} ({}) from admin in {} ({}).",
                user.title, user.id, group.title, group.id
            ))
        }
        PeerKind::Chat => {
            acc.client
                .invoke(&tl::functions::messages::EditChatAdmin {
                    chat_id: group.id.abs(),
                    user_id: input_user,
                    is_admin: false,
                })
                .await
                .map_err(|e| format!("messages.editChatAdmin(demote) failed: {e}"))?;
            Ok(format!(
                "Demoted {} ({}) from admin in basic group {} ({}).",
                user.title, user.id, group.title, group.id
            ))
        }
        PeerKind::User => Err("demote_admin requires a group or channel".to_string()),
    }
}

async fn ban_user(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let chat = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let user = acc.resolve_peer(require_arg(args, "user_id")?).await?;

    match chat.kind {
        PeerKind::Channel => {
            let mut rights = empty_banned_rights(0);
            rights.view_messages = true;
            rights.send_messages = true;
            rights.send_media = true;
            rights.send_stickers = true;
            rights.send_gifs = true;
            rights.send_games = true;
            rights.send_inline = true;
            rights.embed_links = true;
            rights.send_polls = true;
            rights.change_info = true;
            rights.invite_users = true;
            rights.pin_messages = true;
            let updates = acc
                .client
                .invoke(&tl::functions::channels::EditBanned {
                    channel: chat.to_input_channel()?,
                    participant: user.to_input_peer(),
                    banned_rights: tl::enums::ChatBannedRights::Rights(rights),
                })
                .await
                .map_err(|e| format!("channels.editBanned(ban) failed: {e}"))?;
            remember_updates_peers(&acc, &updates).await;
            Ok(format!(
                "Banned {} ({}) from {} ({}).",
                user.title, user.id, chat.title, chat.id
            ))
        }
        PeerKind::Chat => {
            let updates = acc
                .client
                .invoke(&tl::functions::messages::DeleteChatUser {
                    revoke_history: false,
                    chat_id: chat.id.abs(),
                    user_id: user.to_input_user()?,
                })
                .await
                .map_err(|e| format!("messages.deleteChatUser failed: {e}"))?;
            remember_updates_peers(&acc, &updates).await;
            Ok(format!(
                "Removed {} ({}) from basic group {} ({}).",
                user.title, user.id, chat.title, chat.id
            ))
        }
        PeerKind::User => Err("ban_user requires a group or channel".to_string()),
    }
}

async fn unban_user(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let chat = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let user = acc.resolve_peer(require_arg(args, "user_id")?).await?;

    let channel = chat
        .to_input_channel()
        .map_err(|_| "unban_user requires a supergroup or channel".to_string())?;

    let updates = acc
        .client
        .invoke(&tl::functions::channels::EditBanned {
            channel,
            participant: user.to_input_peer(),
            banned_rights: tl::enums::ChatBannedRights::Rights(empty_banned_rights(0)),
        })
        .await
        .map_err(|e| format!("channels.editBanned(unban) failed: {e}"))?;

    remember_updates_peers(&acc, &updates).await;
    Ok(format!(
        "Unbanned {} ({}) in {} ({}).",
        user.title, user.id, chat.title, chat.id
    ))
}

async fn set_default_chat_permissions(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;

    // Arguments express what IS allowed (true = allow); MTProto ChatBannedRights expresses what is BANNED.
    let send_messages = arg_bool(args, "send_messages", true);
    let send_media = arg_bool(args, "send_media", true);
    let send_stickers = arg_bool(args, "send_stickers", true);
    let send_gifs = arg_bool(args, "send_gifs", true);
    let send_games = arg_bool(args, "send_games", true);
    let send_inline = arg_bool(args, "send_inline", true);
    let embed_links = arg_bool(args, "embed_links", true);
    let send_polls = arg_bool(args, "send_polls", true);
    let change_info = arg_bool(args, "change_info", false);
    let invite_users = arg_bool(args, "invite_users", true);
    let pin_messages = arg_bool(args, "pin_messages", false);
    let until_date = arg_i32(args, "until_date").unwrap_or(0);

    let mut banned = empty_banned_rights(until_date);
    banned.send_messages = !send_messages;
    banned.send_plain = !send_messages;
    banned.send_media = !send_media;
    banned.send_photos = !send_media;
    banned.send_videos = !send_media;
    banned.send_roundvideos = !send_media;
    banned.send_audios = !send_media;
    banned.send_voices = !send_media;
    banned.send_docs = !send_media;
    banned.send_stickers = !send_stickers;
    banned.send_gifs = !send_gifs;
    banned.send_games = !send_games;
    banned.send_inline = !send_inline;
    banned.embed_links = !embed_links;
    banned.send_polls = !send_polls;
    banned.change_info = !change_info;
    banned.invite_users = !invite_users;
    banned.pin_messages = !pin_messages;

    let updates = acc
        .client
        .invoke(&tl::functions::messages::EditChatDefaultBannedRights {
            peer: peer.to_input_peer(),
            banned_rights: tl::enums::ChatBannedRights::Rights(banned),
        })
        .await
        .map_err(|e| format!("messages.editChatDefaultBannedRights failed: {e}"))?;

    remember_updates_peers(&acc, &updates).await;
    Ok(format!(
        "Updated default permissions for {} ({}).",
        peer.title, peer.id
    ))
}

async fn toggle_slow_mode(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let seconds = arg_i32(args, "seconds").unwrap_or(0);
    if seconds < 0 {
        return Err("seconds must be >= 0".to_string());
    }

    let channel = peer
        .to_input_channel()
        .map_err(|_| "toggle_slow_mode only works on supergroups".to_string())?;

    let updates = acc
        .client
        .invoke(&tl::functions::channels::ToggleSlowMode { channel, seconds })
        .await
        .map_err(|e| format!("channels.toggleSlowMode failed: {e}"))?;

    remember_updates_peers(&acc, &updates).await;
    if seconds == 0 {
        Ok(format!("Disabled slow mode in {} ({}).", peer.title, peer.id))
    } else {
        Ok(format!(
            "Set slow mode to {seconds}s in {} ({}).",
            peer.title, peer.id
        ))
    }
}

async fn edit_admin_rights(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let chat = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let user = acc.resolve_peer(require_arg(args, "user_id")?).await?;
    let channel = chat
        .to_input_channel()
        .map_err(|_| "edit_admin_rights requires a supergroup or channel".to_string())?;
    let input_user = user.to_input_user()?;

    let mut r = empty_admin_rights();
    r.change_info = arg_bool(args, "change_info", false);
    r.post_messages = arg_bool(args, "post_messages", false);
    r.edit_messages = arg_bool(args, "edit_messages", false);
    r.delete_messages = arg_bool(args, "delete_messages", false);
    r.ban_users = arg_bool(args, "ban_users", false);
    r.invite_users = arg_bool(args, "invite_users", false);
    r.pin_messages = arg_bool(args, "pin_messages", false);
    r.add_admins = arg_bool(args, "add_admins", false);
    r.anonymous = arg_bool(args, "anonymous", false);
    r.manage_call = arg_bool(args, "manage_call", false);
    r.manage_topics = arg_bool(args, "manage_topics", false);
    r.other = arg_bool(args, "other", false);

    let rank = arg_str(args, "rank")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);

    let updates = acc
        .client
        .invoke(&tl::functions::channels::EditAdmin {
            channel,
            user_id: input_user,
            admin_rights: tl::enums::ChatAdminRights::Rights(r),
            rank: rank.clone(),
        })
        .await
        .map_err(|e| format!("channels.editAdmin failed: {e}"))?;

    remember_updates_peers(&acc, &updates).await;
    Ok(format!(
        "Updated admin rights for {} ({}) in {} ({}) (rank={rank:?}).",
        user.title, user.id, chat.title, chat.id
    ))
}

async fn get_admins(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;

    match peer.kind {
        PeerKind::Channel => {
            let res = acc
                .client
                .invoke(&tl::functions::channels::GetParticipants {
                    channel: peer.to_input_channel()?,
                    filter: tl::enums::ChannelParticipantsFilter::ChannelParticipantsAdmins,
                    offset: 0,
                    limit: 200,
                    hash: 0,
                })
                .await
                .map_err(|e| format!("channels.getParticipants(admins) failed: {e}"))?;

            let tl::enums::channels::ChannelParticipants::Participants(cp) = res else {
                return Ok("Admins list not modified.".to_string());
            };
            acc.remember_users_and_chats(&cp.users, &cp.chats).await;
            let names = build_user_name_map(&cp.users);
            let mut lines = Vec::new();
            for p in &cp.participants {
                match p {
                    tl::enums::ChannelParticipant::Creator(c) => {
                        let name = names
                            .get(&c.user_id)
                            .cloned()
                            .unwrap_or_else(|| c.user_id.to_string());
                        let rank = c.rank.as_deref().unwrap_or("");
                        lines.push(format!("- {name} (id={}, role=creator, rank={rank:?})", c.user_id));
                    }
                    tl::enums::ChannelParticipant::Admin(a) => {
                        let name = names
                            .get(&a.user_id)
                            .cloned()
                            .unwrap_or_else(|| a.user_id.to_string());
                        let rank = a.rank.as_deref().unwrap_or("");
                        lines.push(format!("- {name} (id={}, role=admin, rank={rank:?})", a.user_id));
                    }
                    _ => {}
                }
            }
            if lines.is_empty() {
                return Ok(format!("No admins found in {} ({}).", peer.title, peer.id));
            }
            Ok(format!(
                "Admins of {} ({}) [count={}]:\n{}",
                peer.title,
                peer.id,
                lines.len(),
                lines.join("\n")
            ))
        }
        PeerKind::Chat => {
            let res = acc
                .client
                .invoke(&tl::functions::messages::GetFullChat {
                    chat_id: peer.id.abs(),
                })
                .await
                .map_err(|e| format!("messages.getFullChat failed: {e}"))?;
            let tl::enums::messages::ChatFull::Full(cf) = res;
            acc.remember_users_and_chats(&cf.users, &cf.chats).await;
            let names = build_user_name_map(&cf.users);
            let tl::enums::ChatFull::Full(full) = cf.full_chat else {
                return Err("unexpected chat full response".to_string());
            };
            let tl::enums::ChatParticipants::Participants(ps) = full.participants else {
                return Err("participant list is forbidden for this chat".to_string());
            };
            let mut lines = Vec::new();
            for p in &ps.participants {
                match p {
                    tl::enums::ChatParticipant::Creator(c) => {
                        let name = names
                            .get(&c.user_id)
                            .cloned()
                            .unwrap_or_else(|| c.user_id.to_string());
                        lines.push(format!("- {name} (id={}, role=creator)", c.user_id));
                    }
                    tl::enums::ChatParticipant::Admin(a) => {
                        let name = names
                            .get(&a.user_id)
                            .cloned()
                            .unwrap_or_else(|| a.user_id.to_string());
                        lines.push(format!("- {name} (id={}, role=admin)", a.user_id));
                    }
                    _ => {}
                }
            }
            Ok(format!(
                "Admins of {} ({}) [count={}]:\n{}",
                peer.title,
                peer.id,
                lines.len(),
                lines.join("\n")
            ))
        }
        PeerKind::User => Err("get_admins requires a group or channel".to_string()),
    }
}

async fn get_banned_users(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let channel = peer
        .to_input_channel()
        .map_err(|_| "get_banned_users requires a supergroup or channel".to_string())?;

    let res = acc
        .client
        .invoke(&tl::functions::channels::GetParticipants {
            channel,
            filter: tl::enums::ChannelParticipantsFilter::ChannelParticipantsKicked(
                tl::types::ChannelParticipantsKicked { q: String::new() },
            ),
            offset: 0,
            limit: 200,
            hash: 0,
        })
        .await
        .map_err(|e| format!("channels.getParticipants(kicked) failed: {e}"))?;

    let tl::enums::channels::ChannelParticipants::Participants(cp) = res else {
        return Ok("Banned users list not modified.".to_string());
    };
    acc.remember_users_and_chats(&cp.users, &cp.chats).await;
    let names = build_user_name_map(&cp.users);

    let mut lines = Vec::new();
    for p in &cp.participants {
        if let tl::enums::ChannelParticipant::Banned(b) = p {
            let pid = peer_to_marked_id(&b.peer);
            let name = names
                .get(&pid)
                .cloned()
                .unwrap_or_else(|| pid.to_string());
            lines.push(format!(
                "- {name} (id={pid}, kicked_by={}, date={} ({}))",
                b.kicked_by,
                format_unix_iso(b.date as i64),
                b.date
            ));
        }
    }
    if lines.is_empty() {
        return Ok(format!(
            "No banned users found in {} ({}).",
            peer.title, peer.id
        ));
    }
    Ok(format!(
        "Banned users in {} ({}) [total={}, shown={}]:\n{}",
        peer.title,
        peer.id,
        cp.count,
        lines.len(),
        lines.join("\n")
    ))
}

async fn get_invite_link(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;

    // Try reading the existing exported invite from full chat/channel info first.
    let existing = match peer.kind {
        PeerKind::Channel => {
            let res = acc
                .client
                .invoke(&tl::functions::channels::GetFullChannel {
                    channel: peer.to_input_channel()?,
                })
                .await
                .ok();
            res.and_then(|tl::enums::messages::ChatFull::Full(cf)| match cf.full_chat {
                tl::enums::ChatFull::ChannelFull(full) => full.exported_invite,
                _ => None,
            })
        }
        PeerKind::Chat => {
            let res = acc
                .client
                .invoke(&tl::functions::messages::GetFullChat {
                    chat_id: peer.id.abs(),
                })
                .await
                .ok();
            res.and_then(|tl::enums::messages::ChatFull::Full(cf)| match cf.full_chat {
                tl::enums::ChatFull::Full(full) => full.exported_invite,
                _ => None,
            })
        }
        PeerKind::User => return Err("get_invite_link requires a group or channel".to_string()),
    };

    if let Some(tl::enums::ExportedChatInvite::ChatInviteExported(inv)) = existing {
        return Ok(inv.link);
    }

    // Fallback: export a fresh invite link
    export_chat_invite(ctx, args).await
}

async fn export_chat_invite(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;

    let res = acc
        .client
        .invoke(&tl::functions::messages::ExportChatInvite {
            legacy_revoke_permanent: false,
            request_needed: false,
            peer: peer.to_input_peer(),
            expire_date: None,
            usage_limit: None,
            title: None,
            subscription_pricing: None,
        })
        .await
        .map_err(|e| format!("messages.exportChatInvite failed: {e}"))?;

    match res {
        tl::enums::ExportedChatInvite::ChatInviteExported(inv) => Ok(inv.link),
        tl::enums::ExportedChatInvite::ChatInvitePublicJoinRequests => {
            Ok("Public join requests invite enabled.".to_string())
        }
    }
}

async fn import_invite_hash_impl(acc: &AccountHandle, hash: &str) -> ToolResult {
    let clean = extract_invite_hash(hash).unwrap_or_else(|| hash.trim().trim_start_matches('+').to_string());
    if clean.is_empty() {
        return Err("invite hash must not be empty".to_string());
    }

    let res = acc
        .client
        .invoke(&tl::functions::messages::ImportChatInvite {
            hash: clean.clone(),
        })
        .await
        .map_err(|e| format!("messages.importChatInvite failed: {e}"))?;

    match res {
        tl::enums::messages::ChatInviteJoinResult::Ok(ok) => {
            let chats = remember_updates_peers(acc, &ok.updates).await;
            Ok(format!("Joined chat via invite hash '{clean}'. chats={chats:?}"))
        }
        tl::enums::messages::ChatInviteJoinResult::WebView(wv) => {
            acc.remember_users_and_chats(&wv.users, &[]).await;
            Ok(format!(
                "Invite requires webview verification (bot_id={}, query_id={}).",
                wv.bot_id, wv.query_id
            ))
        }
    }
}

async fn join_chat_by_link(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let link = require_str(args, "link")?.trim();
    if link.is_empty() {
        return Err("link must not be empty".to_string());
    }

    if let Some(hash) = extract_invite_hash(link) {
        return import_invite_hash_impl(&acc, &hash).await;
    }

    if let Some(username) = extract_public_username_from_link(link) {
        let peer = acc.resolve_peer(&Value::String(username)).await?;
        let res = acc
            .client
            .invoke(&tl::functions::channels::JoinChannel {
                channel: peer.to_input_channel()?,
            })
            .await
            .map_err(|e| format!("channels.joinChannel failed: {e}"))?;
        match res {
            tl::enums::messages::ChatInviteJoinResult::Ok(ok) => {
                remember_updates_peers(&acc, &ok.updates).await;
                return Ok(format!(
                    "Joined public channel/group {} ({}).",
                    peer.title, peer.id
                ));
            }
            tl::enums::messages::ChatInviteJoinResult::WebView(wv) => {
                acc.remember_users_and_chats(&wv.users, &[]).await;
                return Ok(format!(
                    "Joining {} ({}) requires webview verification (bot_id={}, query_id={}).",
                    peer.title, peer.id, wv.bot_id, wv.query_id
                ));
            }
        }
    }

    // Fallback: treat input as raw invite hash
    import_invite_hash_impl(&acc, link).await
}

async fn import_chat_invite(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let hash = require_str(args, "hash")?;
    import_invite_hash_impl(&acc, hash).await
}

async fn get_recent_actions(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let channel = peer
        .to_input_channel()
        .map_err(|_| "get_recent_actions requires a supergroup or channel".to_string())?;
    let limit = arg_i32(args, "limit").unwrap_or(50).clamp(1, 100);

    let res = acc
        .client
        .invoke(&tl::functions::channels::GetAdminLog {
            channel,
            q: String::new(),
            events_filter: None,
            admins: None,
            max_id: 0,
            min_id: 0,
            limit,
        })
        .await
        .map_err(|e| format!("channels.getAdminLog failed: {e}"))?;

    let tl::enums::channels::AdminLogResults::Results(log) = res;
    acc.remember_users_and_chats(&log.users, &log.chats).await;
    let names = build_user_name_map(&log.users);

    if log.events.is_empty() {
        return Ok(format!(
            "No recent admin actions in {} ({}).",
            peer.title, peer.id
        ));
    }
    let mut lines = Vec::with_capacity(log.events.len());
    for ev_enum in &log.events {
        let tl::enums::ChannelAdminLogEvent::Event(ev) = ev_enum;
        let actor = names
            .get(&ev.user_id)
            .cloned()
            .unwrap_or_else(|| ev.user_id.to_string());
        lines.push(format!(
            "- [event_id={}] {} ({}) by {actor} ({}): {:?}",
            ev.id,
            format_unix_iso(ev.date as i64),
            ev.date,
            ev.user_id,
            ev.action
        ));
    }
    Ok(format!(
        "Recent admin actions in {} ({}) [count={}]:\n{}",
        peer.title,
        peer.id,
        lines.len(),
        lines.join("\n")
    ))
}

async fn subscribe_public_channel(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let target = require_arg_either(args, "channel", "chat_id")?;
    let peer = acc.resolve_peer(target).await?;
    let channel = peer
        .to_input_channel()
        .map_err(|_| "target is not a channel or supergroup".to_string())?;

    let res = acc
        .client
        .invoke(&tl::functions::channels::JoinChannel { channel })
        .await
        .map_err(|e| format!("channels.joinChannel failed: {e}"))?;

    match res {
        tl::enums::messages::ChatInviteJoinResult::Ok(ok) => {
            remember_updates_peers(&acc, &ok.updates).await;
            Ok(format!("Subscribed to {} ({}).", peer.title, peer.id))
        }
        tl::enums::messages::ChatInviteJoinResult::WebView(wv) => {
            acc.remember_users_and_chats(&wv.users, &[]).await;
            Ok(format!(
                "Subscribing to {} ({}) requires webview verification (bot_id={}, query_id={}).",
                peer.title, peer.id, wv.bot_id, wv.query_id
            ))
        }
    }
}

async fn list_topics(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let limit = arg_i32(args, "limit").unwrap_or(200).clamp(1, 200);
    let offset_topic = arg_i32(args, "offset_topic").unwrap_or(0);
    let search_query = arg_str(args, "search_query")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);

    let res = acc
        .client
        .invoke(&tl::functions::messages::GetForumTopics {
            peer: peer.to_input_peer(),
            q: search_query,
            offset_date: 0,
            offset_id: 0,
            offset_topic,
            limit,
        })
        .await
        .map_err(|e| format!("messages.getForumTopics failed: {e}"))?;

    let tl::enums::messages::ForumTopics::Topics(ft) = res;
    acc.remember_users_and_chats(&ft.users, &ft.chats).await;

    let mut lines = Vec::new();
    for t in &ft.topics {
        match t {
            tl::enums::ForumTopic::Topic(topic) => {
                lines.push(format!(
                    "- [topic_id={}] {:?} (top_msg={}, unread={}, pinned={}, closed={}, date={})",
                    topic.id,
                    topic.title,
                    topic.top_message,
                    topic.unread_count,
                    topic.pinned,
                    topic.closed,
                    format_unix_iso(topic.date as i64)
                ));
            }
            tl::enums::ForumTopic::Deleted(d) => {
                lines.push(format!("- [topic_id={}] (deleted)", d.id));
            }
        }
    }
    if lines.is_empty() {
        return Ok(format!(
            "No forum topics found in {} ({}).",
            peer.title, peer.id
        ));
    }
    Ok(format!(
        "Forum topics in {} ({}) [total={}, shown={}]:\n{}",
        peer.title,
        peer.id,
        ft.count,
        lines.len(),
        lines.join("\n")
    ))
}

async fn enable_forum_topics(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let channel = peer
        .to_input_channel()
        .map_err(|_| "enable_forum_topics requires a supergroup".to_string())?;
    let tabs = arg_bool(args, "tabs", true);

    let updates = acc
        .client
        .invoke(&tl::functions::channels::ToggleForum {
            channel,
            enabled: true,
            tabs,
            sidebar: false,
        })
        .await
        .map_err(|e| format!("channels.toggleForum failed: {e}"))?;

    remember_updates_peers(&acc, &updates).await;
    Ok(format!(
        "Enabled forum topics for {} ({}) (tabs={tabs}).",
        peer.title, peer.id
    ))
}

async fn create_forum_topic(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let title = require_str(args, "title")?.trim();
    if title.is_empty() {
        return Err("title must not be empty".to_string());
    }
    let icon_color = arg_i32(args, "icon_color");
    let icon_emoji_id = arg_i64(args, "icon_emoji_id");

    let updates = acc
        .client
        .invoke(&tl::functions::messages::CreateForumTopic {
            title_missing: false,
            peer: peer.to_input_peer(),
            title: title.to_string(),
            icon_color,
            icon_emoji_id,
            random_id: rand_i64(),
            send_as: None,
        })
        .await
        .map_err(|e| format!("messages.createForumTopic failed: {e}"))?;

    remember_updates_peers(&acc, &updates).await;

    let mut topic_id: Option<i32> = None;
    let upd_list = match &updates {
        tl::enums::Updates::Updates(u) => &u.updates[..],
        tl::enums::Updates::Combined(u) => &u.updates[..],
        _ => &[],
    };
    for upd in upd_list {
        match upd {
            tl::enums::Update::MessageId(m) => {
                topic_id = Some(m.id);
                break;
            }
            tl::enums::Update::NewChannelMessage(m) => {
                let id = match &m.message {
                    tl::enums::Message::Service(s) => s.id,
                    tl::enums::Message::Message(x) => x.id,
                    tl::enums::Message::Empty(e) => e.id,
                };
                topic_id = Some(id);
                break;
            }
            _ => {}
        }
    }

    Ok(format!(
        "Created forum topic '{title}' in {} ({}). topic_id={topic_id:?}",
        peer.title, peer.id
    ))
}
