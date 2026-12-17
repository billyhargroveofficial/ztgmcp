use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use grammers_tl_types as tl;
use serde_json::{Value, json};

use crate::context::{
    AccountHandle, AppContext, PeerKind, ToolResult, arg_bool, arg_i32, arg_i64, arg_str,
    marked_channel_id, marked_chat_id,
};

pub async fn dispatch(ctx: &Arc<AppContext>, name: &str, args: &Value) -> Option<ToolResult> {
    match name {
        "get_chats" => Some(get_chats(ctx, args).await),
        "list_chats" => Some(list_chats(ctx, args).await),
        "get_chat" => Some(get_chat(ctx, args).await),
        "search_public_chats" => Some(search_public_chats(ctx, args).await),
        "resolve_username" => Some(resolve_username(ctx, args).await),
        "get_full_chat" => Some(get_full_chat(ctx, args).await),
        "mute_chat" => Some(mute_chat(ctx, args).await),
        "unmute_chat" => Some(unmute_chat(ctx, args).await),
        "archive_chat" => Some(archive_chat(ctx, args).await),
        "unarchive_chat" => Some(unarchive_chat(ctx, args).await),
        "get_common_chats" => Some(get_common_chats(ctx, args).await),
        _ => None,
    }
}

fn peer_id_from_tl(peer: &tl::enums::Peer) -> i64 {
    match peer {
        tl::enums::Peer::User(u) => u.user_id,
        tl::enums::Peer::Chat(c) => marked_chat_id(c.chat_id),
        tl::enums::Peer::Channel(ch) => marked_channel_id(ch.channel_id),
    }
}

fn now_unix_i32() -> i32 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs().min(i32::MAX as u64) as i32)
        .unwrap_or(0)
}

fn is_muted(settings: &tl::enums::PeerNotifySettings, now: i32) -> bool {
    let tl::enums::PeerNotifySettings::Settings(s) = settings;
    if s.silent == Some(true) {
        return true;
    }
    s.mute_until.is_some_and(|until| until > now)
}

struct DialogEntry {
    id: i64,
    kind: &'static str,
    title: String,
    username: Option<String>,
    unread_count: i32,
    unread_mark: bool,
    muted: bool,
    archived: bool,
    pinned: bool,
    folder_id: Option<i32>,
}

async fn fetch_dialogs(
    acct: &AccountHandle,
    folder_id: Option<i32>,
    limit: i32,
) -> Result<Vec<DialogEntry>, String> {
    let res = acct
        .client
        .invoke(&tl::functions::messages::GetDialogs {
            exclude_pinned: false,
            folder_id,
            offset_date: 0,
            offset_id: 0,
            offset_peer: tl::enums::InputPeer::Empty,
            limit: limit.clamp(1, 500),
            hash: 0,
        })
        .await
        .map_err(|e| format!("messages.getDialogs failed: {e}"))?;

    let (dialogs, users, chats) = match res {
        tl::enums::messages::Dialogs::Dialogs(d) => (d.dialogs, d.users, d.chats),
        tl::enums::messages::Dialogs::Slice(d) => (d.dialogs, d.users, d.chats),
        tl::enums::messages::Dialogs::NotModified(_) => (Vec::new(), Vec::new(), Vec::new()),
    };

    acct.remember_users_and_chats(&users, &chats).await;

    let mut user_map: HashMap<i64, (String, Option<String>)> = HashMap::new();
    for u in &users {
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
            user_map.insert(u.id, (name, u.username.clone()));
        }
    }

    let mut chat_map: HashMap<i64, (&'static str, String, Option<String>)> = HashMap::new();
    for c in &chats {
        match c {
            tl::enums::Chat::Chat(c) => {
                chat_map.insert(marked_chat_id(c.id), ("group", c.title.clone(), None));
            }
            tl::enums::Chat::Channel(ch) => {
                let kind = if ch.megagroup { "group" } else { "channel" };
                chat_map.insert(
                    marked_channel_id(ch.id),
                    (kind, ch.title.clone(), ch.username.clone()),
                );
            }
            _ => {}
        }
    }

    let now = now_unix_i32();
    let mut entries = Vec::with_capacity(dialogs.len());
    for d in dialogs {
        let tl::enums::Dialog::Dialog(d) = d else {
            continue;
        };
        let id = peer_id_from_tl(&d.peer);
        let (kind, title, username) = match &d.peer {
            tl::enums::Peer::User(_) => {
                let (name, uname) = user_map
                    .get(&id)
                    .cloned()
                    .unwrap_or_else(|| (id.to_string(), None));
                ("user", name, uname)
            }
            tl::enums::Peer::Chat(_) | tl::enums::Peer::Channel(_) => chat_map
                .get(&id)
                .cloned()
                .unwrap_or(("group", id.to_string(), None)),
        };

        entries.push(DialogEntry {
            id,
            kind,
            title,
            username,
            unread_count: d.unread_count,
            unread_mark: d.unread_mark,
            muted: is_muted(&d.notify_settings, now),
            archived: d.folder_id == Some(1),
            pinned: d.pinned,
            folder_id: d.folder_id,
        });
    }

    Ok(entries)
}

async fn get_chats(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let page = arg_i32(args, "page").unwrap_or(1).max(1) as usize;
    let page_size = arg_i32(args, "page_size").unwrap_or(20).clamp(1, 200) as usize;
    let fetch_limit = (page * page_size).min(500) as i32;

    let dialogs = fetch_dialogs(&acct, None, fetch_limit).await?;
    let start = (page - 1) * page_size;
    let slice = if start < dialogs.len() {
        &dialogs[start..(start + page_size).min(dialogs.len())]
    } else {
        &[]
    };

    let items: Vec<Value> = slice
        .iter()
        .map(|d| {
            json!({
                "id": d.id,
                "type": d.kind,
                "title": d.title,
                "username": d.username,
                "unread_count": d.unread_count,
            })
        })
        .collect();

    Ok(serde_json::to_string_pretty(&json!({
        "page": page,
        "page_size": page_size,
        "count": items.len(),
        "chats": items,
    }))
    .unwrap_or_else(|_| "{}".into()))
}

async fn fetch_about_for_id(acct: &AccountHandle, id: i64) -> Option<String> {
    let peer = acct.peers_by_id.read().await.get(&id).cloned()?;
    match peer.kind {
        PeerKind::User => {
            let input_user = peer.to_input_user().ok()?;
            let tl::enums::users::UserFull::Full(uf) = acct
                .client
                .invoke(&tl::functions::users::GetFullUser { id: input_user })
                .await
                .ok()?;
            let tl::enums::UserFull::Full(full) = uf.full_user;
            full.about
        }
        PeerKind::Chat => {
            let tl::enums::messages::ChatFull::Full(cf) = acct
                .client
                .invoke(&tl::functions::messages::GetFullChat {
                    chat_id: peer.id.abs(),
                })
                .await
                .ok()?;
            match cf.full_chat {
                tl::enums::ChatFull::Full(c) => Some(c.about),
                tl::enums::ChatFull::ChannelFull(c) => Some(c.about),
                tl::enums::ChatFull::CommunityFull(c) => Some(c.about),
            }
        }
        PeerKind::Channel => {
            let input_channel = peer.to_input_channel().ok()?;
            let tl::enums::messages::ChatFull::Full(cf) = acct
                .client
                .invoke(&tl::functions::channels::GetFullChannel {
                    channel: input_channel,
                })
                .await
                .ok()?;
            match cf.full_chat {
                tl::enums::ChatFull::Full(c) => Some(c.about),
                tl::enums::ChatFull::ChannelFull(c) => Some(c.about),
                tl::enums::ChatFull::CommunityFull(c) => Some(c.about),
            }
        }
    }
}

async fn list_chats(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let chat_type = arg_str(args, "chat_type")
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());
    let limit = arg_i32(args, "limit").unwrap_or(20).clamp(1, 500);
    let unread_only = arg_bool(args, "unread_only", false);
    let unmuted_only = arg_bool(args, "unmuted_only", false);
    let archived = args.get("archived").and_then(|v| v.as_bool());
    let with_about = arg_bool(args, "with_about", false);

    let folder_filter = match archived {
        Some(true) => Some(1),
        Some(false) => Some(0),
        None => None,
    };

    let dialogs = fetch_dialogs(&acct, folder_filter, limit).await?;
    let mut items = Vec::new();
    for d in dialogs {
        if let Some(ref filter) = chat_type {
            let matches_type = match filter.as_str() {
                "user" | "private" => d.kind == "user",
                "group" | "supergroup" => d.kind == "group",
                "channel" => d.kind == "channel",
                _ => true,
            };
            if !matches_type {
                continue;
            }
        }
        if unread_only && d.unread_count == 0 && !d.unread_mark {
            continue;
        }
        if unmuted_only && d.muted {
            continue;
        }
        if let Some(want_arch) = archived {
            if d.archived != want_arch {
                continue;
            }
        }

        let mut obj = json!({
            "id": d.id,
            "type": d.kind,
            "title": d.title,
            "name": d.title,
            "username": d.username,
            "unread_count": d.unread_count,
            "muted": d.muted,
            "archived": d.archived,
            "pinned": d.pinned,
            "folder_id": d.folder_id,
        });
        if with_about {
            if let Some(about) = fetch_about_for_id(&acct, d.id).await {
                obj["about"] = json!(about);
            }
        }
        items.push(obj);
    }

    Ok(serde_json::to_string_pretty(&items).unwrap_or_else(|_| "[]".into()))
}

async fn get_chat(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let raw_id = args
        .get("chat_id")
        .ok_or_else(|| "chat_id is required".to_string())?;
    let peer = acct.resolve_peer(raw_id).await?;

    let last_message = match acct
        .client
        .invoke(&tl::functions::messages::GetHistory {
            peer: peer.to_input_peer(),
            offset_id: 0,
            offset_date: 0,
            add_offset: 0,
            limit: 1,
            max_id: 0,
            min_id: 0,
            hash: 0,
        })
        .await
    {
        Ok(res) => {
            let msgs = match res {
                tl::enums::messages::Messages::Messages(m) => m.messages,
                tl::enums::messages::Messages::Slice(m) => m.messages,
                tl::enums::messages::Messages::ChannelMessages(m) => m.messages,
                tl::enums::messages::Messages::NotModified(_) => Vec::new(),
            };
            msgs.into_iter().next().and_then(|m| match m {
                tl::enums::Message::Message(m) => Some(json!({
                    "id": m.id,
                    "date": m.date,
                    "text": m.message,
                    "out": m.out,
                })),
                _ => None,
            })
        }
        Err(_) => None,
    };

    let kind_str = match peer.kind {
        PeerKind::User => "user",
        PeerKind::Chat => "group",
        PeerKind::Channel => "channel",
    };

    Ok(serde_json::to_string_pretty(&json!({
        "id": peer.id,
        "type": kind_str,
        "title": peer.title,
        "name": peer.title,
        "username": peer.username,
        "last_message": last_message,
    }))
    .unwrap_or_else(|_| "{}".into()))
}

async fn search_public_chats(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let query = arg_str(args, "query")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "query is required".to_string())?;
    let limit = arg_i32(args, "limit").unwrap_or(20).clamp(1, 100);

    let tl::enums::contacts::Found::Found(found) = acct
        .client
        .invoke(&tl::functions::contacts::Search {
            broadcasts: false,
            bots: false,
            q: query.to_string(),
            limit,
        })
        .await
        .map_err(|e| format!("contacts.search failed: {e}"))?;

    acct.remember_users_and_chats(&found.users, &found.chats)
        .await;

    let mut out = Vec::new();
    for c in &found.chats {
        match c {
            tl::enums::Chat::Chat(c) => out.push(json!({
                "id": marked_chat_id(c.id),
                "type": "group",
                "title": c.title,
            })),
            tl::enums::Chat::Channel(ch) => out.push(json!({
                "id": marked_channel_id(ch.id),
                "type": if ch.megagroup { "supergroup" } else { "channel" },
                "title": ch.title,
                "username": ch.username,
                "participants_count": ch.participants_count,
            })),
            _ => {}
        }
    }
    for u in &found.users {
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
            out.push(json!({
                "id": u.id,
                "type": if u.bot { "bot" } else { "user" },
                "title": name,
                "username": u.username,
            }));
        }
    }
    Ok(serde_json::to_string_pretty(&out).unwrap_or_else(|_| "[]".into()))
}

async fn resolve_username(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let raw_username = arg_str(args, "username")
        .map(str::trim)
        .map(|s| s.trim_start_matches('@'))
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "username is required".to_string())?;

    let tl::enums::contacts::ResolvedPeer::Peer(rp) = acct
        .client
        .invoke(&tl::functions::contacts::ResolveUsername {
            username: raw_username.to_string(),
            referer: None,
        })
        .await
        .map_err(|e| format!("contacts.resolveUsername(@{raw_username}) failed: {e}"))?;

    acct.remember_users_and_chats(&rp.users, &rp.chats).await;
    let id = peer_id_from_tl(&rp.peer);
    let kind = match rp.peer {
        tl::enums::Peer::User(_) => "user",
        tl::enums::Peer::Chat(_) => "group",
        tl::enums::Peer::Channel(_) => "channel",
    };
    let cached = acct.peers_by_id.read().await.get(&id).cloned();

    Ok(serde_json::to_string_pretty(&json!({
        "id": id,
        "type": kind,
        "username": cached.as_ref().and_then(|p| p.username.clone()).unwrap_or_else(|| raw_username.to_string()),
        "title": cached.map(|p| p.title).unwrap_or_default(),
    }))
    .unwrap_or_else(|_| "{}".into()))
}

async fn get_full_chat(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let raw_id = args
        .get("chat_id")
        .ok_or_else(|| "chat_id is required".to_string())?;
    let peer = acct.resolve_peer(raw_id).await?;

    match peer.kind {
        PeerKind::Channel => {
            let input_channel = peer.to_input_channel()?;
            let tl::enums::messages::ChatFull::Full(cf) = acct
                .client
                .invoke(&tl::functions::channels::GetFullChannel {
                    channel: input_channel,
                })
                .await
                .map_err(|e| format!("channels.getFullChannel failed: {e}"))?;
            acct.remember_users_and_chats(&cf.users, &cf.chats).await;

            match cf.full_chat {
                tl::enums::ChatFull::ChannelFull(full) => Ok(serde_json::to_string_pretty(&json!({
                    "id": peer.id,
                    "type": "channel",
                    "title": peer.title,
                    "username": peer.username,
                    "about": full.about,
                    "participants_count": full.participants_count,
                    "admins_count": full.admins_count,
                    "online_count": full.online_count,
                    "pinned_msg_id": full.pinned_msg_id,
                    "linked_chat_id": full.linked_chat_id,
                    "slowmode_seconds": full.slowmode_seconds,
                    "folder_id": full.folder_id,
                }))
                .unwrap_or_else(|_| "{}".into())),
                tl::enums::ChatFull::Full(full) => Ok(serde_json::to_string_pretty(&json!({
                    "id": peer.id,
                    "type": "group",
                    "title": peer.title,
                    "about": full.about,
                    "pinned_msg_id": full.pinned_msg_id,
                    "folder_id": full.folder_id,
                }))
                .unwrap_or_else(|_| "{}".into())),
                tl::enums::ChatFull::CommunityFull(full) => {
                    Ok(serde_json::to_string_pretty(&json!({
                        "id": peer.id,
                        "type": "community",
                        "title": peer.title,
                        "about": full.about,
                    }))
                    .unwrap_or_else(|_| "{}".into()))
                }
            }
        }
        PeerKind::Chat => {
            let tl::enums::messages::ChatFull::Full(cf) = acct
                .client
                .invoke(&tl::functions::messages::GetFullChat {
                    chat_id: peer.id.abs(),
                })
                .await
                .map_err(|e| format!("messages.getFullChat failed: {e}"))?;
            acct.remember_users_and_chats(&cf.users, &cf.chats).await;

            match cf.full_chat {
                tl::enums::ChatFull::Full(full) => Ok(serde_json::to_string_pretty(&json!({
                    "id": peer.id,
                    "type": "group",
                    "title": peer.title,
                    "about": full.about,
                    "pinned_msg_id": full.pinned_msg_id,
                    "folder_id": full.folder_id,
                }))
                .unwrap_or_else(|_| "{}".into())),
                tl::enums::ChatFull::ChannelFull(full) => Ok(serde_json::to_string_pretty(&json!({
                    "id": peer.id,
                    "type": "channel",
                    "title": peer.title,
                    "about": full.about,
                    "participants_count": full.participants_count,
                }))
                .unwrap_or_else(|_| "{}".into())),
                tl::enums::ChatFull::CommunityFull(full) => {
                    Ok(serde_json::to_string_pretty(&json!({
                        "id": peer.id,
                        "type": "community",
                        "title": peer.title,
                        "about": full.about,
                    }))
                    .unwrap_or_else(|_| "{}".into()))
                }
            }
        }
        PeerKind::User => {
            let input_user = peer.to_input_user()?;
            let tl::enums::users::UserFull::Full(uf) = acct
                .client
                .invoke(&tl::functions::users::GetFullUser { id: input_user })
                .await
                .map_err(|e| format!("users.getFullUser failed: {e}"))?;
            acct.remember_users_and_chats(&uf.users, &uf.chats).await;
            let tl::enums::UserFull::Full(full) = uf.full_user;
            Ok(serde_json::to_string_pretty(&json!({
                "id": peer.id,
                "type": "user",
                "title": peer.title,
                "username": peer.username,
                "about": full.about,
                "common_chats_count": full.common_chats_count,
                "folder_id": full.folder_id,
            }))
            .unwrap_or_else(|_| "{}".into()))
        }
    }
}

async fn update_mute(ctx: &Arc<AppContext>, args: &Value, mute: bool) -> ToolResult {
    let acct = ctx.account(args)?;
    let raw_id = args
        .get("chat_id")
        .ok_or_else(|| "chat_id is required".to_string())?;
    let peer = acct.resolve_peer(raw_id).await?;

    let settings = tl::enums::InputPeerNotifySettings::Settings(
        tl::types::InputPeerNotifySettings {
            show_previews: None,
            silent: Some(mute),
            mute_until: Some(if mute { i32::MAX } else { 0 }),
            sound: None,
            stories_muted: None,
            stories_hide_sender: None,
            stories_sound: None,
        },
    );

    acct.client
        .invoke(&tl::functions::account::UpdateNotifySettings {
            peer: tl::enums::InputNotifyPeer::Peer(tl::types::InputNotifyPeer {
                peer: peer.to_input_peer(),
            }),
            settings,
        })
        .await
        .map_err(|e| format!("account.updateNotifySettings failed: {e}"))?;

    let action = if mute { "Muted" } else { "Unmuted" };
    Ok(format!("{action} chat {} (id: {})", peer.title, peer.id))
}

async fn mute_chat(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    update_mute(ctx, args, true).await
}

async fn unmute_chat(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    update_mute(ctx, args, false).await
}

async fn set_archive(ctx: &Arc<AppContext>, args: &Value, archive: bool) -> ToolResult {
    let acct = ctx.account(args)?;
    let raw_id = args
        .get("chat_id")
        .ok_or_else(|| "chat_id is required".to_string())?;
    let peer = acct.resolve_peer(raw_id).await?;

    acct.client
        .invoke(&tl::functions::folders::EditPeerFolders {
            folder_peers: vec![tl::enums::InputFolderPeer::Peer(tl::types::InputFolderPeer {
                peer: peer.to_input_peer(),
                folder_id: if archive { 1 } else { 0 },
            })],
        })
        .await
        .map_err(|e| format!("folders.editPeerFolders failed: {e}"))?;

    let action = if archive { "Archived" } else { "Unarchived" };
    Ok(format!("{action} chat {} (id: {})", peer.title, peer.id))
}

async fn archive_chat(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    set_archive(ctx, args, true).await
}

async fn unarchive_chat(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    set_archive(ctx, args, false).await
}

async fn get_common_chats(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let raw_user = args
        .get("user_id")
        .ok_or_else(|| "user_id is required".to_string())?;
    let limit = arg_i32(args, "limit").unwrap_or(100).clamp(1, 100);
    let max_id = arg_i64(args, "max_id").unwrap_or(0);

    let peer = acct.resolve_peer(raw_user).await?;
    let input_user = peer.to_input_user()?;

    let res = acct
        .client
        .invoke(&tl::functions::messages::GetCommonChats {
            user_id: input_user,
            max_id,
            limit,
        })
        .await
        .map_err(|e| format!("messages.getCommonChats failed: {e}"))?;

    let chats = match res {
        tl::enums::messages::Chats::Chats(c) => c.chats,
        tl::enums::messages::Chats::Slice(c) => c.chats,
    };
    acct.remember_users_and_chats(&[], &chats).await;

    let mut out = Vec::new();
    for c in &chats {
        match c {
            tl::enums::Chat::Chat(c) => out.push(json!({
                "id": marked_chat_id(c.id),
                "type": "group",
                "title": c.title,
            })),
            tl::enums::Chat::Channel(ch) => out.push(json!({
                "id": marked_channel_id(ch.id),
                "type": if ch.megagroup { "supergroup" } else { "channel" },
                "title": ch.title,
                "username": ch.username,
            })),
            _ => {}
        }
    }

    Ok(serde_json::to_string_pretty(&out).unwrap_or_else(|_| "[]".into()))
}
