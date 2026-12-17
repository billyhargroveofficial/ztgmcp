use std::sync::Arc;

use grammers_tl_types as tl;
use serde_json::{Value, json};

use crate::context::{
    AccountHandle, AppContext, ToolResult, arg_str, marked_channel_id, marked_chat_id, rand_i64,
};

pub async fn dispatch(ctx: &Arc<AppContext>, name: &str, args: &Value) -> Option<ToolResult> {
    match name {
        "list_contacts" => Some(list_contacts(ctx, args).await),
        "search_contacts" => Some(search_contacts(ctx, args).await),
        "get_contact_ids" => Some(get_contact_ids(ctx, args).await),
        "get_direct_chat_by_contact" => Some(get_direct_chat_by_contact(ctx, args).await),
        "get_contact_chats" => Some(get_contact_chats(ctx, args).await),
        "get_last_interaction" => Some(get_last_interaction(ctx, args).await),
        "add_contact" => Some(add_contact(ctx, args).await),
        "delete_contact" => Some(delete_contact(ctx, args).await),
        "block_user" => Some(block_user(ctx, args).await),
        "unblock_user" => Some(unblock_user(ctx, args).await),
        "import_contacts" => Some(import_contacts(ctx, args).await),
        "export_contacts" => Some(export_contacts(ctx, args).await),
        "get_blocked_users" => Some(get_blocked_users(ctx, args).await),
        "send_contact" => Some(send_contact(ctx, args).await),
        _ => None,
    }
}

fn user_full_name(u: &tl::types::User) -> String {
    let mut name = u.first_name.clone().unwrap_or_default();
    if let Some(last) = &u.last_name {
        if !last.is_empty() {
            if !name.is_empty() {
                name.push(' ');
            }
            name.push_str(last);
        }
    }
    name
}

fn user_to_json(u: &tl::types::User) -> Value {
    json!({
        "id": u.id,
        "name": user_full_name(u),
        "first_name": u.first_name,
        "last_name": u.last_name,
        "username": u.username,
        "phone": u.phone,
        "bot": u.bot,
    })
}

async fn fetch_contacts(acct: &AccountHandle) -> Result<Vec<tl::types::User>, String> {
    let res = acct
        .client
        .invoke(&tl::functions::contacts::GetContacts { hash: 0 })
        .await
        .map_err(|e| format!("contacts.getContacts failed: {e}"))?;
    match res {
        tl::enums::contacts::Contacts::Contacts(c) => {
            acct.remember_users_and_chats(&c.users, &[]).await;
            let users = c
                .users
                .into_iter()
                .filter_map(|u| match u {
                    tl::enums::User::User(u) => Some(u),
                    _ => None,
                })
                .collect();
            Ok(users)
        }
        tl::enums::contacts::Contacts::NotModified => Ok(Vec::new()),
    }
}

async fn list_contacts(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let users = fetch_contacts(&acct).await?;
    let items: Vec<Value> = users.iter().map(user_to_json).collect();
    Ok(serde_json::to_string_pretty(&items).unwrap_or_else(|_| "[]".into()))
}

async fn search_contacts(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let query = arg_str(args, "query")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "query is required".to_string())?;

    let tl::enums::contacts::Found::Found(found) = acct
        .client
        .invoke(&tl::functions::contacts::Search {
            broadcasts: false,
            bots: false,
            q: query.to_string(),
            limit: 50,
        })
        .await
        .map_err(|e| format!("contacts.search failed: {e}"))?;

    acct.remember_users_and_chats(&found.users, &found.chats)
        .await;

    let mut out = Vec::new();
    for u in &found.users {
        if let tl::enums::User::User(u) = u {
            out.push(json!({
                "id": u.id,
                "type": if u.bot { "bot" } else { "user" },
                "name": user_full_name(u),
                "username": u.username,
                "phone": u.phone,
            }));
        }
    }
    for c in &found.chats {
        match c {
            tl::enums::Chat::Chat(c) => out.push(json!({
                "id": marked_chat_id(c.id),
                "type": "group",
                "name": c.title,
            })),
            tl::enums::Chat::Channel(ch) => out.push(json!({
                "id": marked_channel_id(ch.id),
                "type": if ch.megagroup { "supergroup" } else { "channel" },
                "name": ch.title,
                "username": ch.username,
            })),
            _ => {}
        }
    }
    Ok(serde_json::to_string_pretty(&out).unwrap_or_else(|_| "[]".into()))
}

async fn get_contact_ids(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let users = fetch_contacts(&acct).await?;
    let ids: Vec<i64> = users.into_iter().map(|u| u.id).collect();
    Ok(serde_json::to_string(&ids).unwrap_or_else(|_| "[]".into()))
}

async fn get_direct_chat_by_contact(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let query = arg_str(args, "contact_query")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "contact_query is required".to_string())?;
    let q_lower = query.trim_start_matches('@').to_ascii_lowercase();

    let users = fetch_contacts(&acct).await?;
    let mut matches: Vec<Value> = users
        .iter()
        .filter(|u| {
            let full = user_full_name(u).to_ascii_lowercase();
            let uname = u.username.as_deref().unwrap_or("").to_ascii_lowercase();
            let phone = u.phone.as_deref().unwrap_or("").to_ascii_lowercase();
            full.contains(&q_lower) || uname.contains(&q_lower) || phone.contains(&q_lower)
        })
        .map(|u| {
            json!({
                "chat_id": u.id,
                "contact": user_full_name(u),
                "username": u.username,
                "phone": u.phone,
            })
        })
        .collect();

    if matches.is_empty() {
        let tl::enums::contacts::Found::Found(found) = acct
            .client
            .invoke(&tl::functions::contacts::Search {
                broadcasts: false,
                bots: false,
                q: query.to_string(),
                limit: 20,
            })
            .await
            .map_err(|e| format!("contacts.search failed: {e}"))?;
        acct.remember_users_and_chats(&found.users, &found.chats)
            .await;
        for u in &found.users {
            if let tl::enums::User::User(u) = u {
                matches.push(json!({
                    "chat_id": u.id,
                    "contact": user_full_name(u),
                    "username": u.username,
                    "phone": u.phone,
                }));
            }
        }
    }

    if matches.is_empty() {
        return Ok(format!("No direct chat found matching '{query}'"));
    }
    Ok(serde_json::to_string_pretty(&matches).unwrap_or_else(|_| "[]".into()))
}

async fn get_contact_chats(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let raw_id = args
        .get("contact_id")
        .ok_or_else(|| "contact_id is required".to_string())?;
    let peer = acct.resolve_peer(raw_id).await?;
    let input_user = peer.to_input_user()?;

    let res = acct
        .client
        .invoke(&tl::functions::messages::GetCommonChats {
            user_id: input_user,
            max_id: 0,
            limit: 100,
        })
        .await
        .map_err(|e| format!("messages.getCommonChats failed: {e}"))?;

    let chats = match res {
        tl::enums::messages::Chats::Chats(c) => c.chats,
        tl::enums::messages::Chats::Slice(c) => c.chats,
    };
    acct.remember_users_and_chats(&[], &chats).await;

    let mut out = vec![json!({
        "id": peer.id,
        "type": "direct",
        "title": peer.title,
        "contact_name": peer.title,
        "username": peer.username,
    })];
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

async fn get_last_interaction(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let raw_id = args
        .get("contact_id")
        .ok_or_else(|| "contact_id is required".to_string())?;
    let peer = acct.resolve_peer(raw_id).await?;

    let res = acct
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
        .map_err(|e| format!("messages.getHistory failed: {e}"))?;

    let (messages, users, chats) = match res {
        tl::enums::messages::Messages::Messages(m) => (m.messages, m.users, m.chats),
        tl::enums::messages::Messages::Slice(m) => (m.messages, m.users, m.chats),
        tl::enums::messages::Messages::ChannelMessages(m) => (m.messages, m.users, m.chats),
        tl::enums::messages::Messages::NotModified(_) => (Vec::new(), Vec::new(), Vec::new()),
    };
    acct.remember_users_and_chats(&users, &chats).await;

    let Some(msg) = messages.into_iter().next() else {
        return Ok(format!("No messages found with {}", peer.title));
    };

    match msg {
        tl::enums::Message::Message(m) => {
            let out = json!({
                "chat_id": peer.id,
                "message_id": m.id,
                "date": m.date,
                "from": if m.out { "me".to_string() } else { peer.title.clone() },
                "out": m.out,
                "text": m.message,
            });
            Ok(serde_json::to_string_pretty(&out).unwrap_or_else(|_| "{}".into()))
        }
        tl::enums::Message::Service(m) => {
            let out = json!({
                "chat_id": peer.id,
                "message_id": m.id,
                "date": m.date,
                "service": true,
            });
            Ok(serde_json::to_string_pretty(&out).unwrap_or_else(|_| "{}".into()))
        }
        tl::enums::Message::Empty(_) => Ok(format!("No messages found with {}", peer.title)),
    }
}

async fn add_contact(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let phone = arg_str(args, "phone").map(str::trim).filter(|s| !s.is_empty());
    let username = arg_str(args, "username")
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let first_name = arg_str(args, "first_name").unwrap_or("").trim().to_string();
    let last_name = arg_str(args, "last_name").unwrap_or("").trim().to_string();

    if let Some(uname) = username {
        let peer = acct.resolve_peer(&Value::String(uname.to_string())).await?;
        let input_user = peer.to_input_user()?;
        let effective_first = if first_name.is_empty() {
            peer.title.clone()
        } else {
            first_name
        };
        acct.client
            .invoke(&tl::functions::contacts::AddContact {
                add_phone_privacy_exception: false,
                id: input_user,
                first_name: effective_first.clone(),
                last_name: last_name.clone(),
                phone: phone.unwrap_or("").to_string(),
                note: None,
            })
            .await
            .map_err(|e| format!("contacts.addContact failed: {e}"))?;
        return Ok(format!(
            "Added contact {} (id: {})",
            effective_first, peer.id
        ));
    }

    if let Some(phone) = phone {
        let contact = tl::enums::InputContact::InputPhoneContact(tl::types::InputPhoneContact {
            client_id: rand_i64(),
            phone: phone.to_string(),
            first_name: first_name.clone(),
            last_name: last_name.clone(),
            note: None,
        });
        let tl::enums::contacts::ImportedContacts::Contacts(imported) = acct
            .client
            .invoke(&tl::functions::contacts::ImportContacts {
                contacts: vec![contact],
            })
            .await
            .map_err(|e| format!("contacts.importContacts failed: {e}"))?;
        acct.remember_users_and_chats(&imported.users, &[]).await;
        return Ok(json!({
            "imported": imported.imported.len(),
            "retry_contacts": imported.retry_contacts,
            "users": imported.users.iter().filter_map(|u| match u {
                tl::enums::User::User(u) => Some(user_to_json(u)),
                _ => None,
            }).collect::<Vec<_>>(),
        })
        .to_string());
    }

    Err("Either phone or username must be provided".to_string())
}

async fn delete_contact(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let raw_id = args
        .get("user_id")
        .ok_or_else(|| "user_id is required".to_string())?;
    let peer = acct.resolve_peer(raw_id).await?;
    let input_user = peer.to_input_user()?;

    acct.client
        .invoke(&tl::functions::contacts::DeleteContacts {
            id: vec![input_user],
        })
        .await
        .map_err(|e| format!("contacts.deleteContacts failed: {e}"))?;
    Ok(format!("Deleted contact {} (id: {})", peer.title, peer.id))
}

async fn block_user(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let raw_id = args
        .get("user_id")
        .ok_or_else(|| "user_id is required".to_string())?;
    let peer = acct.resolve_peer(raw_id).await?;

    acct.client
        .invoke(&tl::functions::contacts::Block {
            my_stories_from: false,
            id: peer.to_input_peer(),
        })
        .await
        .map_err(|e| format!("contacts.block failed: {e}"))?;
    Ok(format!("Blocked user {} (id: {})", peer.title, peer.id))
}

async fn unblock_user(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let raw_id = args
        .get("user_id")
        .ok_or_else(|| "user_id is required".to_string())?;
    let peer = acct.resolve_peer(raw_id).await?;

    acct.client
        .invoke(&tl::functions::contacts::Unblock {
            my_stories_from: false,
            id: peer.to_input_peer(),
        })
        .await
        .map_err(|e| format!("contacts.unblock failed: {e}"))?;
    Ok(format!("Unblocked user {} (id: {})", peer.title, peer.id))
}

async fn import_contacts(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let list = args
        .get("contacts")
        .and_then(|v| v.as_array())
        .ok_or_else(|| "contacts must be an array".to_string())?;

    let mut input_contacts = Vec::with_capacity(list.len());
    for item in list {
        let phone = item
            .get("phone")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        if phone.is_empty() {
            continue;
        }
        let first_name = item
            .get("first_name")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        let last_name = item
            .get("last_name")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        input_contacts.push(tl::enums::InputContact::InputPhoneContact(
            tl::types::InputPhoneContact {
                client_id: rand_i64(),
                phone,
                first_name,
                last_name,
                note: None,
            },
        ));
    }

    if input_contacts.is_empty() {
        return Err("No valid contacts with phone numbers provided".to_string());
    }

    let tl::enums::contacts::ImportedContacts::Contacts(imported) = acct
        .client
        .invoke(&tl::functions::contacts::ImportContacts {
            contacts: input_contacts,
        })
        .await
        .map_err(|e| format!("contacts.importContacts failed: {e}"))?;

    acct.remember_users_and_chats(&imported.users, &[]).await;

    Ok(serde_json::to_string_pretty(&json!({
        "imported_count": imported.imported.len(),
        "retry_contacts": imported.retry_contacts,
        "users": imported.users.iter().filter_map(|u| match u {
            tl::enums::User::User(u) => Some(user_to_json(u)),
            _ => None,
        }).collect::<Vec<_>>(),
    }))
    .unwrap_or_else(|_| "{}".into()))
}

async fn export_contacts(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let users = fetch_contacts(&acct).await?;
    let exported: Vec<Value> = users.iter().map(user_to_json).collect();
    Ok(serde_json::to_string_pretty(&exported).unwrap_or_else(|_| "[]".into()))
}

async fn get_blocked_users(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let res = acct
        .client
        .invoke(&tl::functions::contacts::GetBlocked {
            my_stories_from: false,
            offset: 0,
            limit: 100,
        })
        .await
        .map_err(|e| format!("contacts.getBlocked failed: {e}"))?;

    let (blocked, users, chats) = match res {
        tl::enums::contacts::Blocked::Blocked(b) => (b.blocked, b.users, b.chats),
        tl::enums::contacts::Blocked::Slice(b) => (b.blocked, b.users, b.chats),
    };
    acct.remember_users_and_chats(&users, &chats).await;

    let mut out = Vec::with_capacity(blocked.len());
    for entry in blocked {
        let tl::enums::PeerBlocked::Blocked(pb) = entry;
        let peer_id = match pb.peer_id {
            tl::enums::Peer::User(u) => u.user_id,
            tl::enums::Peer::Chat(c) => marked_chat_id(c.chat_id),
            tl::enums::Peer::Channel(ch) => marked_channel_id(ch.channel_id),
        };
        let cached = acct.peers_by_id.read().await.get(&peer_id).cloned();
        out.push(json!({
            "id": peer_id,
            "name": cached.as_ref().map(|p| p.title.as_str()).unwrap_or(""),
            "username": cached.and_then(|p| p.username),
            "date": pb.date,
        }));
    }
    Ok(serde_json::to_string_pretty(&out).unwrap_or_else(|_| "[]".into()))
}

async fn send_contact(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let raw_chat = args
        .get("chat_id")
        .ok_or_else(|| "chat_id is required".to_string())?;
    let phone_number = arg_str(args, "phone_number")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "phone_number is required".to_string())?;
    let first_name = arg_str(args, "first_name")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "first_name is required".to_string())?;
    let last_name = arg_str(args, "last_name").unwrap_or("").trim().to_string();
    let vcard = arg_str(args, "vcard").unwrap_or("").to_string();

    let peer = acct.resolve_peer(raw_chat).await?;
    let media = tl::enums::InputMedia::Contact(tl::types::InputMediaContact {
        phone_number: phone_number.to_string(),
        first_name: first_name.to_string(),
        last_name,
        vcard,
    });

    acct.client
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
        .map_err(|e| format!("messages.sendMedia(contact) failed: {e}"))?;

    Ok(format!(
        "Sent contact '{}' ({}) to {} (id: {})",
        first_name, phone_number, peer.title, peer.id
    ))
}
