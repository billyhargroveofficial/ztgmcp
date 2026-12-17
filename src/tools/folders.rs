use std::sync::Arc;

use grammers_tl_types as tl;
use serde_json::{Value, json};

use crate::context::{
    AccountHandle, AppContext, ToolResult, arg_bool, arg_i32, arg_str, marked_channel_id,
    marked_chat_id,
};

pub async fn dispatch(ctx: &Arc<AppContext>, name: &str, args: &Value) -> Option<ToolResult> {
    match name {
        "list_folders" => Some(list_folders(ctx, args).await),
        "get_folder" => Some(get_folder(ctx, args).await),
        "create_folder" => Some(create_folder(ctx, args).await),
        "add_chat_to_folder" => Some(add_chat_to_folder(ctx, args).await),
        "remove_chat_from_folder" => Some(remove_chat_from_folder(ctx, args).await),
        "delete_folder" => Some(delete_folder(ctx, args).await),
        "reorder_folders" => Some(reorder_folders(ctx, args).await),
        _ => None,
    }
}

fn text_from_entities(t: &tl::enums::TextWithEntities) -> String {
    let tl::enums::TextWithEntities::Entities(e) = t;
    e.text.clone()
}

fn plain_text_entities(text: String) -> tl::enums::TextWithEntities {
    tl::enums::TextWithEntities::Entities(tl::types::TextWithEntities {
        text,
        entities: Vec::new(),
    })
}

fn input_peer_id(peer: &tl::enums::InputPeer) -> Option<i64> {
    match peer {
        tl::enums::InputPeer::User(u) => Some(u.user_id),
        tl::enums::InputPeer::Chat(c) => Some(marked_chat_id(c.chat_id)),
        tl::enums::InputPeer::Channel(ch) => Some(marked_channel_id(ch.channel_id)),
        tl::enums::InputPeer::UserFromMessage(u) => Some(u.user_id),
        tl::enums::InputPeer::ChannelFromMessage(ch) => Some(marked_channel_id(ch.channel_id)),
        tl::enums::InputPeer::PeerSelf | tl::enums::InputPeer::Empty => None,
    }
}

async fn format_input_peers(acct: &AccountHandle, peers: &[tl::enums::InputPeer]) -> Vec<Value> {
    let cache = acct.peers_by_id.read().await;
    peers
        .iter()
        .map(|p| {
            let id = input_peer_id(p);
            let cached = id.and_then(|i| cache.get(&i));
            json!({
                "id": id,
                "title": cached.map(|c| c.title.as_str()).unwrap_or(""),
                "username": cached.and_then(|c| c.username.clone()),
            })
        })
        .collect()
}

async fn fetch_filters(acct: &AccountHandle) -> Result<Vec<tl::enums::DialogFilter>, String> {
    let tl::enums::messages::DialogFilters::Filters(res) = acct
        .client
        .invoke(&tl::functions::messages::GetDialogFilters {})
        .await
        .map_err(|e| format!("messages.getDialogFilters failed: {e}"))?;
    Ok(res.filters)
}

async fn list_folders(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let filters = fetch_filters(&acct).await?;

    let mut out = Vec::new();
    for f in &filters {
        match f {
            tl::enums::DialogFilter::Filter(f) => out.push(json!({
                "id": f.id,
                "title": text_from_entities(&f.title),
                "emoticon": f.emoticon,
                "color": f.color,
                "include_count": f.include_peers.len(),
                "pinned_count": f.pinned_peers.len(),
                "exclude_count": f.exclude_peers.len(),
                "contacts": f.contacts,
                "non_contacts": f.non_contacts,
                "groups": f.groups,
                "broadcasts": f.broadcasts,
                "bots": f.bots,
                "exclude_muted": f.exclude_muted,
                "exclude_read": f.exclude_read,
                "exclude_archived": f.exclude_archived,
            })),
            tl::enums::DialogFilter::Chatlist(c) => out.push(json!({
                "id": c.id,
                "title": text_from_entities(&c.title),
                "emoticon": c.emoticon,
                "color": c.color,
                "chatlist": true,
                "include_count": c.include_peers.len(),
                "pinned_count": c.pinned_peers.len(),
            })),
            tl::enums::DialogFilter::Default => {}
        }
    }

    Ok(serde_json::to_string_pretty(&out).unwrap_or_else(|_| "[]".into()))
}

async fn get_folder(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let folder_id = arg_i32(args, "folder_id")
        .ok_or_else(|| "folder_id is required".to_string())?;
    let filters = fetch_filters(&acct).await?;

    for f in filters {
        match f {
            tl::enums::DialogFilter::Filter(f) if f.id == folder_id => {
                let included = format_input_peers(&acct, &f.include_peers).await;
                let pinned = format_input_peers(&acct, &f.pinned_peers).await;
                let excluded = format_input_peers(&acct, &f.exclude_peers).await;
                return Ok(serde_json::to_string_pretty(&json!({
                    "id": f.id,
                    "title": text_from_entities(&f.title),
                    "emoticon": f.emoticon,
                    "color": f.color,
                    "contacts": f.contacts,
                    "non_contacts": f.non_contacts,
                    "groups": f.groups,
                    "broadcasts": f.broadcasts,
                    "bots": f.bots,
                    "exclude_muted": f.exclude_muted,
                    "exclude_read": f.exclude_read,
                    "exclude_archived": f.exclude_archived,
                    "include_peers": included,
                    "pinned_peers": pinned,
                    "exclude_peers": excluded,
                }))
                .unwrap_or_else(|_| "{}".into()));
            }
            tl::enums::DialogFilter::Chatlist(c) if c.id == folder_id => {
                let included = format_input_peers(&acct, &c.include_peers).await;
                let pinned = format_input_peers(&acct, &c.pinned_peers).await;
                return Ok(serde_json::to_string_pretty(&json!({
                    "id": c.id,
                    "title": text_from_entities(&c.title),
                    "emoticon": c.emoticon,
                    "color": c.color,
                    "chatlist": true,
                    "include_peers": included,
                    "pinned_peers": pinned,
                }))
                .unwrap_or_else(|_| "{}".into()));
            }
            _ => {}
        }
    }

    Err(format!("Folder {folder_id} not found"))
}

async fn create_folder(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let title = arg_str(args, "title")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "title is required".to_string())?
        .to_string();
    let emoticon = arg_str(args, "emoticon")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string());

    let existing = fetch_filters(&acct).await?;
    let mut used_ids = Vec::new();
    for f in &existing {
        match f {
            tl::enums::DialogFilter::Filter(f) => used_ids.push(f.id),
            tl::enums::DialogFilter::Chatlist(c) => used_ids.push(c.id),
            tl::enums::DialogFilter::Default => {}
        }
    }
    let new_id = (2..=255)
        .find(|id| !used_ids.contains(id))
        .ok_or_else(|| "No free folder IDs available".to_string())?;

    let mut include_peers = Vec::new();
    if let Some(chat_ids) = args.get("chat_ids").and_then(|v| v.as_array()) {
        for raw in chat_ids {
            let peer = acct.resolve_peer(raw).await?;
            include_peers.push(peer.to_input_peer());
        }
    }

    let filter = tl::enums::DialogFilter::Filter(tl::types::DialogFilter {
        contacts: arg_bool(args, "contacts", false),
        non_contacts: arg_bool(args, "non_contacts", false),
        groups: arg_bool(args, "groups", false),
        broadcasts: arg_bool(args, "broadcasts", false),
        bots: arg_bool(args, "bots", false),
        exclude_muted: arg_bool(args, "exclude_muted", false),
        exclude_read: arg_bool(args, "exclude_read", false),
        exclude_archived: arg_bool(args, "exclude_archived", true),
        title_noanimate: false,
        id: new_id,
        title: plain_text_entities(title.clone()),
        emoticon,
        color: None,
        pinned_peers: Vec::new(),
        include_peers,
        exclude_peers: Vec::new(),
    });

    acct.client
        .invoke(&tl::functions::messages::UpdateDialogFilter {
            id: new_id,
            filter: Some(filter),
        })
        .await
        .map_err(|e| format!("messages.updateDialogFilter failed: {e}"))?;

    Ok(serde_json::to_string_pretty(&json!({
        "created": true,
        "folder_id": new_id,
        "title": title,
    }))
    .unwrap_or_else(|_| "{}".into()))
}

async fn add_chat_to_folder(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let folder_id = arg_i32(args, "folder_id")
        .ok_or_else(|| "folder_id is required".to_string())?;
    let raw_chat = args
        .get("chat_id")
        .ok_or_else(|| "chat_id is required".to_string())?;
    let pinned = arg_bool(args, "pinned", false);

    let peer = acct.resolve_peer(raw_chat).await?;
    let input_peer = peer.to_input_peer();
    let target_id = Some(peer.id);

    let filters = fetch_filters(&acct).await?;
    let mut updated: Option<tl::enums::DialogFilter> = None;

    for f in filters {
        match f {
            tl::enums::DialogFilter::Filter(mut flt) if flt.id == folder_id => {
                if !flt
                    .include_peers
                    .iter()
                    .any(|p| input_peer_id(p) == target_id)
                {
                    flt.include_peers.push(input_peer.clone());
                }
                if pinned
                    && !flt
                        .pinned_peers
                        .iter()
                        .any(|p| input_peer_id(p) == target_id)
                {
                    flt.pinned_peers.push(input_peer.clone());
                }
                updated = Some(tl::enums::DialogFilter::Filter(flt));
                break;
            }
            tl::enums::DialogFilter::Chatlist(mut cl) if cl.id == folder_id => {
                if !cl
                    .include_peers
                    .iter()
                    .any(|p| input_peer_id(p) == target_id)
                {
                    cl.include_peers.push(input_peer.clone());
                }
                if pinned
                    && !cl
                        .pinned_peers
                        .iter()
                        .any(|p| input_peer_id(p) == target_id)
                {
                    cl.pinned_peers.push(input_peer.clone());
                }
                updated = Some(tl::enums::DialogFilter::Chatlist(cl));
                break;
            }
            _ => {}
        }
    }

    let filter = updated.ok_or_else(|| format!("Folder {folder_id} not found"))?;
    acct.client
        .invoke(&tl::functions::messages::UpdateDialogFilter {
            id: folder_id,
            filter: Some(filter),
        })
        .await
        .map_err(|e| format!("messages.updateDialogFilter failed: {e}"))?;

    Ok(format!(
        "Added chat {} (id: {}) to folder {folder_id}",
        peer.title, peer.id
    ))
}

async fn remove_chat_from_folder(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let folder_id = arg_i32(args, "folder_id")
        .ok_or_else(|| "folder_id is required".to_string())?;
    let raw_chat = args
        .get("chat_id")
        .ok_or_else(|| "chat_id is required".to_string())?;

    let peer = acct.resolve_peer(raw_chat).await?;
    let target_id = Some(peer.id);

    let filters = fetch_filters(&acct).await?;
    let mut updated: Option<tl::enums::DialogFilter> = None;

    for f in filters {
        match f {
            tl::enums::DialogFilter::Filter(mut flt) if flt.id == folder_id => {
                flt.include_peers.retain(|p| input_peer_id(p) != target_id);
                flt.pinned_peers.retain(|p| input_peer_id(p) != target_id);
                updated = Some(tl::enums::DialogFilter::Filter(flt));
                break;
            }
            tl::enums::DialogFilter::Chatlist(mut cl) if cl.id == folder_id => {
                cl.include_peers.retain(|p| input_peer_id(p) != target_id);
                cl.pinned_peers.retain(|p| input_peer_id(p) != target_id);
                updated = Some(tl::enums::DialogFilter::Chatlist(cl));
                break;
            }
            _ => {}
        }
    }

    let filter = updated.ok_or_else(|| format!("Folder {folder_id} not found"))?;
    acct.client
        .invoke(&tl::functions::messages::UpdateDialogFilter {
            id: folder_id,
            filter: Some(filter),
        })
        .await
        .map_err(|e| format!("messages.updateDialogFilter failed: {e}"))?;

    Ok(format!(
        "Removed chat {} (id: {}) from folder {folder_id}",
        peer.title, peer.id
    ))
}

async fn delete_folder(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let folder_id = arg_i32(args, "folder_id")
        .ok_or_else(|| "folder_id is required".to_string())?;

    acct.client
        .invoke(&tl::functions::messages::UpdateDialogFilter {
            id: folder_id,
            filter: None,
        })
        .await
        .map_err(|e| format!("messages.updateDialogFilter(delete) failed: {e}"))?;

    Ok(format!("Deleted folder {folder_id}"))
}

async fn reorder_folders(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let ids = args
        .get("folder_ids")
        .and_then(|v| v.as_array())
        .ok_or_else(|| "folder_ids must be an array of integers".to_string())?;

    let mut order = Vec::with_capacity(ids.len());
    for v in ids {
        if let Some(n) = v.as_i64().and_then(|n| i32::try_from(n).ok()) {
            order.push(n);
        }
    }

    acct.client
        .invoke(&tl::functions::messages::UpdateDialogFiltersOrder {
            order: order.clone(),
        })
        .await
        .map_err(|e| format!("messages.updateDialogFiltersOrder failed: {e}"))?;

    Ok(serde_json::to_string_pretty(&json!({
        "reordered": true,
        "order": order,
    }))
    .unwrap_or_else(|_| "{}".into()))
}
