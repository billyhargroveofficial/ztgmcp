use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use grammers_client::Client;
use grammers_client::media::{Media, Uploaded};
use grammers_tl_types as tl;
use serde_json::{Value, json};
use tokio::fs;
use tokio::io::AsyncWriteExt;
use tokio::sync::RwLock;

use crate::context::{
    AccountHandle, AppContext, CachedPeer, PeerKind, ToolResult, arg_i32, arg_i64, arg_str,
    rand_i64,
};

#[derive(Clone, Debug)]
struct CachedGif {
    id: i64,
    access_hash: i64,
    file_reference: Vec<u8>,
}

fn gif_cache() -> &'static RwLock<HashMap<i64, CachedGif>> {
    static CACHE: OnceLock<RwLock<HashMap<i64, CachedGif>>> = OnceLock::new();
    CACHE.get_or_init(|| RwLock::new(HashMap::new()))
}

pub async fn dispatch(ctx: &Arc<AppContext>, name: &str, args: &Value) -> Option<ToolResult> {
    let res = match name {
        "send_file" => send_file(ctx, args).await,
        "send_album" => send_album(ctx, args).await,
        "download_media" => download_media(ctx, args).await,
        "send_voice" => send_voice(ctx, args).await,
        "send_video_note" => send_video_note(ctx, args).await,
        "upload_file" => upload_file(ctx, args).await,
        "get_media_info" => get_media_info(ctx, args).await,
        "get_sticker_sets" => get_sticker_sets(ctx, args).await,
        "send_sticker" => send_sticker(ctx, args).await,
        "get_gif_search" => get_gif_search(ctx, args).await,
        "send_gif" => send_gif(ctx, args).await,
        "preview_note_link" => preview_note_link(ctx, args).await,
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

fn require_i64(args: &Value, key: &str) -> Result<i64, String> {
    arg_i64(args, key).ok_or_else(|| format!("missing required integer argument '{key}'"))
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

async fn upload_local_file(client: &Client, path: &Path) -> Result<(Uploaded, usize, String), String> {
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
    let uploaded = client
        .upload_stream(&mut file, size, name.clone())
        .await
        .map_err(|e| format!("upload failed for '{}': {e}", path.display()))?;
    Ok((uploaded, size, name))
}

fn is_photo_extension(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|ext| matches!(ext.to_ascii_lowercase().as_str(), "jpg" | "jpeg" | "png"))
}

fn is_video_extension(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|ext| matches!(ext.to_ascii_lowercase().as_str(), "mp4" | "mov" | "mkv" | "webm"))
}

fn build_input_media_for_file(
    uploaded: Uploaded,
    path: &Path,
    size: usize,
    file_name: String,
    as_album_item: bool,
) -> tl::enums::InputMedia {
    const MAX_PHOTO_SIZE: usize = 10 * 1024 * 1024;
    if is_photo_extension(path) && size <= MAX_PHOTO_SIZE {
        return tl::enums::InputMedia::UploadedPhoto(tl::types::InputMediaUploadedPhoto {
            spoiler: false,
            live_photo: false,
            file: uploaded.raw,
            stickers: None,
            ttl_seconds: None,
            video: None,
        });
    }

    let mime_type = mime_guess::from_path(path)
        .first_or_octet_stream()
        .to_string();
    let mut attributes = vec![tl::enums::DocumentAttribute::Filename(
        tl::types::DocumentAttributeFilename { file_name },
    )];
    if is_video_extension(path) && as_album_item {
        attributes.push(tl::enums::DocumentAttribute::Video(
            tl::types::DocumentAttributeVideo {
                round_message: false,
                supports_streaming: true,
                nosound: false,
                duration: 0.0,
                w: 0,
                h: 0,
                preload_prefix_size: None,
                video_start_ts: None,
                video_codec: None,
            },
        ));
    }

    tl::enums::InputMedia::UploadedDocument(tl::types::InputMediaUploadedDocument {
        nosound_video: false,
        force_file: false,
        spoiler: false,
        file: uploaded.raw,
        thumb: None,
        mime_type,
        attributes,
        stickers: None,
        video_cover: None,
        video_timestamp: None,
        ttl_seconds: None,
    })
}

async fn fetch_single_message(
    acc: &AccountHandle,
    peer: &CachedPeer,
    message_id: i32,
) -> Result<tl::types::Message, String> {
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

    let (msgs, users, chats) = match res {
        tl::enums::messages::Messages::Messages(m) => (m.messages, m.users, m.chats),
        tl::enums::messages::Messages::Slice(m) => (m.messages, m.users, m.chats),
        tl::enums::messages::Messages::ChannelMessages(m) => (m.messages, m.users, m.chats),
        tl::enums::messages::Messages::NotModified(_) => (Vec::new(), Vec::new(), Vec::new()),
    };
    acc.remember_users_and_chats(&users, &chats).await;

    for m in msgs {
        if let tl::enums::Message::Message(msg) = m {
            if msg.id == message_id {
                return Ok(msg);
            }
        }
    }
    Err(format!(
        "message {message_id} not found in chat {}",
        peer.id
    ))
}

fn sanitize_filename(raw: &str, fallback: &str) -> String {
    let normalized = raw.replace('\\', "/");
    let base = normalized.rsplit('/').next().unwrap_or("").trim();
    if base.is_empty() || base == "." || base == ".." {
        fallback.to_string()
    } else {
        base.to_string()
    }
}

fn infer_media_filename(chat_id: i64, message_id: i32, media: &tl::enums::MessageMedia) -> String {
    let fallback_prefix = format!("media_{}_{}", chat_id.abs(), message_id);
    match media {
        tl::enums::MessageMedia::Photo(_) => format!("{fallback_prefix}.jpg"),
        tl::enums::MessageMedia::Document(md) => {
            if let Some(tl::enums::Document::Document(doc)) = &md.document {
                for attr in &doc.attributes {
                    if let tl::enums::DocumentAttribute::Filename(f) = attr {
                        let clean = sanitize_filename(&f.file_name, "");
                        if !clean.is_empty() {
                            return clean;
                        }
                    }
                }
                if let Some(exts) = mime_guess::get_mime_extensions_str(&doc.mime_type) {
                    if let Some(ext) = exts.first() {
                        return format!("{fallback_prefix}.{ext}");
                    }
                }
            }
            format!("{fallback_prefix}.bin")
        }
        _ => format!("{fallback_prefix}.bin"),
    }
}

async fn send_album_paths(
    ctx: &Arc<AppContext>,
    acc: &AccountHandle,
    peer: &CachedPeer,
    raw_paths: &[String],
    caption: &str,
) -> ToolResult {
    if raw_paths.is_empty() {
        return Err("at least one file path is required".to_string());
    }
    if raw_paths.len() > 10 {
        return Err("Telegram albums support at most 10 items per call".to_string());
    }

    let mut validated: Vec<PathBuf> = Vec::with_capacity(raw_paths.len());
    for rp in raw_paths {
        validated.push(ctx.validate_path(rp, true)?);
    }

    if validated.len() == 1 {
        let (uploaded, size, name) = upload_local_file(&acc.client, &validated[0]).await?;
        let media = build_input_media_for_file(uploaded, &validated[0], size, name, false);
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
                message: caption.to_string(),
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
            .map_err(|e| format!("messages.sendMedia failed: {e}"))?;
        remember_updates_peers(acc, &updates).await;
        let ids = extract_message_ids_from_updates(&updates);
        return Ok(format!(
            "Sent file '{}' to {} ({}). message_ids={ids:?}",
            validated[0].display(),
            peer.title,
            peer.id
        ));
    }

    let mut multi_media = Vec::with_capacity(validated.len());
    for (idx, path) in validated.iter().enumerate() {
        let (uploaded, size, name) = upload_local_file(&acc.client, path).await?;
        let raw_media = build_input_media_for_file(uploaded, path, size, name, true);
        let mm = acc
            .client
            .invoke(&tl::functions::messages::UploadMedia {
                business_connection_id: None,
                peer: peer.to_input_peer(),
                media: raw_media,
            })
            .await
            .map_err(|e| format!("messages.uploadMedia failed for '{}': {e}", path.display()))?;
        let input_media = Media::from_raw(mm)
            .and_then(|m| m.to_raw_input_media())
            .ok_or_else(|| format!("media item '{}' cannot be sent in an album", path.display()))?;
        multi_media.push(tl::enums::InputSingleMedia::Media(
            tl::types::InputSingleMedia {
                media: input_media,
                random_id: rand_i64(),
                message: if idx == 0 {
                    caption.to_string()
                } else {
                    String::new()
                },
                entities: None,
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

    remember_updates_peers(acc, &updates).await;
    let ids = extract_message_ids_from_updates(&updates);
    Ok(format!(
        "Sent album ({} files) to {} ({}). message_ids={ids:?}",
        validated.len(),
        peer.title,
        peer.id
    ))
}

fn extract_html_tag_content(html: &str, tag: &str) -> Option<String> {
    let lower = html.to_ascii_lowercase();
    let open = format!("<{tag}");
    let start_idx = lower.find(&open)?;
    let gt_rel = lower[start_idx..].find('>')?;
    let content_start = start_idx + gt_rel + 1;
    let close = format!("</{tag}>");
    let end_rel = lower[content_start..].find(&close)?;
    let raw = html[content_start..content_start + end_rel].trim();
    if raw.is_empty() {
        None
    } else {
        Some(decode_basic_html_entities(raw))
    }
}

fn extract_meta_content(html: &str, attr_name: &str, attr_value: &str) -> Option<String> {
    let lower = html.to_ascii_lowercase();
    let target = attr_value.to_ascii_lowercase();
    let mut pos = 0usize;
    while let Some(rel) = lower[pos..].find("<meta") {
        let start = pos + rel;
        let end_rel = lower[start..].find('>')?;
        let tag_orig = &html[start..start + end_rel + 1];
        let tag_low = &lower[start..start + end_rel + 1];
        pos = start + end_rel + 1;

        let needle1 = format!("{attr_name}=\"{target}\"");
        let needle2 = format!("{attr_name}='{target}'");
        if tag_low.contains(&needle1) || tag_low.contains(&needle2) {
            if let Some(content) = extract_attr_value(tag_orig, tag_low, "content") {
                return Some(decode_basic_html_entities(&content));
            }
        }
    }
    None
}

fn extract_attr_value(tag_orig: &str, tag_low: &str, attr: &str) -> Option<String> {
    for quote in ['"', '\''] {
        let pat = format!("{attr}={quote}");
        if let Some(idx) = tag_low.find(&pat) {
            let val_start = idx + pat.len();
            if let Some(end_rel) = tag_orig[val_start..].find(quote) {
                let val = tag_orig[val_start..val_start + end_rel].trim();
                if !val.is_empty() {
                    return Some(val.to_string());
                }
            }
        }
    }
    None
}

fn decode_basic_html_entities(s: &str) -> String {
    s.replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&apos;", "'")
}

// ---------------------------------------------------------------------------
// Tool implementations (12 tools)
// ---------------------------------------------------------------------------

async fn send_file(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let caption = arg_str(args, "caption").unwrap_or("");

    let paths: Vec<String> = match require_arg(args, "file_path")? {
        Value::String(s) => vec![s.trim().to_string()],
        Value::Array(arr) => arr
            .iter()
            .filter_map(|v| v.as_str().map(str::trim))
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .collect(),
        _ => return Err("file_path must be a string or array of strings".to_string()),
    };

    send_album_paths(ctx, &acc, &peer, &paths, caption).await
}

async fn send_album(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let caption = arg_str(args, "caption").unwrap_or("");
    let arr = args
        .get("file_paths")
        .and_then(Value::as_array)
        .ok_or_else(|| "missing required array argument 'file_paths'".to_string())?;
    let paths: Vec<String> = arr
        .iter()
        .filter_map(|v| v.as_str().map(str::trim))
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect();

    send_album_paths(ctx, &acc, &peer, &paths, caption).await
}

async fn download_media(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let message_id = require_i32(args, "message_id")?;

    let msg = fetch_single_message(&acc, &peer, message_id).await?;
    let raw_media = msg
        .media
        .ok_or_else(|| format!("message {message_id} in chat {} has no media", peer.id))?;
    let inferred_name = infer_media_filename(peer.id, message_id, &raw_media);
    let media = Media::from_raw(raw_media)
        .ok_or_else(|| format!("message {message_id} media is not downloadable"))?;

    let target_raw = match arg_str(args, "file_path").map(str::trim).filter(|s| !s.is_empty()) {
        Some(fp) => {
            let p = Path::new(fp);
            if p.is_dir() {
                p.join(&inferred_name).to_string_lossy().into_owned()
            } else {
                fp.to_string()
            }
        }
        None => {
            let base_dir = if let Some(first_root) = ctx.allowed_roots.first() {
                first_root.clone()
            } else {
                std::env::current_dir()
                    .map_err(|e| format!("failed to determine working directory: {e}"))?
            };
            base_dir.join(&inferred_name).to_string_lossy().into_owned()
        }
    };

    let dest_path = ctx.validate_path(&target_raw, false)?;
    let mut out_file = fs::File::create(&dest_path)
        .await
        .map_err(|e| format!("failed to create '{}': {e}", dest_path.display()))?;

    let mut iter = acc.client.iter_download(&media);
    let mut total_bytes: usize = 0;
    while let Some(chunk) = iter
        .next()
        .await
        .map_err(|e| format!("download failed: {e}"))?
    {
        out_file
            .write_all(&chunk)
            .await
            .map_err(|e| format!("write failed for '{}': {e}", dest_path.display()))?;
        total_bytes += chunk.len();
    }
    out_file
        .flush()
        .await
        .map_err(|e| format!("flush failed for '{}': {e}", dest_path.display()))?;

    Ok(format!(
        "Downloaded media from message {message_id} in {} ({}) to '{}' ({total_bytes} bytes).",
        peer.title,
        peer.id,
        dest_path.display()
    ))
}

async fn send_voice(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let raw_path = require_str(args, "file_path")?;
    let canon = ctx.validate_path(raw_path, true)?;

    let (uploaded, _size, file_name) = upload_local_file(&acc.client, &canon).await?;
    let media = tl::enums::InputMedia::UploadedDocument(tl::types::InputMediaUploadedDocument {
        nosound_video: false,
        force_file: false,
        spoiler: false,
        file: uploaded.raw,
        thumb: None,
        mime_type: "audio/ogg".to_string(),
        attributes: vec![
            tl::enums::DocumentAttribute::Audio(tl::types::DocumentAttributeAudio {
                voice: true,
                duration: 0,
                title: None,
                performer: None,
                waveform: None,
            }),
            tl::enums::DocumentAttribute::Filename(tl::types::DocumentAttributeFilename {
                file_name,
            }),
        ],
        stickers: None,
        video_cover: None,
        video_timestamp: None,
        ttl_seconds: None,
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
        .map_err(|e| format!("messages.sendMedia(voice) failed: {e}"))?;

    remember_updates_peers(&acc, &updates).await;
    let ids = extract_message_ids_from_updates(&updates);
    Ok(format!(
        "Sent voice note '{}' to {} ({}). message_ids={ids:?}",
        canon.display(),
        peer.title,
        peer.id
    ))
}

async fn send_video_note(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let raw_path = require_str(args, "file_path")?;
    let canon = ctx.validate_path(raw_path, true)?;

    let (uploaded, _size, file_name) = upload_local_file(&acc.client, &canon).await?;
    let media = tl::enums::InputMedia::UploadedDocument(tl::types::InputMediaUploadedDocument {
        nosound_video: false,
        force_file: false,
        spoiler: false,
        file: uploaded.raw,
        thumb: None,
        mime_type: "video/mp4".to_string(),
        attributes: vec![
            tl::enums::DocumentAttribute::Video(tl::types::DocumentAttributeVideo {
                round_message: true,
                supports_streaming: true,
                nosound: false,
                duration: 0.0,
                w: 384,
                h: 384,
                preload_prefix_size: None,
                video_start_ts: None,
                video_codec: None,
            }),
            tl::enums::DocumentAttribute::Filename(tl::types::DocumentAttributeFilename {
                file_name,
            }),
        ],
        stickers: None,
        video_cover: None,
        video_timestamp: None,
        ttl_seconds: None,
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
        .map_err(|e| format!("messages.sendMedia(video_note) failed: {e}"))?;

    remember_updates_peers(&acc, &updates).await;
    let ids = extract_message_ids_from_updates(&updates);
    Ok(format!(
        "Sent video note '{}' to {} ({}). message_ids={ids:?}",
        canon.display(),
        peer.title,
        peer.id
    ))
}

async fn upload_file(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let raw_path = require_str(args, "file_path")?;
    let canon = ctx.validate_path(raw_path, true)?;

    let (uploaded, size, _name) = upload_local_file(&acc.client, &canon).await?;
    let meta = match uploaded.raw {
        tl::enums::InputFile::File(f) => json!({
            "file_id": f.id,
            "parts": f.parts,
            "name": f.name,
            "size": size,
            "big": false,
            "md5_checksum": f.md5_checksum,
        }),
        tl::enums::InputFile::Big(f) => json!({
            "file_id": f.id,
            "parts": f.parts,
            "name": f.name,
            "size": size,
            "big": true,
        }),
        tl::enums::InputFile::StoryDocument(f) => json!({
            "story_document": format!("{f:?}"),
            "size": size,
        }),
    };
    serde_json::to_string_pretty(&meta).map_err(|e| format!("json serialization failed: {e}"))
}

async fn get_media_info(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let message_id = require_i32(args, "message_id")?;

    let msg = fetch_single_message(&acc, &peer, message_id).await?;
    let Some(media) = msg.media else {
        return Ok(format!(
            "Message {message_id} in {} ({}) contains no media.",
            peer.title, peer.id
        ));
    };

    let info = match media {
        tl::enums::MessageMedia::Photo(mp) => match mp.photo {
            Some(tl::enums::Photo::Photo(p)) => {
                let sizes: Vec<Value> = p
                    .sizes
                    .iter()
                    .map(|s| match s {
                        tl::enums::PhotoSize::Size(x) => {
                            json!({"type": x.r#type, "w": x.w, "h": x.h, "size": x.size})
                        }
                        tl::enums::PhotoSize::Progressive(x) => json!({
                            "type": x.r#type,
                            "w": x.w,
                            "h": x.h,
                            "size": x.sizes.iter().copied().max().unwrap_or(0)
                        }),
                        tl::enums::PhotoSize::PhotoCachedSize(x) => {
                            json!({"type": x.r#type, "w": x.w, "h": x.h, "size": x.bytes.len()})
                        }
                        other => json!({"raw": format!("{other:?}")}),
                    })
                    .collect();
                json!({
                    "media_type": "photo",
                    "id": p.id,
                    "access_hash": p.access_hash,
                    "dc_id": p.dc_id,
                    "date": p.date,
                    "spoiler": mp.spoiler,
                    "ttl_seconds": mp.ttl_seconds,
                    "sizes": sizes,
                })
            }
            _ => json!({"media_type": "photo_empty"}),
        },
        tl::enums::MessageMedia::Document(md) => match md.document {
            Some(tl::enums::Document::Document(d)) => {
                let mut filename: Option<String> = None;
                let mut duration: Option<f64> = None;
                let mut width: Option<i32> = None;
                let mut height: Option<i32> = None;
                let mut is_voice = md.voice;
                let mut is_round = md.round;
                let mut is_sticker = false;
                let mut is_animated = false;
                for attr in &d.attributes {
                    match attr {
                        tl::enums::DocumentAttribute::Filename(f) => {
                            filename = Some(f.file_name.clone());
                        }
                        tl::enums::DocumentAttribute::ImageSize(s) => {
                            width = Some(s.w);
                            height = Some(s.h);
                        }
                        tl::enums::DocumentAttribute::Video(v) => {
                            width = Some(v.w);
                            height = Some(v.h);
                            duration = Some(v.duration);
                            if v.round_message {
                                is_round = true;
                            }
                        }
                        tl::enums::DocumentAttribute::Audio(a) => {
                            duration = Some(a.duration as f64);
                            if a.voice {
                                is_voice = true;
                            }
                        }
                        tl::enums::DocumentAttribute::Sticker(_) => is_sticker = true,
                        tl::enums::DocumentAttribute::Animated => is_animated = true,
                        _ => {}
                    }
                }
                json!({
                    "media_type": "document",
                    "id": d.id,
                    "access_hash": d.access_hash,
                    "dc_id": d.dc_id,
                    "date": d.date,
                    "mime_type": d.mime_type,
                    "size": d.size,
                    "filename": filename,
                    "width": width,
                    "height": height,
                    "duration": duration,
                    "is_voice": is_voice,
                    "is_round_video": is_round,
                    "is_sticker": is_sticker,
                    "is_animated": is_animated,
                })
            }
            _ => json!({"media_type": "document_empty"}),
        },
        tl::enums::MessageMedia::WebPage(wp) => match wp.webpage {
            tl::enums::WebPage::Page(p) => json!({
                "media_type": "webpage",
                "id": p.id,
                "url": p.url,
                "display_url": p.display_url,
                "site_name": p.site_name,
                "title": p.title,
                "description": p.description,
                "type": p.r#type,
            }),
            other => json!({"media_type": "webpage", "state": format!("{other:?}")}),
        },
        tl::enums::MessageMedia::Geo(g) => match g.geo {
            tl::enums::GeoPoint::Point(pt) => json!({
                "media_type": "geo",
                "lat": pt.lat,
                "long": pt.long,
            }),
            tl::enums::GeoPoint::Empty => json!({"media_type": "geo_empty"}),
        },
        tl::enums::MessageMedia::Venue(v) => json!({
            "media_type": "venue",
            "title": v.title,
            "address": v.address,
            "provider": v.provider,
        }),
        tl::enums::MessageMedia::Contact(c) => json!({
            "media_type": "contact",
            "first_name": c.first_name,
            "last_name": c.last_name,
            "phone_number": c.phone_number,
            "user_id": c.user_id,
        }),
        tl::enums::MessageMedia::Poll(p) => {
            let tl::enums::Poll::Poll(poll) = p.poll;
            let tl::enums::TextWithEntities::Entities(q) = poll.question;
            json!({
                "media_type": "poll",
                "id": poll.id,
                "question": q.text,
                "closed": poll.closed,
                "quiz": poll.quiz,
                "multiple_choice": poll.multiple_choice,
                "options_count": poll.answers.len(),
            })
        }
        other => json!({"media_type": format!("{other:?}")}),
    };

    serde_json::to_string_pretty(&info).map_err(|e| format!("json serialization failed: {e}"))
}

async fn get_sticker_sets(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let res = acc
        .client
        .invoke(&tl::functions::messages::GetAllStickers { hash: 0 })
        .await
        .map_err(|e| format!("messages.getAllStickers failed: {e}"))?;

    let tl::enums::messages::AllStickers::Stickers(all) = res else {
        return Ok("Sticker sets not modified.".to_string());
    };
    if all.sets.is_empty() {
        return Ok("No installed sticker sets found.".to_string());
    }

    let mut lines = Vec::with_capacity(all.sets.len());
    for s in &all.sets {
        let tl::enums::StickerSet::Set(set) = s;
        lines.push(format!(
            "- {} (short_name={:?}, id={}, count={}, official={}, emojis={}, masks={})",
            set.title, set.short_name, set.id, set.count, set.official, set.emojis, set.masks
        ));
    }
    Ok(format!(
        "Installed sticker sets [count={}]:\n{}",
        lines.len(),
        lines.join("\n")
    ))
}

async fn send_sticker(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let raw_path = require_str(args, "file_path")?;
    let canon = ctx.validate_path(raw_path, true)?;

    let (uploaded, _size, file_name) = upload_local_file(&acc.client, &canon).await?;
    let mime_type = match canon
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .as_deref()
    {
        Some("tgs") => "application/x-tgsticker",
        Some("webm") => "video/webm",
        _ => "image/webp",
    }
    .to_string();

    let media = tl::enums::InputMedia::UploadedDocument(tl::types::InputMediaUploadedDocument {
        nosound_video: false,
        force_file: false,
        spoiler: false,
        file: uploaded.raw,
        thumb: None,
        mime_type,
        attributes: vec![
            tl::enums::DocumentAttribute::Sticker(tl::types::DocumentAttributeSticker {
                mask: false,
                alt: String::new(),
                stickerset: tl::enums::InputStickerSet::Empty,
                mask_coords: None,
            }),
            tl::enums::DocumentAttribute::Filename(tl::types::DocumentAttributeFilename {
                file_name,
            }),
        ],
        stickers: None,
        video_cover: None,
        video_timestamp: None,
        ttl_seconds: None,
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
        .map_err(|e| format!("messages.sendMedia(sticker) failed: {e}"))?;

    remember_updates_peers(&acc, &updates).await;
    let ids = extract_message_ids_from_updates(&updates);
    Ok(format!(
        "Sent sticker '{}' to {} ({}). message_ids={ids:?}",
        canon.display(),
        peer.title,
        peer.id
    ))
}

async fn get_gif_search(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let query = require_str(args, "query")?.trim();
    let limit = arg_i32(args, "limit").unwrap_or(10).clamp(1, 50) as usize;

    let gif_bot = acc.resolve_peer(&Value::String("gif".to_string())).await?;
    let bot_input = gif_bot.to_input_user()?;

    let res = acc
        .client
        .invoke(&tl::functions::messages::GetInlineBotResults {
            bot: bot_input,
            peer: tl::enums::InputPeer::PeerSelf,
            geo_point: None,
            query: query.to_string(),
            offset: String::new(),
        })
        .await
        .map_err(|e| format!("messages.getInlineBotResults(@gif) failed: {e}"))?;

    let tl::enums::messages::BotResults::Results(br) = res;
    acc.remember_users_and_chats(&br.users, &[]).await;

    let mut lines = Vec::new();
    let mut cache = gif_cache().write().await;
    for item in br.results {
        if lines.len() >= limit {
            break;
        }
        if let tl::enums::BotInlineResult::BotInlineMediaResult(m) = item {
            if let Some(tl::enums::Document::Document(doc)) = m.document {
                cache.insert(
                    doc.id,
                    CachedGif {
                        id: doc.id,
                        access_hash: doc.access_hash,
                        file_reference: doc.file_reference.clone(),
                    },
                );
                let title = m.title.as_deref().unwrap_or("");
                lines.push(format!(
                    "- gif_id={} mime={} size={} title={:?}",
                    doc.id, doc.mime_type, doc.size, title
                ));
            }
        }
    }

    if lines.is_empty() {
        return Ok(format!("No GIFs found for query '{query}'."));
    }
    Ok(format!(
        "GIF search results for '{query}' [count={}]:\n{}",
        lines.len(),
        lines.join("\n")
    ))
}

async fn send_gif(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let peer = acc.resolve_peer(require_arg(args, "chat_id")?).await?;
    let gif_id = require_i64(args, "gif_id")?;

    let cached = {
        let guard = gif_cache().read().await;
        guard.get(&gif_id).cloned()
    };

    let gif = if let Some(c) = cached {
        c
    } else {
        // Fallback: check account's saved GIFs for a matching document ID
        let saved = acc
            .client
            .invoke(&tl::functions::messages::GetSavedGifs { hash: 0 })
            .await
            .map_err(|e| format!("messages.getSavedGifs failed: {e}"))?;
        let mut found = None;
        if let tl::enums::messages::SavedGifs::Gifs(sg) = saved {
            let mut cache = gif_cache().write().await;
            for d in sg.gifs {
                if let tl::enums::Document::Document(doc) = d {
                    let entry = CachedGif {
                        id: doc.id,
                        access_hash: doc.access_hash,
                        file_reference: doc.file_reference,
                    };
                    if doc.id == gif_id {
                        found = Some(entry.clone());
                    }
                    cache.insert(doc.id, entry);
                }
            }
        }
        found.ok_or_else(|| {
            format!(
                "gif_id {gif_id} not found in recent search cache or saved GIFs; call get_gif_search first"
            )
        })?
    };

    let media = tl::enums::InputMedia::Document(tl::types::InputMediaDocument {
        spoiler: false,
        id: tl::enums::InputDocument::Document(tl::types::InputDocument {
            id: gif.id,
            access_hash: gif.access_hash,
            file_reference: gif.file_reference,
        }),
        video_cover: None,
        video_timestamp: None,
        ttl_seconds: None,
        query: None,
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
        .map_err(|e| format!("messages.sendMedia(gif) failed: {e}"))?;

    remember_updates_peers(&acc, &updates).await;
    let ids = extract_message_ids_from_updates(&updates);
    Ok(format!(
        "Sent GIF {gif_id} to {} ({}). message_ids={ids:?}",
        peer.title, peer.id
    ))
}

async fn preview_note_link(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acc = ctx.account(args)?;
    let raw_url = require_str(args, "url")?.trim();
    let parsed = url::Url::parse(raw_url).map_err(|e| format!("invalid URL '{raw_url}': {e}"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err("URL must use http or https scheme".to_string());
    }

    // Primary: ask Telegram MTProto for web page preview metadata without sending any message.
    if let Ok(tl::enums::messages::WebPagePreview::Preview(preview)) = acc
        .client
        .invoke(&tl::functions::messages::GetWebPagePreview {
            message: parsed.as_str().to_string(),
            entities: None,
        })
        .await
    {
        acc.remember_users_and_chats(&preview.users, &preview.chats)
            .await;
        if let tl::enums::MessageMedia::WebPage(mp) = preview.media {
            if let tl::enums::WebPage::Page(wp) = mp.webpage {
                let out = json!({
                    "source": "telegram_mtproto",
                    "url": wp.url,
                    "display_url": wp.display_url,
                    "type": wp.r#type,
                    "site_name": wp.site_name,
                    "title": wp.title,
                    "description": wp.description,
                    "author": wp.author,
                    "has_photo": wp.photo.is_some(),
                });
                return serde_json::to_string_pretty(&out)
                    .map_err(|e| format!("json serialization failed: {e}"));
            }
        }
    }

    // Fallback: direct HTTP fetch of public URL metadata (og:title, og:description, <title>).
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::limited(5))
        .build()
        .map_err(|e| format!("http client init failed: {e}"))?;
    let resp = http
        .get(parsed.as_str())
        .header(reqwest::header::USER_AGENT, "ztgmcp-link-preview/0.1")
        .send()
        .await
        .map_err(|e| format!("failed to fetch '{raw_url}': {e}"))?;
    let status = resp.status().as_u16();
    let final_url = resp.url().to_string();
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| format!("failed to read response body: {e}"))?;
    let slice = &bytes[..bytes.len().min(256 * 1024)];
    let html = String::from_utf8_lossy(slice);

    let title = extract_meta_content(&html, "property", "og:title")
        .or_else(|| extract_meta_content(&html, "name", "twitter:title"))
        .or_else(|| extract_html_tag_content(&html, "title"));
    let description = extract_meta_content(&html, "property", "og:description")
        .or_else(|| extract_meta_content(&html, "name", "description"))
        .or_else(|| extract_meta_content(&html, "name", "twitter:description"));
    let site_name = extract_meta_content(&html, "property", "og:site_name");
    let image = extract_meta_content(&html, "property", "og:image");

    let out = json!({
        "source": "http_fallback",
        "status": status,
        "url": final_url,
        "site_name": site_name,
        "title": title,
        "description": description,
        "image": image,
    });
    serde_json::to_string_pretty(&out).map_err(|e| format!("json serialization failed: {e}"))
}
