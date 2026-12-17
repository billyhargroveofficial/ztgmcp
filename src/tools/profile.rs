use std::sync::Arc;

use grammers_tl_types as tl;
use serde_json::{Value, json};
use tokio::fs::File;

use crate::context::{AppContext, ToolResult, arg_i32, arg_str};

pub async fn dispatch(ctx: &Arc<AppContext>, name: &str, args: &Value) -> Option<ToolResult> {
    match name {
        "get_me" => Some(get_me(ctx, args).await),
        "update_profile" => Some(update_profile(ctx, args).await),
        "set_profile_photo" => Some(set_profile_photo(ctx, args).await),
        "delete_profile_photo" => Some(delete_profile_photo(ctx, args).await),
        "get_privacy_settings" => Some(get_privacy_settings(ctx, args).await),
        "set_privacy_settings" => Some(set_privacy_settings(ctx, args).await),
        "get_full_user" => Some(get_full_user(ctx, args).await),
        "get_bot_info" => Some(get_bot_info(ctx, args).await),
        "set_bot_commands" => Some(set_bot_commands(ctx, args).await),
        "get_user_photos" => Some(get_user_photos(ctx, args).await),
        "get_user_status" => Some(get_user_status(ctx, args).await),
        _ => None,
    }
}

fn format_privacy_rule(rule: &tl::enums::PrivacyRule) -> Value {
    match rule {
        tl::enums::PrivacyRule::PrivacyValueAllowContacts => json!({"rule": "allow_contacts"}),
        tl::enums::PrivacyRule::PrivacyValueAllowAll => json!({"rule": "allow_all"}),
        tl::enums::PrivacyRule::PrivacyValueAllowUsers(u) => {
            json!({"rule": "allow_users", "users": u.users})
        }
        tl::enums::PrivacyRule::PrivacyValueDisallowContacts => {
            json!({"rule": "disallow_contacts"})
        }
        tl::enums::PrivacyRule::PrivacyValueDisallowAll => json!({"rule": "disallow_all"}),
        tl::enums::PrivacyRule::PrivacyValueDisallowUsers(u) => {
            json!({"rule": "disallow_users", "users": u.users})
        }
        tl::enums::PrivacyRule::PrivacyValueAllowChatParticipants(c) => {
            json!({"rule": "allow_chat_participants", "chats": c.chats})
        }
        tl::enums::PrivacyRule::PrivacyValueDisallowChatParticipants(c) => {
            json!({"rule": "disallow_chat_participants", "chats": c.chats})
        }
        tl::enums::PrivacyRule::PrivacyValueAllowCloseFriends => {
            json!({"rule": "allow_close_friends"})
        }
        tl::enums::PrivacyRule::PrivacyValueAllowPremium => json!({"rule": "allow_premium"}),
        tl::enums::PrivacyRule::PrivacyValueAllowBots => json!({"rule": "allow_bots"}),
        tl::enums::PrivacyRule::PrivacyValueDisallowBots => json!({"rule": "disallow_bots"}),
    }
}

fn parse_privacy_key(key: &str) -> Result<tl::enums::InputPrivacyKey, String> {
    match key.trim().to_ascii_lowercase().as_str() {
        "status" | "last_seen" | "status_timestamp" => Ok(tl::enums::InputPrivacyKey::StatusTimestamp),
        "chat_invite" | "groups" => Ok(tl::enums::InputPrivacyKey::ChatInvite),
        "phone_call" | "calls" => Ok(tl::enums::InputPrivacyKey::PhoneCall),
        "phone_p2p" | "p2p" => Ok(tl::enums::InputPrivacyKey::PhoneP2P),
        "forwards" => Ok(tl::enums::InputPrivacyKey::Forwards),
        "profile_photo" | "photo" => Ok(tl::enums::InputPrivacyKey::ProfilePhoto),
        "phone" | "phone_number" => Ok(tl::enums::InputPrivacyKey::PhoneNumber),
        "added_by_phone" => Ok(tl::enums::InputPrivacyKey::AddedByPhone),
        "voice_messages" | "voice" => Ok(tl::enums::InputPrivacyKey::VoiceMessages),
        "about" | "bio" => Ok(tl::enums::InputPrivacyKey::About),
        "birthday" => Ok(tl::enums::InputPrivacyKey::Birthday),
        other => Err(format!("Unknown privacy key '{other}'")),
    }
}

async fn get_me(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let me = acct
        .client
        .get_me()
        .await
        .map_err(|e| format!("get_me failed: {e}"))?;
    match &me.raw {
        tl::enums::User::User(u) => Ok(serde_json::to_string_pretty(&json!({
            "id": u.id,
            "first_name": u.first_name,
            "last_name": u.last_name,
            "username": u.username,
            "phone": u.phone,
            "is_bot": u.bot,
            "is_verified": u.verified,
            "is_premium": u.premium,
        }))
        .unwrap_or_else(|_| "{}".into())),
        tl::enums::User::Empty(e) => Ok(json!({ "id": e.id }).to_string()),
    }
}

async fn update_profile(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let first_name = arg_str(args, "first_name").map(|s| s.to_string());
    let last_name = arg_str(args, "last_name").map(|s| s.to_string());
    let about = arg_str(args, "about").map(|s| s.to_string());

    let res = acct
        .client
        .invoke(&tl::functions::account::UpdateProfile {
            first_name,
            last_name,
            about,
        })
        .await
        .map_err(|e| format!("account.updateProfile failed: {e}"))?;

    match res {
        tl::enums::User::User(u) => Ok(serde_json::to_string_pretty(&json!({
            "updated": true,
            "id": u.id,
            "first_name": u.first_name,
            "last_name": u.last_name,
            "username": u.username,
        }))
        .unwrap_or_else(|_| "{}".into())),
        tl::enums::User::Empty(e) => Ok(json!({"updated": true, "id": e.id}).to_string()),
    }
}

async fn set_profile_photo(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let raw_path = arg_str(args, "file_path")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "file_path is required".to_string())?;
    let path = ctx.validate_path(raw_path, true)?;

    let mut file = File::open(&path)
        .await
        .map_err(|e| format!("failed to open '{}': {e}", path.display()))?;
    let size = file
        .metadata()
        .await
        .map_err(|e| format!("failed to stat '{}': {e}", path.display()))?
        .len() as usize;
    let file_name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("photo.jpg")
        .to_string();

    let uploaded = acct
        .client
        .upload_stream(&mut file, size, file_name)
        .await
        .map_err(|e| format!("upload_stream failed: {e}"))?;

    acct.client
        .invoke(&tl::functions::photos::UploadProfilePhoto {
            fallback: false,
            bot: None,
            file: Some(uploaded.raw),
            video: None,
            video_start_ts: None,
            video_emoji_markup: None,
        })
        .await
        .map_err(|e| format!("photos.uploadProfilePhoto failed: {e}"))?;

    Ok(format!("Updated profile photo from '{}'", path.display()))
}

async fn delete_profile_photo(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let res = acct
        .client
        .invoke(&tl::functions::photos::GetUserPhotos {
            user_id: tl::enums::InputUser::UserSelf,
            offset: 0,
            max_id: 0,
            limit: 1,
        })
        .await
        .map_err(|e| format!("photos.getUserPhotos failed: {e}"))?;

    let photos = match res {
        tl::enums::photos::Photos::Photos(p) => p.photos,
        tl::enums::photos::Photos::Slice(p) => p.photos,
    };

    let Some(tl::enums::Photo::Photo(photo)) = photos.into_iter().next() else {
        return Ok("No profile photo to delete".to_string());
    };

    let deleted = acct
        .client
        .invoke(&tl::functions::photos::DeletePhotos {
            id: vec![tl::enums::InputPhoto::Photo(tl::types::InputPhoto {
                id: photo.id,
                access_hash: photo.access_hash,
                file_reference: photo.file_reference,
            })],
        })
        .await
        .map_err(|e| format!("photos.deletePhotos failed: {e}"))?;

    Ok(json!({
        "deleted": true,
        "deleted_photo_ids": deleted,
    })
    .to_string())
}

async fn get_privacy_settings(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let tl::enums::account::PrivacyRules::Rules(res) = acct
        .client
        .invoke(&tl::functions::account::GetPrivacy {
            key: tl::enums::InputPrivacyKey::StatusTimestamp,
        })
        .await
        .map_err(|e| format!("account.getPrivacy failed: {e}"))?;

    acct.remember_users_and_chats(&res.users, &res.chats).await;
    let rules: Vec<Value> = res.rules.iter().map(format_privacy_rule).collect();
    Ok(serde_json::to_string_pretty(&json!({
        "key": "status",
        "rules": rules,
    }))
    .unwrap_or_else(|_| "{}".into()))
}

async fn set_privacy_settings(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let key_str = arg_str(args, "key")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "key is required".to_string())?;
    let key = parse_privacy_key(key_str)?;

    let mut rules: Vec<tl::enums::InputPrivacyRule> = Vec::new();

    if let Some(arr) = args.get("allow_users").and_then(|v| v.as_array()) {
        let mut users = Vec::new();
        for item in arr {
            let peer = acct.resolve_peer(item).await?;
            users.push(peer.to_input_user()?);
        }
        if !users.is_empty() {
            rules.push(tl::enums::InputPrivacyRule::InputPrivacyValueAllowUsers(
                tl::types::InputPrivacyValueAllowUsers { users },
            ));
        }
    }

    if let Some(arr) = args.get("disallow_users").and_then(|v| v.as_array()) {
        let mut users = Vec::new();
        for item in arr {
            let peer = acct.resolve_peer(item).await?;
            users.push(peer.to_input_user()?);
        }
        if !users.is_empty() {
            rules.push(tl::enums::InputPrivacyRule::InputPrivacyValueDisallowUsers(
                tl::types::InputPrivacyValueDisallowUsers { users },
            ));
        }
    }

    if rules.is_empty() {
        rules.push(tl::enums::InputPrivacyRule::InputPrivacyValueAllowContacts);
    }

    let tl::enums::account::PrivacyRules::Rules(res) = acct
        .client
        .invoke(&tl::functions::account::SetPrivacy { key, rules })
        .await
        .map_err(|e| format!("account.setPrivacy failed: {e}"))?;

    let formatted: Vec<Value> = res.rules.iter().map(format_privacy_rule).collect();
    Ok(serde_json::to_string_pretty(&json!({
        "key": key_str,
        "rules": formatted,
    }))
    .unwrap_or_else(|_| "{}".into()))
}

async fn get_full_user(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let raw = args
        .get("username")
        .ok_or_else(|| "username is required".to_string())?;
    let peer = acct.resolve_peer(raw).await?;
    let input_user = peer.to_input_user()?;

    let tl::enums::users::UserFull::Full(uf) = acct
        .client
        .invoke(&tl::functions::users::GetFullUser { id: input_user })
        .await
        .map_err(|e| format!("users.getFullUser failed: {e}"))?;

    acct.remember_users_and_chats(&uf.users, &uf.chats).await;
    let tl::enums::UserFull::Full(full) = uf.full_user;
    let user_obj = uf.users.iter().find_map(|u| match u {
        tl::enums::User::User(u) if u.id == full.id => Some(u),
        _ => None,
    });

    Ok(serde_json::to_string_pretty(&json!({
        "id": full.id,
        "first_name": user_obj.and_then(|u| u.first_name.clone()),
        "last_name": user_obj.and_then(|u| u.last_name.clone()),
        "username": user_obj.and_then(|u| u.username.clone()).or(peer.username),
        "phone": user_obj.and_then(|u| u.phone.clone()),
        "bio": full.about,
        "common_chats_count": full.common_chats_count,
        "personal_channel_id": full.personal_channel_id,
        "blocked": full.blocked,
        "bot": user_obj.map(|u| u.bot).unwrap_or(false),
        "verified": user_obj.map(|u| u.verified).unwrap_or(false),
        "premium": user_obj.map(|u| u.premium).unwrap_or(false),
    }))
    .unwrap_or_else(|_| "{}".into()))
}

async fn get_bot_info(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let bot_username = arg_str(args, "bot_username")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "bot_username is required".to_string())?;
    let peer = acct
        .resolve_peer(&Value::String(bot_username.to_string()))
        .await?;
    let input_user = peer.to_input_user()?;

    let tl::enums::users::UserFull::Full(uf) = acct
        .client
        .invoke(&tl::functions::users::GetFullUser {
            id: input_user.clone(),
        })
        .await
        .map_err(|e| format!("users.getFullUser failed: {e}"))?;
    acct.remember_users_and_chats(&uf.users, &uf.chats).await;

    let tl::enums::UserFull::Full(full) = uf.full_user;
    let user_obj = uf.users.iter().find_map(|u| match u {
        tl::enums::User::User(u) if u.id == full.id => Some(u),
        _ => None,
    });

    let (description, commands) = match full.bot_info {
        Some(tl::enums::BotInfo::Info(bi)) => {
            let cmds: Vec<Value> = bi
                .commands
                .unwrap_or_default()
                .into_iter()
                .map(|c| {
                    let tl::enums::BotCommand::Command(cmd) = c;
                    json!({
                        "command": cmd.command,
                        "description": cmd.description,
                    })
                })
                .collect();
            (bi.description, cmds)
        }
        None => (None, Vec::new()),
    };

    Ok(serde_json::to_string_pretty(&json!({
        "id": full.id,
        "first_name": user_obj.and_then(|u| u.first_name.clone()),
        "last_name": user_obj.and_then(|u| u.last_name.clone()),
        "username": user_obj.and_then(|u| u.username.clone()).or(peer.username),
        "is_bot": user_obj.map(|u| u.bot).unwrap_or(false),
        "about": full.about,
        "description": description,
        "commands": commands,
    }))
    .unwrap_or_else(|_| "{}".into()))
}

async fn set_bot_commands(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let _bot_username = arg_str(args, "bot_username")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "bot_username is required".to_string())?;
    let raw_cmds = args
        .get("commands")
        .and_then(|v| v.as_array())
        .ok_or_else(|| "commands must be an array".to_string())?;

    let mut commands = Vec::with_capacity(raw_cmds.len());
    for item in raw_cmds {
        let command = item
            .get("command")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .trim_start_matches('/')
            .to_string();
        let description = item
            .get("description")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        if command.is_empty() {
            continue;
        }
        commands.push(tl::enums::BotCommand::Command(tl::types::BotCommand {
            ephemeral: false,
            command,
            description,
        }));
    }

    acct.client
        .invoke(&tl::functions::bots::SetBotCommands {
            scope: tl::enums::BotCommandScope::Default,
            lang_code: String::new(),
            commands,
        })
        .await
        .map_err(|e| format!("bots.setBotCommands failed: {e}"))?;

    Ok("Updated bot commands".to_string())
}

async fn get_user_photos(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let raw_user = args
        .get("user_id")
        .ok_or_else(|| "user_id is required".to_string())?;
    let limit = arg_i32(args, "limit").unwrap_or(10).clamp(1, 100);
    let peer = acct.resolve_peer(raw_user).await?;
    let input_user = peer.to_input_user()?;

    let res = acct
        .client
        .invoke(&tl::functions::photos::GetUserPhotos {
            user_id: input_user,
            offset: 0,
            max_id: 0,
            limit,
        })
        .await
        .map_err(|e| format!("photos.getUserPhotos failed: {e}"))?;

    let photos = match res {
        tl::enums::photos::Photos::Photos(p) => p.photos,
        tl::enums::photos::Photos::Slice(p) => p.photos,
    };

    let out: Vec<Value> = photos
        .into_iter()
        .filter_map(|p| match p {
            tl::enums::Photo::Photo(p) => Some(json!({
                "id": p.id,
                "date": p.date,
                "dc_id": p.dc_id,
                "has_stickers": p.has_stickers,
            })),
            tl::enums::Photo::Empty(_) => None,
        })
        .collect();

    Ok(serde_json::to_string_pretty(&out).unwrap_or_else(|_| "[]".into()))
}

async fn get_user_status(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let raw_user = args
        .get("user_id")
        .ok_or_else(|| "user_id is required".to_string())?;
    let peer = acct.resolve_peer(raw_user).await?;
    let input_user = peer.to_input_user()?;

    let users = acct
        .client
        .invoke(&tl::functions::users::GetUsers {
            id: vec![input_user],
        })
        .await
        .map_err(|e| format!("users.getUsers failed: {e}"))?;

    let Some(tl::enums::User::User(u)) = users.into_iter().next() else {
        return Err(format!("User {} not found", peer.id));
    };

    let status_json = match u.status {
        Some(tl::enums::UserStatus::Online(s)) => json!({
            "status": "online",
            "expires": s.expires,
        }),
        Some(tl::enums::UserStatus::Offline(s)) => json!({
            "status": "offline",
            "was_online": s.was_online,
        }),
        Some(tl::enums::UserStatus::Recently(_)) => json!({ "status": "recently" }),
        Some(tl::enums::UserStatus::LastWeek(_)) => json!({ "status": "last_week" }),
        Some(tl::enums::UserStatus::LastMonth(_)) => json!({ "status": "last_month" }),
        Some(tl::enums::UserStatus::Empty) | None => json!({ "status": "unknown" }),
    };

    Ok(serde_json::to_string_pretty(&json!({
        "user_id": u.id,
        "username": u.username,
        "status": status_json,
    }))
    .unwrap_or_else(|_| "{}".into()))
}
