use std::sync::Arc;

use grammers_tl_types as tl;
use serde_json::{Value, json};
use url::Url;

use crate::context::{AppContext, ToolResult, arg_str};

pub mod chats;
pub mod contacts;
pub mod events;
pub mod folders;
pub mod groups;
pub mod media;
pub mod messages;
pub mod profile;

pub async fn dispatch(ctx: &Arc<AppContext>, name: &str, args: &Value) -> ToolResult {
    if name == "list_accounts" {
        return list_accounts(ctx).await;
    }
    if let Some(res) = contacts::dispatch(ctx, name, args).await {
        return res;
    }
    if let Some(res) = chats::dispatch(ctx, name, args).await {
        return res;
    }
    if let Some(res) = profile::dispatch(ctx, name, args).await {
        return res;
    }
    if let Some(res) = folders::dispatch(ctx, name, args).await {
        return res;
    }
    if let Some(res) = events::dispatch(ctx, name, args).await {
        return res;
    }
    if let Some(res) = messages::dispatch(ctx, name, args).await {
        return res;
    }
    if let Some(res) = groups::dispatch(ctx, name, args).await {
        return res;
    }
    if let Some(res) = media::dispatch(ctx, name, args).await {
        return res;
    }
    if name == "preview_note_link" {
        return preview_note_link(ctx, args).await;
    }

    Err(format!("Unknown tool: '{name}'"))
}

async fn list_accounts(ctx: &Arc<AppContext>) -> ToolResult {
    let mut labels: Vec<&String> = ctx.accounts.keys().collect();
    labels.sort();

    let mut out = Vec::with_capacity(labels.len());
    for label in labels {
        let Some(acct) = ctx.accounts.get(label) else {
            continue;
        };
        let is_default = label == &ctx.default_account;
        match acct.client.get_me().await {
            Ok(me) => {
                let (id, username, phone, is_bot) = match &me.raw {
                    tl::enums::User::User(u) => {
                        (u.id, u.username.clone(), u.phone.clone(), u.bot)
                    }
                    tl::enums::User::Empty(e) => (e.id, None, None, false),
                };
                out.push(json!({
                    "account": label,
                    "default": is_default,
                    "id": id,
                    "name": me.full_name(),
                    "username": username,
                    "phone": phone,
                    "is_bot": is_bot,
                }));
            }
            Err(e) => {
                out.push(json!({
                    "account": label,
                    "default": is_default,
                    "error": format!("get_me failed: {e}"),
                }));
            }
        }
    }

    Ok(serde_json::to_string_pretty(&out).unwrap_or_else(|_| "[]".into()))
}

async fn preview_note_link(ctx: &Arc<AppContext>, args: &Value) -> ToolResult {
    let acct = ctx.account(args)?;
    let raw_url = arg_str(args, "url")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "url is required".to_string())?;

    let parsed = Url::parse(raw_url).map_err(|e| format!("Invalid URL '{raw_url}': {e}"))?;
    if parsed.scheme() != "https" {
        return Err("Only HTTPS URLs are accepted".to_string());
    }

    let tl::enums::messages::WebPagePreview::Preview(preview) = acct
        .client
        .invoke(&tl::functions::messages::GetWebPagePreview {
            message: raw_url.to_string(),
            entities: None,
        })
        .await
        .map_err(|e| format!("messages.getWebPagePreview failed: {e}"))?;

    match preview.media {
        tl::enums::MessageMedia::WebPage(mp) => match mp.webpage {
            tl::enums::WebPage::Page(wp) => {
                let photo_dims = wp.photo.and_then(|p| match p {
                    tl::enums::Photo::Photo(photo) => photo
                        .sizes
                        .into_iter()
                        .filter_map(|sz| match sz {
                            tl::enums::PhotoSize::Size(s) => Some((s.w, s.h)),
                            tl::enums::PhotoSize::Progressive(s) => Some((s.w, s.h)),
                            _ => None,
                        })
                        .max_by_key(|(w, h)| (*w as i64) * (*h as i64)),
                    _ => None,
                });
                Ok(serde_json::to_string_pretty(&json!({
                    "state": "ready",
                    "url": wp.url,
                    "display_url": wp.display_url,
                    "site_name": wp.site_name,
                    "title": wp.title,
                    "description": wp.description,
                    "has_photo": photo_dims.is_some(),
                    "photo_width": photo_dims.map(|(w, _)| w),
                    "photo_height": photo_dims.map(|(_, h)| h),
                }))
                .unwrap_or_else(|_| "{}".into()))
            }
            tl::enums::WebPage::Pending(wp) => Ok(serde_json::to_string_pretty(&json!({
                "state": "pending",
                "url": wp.url.unwrap_or_else(|| raw_url.to_string()),
                "date": wp.date,
            }))
            .unwrap_or_else(|_| "{}".into())),
            tl::enums::WebPage::Empty(wp) => Ok(serde_json::to_string_pretty(&json!({
                "state": "empty",
                "url": wp.url.unwrap_or_else(|| raw_url.to_string()),
            }))
            .unwrap_or_else(|_| "{}".into())),
            tl::enums::WebPage::NotModified(_) => Ok(serde_json::to_string_pretty(&json!({
                "state": "not_modified",
                "url": raw_url,
            }))
            .unwrap_or_else(|_| "{}".into())),
        },
        _ => Ok(serde_json::to_string_pretty(&json!({
            "state": "empty",
            "url": raw_url,
        }))
        .unwrap_or_else(|_| "{}".into())),
    }
}
