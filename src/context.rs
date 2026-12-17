use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use grammers_client::Client;
use grammers_tl_types as tl;
use serde_json::Value;
use tokio::sync::{RwLock, broadcast};

#[derive(Clone, Debug)]
pub struct IncomingEvent {
    pub account: String,
    pub chat_id: i64,
    pub message_id: i32,
    pub sender_id: i64,
    pub text: String,
    pub date: i32,
    pub is_outgoing: bool,
}

#[derive(Clone, Debug)]
pub struct CachedPeer {
    pub id: i64,
    pub kind: PeerKind,
    pub access_hash: i64,
    pub username: Option<String>,
    pub title: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerKind {
    User,
    Chat,
    Channel,
}

impl CachedPeer {
    pub fn to_input_peer(&self) -> tl::enums::InputPeer {
        match self.kind {
            PeerKind::User => tl::enums::InputPeer::User(tl::types::InputPeerUser {
                user_id: self.id,
                access_hash: self.access_hash,
            }),
            PeerKind::Chat => tl::enums::InputPeer::Chat(tl::types::InputPeerChat {
                chat_id: self.id.abs(),
            }),
            PeerKind::Channel => {
                let raw = normalize_channel_id(self.id);
                tl::enums::InputPeer::Channel(tl::types::InputPeerChannel {
                    channel_id: raw,
                    access_hash: self.access_hash,
                })
            }
        }
    }

    pub fn to_input_channel(&self) -> Result<tl::enums::InputChannel, String> {
        if self.kind != PeerKind::Channel {
            return Err(format!("peer {} is not a channel/supergroup", self.id));
        }
        Ok(tl::enums::InputChannel::Channel(tl::types::InputChannel {
            channel_id: normalize_channel_id(self.id),
            access_hash: self.access_hash,
        }))
    }

    pub fn to_input_user(&self) -> Result<tl::enums::InputUser, String> {
        if self.kind != PeerKind::User {
            return Err(format!("peer {} is not a user", self.id));
        }
        Ok(tl::enums::InputUser::User(tl::types::InputUser {
            user_id: self.id,
            access_hash: self.access_hash,
        }))
    }
}

pub fn normalize_channel_id(id: i64) -> i64 {
    if id <= -1_000_000_000_000 {
        (-id) - 1_000_000_000_000
    } else {
        id.abs()
    }
}

pub fn marked_channel_id(raw_channel_id: i64) -> i64 {
    -(1_000_000_000_000 + raw_channel_id.abs())
}

pub fn marked_chat_id(raw_chat_id: i64) -> i64 {
    -(raw_chat_id.abs())
}

pub struct AccountHandle {
    pub label: String,
    pub client: Client,
    pub peers_by_id: RwLock<HashMap<i64, CachedPeer>>,
    pub peers_by_username: RwLock<HashMap<String, i64>>,
    pub event_tx: broadcast::Sender<IncomingEvent>,
}

impl AccountHandle {
    pub async fn remember_peer(&self, peer: CachedPeer) {
        if let Some(u) = &peer.username {
            let key = u.trim_start_matches('@').to_lowercase();
            if !key.is_empty() {
                self.peers_by_username.write().await.insert(key, peer.id);
            }
        }
        self.peers_by_id.write().await.insert(peer.id, peer);
    }

    pub async fn remember_users_and_chats(
        &self,
        users: &[tl::enums::User],
        chats: &[tl::enums::Chat],
    ) {
        for u in users {
            if let tl::enums::User::User(u) = u {
                let mut title = u.first_name.clone().unwrap_or_default();
                if let Some(last) = &u.last_name {
                    if !last.is_empty() {
                        if !title.is_empty() {
                            title.push(' ');
                        }
                        title.push_str(last);
                    }
                }
                self.remember_peer(CachedPeer {
                    id: u.id,
                    kind: PeerKind::User,
                    access_hash: u.access_hash.unwrap_or(0),
                    username: u.username.clone(),
                    title,
                })
                .await;
            }
        }
        for c in chats {
            match c {
                tl::enums::Chat::Chat(c) => {
                    self.remember_peer(CachedPeer {
                        id: marked_chat_id(c.id),
                        kind: PeerKind::Chat,
                        access_hash: 0,
                        username: None,
                        title: c.title.clone(),
                    })
                    .await;
                }
                tl::enums::Chat::Channel(ch) => {
                    self.remember_peer(CachedPeer {
                        id: marked_channel_id(ch.id),
                        kind: PeerKind::Channel,
                        access_hash: ch.access_hash.unwrap_or(0),
                        username: ch.username.clone(),
                        title: ch.title.clone(),
                    })
                    .await;
                }
                _ => {}
            }
        }
    }

    /// Resolves `"me"`, `@username`, numeric ID (user / `-chat` / `-100channel`), or title substring.
    pub async fn resolve_peer(&self, raw: &Value) -> Result<CachedPeer, String> {
        let s = match raw {
            Value::String(s) => s.trim().to_string(),
            Value::Number(n) => n.to_string(),
            _ => return Err("chat_id / entity is required".into()),
        };
        if s.is_empty() {
            return Err("chat_id / entity is empty".into());
        }
        if s.eq_ignore_ascii_case("me") || s.eq_ignore_ascii_case("self") {
            let me = self
                .client
                .get_me()
                .await
                .map_err(|e| format!("get_me failed: {e}"))?;
            let (uid, access_hash, username) = match &me.raw {
                tl::enums::User::User(u) => (u.id, u.access_hash.unwrap_or(0), u.username.clone()),
                tl::enums::User::Empty(u) => (u.id, 0, None),
            };
            let peer = CachedPeer {
                id: uid,
                kind: PeerKind::User,
                access_hash,
                username,
                title: me.full_name(),
            };
            self.remember_peer(peer.clone()).await;
            return Ok(peer);
        }

        if let Ok(num) = s.parse::<i64>() {
            if let Some(found) = self.peers_by_id.read().await.get(&num).cloned() {
                return Ok(found);
            }
            // Try channel marked/unmarked variants in cache.
            if num > 0 {
                let ch_marked = marked_channel_id(num);
                if let Some(found) = self.peers_by_id.read().await.get(&ch_marked).cloned() {
                    return Ok(found);
                }
                let chat_marked = marked_chat_id(num);
                if let Some(found) = self.peers_by_id.read().await.get(&chat_marked).cloned() {
                    return Ok(found);
                }
            }
            // Warm dialogs once on cache miss.
            let _ = self.warm_dialogs_limit(200).await;
            if let Some(found) = self.peers_by_id.read().await.get(&num).cloned() {
                return Ok(found);
            }
            if num < 0 && num > -1_000_000_000_000 {
                return Ok(CachedPeer {
                    id: num,
                    kind: PeerKind::Chat,
                    access_hash: 0,
                    username: None,
                    title: num.to_string(),
                });
            }
            // Fallback: try fetching user by ID with access_hash=0.
            if num > 0 {
                return Ok(CachedPeer {
                    id: num,
                    kind: PeerKind::User,
                    access_hash: 0,
                    username: None,
                    title: num.to_string(),
                });
            }
            return Err(format!("Cannot resolve chat/entity {num}"));
        }

        let uname = s.trim_start_matches('@').to_lowercase();
        if let Some(id) = self.peers_by_username.read().await.get(&uname).copied() {
            if let Some(p) = self.peers_by_id.read().await.get(&id).cloned() {
                return Ok(p);
            }
        }

        // Resolve username via MTProto contacts.resolveUsername
        let res = self
            .client
            .invoke(&tl::functions::contacts::ResolveUsername {
                username: uname.clone(),
                referer: None,
            })
            .await
            .map_err(|e| format!("resolve_username(@{uname}) failed: {e}"))?;
        let tl::enums::contacts::ResolvedPeer::Peer(rp) = res;
        self.remember_users_and_chats(&rp.users, &rp.chats).await;
        let id = match rp.peer {
            tl::enums::Peer::User(u) => u.user_id,
            tl::enums::Peer::Chat(c) => marked_chat_id(c.chat_id),
            tl::enums::Peer::Channel(ch) => marked_channel_id(ch.channel_id),
        };
        self.peers_by_id
            .read()
            .await
            .get(&id)
            .cloned()
            .ok_or_else(|| format!("Resolved peer {id} missing from response"))
    }

    pub async fn warm_dialogs_limit(&self, limit: i32) -> Result<usize, String> {
        let res = self
            .client
            .invoke(&tl::functions::messages::GetDialogs {
                exclude_pinned: false,
                folder_id: None,
                offset_date: 0,
                offset_id: 0,
                offset_peer: tl::enums::InputPeer::Empty,
                limit: limit.clamp(1, 500),
                hash: 0,
            })
            .await
            .map_err(|e| format!("getDialogs failed: {e}"))?;
        match res {
            tl::enums::messages::Dialogs::Dialogs(d) => {
                let n = d.dialogs.len();
                self.remember_users_and_chats(&d.users, &d.chats).await;
                Ok(n)
            }
            tl::enums::messages::Dialogs::Slice(d) => {
                let n = d.dialogs.len();
                self.remember_users_and_chats(&d.users, &d.chats).await;
                Ok(n)
            }
            tl::enums::messages::Dialogs::NotModified(_) => Ok(0),
        }
    }
}

pub struct AppContext {
    pub default_account: String,
    pub accounts: HashMap<String, Arc<AccountHandle>>,
    pub allowed_roots: Vec<PathBuf>,
    pub presentation_watches: RwLock<HashMap<String, Vec<IncomingEvent>>>,
}

impl AppContext {
    pub fn account(&self, args: &Value) -> Result<Arc<AccountHandle>, String> {
        let label = args
            .get("account")
            .and_then(|v| v.as_str())
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .unwrap_or(&self.default_account);
        self.accounts
            .get(label)
            .cloned()
            .ok_or_else(|| format!("Unknown account '{label}'"))
    }

    pub fn validate_path(&self, raw: &str, must_exist: bool) -> Result<PathBuf, String> {
        let p = Path::new(raw);
        let canonical = if must_exist {
            std::fs::canonicalize(p).map_err(|e| format!("Invalid path '{raw}': {e}"))?
        } else {
            let parent = p.parent().unwrap_or_else(|| Path::new("."));
            let canon_parent = std::fs::canonicalize(parent)
                .map_err(|e| format!("Invalid parent directory for '{raw}': {e}"))?;
            let fname = p
                .file_name()
                .ok_or_else(|| format!("Missing filename in '{raw}'"))?;
            canon_parent.join(fname)
        };
        if self.allowed_roots.is_empty() {
            return Ok(canonical);
        }
        for root in &self.allowed_roots {
            if let Ok(canon_root) = std::fs::canonicalize(root) {
                if canonical.starts_with(&canon_root) {
                    return Ok(canonical);
                }
            }
        }
        Err(format!(
            "Path '{}' is outside allowed roots",
            canonical.display()
        ))
    }
}

pub type ToolResult = Result<String, String>;

pub fn arg_str<'a>(args: &'a Value, key: &str) -> Option<&'a str> {
    args.get(key).and_then(|v| v.as_str())
}

pub fn arg_i64(args: &Value, key: &str) -> Option<i64> {
    args.get(key).and_then(|v| {
        v.as_i64()
            .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
    })
}

pub fn arg_i32(args: &Value, key: &str) -> Option<i32> {
    arg_i64(args, key).and_then(|n| i32::try_from(n).ok())
}

pub fn arg_bool(args: &Value, key: &str, default: bool) -> bool {
    args.get(key)
        .and_then(|v| {
            v.as_bool().or_else(|| {
                v.as_str()
                    .map(|s| matches!(s.to_ascii_lowercase().as_str(), "true" | "1" | "yes"))
            })
        })
        .unwrap_or(default)
}

pub fn rand_i64() -> i64 {
    let mut buf = [0u8; 8];
    let _ = getrandom::fill(&mut buf);
    i64::from_le_bytes(buf)
}
