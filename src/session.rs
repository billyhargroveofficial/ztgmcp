use std::collections::HashMap;
use std::fmt;
use std::fs;
use std::io::Write;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6};
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use grammers_session::types::{ChannelState, DcOption, PeerId, PeerInfo, UpdateState, UpdatesState};
use grammers_session::{BoxFuture, Session, SessionData};
use serde::{Deserialize, Serialize};

const TELETHON_V1_PREFIX: char = '1';
const IPV4_PAYLOAD_LEN: usize = 1 + 4 + 2 + 256; // 263 bytes
const IPV6_PAYLOAD_LEN: usize = 1 + 16 + 2 + 256; // 275 bytes

#[derive(Serialize, Deserialize)]
struct PersistedSession {
    home_dc: i32,
    dc_options: Vec<DcOption>,
    peer_infos: Vec<PeerInfo>,
    updates_state: UpdatesState,
}

impl From<&SessionData> for PersistedSession {
    fn from(data: &SessionData) -> Self {
        Self {
            home_dc: data.home_dc,
            dc_options: data.dc_options.values().cloned().collect(),
            peer_infos: data.peer_infos.values().cloned().collect(),
            updates_state: data.updates_state.clone(),
        }
    }
}

impl From<PersistedSession> for SessionData {
    fn from(p: PersistedSession) -> Self {
        let mut defaults = SessionData::default();
        defaults.home_dc = p.home_dc;
        for opt in p.dc_options {
            defaults.dc_options.insert(opt.id, opt);
        }
        let mut peer_infos = HashMap::with_capacity(p.peer_infos.len());
        for info in p.peer_infos {
            peer_infos.insert(info.id(), info);
        }
        defaults.peer_infos = peer_infos;
        defaults.updates_state = p.updates_state;
        defaults
    }
}

#[derive(Debug)]
pub enum SessionError {
    Poisoned,
    InvalidFormat(String),
    Io(std::io::Error),
    Serde(serde_json::Error),
}

impl fmt::Display for SessionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Poisoned => write!(f, "session lock poisoned"),
            Self::InvalidFormat(msg) => write!(f, "invalid Telethon StringSession: {msg}"),
            Self::Io(e) => write!(f, "session io error: {e}"),
            Self::Serde(e) => write!(f, "session codec error: {e}"),
        }
    }
}

impl std::error::Error for SessionError {}

/// Decoded Telethon v1 StringSession fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedTelethonSession {
    pub dc_id: u8,
    pub ipv4: Option<SocketAddrV4>,
    pub ipv6: Option<SocketAddrV6>,
    pub port: u16,
    pub auth_key: [u8; 256],
}

/// Parses a Telethon v1 `StringSession` into raw DC, address, port, and 256-byte auth key.
///
/// Format: `'1'` prefix + URL-safe base64 (with or without `=` padding) of:
/// `dc_id (1B) | ip (4B IPv4 or 16B IPv6) | port (2B big-endian) | auth_key (256B)`.
pub fn decode_telethon_string_session(raw: &str) -> Result<DecodedTelethonSession, SessionError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(SessionError::InvalidFormat("empty session string".into()));
    }

    let mut chars = trimmed.chars();
    let version = chars
        .next()
        .ok_or_else(|| SessionError::InvalidFormat("missing version prefix".into()))?;
    if version != TELETHON_V1_PREFIX {
        return Err(SessionError::InvalidFormat(format!(
            "unsupported StringSession version '{version}' (expected '1')"
        )));
    }

    let b64_part = chars.as_str().trim_end_matches('=');
    let payload = URL_SAFE_NO_PAD
        .decode(b64_part)
        .map_err(|e| SessionError::InvalidFormat(format!("base64 decode failed: {e}")))?;

    let (dc_id, ipv4, ipv6, port, auth_slice) = match payload.len() {
        IPV4_PAYLOAD_LEN => {
            let dc_id = payload[0];
            let ip = Ipv4Addr::new(payload[1], payload[2], payload[3], payload[4]);
            let port = u16::from_be_bytes([payload[5], payload[6]]);
            (
                dc_id,
                Some(SocketAddrV4::new(ip, port)),
                None,
                port,
                &payload[7..],
            )
        }
        IPV6_PAYLOAD_LEN => {
            let dc_id = payload[0];
            let mut ip_bytes = [0u8; 16];
            ip_bytes.copy_from_slice(&payload[1..17]);
            let ip = Ipv6Addr::from(ip_bytes);
            let port = u16::from_be_bytes([payload[17], payload[18]]);
            (
                dc_id,
                None,
                Some(SocketAddrV6::new(ip, port, 0, 0)),
                port,
                &payload[19..],
            )
        }
        n => {
            return Err(SessionError::InvalidFormat(format!(
                "unexpected decoded length {n} (expected {IPV4_PAYLOAD_LEN} for IPv4 or {IPV6_PAYLOAD_LEN} for IPv6)"
            )));
        }
    };

    if dc_id == 0 {
        return Err(SessionError::InvalidFormat("dc_id cannot be 0".into()));
    }

    let mut auth_key = [0u8; 256];
    auth_key.copy_from_slice(auth_slice);

    Ok(DecodedTelethonSession {
        dc_id,
        ipv4,
        ipv6,
        port,
        auth_key,
    })
}

/// Converts a Telethon v1 StringSession directly into a grammers `SessionData`.
pub fn session_data_from_telethon_string(raw: &str) -> Result<SessionData, SessionError> {
    let decoded = decode_telethon_string_session(raw)?;
    let dc_id = i32::from(decoded.dc_id);

    let mut data = SessionData::default();
    data.home_dc = dc_id;

    let mut opt = data.dc_options.remove(&dc_id).unwrap_or_else(|| {
        let ipv4 = decoded
            .ipv4
            .unwrap_or_else(|| SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, decoded.port));
        let ipv6 = decoded.ipv6.unwrap_or_else(|| {
            SocketAddrV6::new(ipv4.ip().to_ipv6_mapped(), decoded.port, 0, 0)
        });
        DcOption {
            id: dc_id,
            ipv4,
            ipv6,
            auth_key: None,
        }
    });

    if let Some(v4) = decoded.ipv4 {
        opt.ipv4 = v4;
    }
    if let Some(v6) = decoded.ipv6 {
        opt.ipv6 = v6;
    }
    opt.auth_key = Some(decoded.auth_key);

    data.dc_options.insert(dc_id, opt);
    Ok(data)
}

/// In-memory `grammers_session::Session` with Telethon StringSession import
/// and optional atomic JSON file persistence (`--session-file`).
pub struct MemorySession {
    path: Option<PathBuf>,
    data: Mutex<SessionData>,
}

impl MemorySession {
    pub fn new(data: SessionData) -> Self {
        Self {
            path: None,
            data: Mutex::new(data),
        }
    }

    pub fn from_telethon_string(raw: &str) -> Result<Self, SessionError> {
        let data = session_data_from_telethon_string(raw)?;
        Ok(Self::new(data))
    }

    pub fn open_file(path: impl Into<PathBuf>) -> Result<Self, SessionError> {
        let path = path.into();
        let data = Self::load_file_data(&path)?.unwrap_or_default();
        Ok(Self {
            path: Some(path),
            data: Mutex::new(data),
        })
    }

    /// Initializes a session from an optional Telethon StringSession and optional JSON file path.
    ///
    /// If the Telethon StringSession is provided, its home DC and auth key are imported; if a
    /// persistent session file also exists, cached peer info and update state are preserved when
    /// the home DC matches. If only a file path is provided, it is loaded (or initialized empty).
    pub fn open(
        session_string: Option<&str>,
        session_file: Option<PathBuf>,
    ) -> Result<Self, SessionError> {
        let file_data = match &session_file {
            Some(p) => Self::load_file_data(p)?,
            None => None,
        };

        let data = match (session_string, file_data) {
            (Some(raw), Some(mut existing)) => {
                let imported = session_data_from_telethon_string(raw)?;
                let dc_id = imported.home_dc;
                if existing.home_dc == dc_id {
                    if let Some(opt) = imported.dc_options.get(&dc_id).cloned() {
                        existing.dc_options.insert(dc_id, opt);
                    }
                    existing
                } else {
                    imported
                }
            }
            (Some(raw), None) => session_data_from_telethon_string(raw)?,
            (None, Some(existing)) => existing,
            (None, None) => SessionData::default(),
        };

        let session = Self {
            path: session_file,
            data: Mutex::new(data),
        };
        if session.path.is_some() {
            let _ = session.save();
        }
        Ok(session)
    }

    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    pub fn snapshot(&self) -> Result<SessionData, SessionError> {
        let data = self.lock_data()?;
        Ok(SessionData {
            home_dc: data.home_dc,
            dc_options: data.dc_options.clone(),
            peer_infos: data.peer_infos.clone(),
            updates_state: data.updates_state.clone(),
        })
    }

    pub fn save(&self) -> Result<(), SessionError> {
        let Some(path) = &self.path else {
            return Ok(());
        };
        let data = self.lock_data()?;
        Self::write_atomic(path, &data)
    }

    fn lock_data(&self) -> Result<MutexGuard<'_, SessionData>, SessionError> {
        self.data.lock().map_err(|_| SessionError::Poisoned)
    }

    fn load_file_data(path: &Path) -> Result<Option<SessionData>, SessionError> {
        if !path.exists() {
            return Ok(None);
        }
        let bytes = fs::read(path).map_err(SessionError::Io)?;
        if bytes.is_empty() {
            return Ok(None);
        }
        match serde_json::from_slice::<PersistedSession>(&bytes) {
            Ok(persisted) => Ok(Some(SessionData::from(persisted))),
            Err(_) => Ok(None),
        }
    }

    fn write_atomic(path: &Path, data: &SessionData) -> Result<(), SessionError> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent).map_err(SessionError::Io)?;
            }
        }
        let persisted = PersistedSession::from(data);
        let bytes = serde_json::to_vec(&persisted).map_err(SessionError::Serde)?;
        let tmp_path = PathBuf::from(format!("{}.tmp", path.display()));
        {
            let mut opts = fs::OpenOptions::new();
            opts.create(true).truncate(true).write(true);
            #[cfg(unix)]
            opts.mode(0o600);
            let mut f = opts.open(&tmp_path).map_err(SessionError::Io)?;
            f.write_all(&bytes).map_err(SessionError::Io)?;
            f.sync_all().map_err(SessionError::Io)?;
        }
        fs::rename(&tmp_path, path).map_err(SessionError::Io)?;
        Ok(())
    }

    fn maybe_persist(&self, data: &SessionData) -> Result<(), SessionError> {
        if let Some(path) = &self.path {
            Self::write_atomic(path, data)?;
        }
        Ok(())
    }
}

impl Session for MemorySession {
    type Error = SessionError;

    fn home_dc_id(&self) -> Result<i32, Self::Error> {
        Ok(self.lock_data()?.home_dc)
    }

    fn set_home_dc_id(&self, dc_id: i32) -> BoxFuture<'_, Result<(), Self::Error>> {
        Box::pin(async move {
            let mut data = self.lock_data()?;
            data.home_dc = dc_id;
            self.maybe_persist(&data)?;
            Ok(())
        })
    }

    fn dc_option(&self, dc_id: i32) -> Result<Option<DcOption>, Self::Error> {
        Ok(self.lock_data()?.dc_options.get(&dc_id).cloned())
    }

    fn set_dc_option(&self, dc_option: &DcOption) -> BoxFuture<'_, Result<(), Self::Error>> {
        let dc_option = dc_option.clone();
        Box::pin(async move {
            let mut data = self.lock_data()?;
            let should_persist = dc_option.auth_key.is_some();
            data.dc_options.insert(dc_option.id, dc_option);
            if should_persist {
                self.maybe_persist(&data)?;
            }
            Ok(())
        })
    }

    fn peer(&self, peer: PeerId) -> BoxFuture<'_, Result<Option<PeerInfo>, Self::Error>> {
        Box::pin(async move { Ok(self.lock_data()?.peer_infos.get(&peer).cloned()) })
    }

    fn cache_peer(&self, peer: PeerInfo) -> BoxFuture<'_, Result<(), Self::Error>> {
        Box::pin(async move {
            let mut data = self.lock_data()?;
            let is_new = !data.peer_infos.contains_key(&peer.id());
            let is_self = matches!(
                peer,
                PeerInfo::User {
                    is_self: Some(true),
                    ..
                }
            );
            data.peer_infos
                .entry(peer.id())
                .or_insert_with(|| peer.clone())
                .extend_info(&peer);
            if is_new || is_self {
                let _ = self.maybe_persist(&data);
            }
            Ok(())
        })
    }

    fn updates_state(&self) -> BoxFuture<'_, Result<UpdatesState, Self::Error>> {
        Box::pin(async move { Ok(self.lock_data()?.updates_state.clone()) })
    }

    fn set_update_state(&self, update: UpdateState) -> BoxFuture<'_, Result<(), Self::Error>> {
        Box::pin(async move {
            let mut data = self.lock_data()?;
            match update {
                UpdateState::All(updates_state) => {
                    data.updates_state = updates_state;
                }
                UpdateState::Primary { pts, date, seq } => {
                    data.updates_state.pts = pts;
                    data.updates_state.date = date;
                    data.updates_state.seq = seq;
                }
                UpdateState::Secondary { qts } => {
                    data.updates_state.qts = qts;
                }
                UpdateState::Channel { id, pts } => {
                    data.updates_state.channels.retain(|c| c.id != id);
                    data.updates_state.channels.push(ChannelState { id, pts });
                }
            }
            let _ = self.maybe_persist(&data);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::engine::general_purpose::URL_SAFE;

    fn make_synthetic_key() -> [u8; 256] {
        let mut key = [0u8; 256];
        for (i, b) in key.iter_mut().enumerate() {
            *b = ((i * 7 + 13) & 0xff) as u8;
        }
        key
    }

    #[test]
    fn decodes_v1_ipv4_string_session_padded_and_unpadded() {
        let key = make_synthetic_key();
        let dc_id: u8 = 2;
        let ip = Ipv4Addr::new(149, 154, 167, 51);
        let port: u16 = 443;

        let mut payload = Vec::with_capacity(IPV4_PAYLOAD_LEN);
        payload.push(dc_id);
        payload.extend_from_slice(&ip.octets());
        payload.extend_from_slice(&port.to_be_bytes());
        payload.extend_from_slice(&key);
        assert_eq!(payload.len(), 263);

        let padded = format!("1{}", URL_SAFE.encode(&payload));
        let unpadded = format!("1{}", URL_SAFE_NO_PAD.encode(&payload));

        for encoded in [padded, unpadded] {
            let session = MemorySession::from_telethon_string(&encoded).expect("valid v1 IPv4");
            assert_eq!(session.home_dc_id().unwrap(), 2);
            let opt = session.dc_option(2).unwrap().expect("dc 2 option");
            assert_eq!(opt.id, 2);
            assert_eq!(opt.ipv4, SocketAddrV4::new(ip, port));
            assert_eq!(opt.ipv4.port(), port);
            assert_eq!(opt.auth_key, Some(key));
        }
    }

    #[test]
    fn decodes_v1_ipv6_string_session() {
        let key = make_synthetic_key();
        let dc_id: u8 = 4;
        let ip = Ipv6Addr::new(0x2001, 0x067c, 0x04e8, 0xf004, 0, 0, 0, 0x000a);
        let port: u16 = 443;

        let mut payload = Vec::with_capacity(IPV6_PAYLOAD_LEN);
        payload.push(dc_id);
        payload.extend_from_slice(&ip.octets());
        payload.extend_from_slice(&port.to_be_bytes());
        payload.extend_from_slice(&key);
        assert_eq!(payload.len(), 275);

        let encoded = format!("1{}", URL_SAFE.encode(&payload));
        let session = MemorySession::from_telethon_string(&encoded).expect("valid v1 IPv6");
        assert_eq!(session.home_dc_id().unwrap(), 4);
        let opt = session.dc_option(4).unwrap().expect("dc 4 option");
        assert_eq!(opt.id, 4);
        assert_eq!(opt.ipv6, SocketAddrV6::new(ip, port, 0, 0));
        assert_eq!(opt.ipv6.port(), port);
        assert_eq!(opt.auth_key, Some(key));
    }

    #[test]
    fn rejects_invalid_string_sessions() {
        assert!(MemorySession::from_telethon_string("").is_err());
        assert!(MemorySession::from_telethon_string("2AAAA").is_err());
        assert!(MemorySession::from_telethon_string("1!!!not-base64!!!").is_err());
        assert!(MemorySession::from_telethon_string("1AAAA").is_err());
    }

    #[test]
    fn persists_json_session_file_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let file_path = dir.path().join("session.json");
        let key = make_synthetic_key();

        let mut payload = Vec::with_capacity(IPV4_PAYLOAD_LEN);
        payload.push(5u8);
        payload.extend_from_slice(&Ipv4Addr::new(91, 108, 56, 130).octets());
        payload.extend_from_slice(&443u16.to_be_bytes());
        payload.extend_from_slice(&key);
        let encoded = format!("1{}", URL_SAFE_NO_PAD.encode(&payload));

        let s1 = MemorySession::open(Some(&encoded), Some(file_path.clone())).unwrap();
        s1.save().unwrap();
        assert!(file_path.exists());

        let s2 = MemorySession::open_file(&file_path).unwrap();
        assert_eq!(s2.home_dc_id().unwrap(), 5);
        let opt = s2.dc_option(5).unwrap().unwrap();
        assert_eq!(opt.auth_key, Some(key));
    }
}
