use std::collections::BTreeMap;
use std::env;
use std::path::PathBuf;

use clap::{Parser, ValueEnum};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum TransportMode {
    Stdio,
    Http,
    Sse,
}

impl TransportMode {
    pub fn parse_env(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" | "stdio" => Ok(Self::Stdio),
            "http" | "streamable-http" | "streamable_http" => Ok(Self::Http),
            "sse" => Ok(Self::Sse),
            other => Err(format!(
                "unsupported MCP_TRANSPORT '{other}' (expected 'stdio', 'http', or 'sse')"
            )),
        }
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "ztgmcp",
    version,
    about = "Native Rust Telegram MTProto MCP server with Telethon StringSession support"
)]
pub struct Cli {
    /// Transport mode: stdio, http, or sse (overrides MCP_TRANSPORT)
    #[arg(long, env = "MCP_TRANSPORT")]
    pub transport: Option<String>,

    /// Bind host for HTTP/SSE transport (overrides MCP_HOST)
    #[arg(long, env = "MCP_HOST", default_value = "127.0.0.1")]
    pub host: String,

    /// Bind port for HTTP/SSE transport (overrides MCP_PORT)
    #[arg(long, env = "MCP_PORT", default_value_t = 8765)]
    pub port: u16,

    /// Optional JSON session file path for persistent session storage
    #[arg(long, env = "TELEGRAM_SESSION_FILE")]
    pub session_file: Option<PathBuf>,

    /// Allowed filesystem root directories for media upload/download (repeatable)
    #[arg(long = "allowed-root")]
    pub allowed_root_flags: Vec<PathBuf>,

    /// Positional allowed root directories (drop-in compatible with telegram-mcp CLI)
    pub positional_roots: Vec<PathBuf>,
}

#[derive(Debug, Clone)]
pub struct AccountConfig {
    pub label: String,
    pub session_string: Option<String>,
    pub session_file: Option<PathBuf>,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub api_id: i32,
    pub api_hash: String,
    pub default_account: String,
    pub accounts: Vec<AccountConfig>,
    pub transport: TransportMode,
    pub host: String,
    pub port: u16,
    pub allowed_roots: Vec<PathBuf>,
}

impl Config {
    pub fn from_cli(cli: Cli) -> Result<Self, String> {
        let env_vars: BTreeMap<String, String> = env::vars().collect();
        Self::from_cli_and_env(cli, &env_vars)
    }

    pub fn from_cli_and_env(cli: Cli, env_vars: &BTreeMap<String, String>) -> Result<Self, String> {
        let api_id_raw = env_vars
            .get("TELEGRAM_API_ID")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "TELEGRAM_API_ID environment variable is required".to_string())?;
        let api_id = api_id_raw
            .parse::<i32>()
            .map_err(|_| format!("TELEGRAM_API_ID must be a valid integer, got '{api_id_raw}'"))?;
        if api_id <= 0 {
            return Err("TELEGRAM_API_ID must be positive".to_string());
        }

        let api_hash = env_vars
            .get("TELEGRAM_API_HASH")
            .map(|s| s.trim().to_string())
            .unwrap_or_default();

        let transport_str = cli
            .transport
            .as_deref()
            .or_else(|| env_vars.get("MCP_TRANSPORT").map(|s| s.as_str()))
            .unwrap_or("stdio");
        let transport = TransportMode::parse_env(transport_str)?;

        let mut accounts: Vec<AccountConfig> = Vec::new();
        let default_session = env_vars
            .get("TELEGRAM_SESSION_STRING")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        if default_session.is_some() || cli.session_file.is_some() {
            accounts.push(AccountConfig {
                label: "default".to_string(),
                session_string: default_session,
                session_file: cli.session_file.clone(),
            });
        }

        const PREFIX: &str = "TELEGRAM_SESSION_STRING_";
        for (key, val) in env_vars {
            if let Some(suffix) = key.strip_prefix(PREFIX) {
                let label = suffix.trim().to_ascii_lowercase();
                let session_str = val.trim().to_string();
                if label.is_empty() || session_str.is_empty() {
                    continue;
                }
                if label == "default" {
                    if let Some(existing) = accounts.iter_mut().find(|a| a.label == "default") {
                        existing.session_string = Some(session_str);
                        continue;
                    }
                }
                let acct_file = cli.session_file.as_ref().map(|base| {
                    let stem = base
                        .file_stem()
                        .and_then(|s| s.to_str())
                        .unwrap_or("session");
                    let ext = base.extension().and_then(|e| e.to_str()).unwrap_or("json");
                    base.with_file_name(format!("{stem}-{label}.{ext}"))
                });
                accounts.push(AccountConfig {
                    label,
                    session_string: Some(session_str),
                    session_file: acct_file,
                });
            }
        }

        if accounts.is_empty() {
            return Err(
                "No Telegram accounts configured: set TELEGRAM_SESSION_STRING, TELEGRAM_SESSION_STRING_<LABEL>, or --session-file"
                    .to_string(),
            );
        }

        let default_account = if accounts.iter().any(|a| a.label == "default") {
            "default".to_string()
        } else {
            accounts[0].label.clone()
        };

        let mut allowed_roots = Vec::new();
        allowed_roots.extend(cli.allowed_root_flags);
        allowed_roots.extend(cli.positional_roots);
        if let Some(env_roots) = env_vars.get("TELEGRAM_ALLOWED_ROOTS") {
            for part in env_roots.split(':') {
                let trimmed = part.trim();
                if !trimmed.is_empty() {
                    allowed_roots.push(PathBuf::from(trimmed));
                }
            }
        }

        Ok(Self {
            api_id,
            api_hash,
            default_account,
            accounts,
            transport,
            host: cli.host,
            port: cli.port,
            allowed_roots,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_multi_account_env_and_roots() {
        let mut env = BTreeMap::new();
        env.insert("TELEGRAM_API_ID".into(), "12345".into());
        env.insert("TELEGRAM_API_HASH".into(), "0123456789abcdef".into());
        env.insert("TELEGRAM_SESSION_STRING".into(), "1primary".into());
        env.insert("TELEGRAM_SESSION_STRING_WORK".into(), "1work".into());
        env.insert("MCP_TRANSPORT".into(), "http".into());

        let cli = Cli {
            transport: None,
            host: "127.0.0.1".into(),
            port: 8765,
            session_file: None,
            allowed_root_flags: vec![PathBuf::from("/tmp")],
            positional_roots: vec![PathBuf::from("/var/tmp")],
        };

        let cfg = Config::from_cli_and_env(cli, &env).unwrap();
        assert_eq!(cfg.api_id, 12345);
        assert_eq!(cfg.default_account, "default");
        assert_eq!(cfg.transport, TransportMode::Http);
        assert_eq!(cfg.accounts.len(), 2);
        assert_eq!(cfg.accounts[0].label, "default");
        assert_eq!(cfg.accounts[1].label, "work");
        assert_eq!(cfg.allowed_roots.len(), 2);
    }

    #[test]
    fn defaults_to_stdio_when_transport_omitted() {
        let mut env = BTreeMap::new();
        env.insert("TELEGRAM_API_ID".into(), "999".into());
        env.insert("TELEGRAM_SESSION_STRING_BOT1".into(), "1sess".into());

        let cli = Cli {
            transport: None,
            host: "127.0.0.1".into(),
            port: 8765,
            session_file: None,
            allowed_root_flags: vec![],
            positional_roots: vec![],
        };

        let cfg = Config::from_cli_and_env(cli, &env).unwrap();
        assert_eq!(cfg.transport, TransportMode::Stdio);
        assert_eq!(cfg.default_account, "bot1");
    }
}
