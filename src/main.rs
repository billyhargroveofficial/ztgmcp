use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use grammers_client::Client;
use grammers_client::update::Update;
use grammers_mtsender::{InvocationError, SenderPool, SenderPoolFatHandle, UpdatesConfiguration};
use grammers_tl_types as tl;
use tokio::sync::{RwLock, broadcast, mpsc, watch};
use tokio::task::JoinHandle;

use ztgmcp::config::{AccountConfig, Cli, Config, TransportMode};
use ztgmcp::context::{AccountHandle, AppContext, IncomingEvent, marked_channel_id, marked_chat_id};
use ztgmcp::mcp;
use ztgmcp::session::MemorySession;

const MAX_CONNECT_ATTEMPTS: usize = 5;

struct ConnectedAccount {
    handle: Arc<AccountHandle>,
    pool_handle: SenderPoolFatHandle,
    session: Arc<MemorySession>,
    pool_task: JoinHandle<()>,
    updates: mpsc::Receiver<grammers_session::updates::UpdatesLike>,
    self_id: i64,
}

fn peer_to_marked_id(peer: &tl::enums::Peer) -> i64 {
    match peer {
        tl::enums::Peer::User(u) => u.user_id,
        tl::enums::Peer::Chat(c) => marked_chat_id(c.chat_id),
        tl::enums::Peer::Channel(ch) => marked_channel_id(ch.channel_id),
    }
}

fn is_auth_key_duplicated(err: &InvocationError) -> bool {
    match err {
        InvocationError::Rpc(rpc) => rpc.name.contains("AUTH_KEY_DUPLICATED"),
        other => other.to_string().contains("AUTH_KEY_DUPLICATED"),
    }
}

async fn connect_account(api_id: i32, cfg: &AccountConfig) -> Result<ConnectedAccount, String> {
    let mut last_err = String::new();

    for attempt in 1..=MAX_CONNECT_ATTEMPTS {
        let session = Arc::new(
            MemorySession::open(cfg.session_string.as_deref(), cfg.session_file.clone())
                .map_err(|e| format!("account '{}' session error: {e}", cfg.label))?,
        );

        let SenderPool {
            runner,
            updates,
            handle: pool_handle,
        } = SenderPool::new(Arc::clone(&session), api_id);

        let client = Client::new(pool_handle.clone());
        let pool_task = tokio::spawn(runner.run());

        let auth_check = tokio::time::timeout(Duration::from_secs(20), client.is_authorized()).await;
        match auth_check {
            Ok(Ok(true)) => {
                let me_res = tokio::time::timeout(Duration::from_secs(20), client.get_me()).await;
                match me_res {
                    Ok(Ok(me)) => {
                        let self_id = me.id().bare_id_unchecked();
                        let (event_tx, _) = broadcast::channel(256);
                        let account_handle = Arc::new(AccountHandle {
                            label: cfg.label.clone(),
                            client,
                            peers_by_id: RwLock::new(HashMap::new()),
                            peers_by_username: RwLock::new(HashMap::new()),
                            event_tx,
                        });
                        return Ok(ConnectedAccount {
                            handle: account_handle,
                            pool_handle,
                            session,
                            pool_task,
                            updates,
                            self_id,
                        });
                    }
                    Ok(Err(e)) => {
                        let duplicated = is_auth_key_duplicated(&e);
                        last_err = format!("get_me failed: {e}");
                        pool_handle.quit();
                        let _ = tokio::time::timeout(Duration::from_secs(2), pool_task).await;
                        if duplicated && attempt < MAX_CONNECT_ATTEMPTS {
                            let delay = Duration::from_secs((attempt as u64 * 3).min(15));
                            eprintln!(
                                "ztgmcp account '{}': AUTH_KEY_DUPLICATED (attempt {attempt}/{MAX_CONNECT_ATTEMPTS}), retrying in {}s",
                                cfg.label,
                                delay.as_secs()
                            );
                            tokio::time::sleep(delay).await;
                            continue;
                        }
                        if attempt < MAX_CONNECT_ATTEMPTS {
                            tokio::time::sleep(Duration::from_secs(2)).await;
                            continue;
                        }
                    }
                    Err(_) => {
                        last_err = "get_me timed out".to_string();
                        pool_handle.quit();
                        let _ = tokio::time::timeout(Duration::from_secs(2), pool_task).await;
                        if attempt < MAX_CONNECT_ATTEMPTS {
                            tokio::time::sleep(Duration::from_secs(2)).await;
                            continue;
                        }
                    }
                }
            }
            Ok(Ok(false)) => {
                pool_handle.quit();
                let _ = tokio::time::timeout(Duration::from_secs(2), pool_task).await;
                return Err(format!(
                    "account '{}' session is not authorized; supply a valid TELEGRAM_SESSION_STRING",
                    cfg.label
                ));
            }
            Ok(Err(e)) => {
                let duplicated = is_auth_key_duplicated(&e);
                last_err = format!("is_authorized failed: {e}");
                pool_handle.quit();
                let _ = tokio::time::timeout(Duration::from_secs(2), pool_task).await;
                if duplicated && attempt < MAX_CONNECT_ATTEMPTS {
                    let delay = Duration::from_secs((attempt as u64 * 3).min(15));
                    eprintln!(
                        "ztgmcp account '{}': AUTH_KEY_DUPLICATED (attempt {attempt}/{MAX_CONNECT_ATTEMPTS}), retrying in {}s",
                        cfg.label,
                        delay.as_secs()
                    );
                    tokio::time::sleep(delay).await;
                    continue;
                }
                if attempt < MAX_CONNECT_ATTEMPTS {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                }
            }
            Err(_) => {
                last_err = "connection timed out".to_string();
                pool_handle.quit();
                let _ = tokio::time::timeout(Duration::from_secs(2), pool_task).await;
                if attempt < MAX_CONNECT_ATTEMPTS {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                }
            }
        }
    }

    Err(format!(
        "failed to connect account '{}' after {MAX_CONNECT_ATTEMPTS} attempts: {last_err}",
        cfg.label
    ))
}

fn spawn_update_pump(
    connected: ConnectedAccount,
    mut shutdown: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let ConnectedAccount {
            handle,
            pool_handle,
            session,
            mut pool_task,
            updates,
            self_id,
        } = connected;

        // Warm dialog cache in the background so numeric peer lookups succeed immediately.
        let warm_handle = Arc::clone(&handle);
        tokio::spawn(async move {
            let _ = warm_handle.warm_dialogs_limit(200).await;
        });

        let mut update_stream = match handle
            .client
            .stream_updates(updates, UpdatesConfiguration { catch_up: false })
            .await
        {
            Ok(s) => s,
            Err(e) => {
                eprintln!(
                    "ztgmcp account '{}': update stream init failed: {e}",
                    handle.label
                );
                pool_handle.quit();
                let _ = pool_task.await;
                return;
            }
        };

        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
                _ = &mut pool_task => {
                    break;
                }
                upd = update_stream.next() => {
                    match upd {
                        Ok(update) => {
                            if let Some(ev) = extract_incoming_event(&handle.label, self_id, update) {
                                let _ = handle.event_tx.send(ev);
                            }
                        }
                        Err(e) => {
                            eprintln!(
                                "ztgmcp account '{}': update stream ended: {e}",
                                handle.label
                            );
                            break;
                        }
                    }
                }
            }
        }

        let _ = update_stream.sync_update_state().await;
        let _ = session.save();
        pool_handle.quit();
        let _ = tokio::time::timeout(Duration::from_secs(3), pool_task).await;
    })
}

fn extract_incoming_event(account: &str, self_id: i64, update: Update) -> Option<IncomingEvent> {
    let msg = match update {
        Update::NewMessage(m) | Update::MessageEdited(m) => m.into_inner(),
        _ => return None,
    };

    match msg.raw {
        tl::enums::Message::Message(m) => {
            let chat_id = peer_to_marked_id(&m.peer_id);
            let sender_id = m
                .from_id
                .as_ref()
                .map(peer_to_marked_id)
                .unwrap_or(if m.out { self_id } else { chat_id });
            Some(IncomingEvent {
                account: account.to_string(),
                chat_id,
                message_id: m.id,
                sender_id,
                text: m.message,
                date: m.date,
                is_outgoing: m.out,
            })
        }
        _ => None,
    }
}

async fn wait_for_shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sigterm) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sigterm.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let cli = Cli::parse();
    let config = match Config::from_cli(cli) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("ztgmcp config error: {e}");
            std::process::exit(2);
        }
    };

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut accounts_map: HashMap<String, Arc<AccountHandle>> = HashMap::new();
    let mut pump_tasks: Vec<JoinHandle<()>> = Vec::new();

    for acct_cfg in &config.accounts {
        match connect_account(config.api_id, acct_cfg).await {
            Ok(connected) => {
                accounts_map.insert(acct_cfg.label.clone(), Arc::clone(&connected.handle));
                pump_tasks.push(spawn_update_pump(connected, shutdown_rx.clone()));
            }
            Err(e) => {
                eprintln!("ztgmcp startup error: {e}");
                let _ = shutdown_tx.send(true);
                for t in pump_tasks {
                    let _ = tokio::time::timeout(Duration::from_secs(2), t).await;
                }
                std::process::exit(1);
            }
        }
    }

    let ctx = Arc::new(AppContext {
        default_account: config.default_account.clone(),
        accounts: accounts_map,
        allowed_roots: config.allowed_roots.clone(),
        presentation_watches: RwLock::new(HashMap::new()),
    });

    let server_shutdown = shutdown_rx.clone();
    let mut server_task = tokio::spawn(async move {
        match config.transport {
            TransportMode::Stdio => mcp::serve_stdio(ctx, server_shutdown).await,
            TransportMode::Http | TransportMode::Sse => {
                mcp::serve_http(&config.host, config.port, ctx, server_shutdown).await
            }
        }
    });

    tokio::select! {
        _ = wait_for_shutdown_signal() => {
            let _ = shutdown_tx.send(true);
            let _ = tokio::time::timeout(Duration::from_secs(3), server_task).await;
        }
        res = &mut server_task => {
            let _ = shutdown_tx.send(true);
            if let Ok(Err(e)) = res {
                eprintln!("ztgmcp server error: {e}");
                std::process::exit(1);
            }
        }
    }

    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        for t in pump_tasks {
            let _ = t.await;
        }
    })
    .await;
}
