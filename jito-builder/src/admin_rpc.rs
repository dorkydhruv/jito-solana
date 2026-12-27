//! Admin RPC client for communicating with the Agave validator's `admin.rpc` socket
//! and syncing on-chain tip account state via the validator's local JSON-RPC port.

use {
    crate::config::Config,
    anyhow::{Result, anyhow},
    base64::{Engine as _, engine::general_purpose::STANDARD as BASE64},
    jsonrpc_core::Params,
    jsonrpc_core_client::{RawClient, RpcError, transports::ipc},
    log::{debug, error, info, warn},
    serde::Deserialize,
    solana_clock::Epoch,
    solana_keypair::Keypair,
    solana_pubkey::Pubkey,
    solana_signer::Signer,
    std::{net::SocketAddr, path::Path, str::FromStr, sync::Arc, time::Duration},
    tip_manager::{TipAccountData, TipDistributionAccountConfig, TipManager, TipManagerConfig},
    tokio::{
        sync::{Notify, oneshot, watch},
        time::{interval, sleep},
    },
};

const CONNECT_BACKOFF: Duration = Duration::from_secs(2);
const ADMIN_POLL_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug, Deserialize)]
struct AdminRpcContactInfo {
    id: String,
    rpc: SocketAddr,
}

#[derive(Debug, Deserialize)]
struct AdminRpcVatStatus {
    vote_account: Pubkey,
    current_epoch: Epoch,
}

pub async fn run(
    config: Config,
    identity_tx: watch::Sender<Option<Arc<Keypair>>>,
    tip_manager_tx: watch::Sender<Option<Arc<TipManager>>>,
    tip_account_data_tx: watch::Sender<Option<Arc<TipAccountData>>>,
    tip_refresh_notify: Arc<Notify>,
    mut shutdown_rx: oneshot::Receiver<()>,
) {
    let admin_rpc_path = config.resolved_admin_rpc_path();
    let mut last_vote_account: Option<Pubkey> = None;
    let http_client = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap_or_default();

    // Load validator identity keypair from file (admin.rpc never exposes private key bytes)
    if let Some(keypair_path) = &config.keypair {
        match solana_keypair::read_keypair_file(keypair_path) {
            Ok(kp) => {
                info!("Loaded identity keypair from file: {}", kp.pubkey());
                let _ = identity_tx.send(Some(Arc::new(kp)));
            }
            Err(e) => {
                error!(
                    "Failed to read keypair file {}: {e}",
                    keypair_path.display()
                );
            }
        }
    } else {
        warn!(
            "No --keypair path provided; BAM/Block Engine authentication and tip cranking require \
             a signing keypair"
        );
    }

    loop {
        tokio::select! {
            _ = &mut shutdown_rx => {
                info!("Admin RPC runner shutting down");
                return;
            }
            res = connect_and_watch(
                &admin_rpc_path,
                &config,
                &http_client,
                &identity_tx,
                &tip_manager_tx,
                &tip_account_data_tx,
                &tip_refresh_notify,
                &mut last_vote_account,
            ) => {
                if let Err(e) = res {
                    warn!("Admin RPC connection lost or not yet ready ({e:#}); retrying in {CONNECT_BACKOFF:?}...");
                    tokio::select! {
                        _ = &mut shutdown_rx => return,
                        _ = sleep(CONNECT_BACKOFF) => {}
                    }
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn connect_and_watch(
    admin_rpc_path: &Path,
    config: &Config,
    http_client: &reqwest::Client,
    identity_tx: &watch::Sender<Option<Arc<Keypair>>>,
    tip_manager_tx: &watch::Sender<Option<Arc<TipManager>>>,
    tip_account_data_tx: &watch::Sender<Option<Arc<TipAccountData>>>,
    tip_refresh_notify: &Notify,
    last_vote_account: &mut Option<Pubkey>,
) -> Result<()> {
    info!("Connecting to admin RPC at {}", admin_rpc_path.display());
    let client = ipc::connect(admin_rpc_path).await.map_err(|e| {
        anyhow!(
            "Failed to connect to admin RPC at {}: {e}",
            admin_rpc_path.display()
        )
    })?;

    let mut poll_timer = interval(ADMIN_POLL_INTERVAL);
    loop {
        tokio::select! {
            _ = poll_timer.tick() => {}
            _ = tip_refresh_notify.notified() => {
                // Allow newly committed tip transactions to become visible at `processed` commitment
                sleep(Duration::from_millis(150)).await;
            }
        }

        let (contact_info, vat_status) = fetch_admin_state(&client)
            .await
            .map_err(|e| anyhow!("Failed to query validator admin state: {e}"))?;

        verify_identity_matches(&contact_info.id, identity_tx);
        let tm = update_tip_manager(
            config,
            tip_manager_tx,
            last_vote_account,
            vat_status.vote_account,
        );

        if contact_info.rpc.port() != 0 {
            match fetch_tip_account_data(
                http_client,
                contact_info.rpc,
                &tm,
                vat_status.current_epoch,
            )
            .await
            {
                Ok(account_data) => {
                    let _ = tip_account_data_tx.send(Some(Arc::new(account_data)));
                }
                Err(e) => {
                    debug!(
                        "Failed to fetch tip account data from RPC {}: {e:#}",
                        contact_info.rpc
                    );
                }
            }
        }
    }
}

async fn fetch_admin_state(
    client: &RawClient,
) -> Result<(AdminRpcContactInfo, AdminRpcVatStatus), RpcError> {
    let contact_info: AdminRpcContactInfo =
        serde_json::from_value(client.call_method("contactInfo", Params::None).await?)
            .map_err(|e| RpcError::ParseError(e.to_string(), Box::new(e)))?;

    let vat_status: AdminRpcVatStatus = serde_json::from_value(
        client
            .call_method("validatorAdmissionTicketStatus", Params::None)
            .await?,
    )
    .map_err(|e| RpcError::ParseError(e.to_string(), Box::new(e)))?;

    Ok((contact_info, vat_status))
}

fn verify_identity_matches(validator_id: &str, identity_tx: &watch::Sender<Option<Arc<Keypair>>>) {
    if let Some(kp) = identity_tx.borrow().as_ref()
        && kp.pubkey().to_string() != validator_id
    {
        warn!(
            "Configured keypair ({}) does not match validator admin.rpc identity ({validator_id})",
            kp.pubkey()
        );
    }
}

fn update_tip_manager(
    config: &Config,
    tip_manager_tx: &watch::Sender<Option<Arc<TipManager>>>,
    last_vote_account: &mut Option<Pubkey>,
    vote_account: Pubkey,
) -> Arc<TipManager> {
    if *last_vote_account != Some(vote_account) || tip_manager_tx.borrow().is_none() {
        info!("Validator vote account synced from admin.rpc: {vote_account}");
        *last_vote_account = Some(vote_account);

        let tip_payment_program = config
            .tip_payment_program
            .unwrap_or_else(Pubkey::new_unique);
        let tip_distribution_program = config
            .tip_distribution_program
            .unwrap_or_else(Pubkey::new_unique);
        let merkle_root_upload_authority =
            config.merkle_root_upload_authority.unwrap_or(vote_account);

        let tm = Arc::new(TipManager::new(TipManagerConfig {
            tip_payment_program_id: tip_payment_program,
            tip_distribution_program_id: tip_distribution_program,
            tip_distribution_account_config: TipDistributionAccountConfig {
                merkle_root_upload_authority,
                vote_account,
                commission_bps: config.commission_bps,
            },
        }));

        let _ = tip_manager_tx.send(Some(tm.clone()));
        return tm;
    }

    tip_manager_tx
        .borrow()
        .as_ref()
        .expect("TipManager initialized")
        .clone()
}

pub async fn fetch_tip_account_data(
    http_client: &reqwest::Client,
    rpc_addr: SocketAddr,
    tm: &TipManager,
    epoch: Epoch,
) -> Result<TipAccountData> {
    let rpc_ip = if rpc_addr.ip().is_unspecified() {
        SocketAddr::from(([127, 0, 0, 1], rpc_addr.port()))
    } else {
        rpc_addr
    };
    let rpc_url = format!("http://{rpc_ip}");

    let payment_cfg = tm.tip_payment_config_pubkey().to_string();
    let dist_cfg = tm.tip_distribution_config_pubkey().to_string();
    let dist_pda = tm.get_my_tip_distribution_pda(epoch).to_string();

    let resp: serde_json::Value = http_client
        .post(&rpc_url)
        .json(&serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getMultipleAccounts",
            "params": [
                [payment_cfg, dist_cfg, dist_pda],
                {"commitment": "processed", "encoding": "base64"}
            ]
        }))
        .send()
        .await?
        .json()
        .await?;

    let accounts = resp["result"]["value"]
        .as_array()
        .ok_or_else(|| anyhow!("Malformed getMultipleAccounts response: {resp}"))?;

    let decode_acc = |val: &serde_json::Value| -> (Option<Vec<u8>>, Option<Pubkey>) {
        let Some(obj) = val.as_object() else {
            return (None, None);
        };
        let owner = obj
            .get("owner")
            .and_then(|v| v.as_str())
            .and_then(|s| Pubkey::from_str(s).ok());
        let data = obj
            .get("data")
            .and_then(|v| v.as_array())
            .and_then(|arr| arr.first())
            .and_then(|b64| b64.as_str())
            .and_then(|b64| BASE64.decode(b64).ok());
        (data, owner)
    };

    let (tip_payment_config_data, tip_payment_config_owner) =
        accounts.first().map(decode_acc).unwrap_or((None, None));
    let (tip_distribution_config_data, tip_distribution_config_owner) =
        accounts.get(1).map(decode_acc).unwrap_or((None, None));
    let (tip_distribution_pda_data, tip_distribution_pda_owner) =
        accounts.get(2).map(decode_acc).unwrap_or((None, None));

    Ok(TipAccountData {
        tip_payment_config_data,
        tip_payment_config_owner,
        tip_distribution_config_data,
        tip_distribution_config_owner,
        tip_distribution_pda_data,
        tip_distribution_pda_owner,
        epoch,
    })
}
