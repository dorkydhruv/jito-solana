//! Jito Block Engine & Relayer gRPC client for normal bundle and packet execution
//!
//! Connects to `BlockEngineValidator` (`SubscribeBundles`, `SubscribePackets`,
//! `GetBlockBuilderFeeInfo`, optional regional `GetBlockEngineEndpoints`) and
//! optional `Relayer` (`SubscribePacketsRequest`) using JWT auth, forwarding
//! normal bundles and packets to `SchedulerEngine` when BAM is inactive.

use {
    crate::{
        bam::endpoint_from_url,
        block_engine::auth::{AuthInterceptor, AuthRefreshState},
    },
    anyhow::{Result, anyhow, bail},
    bytes::Bytes,
    jito_protos::proto::{
        block_engine::{
            BlockBuilderFeeInfoRequest, BlockEngineEndpoint, GetBlockEngineEndpointRequest,
            SubscribeBundlesRequest, SubscribeBundlesResponse, SubscribePacketsRequest,
            SubscribePacketsResponse, block_engine_validator_client::BlockEngineValidatorClient,
        },
        relayer::{
            SubscribePacketsRequest as RelayerSubscribePacketsRequest,
            relayer_client::RelayerClient,
        },
    },
    log::{debug, error, info, warn},
    solana_keypair::Keypair,
    solana_pubkey::Pubkey,
    std::{
        str::FromStr,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::{Duration, Instant},
    },
    tip_manager::BlockBuilderFeeInfo,
    tokio::{
        sync::{oneshot, watch},
        time::{interval, sleep, timeout},
    },
    tonic::{codegen::InterceptedService, transport::Channel},
};

/// Maximum transactions allowed in a single Jito bundle (`BundleStorage::MAX_PACKETS_PER_BUNDLE`)
pub const MAX_PACKETS_PER_BUNDLE: usize = 5;

const CONNECTION_TIMEOUT: Duration = Duration::from_secs(10);
const CONNECTION_BACKOFF: Duration = Duration::from_secs(2);
const AUTH_CHECK_INTERVAL: Duration = Duration::from_secs(1);
const FEE_REFRESH_INTERVAL: Duration = Duration::from_secs(600);
const PROBE_TIMEOUT: Duration = Duration::from_millis(500);

#[derive(Debug, Clone)]
pub struct NormalBundle {
    pub uuid: String,
    pub packets: Vec<Bytes>,
}

pub struct BlockEngineClient;

impl BlockEngineClient {
    #[allow(clippy::too_many_arguments)]
    pub async fn run(
        block_engine_url: Option<String>,
        disable_autoconfig: bool,
        identity_rx: watch::Receiver<Option<Arc<Keypair>>>,
        bam_connected: Arc<AtomicBool>,
        bundle_tx: crossbeam_channel::Sender<NormalBundle>,
        packet_tx: crossbeam_channel::Sender<Vec<Bytes>>,
        fee_info_tx: watch::Sender<Option<BlockBuilderFeeInfo>>,
        mut shutdown_rx: oneshot::Receiver<()>,
    ) {
        let Some(configured_url) = block_engine_url.filter(|u| !u.is_empty()) else {
            debug!("No --block-engine-url configured; normal Block Engine client disabled");
            let _ = shutdown_rx.await;
            return;
        };

        loop {
            if bam_connected.load(Ordering::Acquire) {
                tokio::select! {
                    _ = &mut shutdown_rx => return,
                    _ = sleep(Duration::from_secs(1)) => continue,
                }
            }

            let Some(identity) = wait_for_identity(&identity_rx, &mut shutdown_rx).await else {
                return;
            };

            let target_url = Self::discover_best_url(&configured_url, disable_autoconfig).await;

            info!("Connecting to Block Engine at {target_url}...");
            tokio::select! {
                _ = &mut shutdown_rx => {
                    info!("Block Engine client shutting down");
                    return;
                }
                res = Self::connect_and_stream(
                    &target_url,
                    &identity,
                    &bam_connected,
                    &bundle_tx,
                    &packet_tx,
                    &fee_info_tx,
                ) => {
                    if let Err(err) = res {
                        warn!("Block Engine stream ended ({err:#}); reconnecting in {CONNECTION_BACKOFF:?}...");
                    }
                    tokio::select! {
                        _ = &mut shutdown_rx => return,
                        _ = sleep(CONNECTION_BACKOFF) => {}
                    }
                }
            }
        }
    }

    /// PR #1849: Connect with explicit CONNECTION_TIMEOUT before RPC discovery;
    /// when `disable_autoconfig` is true, skip regional probing and use `global_endpoint`.
    async fn discover_best_url(seed_url: &str, disable_autoconfig: bool) -> String {
        let Ok(endpoint) = endpoint_from_url(seed_url) else {
            return seed_url.to_string();
        };
        let Ok(Ok(channel)) = timeout(CONNECTION_TIMEOUT, endpoint.connect()).await else {
            return seed_url.to_string();
        };
        let mut discovery_client = BlockEngineValidatorClient::new(channel);

        let Ok(Ok(resp)) = timeout(
            CONNECTION_TIMEOUT,
            discovery_client.get_block_engine_endpoints(GetBlockEngineEndpointRequest {}),
        )
        .await
        else {
            return seed_url.to_string();
        };

        let resp = resp.into_inner();
        if !disable_autoconfig {
            let mut best: Option<(String, u128)> = None;
            for BlockEngineEndpoint {
                block_engine_url, ..
            } in resp.regioned_endpoints
            {
                if block_engine_url.is_empty() {
                    continue;
                }
                if let Some(rtt_us) = Self::probe_endpoint(&block_engine_url).await
                    && best.as_ref().is_none_or(|(_, best_rtt)| rtt_us < *best_rtt)
                {
                    best = Some((block_engine_url, rtt_us));
                }
            }

            if let Some((best_url, rtt_us)) = best {
                info!(
                    "Selected regional Block Engine endpoint {best_url} (RTT: {:.2}ms)",
                    rtt_us as f64 / 1000.0
                );
                return best_url;
            }
        }

        resp.global_endpoint
            .map(|g| g.block_engine_url)
            .filter(|u| !u.is_empty())
            .unwrap_or_else(|| seed_url.to_string())
    }

    async fn probe_endpoint(url: &str) -> Option<u128> {
        let ep = endpoint_from_url(url)
            .ok()?
            .connect_timeout(PROBE_TIMEOUT)
            .timeout(PROBE_TIMEOUT);
        let start = Instant::now();
        let mut client = timeout(PROBE_TIMEOUT, BlockEngineValidatorClient::connect(ep))
            .await
            .ok()?
            .ok()?;
        let _ = timeout(
            PROBE_TIMEOUT,
            client.get_block_engine_endpoints(GetBlockEngineEndpointRequest {}),
        )
        .await
        .ok()?
        .ok()?;
        Some(start.elapsed().as_micros())
    }

    async fn connect_and_stream(
        url: &str,
        identity: &Keypair,
        bam_connected: &AtomicBool,
        bundle_tx: &crossbeam_channel::Sender<NormalBundle>,
        packet_tx: &crossbeam_channel::Sender<Vec<Bytes>>,
        fee_info_tx: &watch::Sender<Option<BlockBuilderFeeInfo>>,
    ) -> Result<()> {
        let endpoint = endpoint_from_url(url)?.connect_timeout(CONNECTION_TIMEOUT);
        let mut auth_state =
            AuthRefreshState::connect_and_authenticate(&endpoint, CONNECTION_TIMEOUT, identity)
                .await?;
        let channel = timeout(CONNECTION_TIMEOUT, endpoint.connect())
            .await
            .map_err(|_| anyhow!("Block Engine channel connect timed out"))??;

        let mut client =
            BlockEngineValidatorClient::with_interceptor(channel, auth_state.interceptor());

        // Fetch initial BlockBuilderFeeInfo (best-effort if server supplies it)
        if let Err(e) = Self::refresh_fee_info(&mut client, fee_info_tx).await {
            debug!("BlockBuilderFeeInfo not updated from {url}: {e:#}");
        }

        let mut bundle_stream = timeout(
            CONNECTION_TIMEOUT,
            client.subscribe_bundles(SubscribeBundlesRequest {}),
        )
        .await
        .map_err(|_| anyhow!("subscribe_bundles timed out"))??
        .into_inner();

        let mut packet_stream = timeout(
            CONNECTION_TIMEOUT,
            client.subscribe_packets(SubscribePacketsRequest {}),
        )
        .await
        .map_err(|_| anyhow!("subscribe_packets timed out"))??
        .into_inner();

        info!("Connected to Block Engine bundle and packet streams at {url}");

        let mut auth_tick = interval(AUTH_CHECK_INTERVAL);
        let mut fee_tick = interval(FEE_REFRESH_INTERVAL);

        loop {
            if bam_connected.load(Ordering::Acquire) {
                info!("BAM became active; pausing Block Engine bundle stream");
                return Ok(());
            }

            tokio::select! {
                maybe_bundles = bundle_stream.message() => {
                    let resp = maybe_bundles?.ok_or_else(|| anyhow!("Bundle stream closed by server"))?;
                    for parsed in Self::extract_bundles(resp) {
                        if let Err(e) = bundle_tx.send(parsed) {
                            error!("Failed to forward Block Engine bundle: {e}");
                        }
                    }
                }
                maybe_packets = packet_stream.message() => {
                    let resp = maybe_packets?.ok_or_else(|| anyhow!("Packet stream closed by server"))?;
                    let pkts = Self::extract_packets(resp);
                    if !pkts.is_empty() && let Err(e) = packet_tx.send(pkts) {
                        error!("Failed to forward Block Engine packets: {e}");
                    }
                }
                _ = auth_tick.tick() => {
                    let _ = auth_state.maybe_refresh(identity, CONNECTION_TIMEOUT, 2).await?;
                }
                _ = fee_tick.tick() => {
                    let _ = Self::refresh_fee_info(&mut client, fee_info_tx).await;
                }
            }
        }
    }

    async fn refresh_fee_info(
        client: &mut BlockEngineValidatorClient<InterceptedService<Channel, AuthInterceptor>>,
        fee_info_tx: &watch::Sender<Option<BlockBuilderFeeInfo>>,
    ) -> Result<()> {
        let info = timeout(
            CONNECTION_TIMEOUT,
            client.get_block_builder_fee_info(BlockBuilderFeeInfoRequest {}),
        )
        .await
        .map_err(|_| anyhow!("get_block_builder_fee_info timed out"))??
        .into_inner();

        let parsed = Self::parse_fee_info(&info.pubkey, info.commission)?;
        let _ = fee_info_tx.send(Some(parsed));
        Ok(())
    }

    pub fn parse_fee_info(pubkey_str: &str, commission: u64) -> Result<BlockBuilderFeeInfo> {
        if commission > 100 {
            bail!("Block builder commission must be <= 100 (got {commission})");
        }
        let block_builder = Pubkey::from_str(pubkey_str)
            .map_err(|e| anyhow!("Invalid block builder pubkey '{pubkey_str}': {e}"))?;
        if block_builder == Pubkey::default() {
            bail!("Missing block builder pubkey (default)");
        }
        Ok(BlockBuilderFeeInfo {
            block_builder,
            block_builder_commission: commission,
        })
    }

    pub fn extract_bundles(resp: SubscribeBundlesResponse) -> Vec<NormalBundle> {
        resp.bundles
            .into_iter()
            .filter_map(|bundle_uuid| {
                let bundle = bundle_uuid.bundle?;
                if bundle.packets.is_empty() || bundle.packets.len() > MAX_PACKETS_PER_BUNDLE {
                    return None;
                }
                let mut packets = Vec::with_capacity(bundle.packets.len());
                for pkt in bundle.packets {
                    if pkt
                        .meta
                        .as_ref()
                        .and_then(|m| m.flags.as_ref())
                        .is_some_and(|f| f.discard)
                    {
                        return None;
                    }
                    if pkt.data.is_empty() {
                        return None;
                    }
                    packets.push(pkt.data);
                }
                Some(NormalBundle {
                    uuid: bundle_uuid.uuid,
                    packets,
                })
            })
            .collect()
    }

    pub fn extract_packets(resp: SubscribePacketsResponse) -> Vec<Bytes> {
        let Some(batch) = resp.batch else {
            return Vec::new();
        };
        batch
            .packets
            .into_iter()
            .filter(|pkt| {
                !pkt.data.is_empty()
                    && !pkt
                        .meta
                        .as_ref()
                        .and_then(|m| m.flags.as_ref())
                        .is_some_and(|f| f.discard)
            })
            .map(|pkt| pkt.data)
            .collect()
    }
}

/// Optional standalone Jito Relayer gRPC packet stream (`--relayer-url`)
pub async fn run_relayer(
    relayer_url: Option<String>,
    identity_rx: watch::Receiver<Option<Arc<Keypair>>>,
    bam_connected: Arc<AtomicBool>,
    packet_tx: crossbeam_channel::Sender<Vec<Bytes>>,
    mut shutdown_rx: oneshot::Receiver<()>,
) {
    let Some(url) = relayer_url.filter(|u| !u.is_empty()) else {
        let _ = shutdown_rx.await;
        return;
    };

    loop {
        if bam_connected.load(Ordering::Acquire) {
            tokio::select! {
                _ = &mut shutdown_rx => return,
                _ = sleep(Duration::from_secs(1)) => continue,
            }
        }

        let Some(identity) = wait_for_identity(&identity_rx, &mut shutdown_rx).await else {
            return;
        };

        let res: Result<()> = async {
            let endpoint = endpoint_from_url(&url)?.connect_timeout(CONNECTION_TIMEOUT);
            let mut auth_state =
                AuthRefreshState::connect_and_authenticate(&endpoint, CONNECTION_TIMEOUT, &identity)
                    .await?;
            let channel = timeout(CONNECTION_TIMEOUT, endpoint.connect())
                .await
                .map_err(|_| anyhow!("Relayer connect timed out"))??;
            let mut client = RelayerClient::with_interceptor(channel, auth_state.interceptor());
            let mut stream = timeout(
                CONNECTION_TIMEOUT,
                client.subscribe_packets(RelayerSubscribePacketsRequest {}),
            )
            .await
            .map_err(|_| anyhow!("Relayer subscribe_packets timed out"))??
            .into_inner();

            info!("Connected to Relayer packet stream at {url}");
            let mut auth_tick = interval(AUTH_CHECK_INTERVAL);
            loop {
                if bam_connected.load(Ordering::Acquire) {
                    return Ok(());
                }
                tokio::select! {
                    maybe_msg = stream.message() => {
                        let msg = maybe_msg?.ok_or_else(|| anyhow!("Relayer stream closed"))?;
                        if let Some(jito_protos::proto::relayer::subscribe_packets_response::Msg::Batch(batch)) = msg.msg {
                            let pkts: Vec<Bytes> = batch
                                .packets
                                .into_iter()
                                .filter(|p| !p.data.is_empty())
                                .map(|p| p.data)
                                .collect();
                            if !pkts.is_empty() {
                                let _ = packet_tx.send(pkts);
                            }
                        }
                    }
                    _ = auth_tick.tick() => {
                        let _ = auth_state.maybe_refresh(&identity, CONNECTION_TIMEOUT, 2).await?;
                    }
                }
            }
        }
        .await;

        if let Err(e) = res {
            warn!("Relayer stream ended ({e:#}); reconnecting in {CONNECTION_BACKOFF:?}...");
        }
        tokio::select! {
            _ = &mut shutdown_rx => return,
            _ = sleep(CONNECTION_BACKOFF) => {}
        }
    }
}

async fn wait_for_identity(
    identity_rx: &watch::Receiver<Option<Arc<Keypair>>>,
    shutdown_rx: &mut oneshot::Receiver<()>,
) -> Option<Arc<Keypair>> {
    let mut id_watch = identity_rx.clone();
    loop {
        if let Some(kp) = id_watch.borrow().clone() {
            return Some(kp);
        }
        tokio::select! {
            _ = &mut *shutdown_rx => return None,
            res = id_watch.changed() => {
                res.ok()?;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        jito_protos::proto::{
            bundle::{Bundle, BundleUuid},
            packet::{Meta, Packet, PacketBatch, PacketFlags},
        },
    };

    #[test]
    fn test_extract_bundles_enforces_size_and_discard_rules() {
        let make_pkt = |b: u8, discard: bool| Packet {
            data: Bytes::from(vec![b; 16]),
            meta: Some(Meta {
                flags: Some(PacketFlags {
                    discard,
                    ..Default::default()
                }),
                ..Default::default()
            }),
        };

        let valid_bundle = BundleUuid {
            uuid: "valid-2tx".into(),
            bundle: Some(Bundle {
                header: None,
                packets: vec![make_pkt(1, false), make_pkt(2, false)],
            }),
        };
        let empty_bundle = BundleUuid {
            uuid: "empty".into(),
            bundle: Some(Bundle {
                header: None,
                packets: vec![],
            }),
        };
        let oversized_bundle = BundleUuid {
            uuid: "too-big-6tx".into(),
            bundle: Some(Bundle {
                header: None,
                packets: (0..6).map(|i| make_pkt(i, false)).collect(),
            }),
        };
        let discarded_bundle = BundleUuid {
            uuid: "discarded".into(),
            bundle: Some(Bundle {
                header: None,
                packets: vec![make_pkt(1, false), make_pkt(2, true)],
            }),
        };

        let extracted = BlockEngineClient::extract_bundles(SubscribeBundlesResponse {
            bundles: vec![
                valid_bundle,
                empty_bundle,
                oversized_bundle,
                discarded_bundle,
            ],
        });
        assert_eq!(extracted.len(), 1);
        assert_eq!(extracted[0].uuid, "valid-2tx");
        assert_eq!(extracted[0].packets.len(), 2);
    }

    #[test]
    fn test_extract_packets_skips_discard_and_empty() {
        let resp = SubscribePacketsResponse {
            header: None,
            batch: Some(PacketBatch {
                packets: vec![
                    Packet {
                        data: Bytes::from_static(&[1, 2, 3]),
                        meta: None,
                    },
                    Packet {
                        data: Bytes::new(),
                        meta: None,
                    },
                    Packet {
                        data: Bytes::from_static(&[4, 5]),
                        meta: Some(Meta {
                            flags: Some(PacketFlags {
                                discard: true,
                                ..Default::default()
                            }),
                            ..Default::default()
                        }),
                    },
                ],
            }),
        };
        let pkts = BlockEngineClient::extract_packets(resp);
        assert_eq!(pkts.len(), 1);
        assert_eq!(pkts[0].as_ref(), &[1, 2, 3]);
    }

    #[test]
    fn test_parse_fee_info_validation() {
        let pk = Pubkey::new_unique();
        assert!(BlockEngineClient::parse_fee_info(&pk.to_string(), 101).is_err());
        assert!(BlockEngineClient::parse_fee_info(&Pubkey::default().to_string(), 5).is_err());
        assert!(BlockEngineClient::parse_fee_info("invalid", 5).is_err());

        let ok = BlockEngineClient::parse_fee_info(&pk.to_string(), 5).unwrap();
        assert_eq!(ok.block_builder, pk);
        assert_eq!(ok.block_builder_commission, 5);
    }
}
