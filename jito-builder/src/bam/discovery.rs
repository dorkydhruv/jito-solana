//! BAM node discovery, `--bam-direct` registry resolution, and leader-schedule connection gating

use {
    anyhow::{Result, anyhow, bail},
    chrono::{DateTime, Utc},
    futures::stream::{self, StreamExt},
    jito_protos::proto::bam_api::{ConfigRequest, bam_node_api_client::BamNodeApiClient},
    log::{info, warn},
    serde::{Deserialize, Deserializer},
    solana_cluster_type::ClusterType,
    std::{
        net::{IpAddr, SocketAddr},
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::{Duration, Instant},
    },
    tokio::{sync::watch, time::sleep},
    url::Url,
};

pub const MAX_NODE_RTT: Duration = Duration::from_millis(30);
const PROBE_CONNECT_TIMEOUT: Duration = Duration::from_millis(500);
const PROBE_REQUEST_TIMEOUT: Duration = Duration::from_millis(60);
const PROBE_FANOUT: usize = 32;
const PROBE_SAMPLES: usize = 3;
const RESYNC_INTERVAL_LIVE: Duration = Duration::from_secs(60);
const RESYNC_INTERVAL_STALLED: Duration = Duration::from_secs(5);
const CONNECT_GRACE: Duration = Duration::from_secs(10);
const FETCH_TIMEOUT: Duration = Duration::from_secs(5);

/// PR #1873: Registry URLs carry a non-root HTTP(S) path (e.g. `/v1/nodes`).
pub fn is_registry_url(url: &Url) -> bool {
    url.path() != "/"
}

fn default_registry_url(cluster: ClusterType) -> Option<&'static str> {
    match cluster {
        ClusterType::MainnetBeta => Some("https://mainnet.registry.bam.jito.wtf/v1/nodes"),
        ClusterType::Testnet => Some("https://testnet.registry.bam.jito.wtf/v1/nodes"),
        ClusterType::Devnet | ClusterType::Development => None,
    }
}

/// PR #1873 / #1880: Configured BAM URL with optional `--bam-direct` pin.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BamUrl {
    pub url: String,
    /// Connect to `url` itself instead of resolving to the cluster's BAM registry.
    pub direct: bool,
}

impl BamUrl {
    pub fn parse(raw: Option<&str>, direct: bool) -> Result<Option<Self>> {
        let trimmed = raw.map(str::trim).filter(|s| !s.is_empty());
        match trimmed {
            Some(s) => {
                let parsed =
                    Url::parse(s).map_err(|e| anyhow!("BAM Invalid URL format: {s}: {e}"))?;
                if !matches!(parsed.scheme(), "http" | "https") {
                    bail!(
                        "BAM URL unsupported scheme '{}', only http and https are allowed",
                        parsed.scheme()
                    );
                }
                Ok(Some(Self {
                    url: s.to_string(),
                    direct,
                }))
            }
            None if direct => bail!("--bam-direct needs a non-empty --bam-url"),
            None => Ok(None),
        }
    }

    /// A node URL resolves to the cluster's registry unless `direct` is set.
    pub fn resolve(&self, cluster: ClusterType) -> &str {
        if self.direct || Url::parse(&self.url).is_ok_and(|url| is_registry_url(&url)) {
            return &self.url;
        }
        default_registry_url(cluster).unwrap_or(&self.url)
    }
}

#[derive(Debug, Deserialize)]
pub struct ServedNodes {
    #[allow(dead_code)]
    #[serde(default, deserialize_with = "lenient_rfc3339")]
    pub generated_at: Option<DateTime<Utc>>,
    pub nodes: Vec<ServedNode>,
}

fn lenient_rfc3339<'de, D>(deserializer: D) -> std::result::Result<Option<DateTime<Utc>>, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(Option::<String>::deserialize(deserializer)
        .unwrap_or_default()
        .and_then(|raw| DateTime::parse_from_rfc3339(&raw).ok())
        .map(|parsed| parsed.with_timezone(&Utc)))
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct ServedNode {
    pub ip: IpAddr,
    pub grpc_port: u16,
    pub region: String,
}

impl ServedNode {
    pub fn url(&self) -> String {
        format!("https://{}", SocketAddr::new(self.ip, self.grpc_port))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RankedNode {
    pub url: String,
    pub region: String,
    pub rtt_us: u64,
}

/// Pure selection state machine covering PR #1804 (delisted live session preservation)
/// and PR #1850 (wait for leader schedule before publishing a node).
pub struct DiscoverySelector {
    pub cursor: usize,
    pub stalled_since: Option<Instant>,
    pub scheduled: bool,
}

impl DiscoverySelector {
    pub fn new() -> Self {
        Self {
            cursor: 0,
            stalled_since: None,
            scheduled: true,
        }
    }

    pub fn select(
        &mut self,
        current_url: Option<&str>,
        is_live: bool,
        scheduled: bool,
        served_nodes: &[ServedNode],
        ranked: &[RankedNode],
    ) -> Option<Option<String>> {
        if scheduled != self.scheduled {
            self.scheduled = scheduled;
            if scheduled {
                info!("BAM discovery: identity is on the leader schedule, selecting a node");
            } else {
                info!("BAM discovery: identity is not on the leader schedule, not connecting");
            }
        }
        // PR #1850: Unscheduled validators publish nothing and rewind cursor to the best node.
        if !scheduled {
            self.cursor = 0;
            self.stalled_since = None;
            return current_url.is_some().then_some(None);
        }

        if ranked.is_empty() {
            return None;
        }

        if is_live {
            self.stalled_since = None;
        } else if self.stalled_since.is_none() {
            self.stalled_since = Some(Instant::now());
        }
        let stuck = self
            .stalled_since
            .is_some_and(|since| since.elapsed() >= CONNECT_GRACE);
        let need_pick = BamDiscovery::needs_pick(is_live, current_url, served_nodes);

        if need_pick {
            self.cursor = 0;
            self.stalled_since = Some(Instant::now());
        } else if stuck {
            self.cursor = self
                .cursor
                .saturating_add(1)
                .checked_rem(ranked.len())
                .unwrap_or(0);
            self.stalled_since = Some(Instant::now());
        }

        if stuck || need_pick {
            let pick = &ranked[self.cursor.min(ranked.len().saturating_sub(1))];
            info!(
                "Discovered {} usable BAM nodes (RTT <= {MAX_NODE_RTT:?}). Selected: {} ({}) with \
                 RTT {} us",
                ranked.len(),
                pick.url,
                pick.region,
                pick.rtt_us
            );
            if current_url != Some(pick.url.as_str()) {
                return Some(Some(pick.url.clone()));
            }
        }
        None
    }
}

pub struct BamDiscovery {
    http_client: reqwest::Client,
    registry_url: Option<String>,
    static_url: Option<String>,
}

impl BamDiscovery {
    pub fn new(static_url: Option<String>, registry_url: Option<String>) -> Result<Self> {
        let http_client = reqwest::Client::builder()
            .timeout(FETCH_TIMEOUT)
            .build()
            .map_err(|e| anyhow!("Failed to build HTTP client for discovery: {e}"))?;
        Ok(Self {
            http_client,
            registry_url,
            static_url,
        })
    }

    /// Build discovery from a `BamUrl` + cluster (`#1873`: resolve node URLs to cluster registry
    /// unless `--bam-direct` is set or an explicit `--bam-node-registry-url` override is provided).
    pub fn from_bam_config(
        bam_url: Option<&BamUrl>,
        explicit_registry_url: Option<String>,
        cluster: ClusterType,
    ) -> Result<Self> {
        if let Some(reg) = explicit_registry_url.filter(|u| !u.trim().is_empty()) {
            return Self::new(None, Some(reg));
        }
        if let Some(configured) = bam_url {
            let resolved = configured.resolve(cluster).to_string();
            if Url::parse(&resolved).is_ok_and(|u| is_registry_url(&u)) {
                return Self::new(None, Some(resolved));
            }
            return Self::new(Some(resolved), None);
        }
        Self::new(None, None)
    }

    /// Run discovery loop and broadcast best node URL
    pub async fn run(self: Arc<Self>, best_node_tx: watch::Sender<Option<String>>) {
        self.run_with_status(best_node_tx, Arc::new(AtomicBool::new(false)))
            .await;
    }

    /// Run discovery loop with live session tracking
    pub async fn run_with_status(
        self: Arc<Self>,
        best_node_tx: watch::Sender<Option<String>>,
        bam_connected: Arc<AtomicBool>,
    ) {
        self.run_with_schedule(best_node_tx, bam_connected, Arc::new(AtomicBool::new(true)))
            .await;
    }

    /// Run discovery loop with both live session tracking (PR #1804) and leader-schedule gating (PR #1850).
    pub async fn run_with_schedule(
        self: Arc<Self>,
        best_node_tx: watch::Sender<Option<String>>,
        bam_connected: Arc<AtomicBool>,
        on_leader_schedule: Arc<AtomicBool>,
    ) {
        if let Some(static_url) = &self.static_url {
            info!("Using direct BAM node URL: {static_url}");
            let _ = best_node_tx.send(Some(static_url.clone()));
            return;
        }

        let Some(registry_url) = &self.registry_url else {
            warn!("No BAM URL or registry URL provided; BAM discovery idle");
            return;
        };

        info!("Starting BAM discovery loop for registry {registry_url}");
        let mut selector = DiscoverySelector::new();

        loop {
            match self.fetch_registry_and_rank(registry_url).await {
                Ok((served_nodes, ranked)) if !ranked.is_empty() => {
                    let is_live = bam_connected.load(Ordering::Acquire);
                    let scheduled = on_leader_schedule.load(Ordering::Acquire);
                    let current_url = best_node_tx.borrow().clone();

                    if let Some(update) = selector.select(
                        current_url.as_deref(),
                        is_live,
                        scheduled,
                        &served_nodes,
                        &ranked,
                    ) {
                        let _ = best_node_tx.send(update);
                    }

                    // PR #1850: An unscheduled validator is disconnected by design, not stalled.
                    let wait = if is_live || !scheduled {
                        RESYNC_INTERVAL_LIVE
                    } else {
                        RESYNC_INTERVAL_STALLED
                    };
                    sleep(wait).await;
                }
                Ok(_) => {
                    warn!(
                        "No BAM nodes meet the <= {MAX_NODE_RTT:?} RTT threshold; retrying in \
                         {RESYNC_INTERVAL_STALLED:?}",
                    );
                    sleep(RESYNC_INTERVAL_STALLED).await;
                }
                Err(e) => {
                    warn!(
                        "Failed to fetch/rank BAM nodes from registry: {e:#}; retrying in \
                         {RESYNC_INTERVAL_STALLED:?}",
                    );
                    sleep(RESYNC_INTERVAL_STALLED).await;
                }
            }
        }
    }

    /// PR #1804: Keep an open live session even if the node leaves the registry list
    /// (graceful drain/maintenance); only re-pick once the session disconnects or nothing is set.
    pub fn needs_pick(
        bam_connected: bool,
        current_url: Option<&str>,
        nodes: &[ServedNode],
    ) -> bool {
        match current_url {
            None => true,
            Some(url) => !bam_connected && !nodes.iter().any(|node| node.url() == url),
        }
    }

    async fn fetch_registry_and_rank(
        &self,
        registry_url: &str,
    ) -> Result<(Vec<ServedNode>, Vec<RankedNode>)> {
        let resp = self
            .http_client
            .get(registry_url)
            .send()
            .await
            .map_err(|e| anyhow!("GET {registry_url}: {e}"))?;
        let served_nodes: ServedNodes = resp
            .json()
            .await
            .map_err(|e| anyhow!("JSON decode from {registry_url}: {e}"))?;

        if served_nodes.nodes.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }

        let unique = Self::unique_nodes(served_nodes.nodes);
        let ranked = self.probe_nodes(unique.clone()).await;
        Ok((unique, ranked))
    }

    pub fn unique_nodes(mut nodes: Vec<ServedNode>) -> Vec<ServedNode> {
        nodes.sort_by_key(|node| (node.ip, node.grpc_port));
        nodes.dedup_by_key(|node| (node.ip, node.grpc_port));
        nodes
    }

    pub fn is_usable(node: &RankedNode) -> bool {
        Duration::from_micros(node.rtt_us) <= MAX_NODE_RTT
    }

    async fn probe_nodes(&self, nodes: Vec<ServedNode>) -> Vec<RankedNode> {
        let ranked: Vec<Option<RankedNode>> = stream::iter(nodes)
            .map(|node| async move {
                Self::probe_node(&node).await.map(|rtt_us| RankedNode {
                    url: node.url(),
                    region: node.region,
                    rtt_us,
                })
            })
            .buffer_unordered(PROBE_FANOUT)
            .collect()
            .await;

        let mut valid: Vec<RankedNode> = ranked
            .into_iter()
            .flatten()
            .filter(Self::is_usable)
            .collect();
        valid.sort_by_key(|n| n.rtt_us);
        valid
    }

    async fn probe_node(node: &ServedNode) -> Option<u64> {
        let url_str = node.url();
        let endpoint = crate::bam::endpoint_from_url(&url_str)
            .ok()?
            .connect_timeout(PROBE_CONNECT_TIMEOUT)
            .timeout(PROBE_REQUEST_TIMEOUT);

        let channel = endpoint.connect().await.ok()?;
        let mut client = BamNodeApiClient::new(channel);

        let mut total_us = 0u64;
        for _ in 0..PROBE_SAMPLES {
            let start = Instant::now();
            let req = tonic::Request::new(ConfigRequest {});
            match client.get_builder_config(req).await {
                Ok(_) => {
                    let elapsed = start.elapsed();
                    if elapsed > MAX_NODE_RTT {
                        return None;
                    }
                    total_us = total_us.saturating_add(elapsed.as_micros() as u64);
                }
                Err(_) => return None,
            }
        }

        total_us.checked_div(PROBE_SAMPLES as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GOLDEN_NODE: &str = r#"{"ip":"203.0.113.1","grpc_port":50056,"region":"fra"}"#;
    const REGIONAL_NODE: &str = "http://ams.mainnet.bam.jito.wtf:50055";
    const BEST: &str = "https://203.0.113.1:50056";
    const SECOND: &str = "https://203.0.113.2:50056";

    fn served_node(ip: &str) -> ServedNode {
        ServedNode {
            ip: ip.parse().unwrap(),
            grpc_port: 50056,
            region: "fra".to_string(),
        }
    }

    fn ranked_node(ip: &str, rtt_us: u64) -> RankedNode {
        RankedNode {
            url: format!("https://{ip}:50056"),
            region: "fra".to_string(),
            rtt_us,
        }
    }

    #[test]
    fn test_deserialize_ignores_unknown_fields() {
        let json = r#"{"ip":"203.0.113.1","grpc_port":50056,"region":"fra","added_later":true}"#;
        let node: ServedNode = serde_json::from_str(json).unwrap();
        assert_eq!(node.grpc_port, 50056);
    }

    #[test]
    fn test_deserialize_served_nodes() {
        let json = format!(r#"{{"generated_at":"2026-09-09T12:34:56Z","nodes":[{GOLDEN_NODE}]}}"#);
        let served: ServedNodes = serde_json::from_str(&json).unwrap();
        assert_eq!(
            served.generated_at,
            Some("2026-09-09T12:34:56Z".parse::<DateTime<Utc>>().unwrap()),
        );
        assert_eq!(served.nodes.len(), 1);
    }

    #[test]
    fn test_deserialize_tolerates_bad_generated_at() {
        for value in [r#""not-a-timestamp""#, "null", "1757419200"] {
            let json = format!(r#"{{"generated_at":{value},"nodes":[{GOLDEN_NODE}]}}"#);
            let served: ServedNodes = serde_json::from_str(&json).unwrap();
            assert_eq!(served.generated_at, None);
            assert_eq!(served.nodes.len(), 1);
        }
    }

    #[test]
    fn test_deserialize_tolerates_absent_generated_at() {
        let json = format!(r#"{{"nodes":[{GOLDEN_NODE}]}}"#);
        let served: ServedNodes = serde_json::from_str(&json).unwrap();
        assert_eq!(served.generated_at, None);
    }

    #[test]
    fn test_deserialize_empty_node_list() {
        let json = r#"{"generated_at":"2026-09-09T12:34:56Z","nodes":[]}"#;
        let served: ServedNodes = serde_json::from_str(json).unwrap();
        assert!(served.nodes.is_empty());
    }

    #[test]
    fn test_url_ipv4() {
        let node: ServedNode = serde_json::from_str(GOLDEN_NODE).unwrap();
        assert_eq!(node.url(), "https://203.0.113.1:50056");
    }

    #[test]
    fn test_unique_nodes_ignores_order() {
        let a = served_node("203.0.113.1");
        let b = served_node("203.0.113.2");
        assert_eq!(
            BamDiscovery::unique_nodes(vec![b.clone(), a.clone()]),
            BamDiscovery::unique_nodes(vec![a, b])
        );
    }

    #[test]
    fn test_unique_nodes_drops_duplicate_endpoints() {
        let a = served_node("203.0.113.1");
        let b = served_node("203.0.113.2");
        let relabeled_a = ServedNode {
            region: "ams".to_string(),
            ..a.clone()
        };
        assert_eq!(
            BamDiscovery::unique_nodes(vec![a.clone(), b.clone(), relabeled_a, a.clone()]),
            vec![a, b]
        );
    }

    #[test]
    fn test_is_usable() {
        assert!(BamDiscovery::is_usable(&ranked_node("203.0.113.1", 30_000)));
        assert!(!BamDiscovery::is_usable(&ranked_node(
            "203.0.113.1",
            30_001
        )));
    }

    #[test]
    fn test_needs_pick_keeps_live_session_to_unlisted_node() {
        let served = [served_node("203.0.113.1")];
        let unlisted = Some("https://203.0.113.9:50056");
        let listed = Some("https://203.0.113.1:50056");

        // PR #1804: Connected session keeps an unlisted node until the stream ends
        assert!(!BamDiscovery::needs_pick(true, unlisted, &served));
        assert!(!BamDiscovery::needs_pick(true, listed, &served));
        // Disconnected session re-picks once the node is dropped from the registry
        assert!(BamDiscovery::needs_pick(false, unlisted, &served));
        assert!(!BamDiscovery::needs_pick(false, listed, &served));
        // Nothing published always needs a pick
        assert!(BamDiscovery::needs_pick(false, None, &served));
        assert!(BamDiscovery::needs_pick(true, None, &served));
    }

    #[test]
    fn test_bam_url_resolve_and_direct_validation() {
        // PR #1873: Node URLs resolve to the cluster registry unless `direct` is set
        for (url, direct, cluster, expected) in [
            (
                REGIONAL_NODE,
                false,
                ClusterType::MainnetBeta,
                "https://mainnet.registry.bam.jito.wtf/v1/nodes",
            ),
            (
                REGIONAL_NODE,
                false,
                ClusterType::Testnet,
                "https://testnet.registry.bam.jito.wtf/v1/nodes",
            ),
            (REGIONAL_NODE, true, ClusterType::MainnetBeta, REGIONAL_NODE),
            (
                "https://dev.testnet.registry.bam.jito.wtf/v1/nodes",
                false,
                ClusterType::Testnet,
                "https://dev.testnet.registry.bam.jito.wtf/v1/nodes",
            ),
            (REGIONAL_NODE, false, ClusterType::Devnet, REGIONAL_NODE),
            (
                REGIONAL_NODE,
                false,
                ClusterType::Development,
                REGIONAL_NODE,
            ),
        ] {
            let configured = BamUrl {
                url: url.to_string(),
                direct,
            };
            assert_eq!(configured.resolve(cluster), expected);
        }

        // PR #1880: `--bam-direct` requires a non-empty URL
        assert!(BamUrl::parse(None, true).is_err());
        assert!(BamUrl::parse(Some(""), true).is_err());
        assert!(BamUrl::parse(Some("   "), true).is_err());
        assert_eq!(BamUrl::parse(Some(""), false).unwrap(), None);
    }

    #[test]
    fn test_unscheduled_validator_waits_for_best_node_and_rewinds_on_leaving() {
        let ips = ["203.0.113.1", "203.0.113.2", "203.0.113.3"];
        let served: Vec<ServedNode> = ips.iter().map(|ip| served_node(ip)).collect();
        let ranked: Vec<RankedNode> = ips
            .iter()
            .enumerate()
            .map(|(i, ip)| ranked_node(ip, (i as u64).saturating_add(1).saturating_mul(1_000)))
            .collect();

        let mut selector = DiscoverySelector::new();
        let mut current: Option<String> = None;
        let step_failed_connect =
            |selector: &mut DiscoverySelector, current: &mut Option<String>, scheduled: bool| {
                selector.stalled_since = Some(Instant::now().checked_sub(CONNECT_GRACE).unwrap());
                if let Some(update) =
                    selector.select(current.as_deref(), false, scheduled, &served, &ranked)
                {
                    *current = update;
                }
                current.clone()
            };

        // PR #1850: Unscheduled validator publishes nothing across polls
        for _ in 0..5 {
            assert_eq!(
                step_failed_connect(&mut selector, &mut current, false),
                None
            );
        }
        // Entering the schedule starts at BEST, then fails over to SECOND
        assert_eq!(
            step_failed_connect(&mut selector, &mut current, true).as_deref(),
            Some(BEST)
        );
        assert_eq!(
            step_failed_connect(&mut selector, &mut current, true).as_deref(),
            Some(SECOND)
        );
        // Leaving the schedule clears the pick and rewinds cursor back to BEST
        assert_eq!(
            step_failed_connect(&mut selector, &mut current, false),
            None
        );
        assert_eq!(
            step_failed_connect(&mut selector, &mut current, true).as_deref(),
            Some(BEST)
        );
    }
}
