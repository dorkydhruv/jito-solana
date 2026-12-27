//! CLI configuration for the jito-builder daemon

use {
    crate::bam::discovery::BamUrl,
    agave_scheduler_handshake::MAX_WORKERS,
    clap::{Parser, builder::RangedU64ValueParser},
    solana_cluster_type::ClusterType,
    solana_pubkey::Pubkey,
    std::path::PathBuf,
};

#[derive(Debug, Clone, Parser)]
#[command(
    name = "jito-builder",
    about = "Jito BAM block builder & scheduler daemon for Agave validator"
)]
pub struct Config {
    /// Ledger directory (used to find admin.rpc and scheduler IPC socket if not explicitly provided)
    #[arg(short = 'l', long, value_name = "DIR", default_value = "ledger")]
    pub ledger: PathBuf,

    /// Agave admin RPC socket path (defaults to <LEDGER>/admin.rpc)
    #[arg(long, value_name = "PATH")]
    pub admin_rpc_path: Option<PathBuf>,

    /// Agave scheduler IPC socket path (defaults to <LEDGER>/scheduler.sock or /tmp/scheduler.sock)
    #[arg(long, value_name = "PATH")]
    pub ipc_socket_path: Option<PathBuf>,

    /// BAM gRPC or registry endpoint (resolves regional node URLs to the cluster's BAM registry unless --bam-direct is set)
    #[arg(long, value_name = "URL")]
    pub bam_url: Option<String>,

    /// Connect directly to --bam-url instead of resolving to the cluster's BAM registry (PR #1873 / #1880)
    #[arg(long, default_value_t = false)]
    pub bam_direct: bool,

    /// Cluster type for BAM registry resolution (mainnet-beta, testnet, devnet, development)
    #[arg(long, value_name = "CLUSTER", value_parser = parse_cluster_type)]
    pub cluster: Option<ClusterType>,

    /// Explicit dynamic BAM node registry JSON endpoint override (e.g. https://mainnet.registry.bam.jito.wtf/v1/nodes)
    #[arg(long, value_name = "URL")]
    pub bam_node_registry_url: Option<String>,

    /// Jito Block Engine gRPC endpoint for normal bundle & packet execution (e.g. https://mainnet.block-engine.jito.wtf)
    #[arg(long, value_name = "URL")]
    pub block_engine_url: Option<String>,

    /// Disable Block Engine regional auto-configuration and connect directly to --block-engine-url
    #[arg(long, default_value_t = false)]
    pub disable_block_engine_autoconfig: bool,

    /// Optional Jito Relayer gRPC endpoint
    #[arg(long, value_name = "URL")]
    pub relayer_url: Option<String>,

    /// Account pubkeys to filter/blacklist from external bundles and packets
    #[arg(long, value_name = "PUBKEY", num_args = 1.., value_parser = parse_pubkey)]
    pub filter_keys: Vec<Pubkey>,

    /// Validator identity keypair path (required for signing BAM/Block Engine auth proofs and tip cranks)
    #[arg(long, value_name = "PATH")]
    pub keypair: Option<PathBuf>,

    /// Number of Agave scheduler workers (default: 8)
    #[arg(
        long,
        default_value_t = 8,
        value_parser = RangedU64ValueParser::<usize>::new().range(1..=MAX_WORKERS as u64)
    )]
    pub num_workers: usize,

    /// Block builder cut receiver pubkey override
    #[arg(long, value_parser = parse_pubkey)]
    pub block_builder: Option<Pubkey>,

    /// Block builder commission BPS (0..=10000)
    #[arg(long, default_value_t = 0, value_parser = RangedU64ValueParser::<u64>::new().range(..=10000))]
    pub block_builder_commission: u64,

    /// Tip payment program pubkey
    #[arg(long, value_parser = parse_pubkey)]
    pub tip_payment_program: Option<Pubkey>,

    /// Tip distribution program pubkey
    #[arg(long, value_parser = parse_pubkey)]
    pub tip_distribution_program: Option<Pubkey>,

    /// Merkle root upload authority pubkey
    #[arg(long, value_parser = parse_pubkey)]
    pub merkle_root_upload_authority: Option<Pubkey>,

    /// Validator tip commission BPS (0..=10000)
    #[arg(long, default_value_t = 0, value_parser = RangedU64ValueParser::<u16>::new().range(..=10000))]
    pub commission_bps: u16,
}

impl Config {
    pub fn resolved_admin_rpc_path(&self) -> PathBuf {
        self.admin_rpc_path
            .clone()
            .unwrap_or_else(|| self.ledger.join("admin.rpc"))
    }

    pub fn resolved_ipc_socket_path(&self) -> PathBuf {
        self.ipc_socket_path.clone().unwrap_or_else(|| {
            let candidate1 = self.ledger.join("scheduler_bindings.ipc");
            if candidate1.exists() {
                return candidate1;
            }
            let candidate2 = self.ledger.join("scheduler.sock");
            if candidate2.exists() {
                return candidate2;
            }
            candidate1
        })
    }

    pub fn parsed_bam_url(&self) -> anyhow::Result<Option<BamUrl>> {
        BamUrl::parse(self.bam_url.as_deref(), self.bam_direct)
    }

    pub fn effective_cluster_type(&self) -> ClusterType {
        if let Some(cluster) = self.cluster {
            return cluster;
        }
        if let Some(url) = self.bam_url.as_deref() {
            if url.contains("mainnet") {
                return ClusterType::MainnetBeta;
            }
            if url.contains("testnet") {
                return ClusterType::Testnet;
            }
            if url.contains("devnet") {
                return ClusterType::Devnet;
            }
        }
        ClusterType::Development
    }
}

fn parse_pubkey(s: &str) -> Result<Pubkey, String> {
    s.parse::<Pubkey>()
        .map_err(|e| format!("invalid pubkey '{s}': {e}"))
}

fn parse_cluster_type(s: &str) -> Result<ClusterType, String> {
    match s.trim() {
        "mainnet-beta" | "mainnet" => Ok(ClusterType::MainnetBeta),
        "testnet" => Ok(ClusterType::Testnet),
        "devnet" => Ok(ClusterType::Devnet),
        "development" => Ok(ClusterType::Development),
        other => Err(format!(
            "invalid cluster '{other}': expected mainnet-beta, testnet, devnet, or development"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_config_defaults() {
        let cfg = Config::parse_from(["jito-builder"]);
        assert_eq!(cfg.num_workers, 8);
        assert_eq!(cfg.ledger, PathBuf::from("ledger"));
        assert_eq!(
            cfg.resolved_admin_rpc_path(),
            PathBuf::from("ledger/admin.rpc")
        );
    }

    #[test]
    fn test_config_flags() {
        let cfg = Config::parse_from([
            "jito-builder",
            "--num-workers",
            "4",
            "--bam-url",
            "https://127.0.0.1:443",
            "--commission-bps",
            "500",
        ]);
        assert_eq!(cfg.num_workers, 4);
        assert_eq!(cfg.bam_url.as_deref(), Some("https://127.0.0.1:443"));
        assert!(!cfg.bam_direct);
        assert_eq!(cfg.commission_bps, 500);
    }

    #[test]
    fn test_bam_direct_requires_nonempty_url() {
        let cfg = Config::parse_from(["jito-builder", "--bam-direct"]);
        assert!(cfg.parsed_bam_url().is_err());

        let cfg_empty = Config::parse_from(["jito-builder", "--bam-url", "  ", "--bam-direct"]);
        assert!(cfg_empty.parsed_bam_url().is_err());

        let cfg_ok = Config::parse_from([
            "jito-builder",
            "--bam-url",
            "http://203.0.113.1:50055",
            "--bam-direct",
            "--cluster",
            "mainnet-beta",
        ]);
        let parsed = cfg_ok.parsed_bam_url().unwrap().unwrap();
        assert!(parsed.direct);
        assert_eq!(cfg_ok.effective_cluster_type(), ClusterType::MainnetBeta);
    }
}
