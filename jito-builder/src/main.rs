use {
    clap::Parser,
    crossbeam_channel::unbounded,
    jito_builder::{
        admin_rpc,
        bam::{client::BamClient, discovery::BamDiscovery},
        block_engine::client::{BlockEngineClient, run_relayer},
        config::Config,
        scheduler::{
            engine::SchedulerEngine, ipc::connect as ipc_connect, progress::ProgressTracker,
        },
    },
    log::{info, trace},
    std::{
        sync::{Arc, atomic::AtomicBool},
        time::Duration,
    },
    tokio::{
        signal,
        sync::{Notify, mpsc, oneshot, watch},
        time::sleep,
    },
};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    agave_logger::setup();
    let config = Config::parse();
    let parsed_bam_url = config.parsed_bam_url()?;

    info!("Starting jito-builder daemon...");
    info!("Configuration: {config:?}");

    let (admin_shutdown_tx, admin_shutdown_rx) = oneshot::channel();
    let (bam_shutdown_tx, bam_shutdown_rx) = oneshot::channel();
    let (be_shutdown_tx, be_shutdown_rx) = oneshot::channel();
    let (relayer_shutdown_tx, relayer_shutdown_rx) = oneshot::channel();
    let (engine_shutdown_tx, engine_shutdown_rx) = oneshot::channel();

    let (url_tx, url_rx) = watch::channel(None);
    let (identity_tx, identity_rx) = watch::channel(None);
    let (tip_manager_tx, tip_manager_rx) = watch::channel(None);
    let (tip_account_data_tx, tip_account_data_rx) = watch::channel(None);
    let tip_refresh_notify = Arc::new(Notify::new());

    let bam_connected = Arc::new(AtomicBool::new(false));
    let on_leader_schedule = Arc::new(AtomicBool::new(true));
    let (batch_tx, batch_rx) = unbounded();
    let (outbound_tx, outbound_rx) = mpsc::channel(10_000);

    let (normal_bundle_tx, normal_bundle_rx) = unbounded();
    let (normal_packet_tx, normal_packet_rx) = unbounded();
    let (block_builder_fee_tx, block_builder_fee_rx) = watch::channel(None);

    // 1. Start Admin RPC & Tip Account sync client
    tokio::spawn(admin_rpc::run(
        config.clone(),
        identity_tx,
        tip_manager_tx,
        tip_account_data_tx,
        tip_refresh_notify.clone(),
        admin_shutdown_rx,
    ));

    // 2. Start BAM discovery & BAM gRPC client (when BAM URL or registry URL is configured)
    if parsed_bam_url.is_some() || config.bam_node_registry_url.is_some() {
        let discovery = Arc::new(BamDiscovery::from_bam_config(
            parsed_bam_url.as_ref(),
            config.bam_node_registry_url.clone(),
            config.effective_cluster_type(),
        )?);
        tokio::spawn(discovery.run_with_schedule(
            url_tx,
            bam_connected.clone(),
            on_leader_schedule.clone(),
        ));

        tokio::spawn(BamClient::run_with_status(
            url_rx,
            identity_rx.clone(),
            batch_tx,
            outbound_rx,
            bam_connected.clone(),
            bam_shutdown_rx,
        ));
    }

    // 3. Start normal Block Engine gRPC client & optional Relayer client
    tokio::spawn(BlockEngineClient::run(
        config.block_engine_url.clone(),
        config.disable_block_engine_autoconfig,
        identity_rx.clone(),
        bam_connected.clone(),
        normal_bundle_tx,
        normal_packet_tx.clone(),
        block_builder_fee_tx,
        be_shutdown_rx,
    ));

    tokio::spawn(run_relayer(
        config.relayer_url.clone(),
        identity_rx.clone(),
        bam_connected.clone(),
        normal_packet_tx,
        relayer_shutdown_rx,
    ));

    // 4. Connect to Agave scheduler IPC
    let ipc_path = config.resolved_ipc_socket_path();
    let num_workers = config.num_workers;

    info!(
        "Waiting for Agave validator scheduler IPC at {}...",
        ipc_path.display()
    );
    let session = loop {
        match ipc_connect(&ipc_path, num_workers) {
            Ok(s) => {
                info!("Successfully established IPC handshake with Agave validator");
                break s;
            }
            Err(e) => {
                trace!("IPC connection attempt failed: {e}; retrying in 1s...");
                sleep(Duration::from_secs(1)).await;
            }
        }
    };

    let progress = ProgressTracker::new(session.progress_tracker);
    let mut engine = SchedulerEngine::new(
        session.allocator,
        progress,
        session.workers,
        batch_rx,
        outbound_tx,
        identity_rx,
        tip_manager_rx,
        config.clone(),
    )
    .with_tpu_to_pack(session.tpu_to_pack)
    .with_leader_schedule_flag(on_leader_schedule)
    .with_tip_account_sync(tip_account_data_rx, tip_refresh_notify)
    .with_normal_execution(
        bam_connected,
        normal_bundle_rx,
        normal_packet_rx,
        block_builder_fee_rx,
    );

    // Run scheduler engine on dedicated thread for low-latency scheduling
    let engine_handle = std::thread::Builder::new()
        .name("jito-builder-sched".into())
        .spawn(move || {
            engine.run(engine_shutdown_rx);
        })?;

    // Wait for shutdown signal (Ctrl+C or SIGTERM)
    tokio::select! {
        _ = signal::ctrl_c() => {
            info!("Received Ctrl+C; shutting down jito-builder...");
        }
    }

    let _ = admin_shutdown_tx.send(());
    let _ = bam_shutdown_tx.send(());
    let _ = be_shutdown_tx.send(());
    let _ = relayer_shutdown_tx.send(());
    let _ = engine_shutdown_tx.send(());

    let _ = engine_handle.join();
    info!("jito-builder terminated cleanly");

    Ok(())
}
