//! Core scheduler engine driving Agave block production for both:
//! 1. Jito BAM (`MultipleAtomicTxnBatch` bidirectional execution), and
//! 2. Normal Jito Block Engine bundles (`NormalBundle`, sequential `ALL_OR_NOTHING`)
//!    + normal non-bundle transactions (Block Engine/Relayer packets & zero-copy `tpu_to_pack`).

pub use crate::bam::client::OutboundMsg;
use {
    crate::{
        block_engine::client::{MAX_PACKETS_PER_BUNDLE, NormalBundle},
        config::Config,
        scheduler::{
            progress::ProgressTracker,
            shmem::{Free, MAX_ALLOCATION_SIZE, Slice, allocate, allocate_batch},
        },
    },
    agave_scheduler_bindings::{
        ExecutionWorkerToPackMessage, LEADER_READY, LEADER_STARTING, MAX_TRANSACTIONS_PER_MESSAGE,
        PackToExecutionWorkerMessage, SharableTransactionBatchRegion, SharableTransactionRegion,
        TpuToPackMessage, execution_message_flags, processed_codes,
        worker_message_types::{ExecutionResponse, execution_statuses, not_included_reasons},
    },
    agave_scheduler_handshake::ClientWorkerSession,
    bytes::Bytes,
    jito_protos::proto::bam_types::{
        self, AtomicTxnBatchResult, Committed, LeaderState, NotCommitted,
        TransactionCommittedResult, TransactionError, TransactionErrorReason,
        atomic_txn_batch_result::Result as BatchResultEnum,
        not_committed::Reason as NotCommittedReason,
    },
    log::{debug, info, warn},
    rdtsc::Instant,
    rts_alloc::Allocator,
    rustc_hash::{FxHashMap, FxHashSet},
    solana_keypair::Keypair,
    solana_pubkey::Pubkey,
    solana_signer::Signer,
    solana_transaction::versioned::VersionedTransaction,
    std::{
        collections::VecDeque,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicU64, Ordering},
        },
    },
    tip_manager::{BlockBuilderFeeInfo, TipAccountData, TipManager},
    tokio::sync::{Notify, mpsc, oneshot, watch},
};

/// Worker admission bound: limit in-flight batches to NUM_WORKERS (PR #1675)
pub const MAX_INFLIGHT_BATCHES: usize = 8;
/// Maximum number of atomic batches ingested per burst (PR #1712)
pub const ATOMIC_TXN_BATCH_BURST: usize = 32;
/// Maximum buffered normal bundles (`BundleStorage` capacity)
pub const MAX_BUFFERED_BUNDLES: usize = 2_000;
/// Maximum retry duration for lock-contended normal bundles (`BundleStage` = 40ms)
pub const MAX_BUNDLE_RETRY_MS: u64 = 40;
/// Hold buffered normal bundles when the next leader slot is within this window
const HOLD_BUNDLES_WITHIN_SLOTS: u64 = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TipCrankOutcome {
    Committed,
    RetryableFailure,
    NonRetryableFailure,
}

enum InflightEntry {
    BamBatch {
        seq_id: u32,
        batch: SharableTransactionBatchRegion,
    },
    NormalBundle {
        bundle: NormalBundle,
        batch: SharableTransactionBatchRegion,
        queued_at: Instant,
    },
    NormalPackets {
        batch: SharableTransactionBatchRegion,
    },
    TipCrank {
        was_init: bool,
        bank_key: (u64, [u8; 32]),
        batch: SharableTransactionBatchRegion,
    },
}

impl InflightEntry {
    fn batch(&self) -> &SharableTransactionBatchRegion {
        match self {
            Self::BamBatch { batch, .. }
            | Self::NormalBundle { batch, .. }
            | Self::NormalPackets { batch }
            | Self::TipCrank { batch, .. } => batch,
        }
    }
}

#[derive(Clone)]
struct QueuedBundle {
    bundle: NormalBundle,
    queued_at: Instant,
}

pub struct SchedulerEngine {
    allocator: Allocator,
    progress: ProgressTracker,
    tpu_to_pack: Option<shaq::spsc::Consumer<TpuToPackMessage>>,
    pack_to_worker: Vec<shaq::spsc::Producer<PackToExecutionWorkerMessage>>,
    worker_to_pack: Vec<shaq::spsc::Consumer<ExecutionWorkerToPackMessage>>,
    num_workers: usize,
    next_worker: usize,
    batch_rx: crossbeam_channel::Receiver<bam_types::MultipleAtomicTxnBatch>,
    outbound_tx: mpsc::Sender<OutboundMsg>,
    identity_rx: watch::Receiver<Option<Arc<Keypair>>>,
    tip_manager_rx: watch::Receiver<Option<Arc<TipManager>>>,
    tip_account_data_rx: Option<watch::Receiver<Option<Arc<TipAccountData>>>>,
    tip_refresh_notify: Option<Arc<Notify>>,
    bam_connected: Arc<AtomicBool>,
    on_leader_schedule: Option<Arc<AtomicBool>>,
    normal_bundle_rx: Option<crossbeam_channel::Receiver<NormalBundle>>,
    normal_packet_rx: Option<crossbeam_channel::Receiver<Vec<Bytes>>>,
    block_builder_fee_rx: Option<watch::Receiver<Option<BlockBuilderFeeInfo>>>,
    filter_keys: FxHashSet<Pubkey>,
    config: Config,
    current_slot: u64,
    current_progress: u8,
    current_blockhash: [u8; 32],
    is_leader: bool,
    /// PR #1798: Track `(slot, latest_blockhash)` so a same-slot replacement bank
    /// (Alpenglow sad handover) gets its own tip program upkeep.
    last_tip_crank_bank: Option<(u64, [u8; 32])>,
    /// MEV-13457 (PR #1865): Gate normal bundles on a bank where tip upkeep failed
    /// non-retryably so bundles never execute against a stale tip receiver.
    tip_upkeep_failed_bank: Option<(u64, [u8; 32])>,
    needs_post_init_crank: bool,
    bundle_queue: VecDeque<QueuedBundle>,
    cost_model_buffered_bundles: VecDeque<QueuedBundle>,
    inflight: FxHashMap<usize, InflightEntry>, // keyed by transactions_offset
    committed_bundles_counter: Option<Arc<AtomicU64>>,
    committed_packets_counter: Option<Arc<AtomicU64>>,
}

impl SchedulerEngine {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        allocator: Allocator,
        progress: ProgressTracker,
        workers: Vec<ClientWorkerSession>,
        batch_rx: crossbeam_channel::Receiver<bam_types::MultipleAtomicTxnBatch>,
        outbound_tx: mpsc::Sender<OutboundMsg>,
        identity_rx: watch::Receiver<Option<Arc<Keypair>>>,
        tip_manager_rx: watch::Receiver<Option<Arc<TipManager>>>,
        config: Config,
    ) -> Self {
        let num_workers = workers.len();
        let (pack_to_worker, worker_to_pack): (Vec<_>, Vec<_>) = workers
            .into_iter()
            .map(|s| (s.pack_to_worker, s.worker_to_pack))
            .unzip();
        let filter_keys = config.filter_keys.iter().copied().collect();

        Self {
            allocator,
            progress,
            tpu_to_pack: None,
            pack_to_worker,
            worker_to_pack,
            num_workers,
            next_worker: 0,
            batch_rx,
            outbound_tx,
            identity_rx,
            tip_manager_rx,
            tip_account_data_rx: None,
            tip_refresh_notify: None,
            bam_connected: Arc::new(AtomicBool::new(false)),
            on_leader_schedule: None,
            normal_bundle_rx: None,
            normal_packet_rx: None,
            block_builder_fee_rx: None,
            filter_keys,
            config,
            current_slot: 0,
            current_progress: 0,
            current_blockhash: [0; 32],
            is_leader: false,
            last_tip_crank_bank: None,
            tip_upkeep_failed_bank: None,
            needs_post_init_crank: false,
            bundle_queue: VecDeque::with_capacity(256),
            cost_model_buffered_bundles: VecDeque::with_capacity(64),
            inflight: FxHashMap::default(),
            committed_bundles_counter: None,
            committed_packets_counter: None,
        }
    }

    pub fn with_tpu_to_pack(mut self, tpu_to_pack: shaq::spsc::Consumer<TpuToPackMessage>) -> Self {
        self.tpu_to_pack = Some(tpu_to_pack);
        self
    }

    pub fn with_leader_schedule_flag(mut self, on_leader_schedule: Arc<AtomicBool>) -> Self {
        self.on_leader_schedule = Some(on_leader_schedule);
        self
    }

    pub fn with_tip_account_sync(
        mut self,
        tip_account_data_rx: watch::Receiver<Option<Arc<TipAccountData>>>,
        tip_refresh_notify: Arc<Notify>,
    ) -> Self {
        self.tip_account_data_rx = Some(tip_account_data_rx);
        self.tip_refresh_notify = Some(tip_refresh_notify);
        self
    }

    pub fn with_normal_execution(
        mut self,
        bam_connected: Arc<AtomicBool>,
        normal_bundle_rx: crossbeam_channel::Receiver<NormalBundle>,
        normal_packet_rx: crossbeam_channel::Receiver<Vec<Bytes>>,
        block_builder_fee_rx: watch::Receiver<Option<BlockBuilderFeeInfo>>,
    ) -> Self {
        self.bam_connected = bam_connected;
        self.normal_bundle_rx = Some(normal_bundle_rx);
        self.normal_packet_rx = Some(normal_packet_rx);
        self.block_builder_fee_rx = Some(block_builder_fee_rx);
        self
    }

    pub fn with_execution_counters(
        mut self,
        committed_bundles: Arc<AtomicU64>,
        committed_packets: Arc<AtomicU64>,
    ) -> Self {
        self.committed_bundles_counter = Some(committed_bundles);
        self.committed_packets_counter = Some(committed_packets);
        self
    }

    /// Run the main scheduling loop
    pub fn run(&mut self, mut shutdown_rx: oneshot::Receiver<()>) {
        info!(
            "Scheduler engine loop running with {} workers",
            self.num_workers
        );

        while shutdown_rx.try_recv().is_err() {
            let before_inflight = self.inflight.len();

            // 1. Poll validator progress feed
            let poll_result = self.progress.poll().copied();
            match poll_result {
                Ok(msg) => {
                    let new_leader =
                        msg.leader_state == LEADER_STARTING || msg.leader_state == LEADER_READY;
                    if let Some(schedule_flag) = &self.on_leader_schedule {
                        let scheduled = new_leader || msg.next_leader_slot != 0;
                        schedule_flag.store(scheduled, Ordering::Release);
                    }
                    let slot_changed = msg.current_slot != self.current_slot;
                    let bank_replaced_same_slot = new_leader
                        && self.is_leader
                        && !slot_changed
                        && msg.latest_blockhash != self.current_blockhash
                        && msg.latest_blockhash != [0; 32];
                    let progress_changed = msg.current_slot_progress != self.current_progress;

                    if slot_changed || (new_leader != self.is_leader) || bank_replaced_same_slot {
                        self.handle_bank_transition(
                            msg.current_slot,
                            msg.latest_blockhash,
                            new_leader,
                        );
                    }

                    if self.is_leader
                        && (slot_changed || progress_changed || bank_replaced_same_slot)
                    {
                        let cu_remaining = msg.remaining_cost_units.min(u32::MAX as u64) as u32;
                        self.broadcast_leader_state(
                            msg.current_slot,
                            msg.current_slot_progress as u32,
                            cu_remaining,
                        );
                    }

                    self.current_slot = msg.current_slot;
                    self.current_progress = msg.current_slot_progress;
                    self.current_blockhash = msg.latest_blockhash;
                    self.is_leader = new_leader;
                }
                Err(e) => {
                    warn!("Progress tracker poll error: {e:#}");
                }
            }

            // 2. Resolve completed worker responses
            self.resolve_workers();

            // 3. Buffer incoming normal bundles (when BAM is not owning execution)
            let bam_active = self.bam_connected.load(Ordering::Acquire);
            if bam_active {
                self.clear_normal_queues();
            } else {
                self.buffer_incoming_normal_bundles();
            }

            // 4. Execute work if leader, or drain stale queues if non-leader
            if self.is_leader {
                // PR #1798 / MEV-13457 (#1865): Retry tip crank once per bank unless it already
                // failed non-retryably on this bank.
                let bank_key = (self.current_slot, self.current_blockhash);
                if self.tip_upkeep_failed_bank != Some(bank_key)
                    && (self.last_tip_crank_bank != Some(bank_key) || self.needs_post_init_crank)
                {
                    self.crank_tip_programs(self.current_slot, self.current_blockhash);
                }

                // Always ingest BAM batches if present on batch_rx (covers BAM mode & unit/E2E tests)
                self.ingest_bam_batches();

                if bam_active {
                    self.drain_tpu_to_pack();
                } else {
                    // Priority 1: Normal atomic bundles (`ALL_OR_NOTHING | DROP_ON_FAILURE`)
                    self.dispatch_queued_normal_bundles();
                    // Priority 2: Normal non-bundle packets (Block Engine / Relayer + zero-copy TPU)
                    self.schedule_normal_packets();
                }
            } else {
                while let Ok(_stale) = self.batch_rx.try_recv() {}
                self.drain_normal_packets();
                self.drain_tpu_to_pack();
                self.maybe_drop_distant_bundles();
            }

            // Clean remote free lists periodically
            self.allocator.clean_remote_frees();

            // PR #1789: Avoid spinning CPU when queues and workers are idle
            if self.inflight.is_empty() && before_inflight == 0 && self.bundle_queue.is_empty() {
                if self.is_leader {
                    std::thread::sleep(std::time::Duration::from_micros(50));
                } else {
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
            } else {
                std::thread::yield_now();
            }
        }

        self.drain_tpu_to_pack();
        self.drain_all_inflight();
        info!("Scheduler engine loop exited");
    }

    fn handle_bank_transition(&mut self, new_slot: u64, blockhash: [u8; 32], is_leader: bool) {
        if is_leader {
            info!("Entered leader bank for slot {new_slot}");
            // PR #1796: Preserve queued bundles across same-slot bank replacement, and
            // promote cost-model-buffered bundles back to the front of `bundle_queue` on new slot.
            if new_slot != self.current_slot {
                while let Some(queued) = self.cost_model_buffered_bundles.pop_back() {
                    self.bundle_queue.push_front(queued);
                }
            }
            self.crank_tip_programs(new_slot, blockhash);
        } else if self.is_leader {
            info!("Exited leader window; cleaning in-flight batches");
            self.drain_all_inflight();
        }
    }

    fn broadcast_leader_state(&self, slot: u64, tick: u32, slot_cu_budget_remaining: u32) {
        let state = LeaderState {
            slot,
            tick,
            slot_cu_budget_remaining,
        };
        let _ = self.outbound_tx.try_send(OutboundMsg::LeaderState(state));
    }

    fn resolve_effective_fee_info(&self, identity_pubkey: Pubkey) -> BlockBuilderFeeInfo {
        if let Some(fee_rx) = &self.block_builder_fee_rx
            && let Some(info) = fee_rx.borrow().as_ref()
        {
            return BlockBuilderFeeInfo {
                block_builder: self.config.block_builder.unwrap_or(info.block_builder),
                block_builder_commission: if self.config.block_builder.is_some() {
                    self.config.block_builder_commission.min(100)
                } else {
                    info.block_builder_commission.min(100)
                },
            };
        }
        BlockBuilderFeeInfo {
            block_builder: self.config.block_builder.unwrap_or(identity_pubkey),
            block_builder_commission: self.config.block_builder_commission.min(100),
        }
    }

    fn crank_tip_programs(&mut self, slot: u64, raw_blockhash: [u8; 32]) {
        let Some(tip_manager) = self.tip_manager_rx.borrow().clone() else {
            return;
        };
        let Some(identity) = self.identity_rx.borrow().clone() else {
            return;
        };

        // If tip_account_data sync is wired, wait until initial RPC snapshot is fetched
        // so we never blindly attempt to re-initialize already-initialized singleton PDAs.
        let account_data: TipAccountData = match &self.tip_account_data_rx {
            Some(rx) => match rx.borrow().as_ref() {
                Some(arc_data) => TipAccountData {
                    tip_payment_config_data: arc_data.tip_payment_config_data.clone(),
                    tip_payment_config_owner: arc_data.tip_payment_config_owner,
                    tip_distribution_config_data: arc_data.tip_distribution_config_data.clone(),
                    tip_distribution_config_owner: arc_data.tip_distribution_config_owner,
                    tip_distribution_pda_data: arc_data.tip_distribution_pda_data.clone(),
                    tip_distribution_pda_owner: arc_data.tip_distribution_pda_owner,
                    epoch: self.progress.last().epoch,
                },
                None => return,
            },
            None => TipAccountData {
                epoch: self.progress.last().epoch,
                ..Default::default()
            },
        };

        if self.needs_post_init_crank && account_data.tip_payment_config_data.is_none() {
            // Waiting for admin_rpc to observe the newly initialized TipPaymentConfig
            return;
        }

        let blockhash = solana_hash::Hash::new_from_array(raw_blockhash);
        if blockhash == solana_hash::Hash::default() {
            return;
        }
        let bank_key = (slot, raw_blockhash);
        if self.tip_upkeep_failed_bank == Some(bank_key) {
            return;
        }
        let fee_info = self.resolve_effective_fee_info(identity.pubkey());

        self.last_tip_crank_bank = Some(bank_key);
        self.needs_post_init_crank = false;

        match tip_manager.get_initialize_tip_programs_bundle(&account_data, blockhash, &identity) {
            Ok(init_bundle) if !init_bundle.is_empty() => {
                self.dispatch_tip_bundle(init_bundle.as_slice(), slot, bank_key, true);
                // Crank (`change_tip_receiver`) requires `TipPaymentConfig` on-chain; it will run
                // automatically once `TipCrank { was_init: true }` commits and refreshes account data.
                return;
            }
            Ok(_) => {}
            Err(err) => {
                warn!("Tip program init build failed, skipping normal bundles on bank: {err:#}");
                self.tip_upkeep_failed_bank = Some(bank_key);
                return;
            }
        }

        let memo_ix =
            spl_memo_interface::instruction::build_memo(&spl_memo_interface::v3::id(), b"JTO", &[]);
        match tip_manager.get_tip_programs_crank_bundle(
            &account_data,
            &identity,
            &fee_info,
            blockhash,
            memo_ix,
        ) {
            Ok(crank_bundle) if !crank_bundle.is_empty() => {
                self.dispatch_tip_bundle(crank_bundle.as_slice(), slot, bank_key, false);
            }
            Ok(_) => {}
            Err(err) => {
                warn!("Tip program crank build failed, skipping normal bundles on bank: {err:#}");
                self.tip_upkeep_failed_bank = Some(bank_key);
            }
        }
    }

    fn dispatch_tip_bundle(
        &mut self,
        txs: &[Vec<u8>],
        slot: u64,
        bank_key: (u64, [u8; 32]),
        was_init: bool,
    ) {
        if txs.is_empty() || txs.len() > MAX_TRANSACTIONS_PER_MESSAGE {
            return;
        }
        let regions: Vec<SharableTransactionRegion> = txs
            .iter()
            .filter(|tx| !tx.is_empty() && tx.len() <= MAX_ALLOCATION_SIZE)
            .map(|tx| allocate(tx, &self.allocator))
            .collect();
        if regions.is_empty() {
            return;
        }

        let batch = allocate_batch(regions, &self.allocator);
        let offset = batch.transactions_offset;
        let msg = PackToExecutionWorkerMessage {
            flags: execution_message_flags::ALL_OR_NOTHING
                | execution_message_flags::DROP_ON_FAILURE,
            max_working_slot: slot.saturating_add(4),
            batch,
        };
        if self.pack_to_worker[0].try_write(msg).is_err() {
            batch.free_full(&self.allocator);
            if self.last_tip_crank_bank == Some(bank_key) {
                self.last_tip_crank_bank = None;
            }
            return;
        }
        self.inflight.insert(
            offset,
            InflightEntry::TipCrank {
                was_init,
                bank_key,
                batch,
            },
        );
    }

    pub fn is_packet_allowed(pkt: &[u8], filter_keys: &FxHashSet<Pubkey>) -> bool {
        if pkt.is_empty() || pkt.len() > MAX_ALLOCATION_SIZE {
            return false;
        }
        if filter_keys.is_empty() {
            return true;
        }
        let Ok(tx) = bincode::deserialize::<VersionedTransaction>(pkt) else {
            return false;
        };
        !tx.message
            .static_account_keys()
            .iter()
            .any(|k| filter_keys.contains(k))
    }

    fn buffer_incoming_normal_bundles(&mut self) {
        let Some(rx) = &self.normal_bundle_rx else {
            return;
        };
        while let Ok(bundle) = rx.try_recv() {
            if bundle.packets.is_empty() || bundle.packets.len() > MAX_PACKETS_PER_BUNDLE {
                continue;
            }
            if !bundle
                .packets
                .iter()
                .all(|pkt| Self::is_packet_allowed(pkt, &self.filter_keys))
            {
                debug!(
                    "Dropped normal bundle {} due to packet filter/size",
                    bundle.uuid
                );
                continue;
            }
            if self.bundle_queue.len() >= MAX_BUFFERED_BUNDLES {
                self.bundle_queue.pop_front();
            }
            self.bundle_queue.push_back(QueuedBundle {
                bundle,
                queued_at: Instant::now(),
            });
        }
    }

    fn dispatch_queued_normal_bundles(&mut self) {
        // MEV-13457 (PR #1865): Never run normal bundles against a stale tip receiver after
        // a non-retryable tip upkeep failure on this bank.
        if self.tip_upkeep_failed_bank == Some((self.current_slot, self.current_blockhash)) {
            return;
        }
        let max_inflight = self.num_workers.max(1).saturating_mul(MAX_INFLIGHT_BATCHES);
        while self.inflight.len() < max_inflight {
            let Some(queued) = self.bundle_queue.pop_front() else {
                break;
            };

            let regions: Vec<SharableTransactionRegion> = queued
                .bundle
                .packets
                .iter()
                .map(|pkt| allocate(pkt, &self.allocator))
                .collect();
            let batch_region = allocate_batch(regions, &self.allocator);
            let offset = batch_region.transactions_offset;

            let worker = self.next_worker;
            self.next_worker = self
                .next_worker
                .saturating_add(1)
                .checked_rem(self.num_workers)
                .unwrap_or(0);

            let message = PackToExecutionWorkerMessage {
                flags: execution_message_flags::ALL_OR_NOTHING
                    | execution_message_flags::DROP_ON_FAILURE,
                max_working_slot: self.current_slot.saturating_add(4),
                batch: batch_region,
            };

            if self.pack_to_worker[worker].try_write(message).is_err() {
                batch_region.free_full(&self.allocator);
                self.bundle_queue.push_front(queued);
                break;
            }

            self.inflight.insert(
                offset,
                InflightEntry::NormalBundle {
                    bundle: queued.bundle,
                    batch: batch_region,
                    queued_at: queued.queued_at,
                },
            );
        }
    }

    fn schedule_normal_packets(&mut self) {
        let max_inflight = self.num_workers.max(1).saturating_mul(MAX_INFLIGHT_BATCHES);
        let mut to_dispatch: Vec<Vec<SharableTransactionRegion>> = Vec::new();

        // 1. Schedule Block Engine / Relayer packets
        if let Some(pkt_rx) = &self.normal_packet_rx {
            while self.inflight.len().saturating_add(to_dispatch.len()) < max_inflight {
                let Ok(pkts) = pkt_rx.try_recv() else {
                    break;
                };
                for chunk in pkts.chunks(MAX_TRANSACTIONS_PER_MESSAGE) {
                    let regions: Vec<SharableTransactionRegion> = chunk
                        .iter()
                        .filter(|p| Self::is_packet_allowed(p, &self.filter_keys))
                        .map(|p| allocate(p, &self.allocator))
                        .collect();
                    if !regions.is_empty() {
                        to_dispatch.push(regions);
                    }
                }
            }
        }

        // 2. Zero-copy schedule validator TPU packets (`tpu_to_pack`)
        if let Some(tpu_rx) = &mut self.tpu_to_pack {
            let mut batch_regions = Vec::with_capacity(16);
            while self.inflight.len().saturating_add(to_dispatch.len()) < max_inflight {
                let Some(msg) = tpu_rx.try_read() else {
                    break;
                };
                let allowed = if self.filter_keys.is_empty() {
                    msg.transaction.length > 0
                        && (msg.transaction.length as usize) <= MAX_ALLOCATION_SIZE
                } else {
                    let slice = msg.transaction.slice(&self.allocator);
                    Self::is_packet_allowed(slice, &self.filter_keys)
                };

                if !allowed {
                    msg.transaction.free(&self.allocator);
                    continue;
                }

                batch_regions.push(msg.transaction);
                if batch_regions.len() >= 16 {
                    to_dispatch.push(std::mem::take(&mut batch_regions));
                }
            }
            if !batch_regions.is_empty() {
                to_dispatch.push(batch_regions);
            }
        }

        for regions in to_dispatch {
            self.dispatch_normal_regions(regions);
        }
    }

    fn dispatch_normal_regions(&mut self, regions: Vec<SharableTransactionRegion>) {
        let batch_region = allocate_batch(regions, &self.allocator);
        let offset = batch_region.transactions_offset;
        let worker = self.next_worker;
        self.next_worker = self
            .next_worker
            .saturating_add(1)
            .checked_rem(self.num_workers)
            .unwrap_or(0);

        let message = PackToExecutionWorkerMessage {
            flags: 0,
            max_working_slot: self.current_slot.saturating_add(4),
            batch: batch_region,
        };

        if self.pack_to_worker[worker].try_write(message).is_err() {
            batch_region.free_full(&self.allocator);
            return;
        }
        self.inflight.insert(
            offset,
            InflightEntry::NormalPackets {
                batch: batch_region,
            },
        );
    }

    fn drain_tpu_to_pack(&mut self) {
        if let Some(tpu_rx) = &mut self.tpu_to_pack {
            while let Some(msg) = tpu_rx.try_read() {
                msg.transaction.free(&self.allocator);
            }
        }
    }

    fn drain_normal_packets(&mut self) {
        if let Some(pkt_rx) = &self.normal_packet_rx {
            while pkt_rx.try_recv().is_ok() {}
        }
    }

    fn clear_normal_queues(&mut self) {
        self.bundle_queue.clear();
        self.cost_model_buffered_bundles.clear();
        if let Some(rx) = &self.normal_bundle_rx {
            while rx.try_recv().is_ok() {}
        }
        self.drain_normal_packets();
    }

    fn maybe_drop_distant_bundles(&mut self) {
        let next_leader = self.progress.last().next_leader_slot;
        if next_leader == 0
            || next_leader.saturating_sub(self.current_slot) > HOLD_BUNDLES_WITHIN_SLOTS
        {
            self.bundle_queue.clear();
            self.cost_model_buffered_bundles.clear();
        }
    }

    fn ingest_bam_batches(&mut self) {
        let mut ingested_burst = 0;

        while self.inflight.len() < MAX_INFLIGHT_BATCHES && ingested_burst < ATOMIC_TXN_BATCH_BURST
        {
            let Ok(multiple_batch) = self.batch_rx.try_recv() else {
                break;
            };

            for atomic_batch in multiple_batch.batches {
                if self.inflight.len() >= MAX_INFLIGHT_BATCHES {
                    break;
                }
                if atomic_batch.packets.is_empty() {
                    continue;
                }

                self.dispatch_atomic_batch(atomic_batch);
                ingested_burst = ingested_burst.saturating_add(1);
            }
        }
    }

    fn dispatch_atomic_batch(&mut self, batch: bam_types::AtomicTxnBatch) {
        let seq_id = batch.seq_id;
        let max_slot = batch.max_schedule_slot;

        if batch.packets.len() > MAX_TRANSACTIONS_PER_MESSAGE
            || !batch
                .packets
                .iter()
                .all(|pkt| Self::is_packet_allowed(&pkt.data, &self.filter_keys))
        {
            let result = AtomicTxnBatchResult {
                seq_id,
                result: Some(BatchResultEnum::NotCommitted(NotCommitted {
                    reason: Some(NotCommittedReason::TransactionError(TransactionError {
                        index: 0,
                        reason: TransactionErrorReason::SanitizeFailure as i32,
                    })),
                })),
            };
            let _ = self.outbound_tx.try_send(OutboundMsg::BatchResult(result));
            return;
        }

        let regions: Vec<SharableTransactionRegion> = batch
            .packets
            .into_iter()
            .map(|pkt| allocate(&pkt.data, &self.allocator))
            .collect();

        let batch_region = allocate_batch(regions, &self.allocator);
        let offset = batch_region.transactions_offset;

        let worker = self.next_worker;
        self.next_worker = self
            .next_worker
            .saturating_add(1)
            .checked_rem(self.num_workers)
            .unwrap_or(0);

        let flags =
            execution_message_flags::ALL_OR_NOTHING | execution_message_flags::DROP_ON_FAILURE;

        let message = PackToExecutionWorkerMessage {
            flags,
            max_working_slot: max_slot,
            batch: batch_region,
        };

        if self.pack_to_worker[worker].try_write(message).is_err() {
            batch_region.free_full(&self.allocator);
            return;
        }

        self.inflight.insert(
            offset,
            InflightEntry::BamBatch {
                seq_id,
                batch: batch_region,
            },
        );
    }

    fn resolve_workers(&mut self) {
        for worker in 0..self.num_workers {
            while let Some(msg) = self.worker_to_pack[worker].try_read() {
                let offset = msg.batch.transactions_offset;
                let Some(entry) = self.inflight.remove(&offset) else {
                    msg.free_full(&self.allocator);
                    continue;
                };

                match entry {
                    InflightEntry::BamBatch { seq_id, .. } => {
                        let result = if msg.processed_code == processed_codes::PROCESSED {
                            self.build_batch_result(seq_id, &msg)
                        } else {
                            AtomicTxnBatchResult {
                                seq_id,
                                result: Some(BatchResultEnum::NotCommitted(NotCommitted {
                                    reason: Some(NotCommittedReason::SchedulingError(
                                        bam_types::SchedulingError::PohTimeout as i32,
                                    )),
                                })),
                            }
                        };
                        let _ = self.outbound_tx.try_send(OutboundMsg::BatchResult(result));
                    }
                    InflightEntry::NormalBundle {
                        bundle, queued_at, ..
                    } => {
                        self.handle_normal_bundle_completion(bundle, queued_at, &msg);
                    }
                    InflightEntry::NormalPackets { .. } => {
                        if msg.processed_code == processed_codes::PROCESSED {
                            let responses: &[ExecutionResponse] =
                                msg.responses.slice(&self.allocator);
                            let ok_count = responses
                                .iter()
                                .filter(|r| {
                                    r.not_included_reason == not_included_reasons::NONE
                                        && r.execution_status == execution_statuses::SUCCESS
                                })
                                .count() as u64;
                            if ok_count > 0
                                && let Some(counter) = &self.committed_packets_counter
                            {
                                counter.fetch_add(ok_count, Ordering::Relaxed);
                            }
                        }
                    }
                    InflightEntry::TipCrank {
                        was_init, bank_key, ..
                    } => {
                        let outcome = if msg.processed_code == processed_codes::PROCESSED {
                            Self::classify_tip_crank_responses(msg.responses.slice(&self.allocator))
                        } else {
                            TipCrankOutcome::RetryableFailure
                        };
                        match outcome {
                            TipCrankOutcome::Committed => {
                                info!(
                                    "Tip program {} bundle committed in slot {}",
                                    if was_init { "initialize" } else { "crank" },
                                    self.current_slot
                                );
                                if was_init {
                                    self.needs_post_init_crank = true;
                                }
                                if let Some(notify) = &self.tip_refresh_notify {
                                    notify.notify_one();
                                }
                            }
                            TipCrankOutcome::RetryableFailure => {
                                debug!(
                                    "Tip program {} bundle hit retryable contention in slot {}",
                                    if was_init { "initialize" } else { "crank" },
                                    bank_key.0
                                );
                                if self.last_tip_crank_bank == Some(bank_key) {
                                    self.last_tip_crank_bank = None;
                                }
                            }
                            TipCrankOutcome::NonRetryableFailure => {
                                warn!(
                                    "Tip program {} bundle failed non-retryably in slot {}, \
                                     skipping normal bundles on this bank",
                                    if was_init { "initialize" } else { "crank" },
                                    bank_key.0
                                );
                                self.tip_upkeep_failed_bank = Some(bank_key);
                            }
                        }
                    }
                }

                msg.free_full(&self.allocator);
            }
        }
    }

    fn handle_normal_bundle_completion(
        &mut self,
        bundle: NormalBundle,
        queued_at: Instant,
        msg: &ExecutionWorkerToPackMessage,
    ) {
        if msg.processed_code != processed_codes::PROCESSED {
            if queued_at.elapsed_ms() < MAX_BUNDLE_RETRY_MS {
                self.bundle_queue
                    .push_back(QueuedBundle { bundle, queued_at });
            }
            return;
        }

        let responses: &[ExecutionResponse] = msg.responses.slice(&self.allocator);
        if responses.is_empty() {
            return;
        }

        let Some(failed_resp) = responses
            .iter()
            .find(|r| r.not_included_reason != not_included_reasons::NONE)
        else {
            debug!(
                "Normal bundle {} ({} txs) committed in slot {}",
                bundle.uuid,
                responses.len(),
                responses[0].execution_slot
            );
            if let Some(counter) = &self.committed_bundles_counter {
                counter.fetch_add(1, Ordering::Relaxed);
            }
            return;
        };

        let reason = failed_resp.not_included_reason;
        if (reason == not_included_reasons::ACCOUNT_IN_USE
            || reason == not_included_reasons::BANK_NOT_AVAILABLE)
            && queued_at.elapsed_ms() < MAX_BUNDLE_RETRY_MS
        {
            self.bundle_queue
                .push_back(QueuedBundle { bundle, queued_at });
            return;
        }

        let mapped = Self::map_not_included_reason(reason);
        if matches!(
            mapped,
            TransactionErrorReason::WouldExceedMaxBlockCostLimit
                | TransactionErrorReason::WouldExceedMaxAccountCostLimit
                | TransactionErrorReason::WouldExceedMaxVoteCostLimit
        ) && self.cost_model_buffered_bundles.len() < MAX_BUFFERED_BUNDLES
        {
            self.cost_model_buffered_bundles
                .push_back(QueuedBundle { bundle, queued_at });
        }
    }

    fn build_batch_result(
        &self,
        seq_id: u32,
        msg: &ExecutionWorkerToPackMessage,
    ) -> AtomicTxnBatchResult {
        let responses: &[ExecutionResponse] = msg.responses.slice(&self.allocator);
        Self::build_batch_result_from_responses(seq_id, responses)
    }

    pub fn classify_tip_crank_responses(responses: &[ExecutionResponse]) -> TipCrankOutcome {
        if responses.is_empty() {
            return TipCrankOutcome::RetryableFailure;
        }
        let all_ok = responses.iter().all(|r| {
            r.not_included_reason == not_included_reasons::NONE
                && r.execution_status == execution_statuses::SUCCESS
        });
        if all_ok {
            return TipCrankOutcome::Committed;
        }
        let retryable = responses.iter().any(|r| {
            r.not_included_reason == not_included_reasons::ACCOUNT_IN_USE
                || r.not_included_reason == not_included_reasons::BANK_NOT_AVAILABLE
        });
        if retryable {
            TipCrankOutcome::RetryableFailure
        } else {
            TipCrankOutcome::NonRetryableFailure
        }
    }

    pub fn map_not_included_reason(reason_code: u8) -> TransactionErrorReason {
        match reason_code {
            not_included_reasons::ALL_OR_NOTHING_BATCH_FAILURE
            | not_included_reasons::PARTIAL_BATCH_CANCELLED
            | not_included_reasons::BANK_NOT_AVAILABLE => TransactionErrorReason::CommitCancelled,
            code if code >= 64 => {
                TransactionErrorReason::try_from(i32::from(code.saturating_sub(64)))
                    .unwrap_or(TransactionErrorReason::InstructionError)
            }
            _ => TransactionErrorReason::InstructionError,
        }
    }

    pub fn build_batch_result_from_responses(
        seq_id: u32,
        responses: &[ExecutionResponse],
    ) -> AtomicTxnBatchResult {
        // Mirror upstream bam_scheduler (#1777): missing/empty execution responses
        // must report PohTimeout rather than an empty Committed batch.
        if responses.is_empty() {
            return AtomicTxnBatchResult {
                seq_id,
                result: Some(BatchResultEnum::NotCommitted(NotCommitted {
                    reason: Some(NotCommittedReason::SchedulingError(
                        bam_types::SchedulingError::PohTimeout as i32,
                    )),
                })),
            };
        }

        // Check if all transactions committed successfully
        let failed_idx = responses
            .iter()
            .position(|r| r.not_included_reason != not_included_reasons::NONE);

        match failed_idx {
            None => {
                let tx_results: Vec<TransactionCommittedResult> = responses
                    .iter()
                    .map(|r| TransactionCommittedResult {
                        cus_consumed: r.cost_units as u32,
                        feepayer_balance_lamports: r.fee_payer_balance,
                        loaded_accounts_data_size: 0,
                        execution_success: r.execution_status == execution_statuses::SUCCESS,
                    })
                    .collect();

                AtomicTxnBatchResult {
                    seq_id,
                    result: Some(BatchResultEnum::Committed(Committed {
                        transaction_results: tx_results,
                    })),
                }
            }
            Some(idx) => {
                let proto_reason =
                    Self::map_not_included_reason(responses[idx].not_included_reason);

                AtomicTxnBatchResult {
                    seq_id,
                    result: Some(BatchResultEnum::NotCommitted(NotCommitted {
                        reason: Some(NotCommittedReason::TransactionError(TransactionError {
                            index: idx as u32,
                            reason: proto_reason as i32,
                        })),
                    })),
                }
            }
        }
    }

    fn drain_all_inflight(&mut self) {
        for (_offset, entry) in self.inflight.drain() {
            if let InflightEntry::BamBatch { seq_id, .. } = &entry {
                let result = AtomicTxnBatchResult {
                    seq_id: *seq_id,
                    result: Some(BatchResultEnum::NotCommitted(NotCommitted {
                        reason: Some(NotCommittedReason::SchedulingError(
                            bam_types::SchedulingError::OutsideLeaderSlot as i32,
                        )),
                    })),
                };
                let _ = self.outbound_tx.try_send(OutboundMsg::BatchResult(result));
            }
            entry.batch().free_full(&self.allocator);
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        solana_hash::Hash,
        solana_instruction::{AccountMeta, Instruction},
        solana_transaction::Transaction,
    };

    #[test]
    fn test_build_batch_result_all_committed() {
        let responses = vec![
            ExecutionResponse {
                execution_slot: 100,
                not_included_reason: not_included_reasons::NONE,
                execution_status: execution_statuses::SUCCESS,
                cost_units: 5000,
                fee_payer_balance: 1_000_000,
            },
            ExecutionResponse {
                execution_slot: 100,
                not_included_reason: not_included_reasons::NONE,
                execution_status: execution_statuses::SUCCESS,
                cost_units: 12000,
                fee_payer_balance: 900_000,
            },
        ];

        let result = SchedulerEngine::build_batch_result_from_responses(42, &responses);
        assert_eq!(result.seq_id, 42);

        match result.result {
            Some(BatchResultEnum::Committed(committed)) => {
                assert_eq!(committed.transaction_results.len(), 2);
                assert_eq!(committed.transaction_results[0].cus_consumed, 5000);
                assert_eq!(
                    committed.transaction_results[0].feepayer_balance_lamports,
                    1_000_000
                );
                assert!(committed.transaction_results[0].execution_success);
                assert_eq!(committed.transaction_results[1].cus_consumed, 12000);
                assert_eq!(
                    committed.transaction_results[1].feepayer_balance_lamports,
                    900_000
                );
                assert!(committed.transaction_results[1].execution_success);
            }
            _ => panic!("Expected BatchResultEnum::Committed"),
        }
    }

    #[test]
    fn test_build_batch_result_not_committed_account_in_use() {
        let responses = vec![
            ExecutionResponse {
                execution_slot: 100,
                not_included_reason: not_included_reasons::NONE,
                execution_status: execution_statuses::SUCCESS,
                cost_units: 5000,
                fee_payer_balance: 1_000_000,
            },
            ExecutionResponse {
                execution_slot: 100,
                not_included_reason: not_included_reasons::ACCOUNT_IN_USE,
                execution_status: execution_statuses::NOT_INCLUDED,
                cost_units: 0,
                fee_payer_balance: 1_000_000,
            },
        ];

        let result = SchedulerEngine::build_batch_result_from_responses(43, &responses);
        assert_eq!(result.seq_id, 43);

        match result.result {
            Some(BatchResultEnum::NotCommitted(not_committed)) => match not_committed.reason {
                Some(NotCommittedReason::TransactionError(tx_err)) => {
                    assert_eq!(tx_err.index, 1);
                    assert_eq!(tx_err.reason, TransactionErrorReason::AccountInUse as i32);
                }
                _ => panic!("Expected TransactionError"),
            },
            _ => panic!("Expected BatchResultEnum::NotCommitted"),
        }
    }

    #[test]
    fn test_build_batch_result_not_committed_blockhash_not_found() {
        let responses = vec![ExecutionResponse {
            execution_slot: 100,
            not_included_reason: not_included_reasons::BLOCKHASH_NOT_FOUND,
            execution_status: execution_statuses::NOT_INCLUDED,
            cost_units: 0,
            fee_payer_balance: 0,
        }];

        let result = SchedulerEngine::build_batch_result_from_responses(44, &responses);
        match result.result {
            Some(BatchResultEnum::NotCommitted(not_committed)) => match not_committed.reason {
                Some(NotCommittedReason::TransactionError(tx_err)) => {
                    assert_eq!(tx_err.index, 0);
                    assert_eq!(
                        tx_err.reason,
                        TransactionErrorReason::BlockhashNotFound as i32
                    );
                }
                _ => panic!("Expected TransactionError"),
            },
            _ => panic!("Expected BatchResultEnum::NotCommitted"),
        }
    }

    #[test]
    fn test_build_batch_result_all_or_nothing_failure() {
        let responses = vec![ExecutionResponse {
            execution_slot: 100,
            not_included_reason: not_included_reasons::ALL_OR_NOTHING_BATCH_FAILURE,
            execution_status: execution_statuses::NOT_INCLUDED,
            cost_units: 0,
            fee_payer_balance: 0,
        }];

        let result = SchedulerEngine::build_batch_result_from_responses(45, &responses);
        match result.result {
            Some(BatchResultEnum::NotCommitted(not_committed)) => match not_committed.reason {
                Some(NotCommittedReason::TransactionError(tx_err)) => {
                    assert_eq!(tx_err.index, 0);
                    assert_eq!(
                        tx_err.reason,
                        TransactionErrorReason::CommitCancelled as i32
                    );
                }
                _ => panic!("Expected TransactionError"),
            },
            _ => panic!("Expected BatchResultEnum::NotCommitted"),
        }
    }

    #[test]
    fn test_build_batch_result_empty_responses_poh_timeout() {
        let result = SchedulerEngine::build_batch_result_from_responses(46, &[]);
        assert_eq!(result.seq_id, 46);
        match result.result {
            Some(BatchResultEnum::NotCommitted(not_committed)) => match not_committed.reason {
                Some(NotCommittedReason::SchedulingError(code)) => {
                    assert_eq!(code, bam_types::SchedulingError::PohTimeout as i32);
                }
                _ => panic!("Expected SchedulingError::PohTimeout"),
            },
            _ => panic!("Expected BatchResultEnum::NotCommitted"),
        }
    }

    #[test]
    fn test_packet_filter_keys_enforcement() {
        let payer = Keypair::new();
        let allowed_acct = Pubkey::new_unique();
        let blocked_acct = Pubkey::new_unique();

        let mut filters = FxHashSet::default();
        filters.insert(blocked_acct);

        let ok_tx = Transaction::new_signed_with_payer(
            &[Instruction {
                program_id: Pubkey::new_unique(),
                accounts: vec![AccountMeta::new(allowed_acct, false)],
                data: vec![1],
            }],
            Some(&payer.pubkey()),
            &[&payer],
            Hash::new_from_array([1; 32]),
        );
        let blocked_tx = Transaction::new_signed_with_payer(
            &[Instruction {
                program_id: Pubkey::new_unique(),
                accounts: vec![AccountMeta::new(blocked_acct, false)],
                data: vec![1],
            }],
            Some(&payer.pubkey()),
            &[&payer],
            Hash::new_from_array([1; 32]),
        );

        assert!(SchedulerEngine::is_packet_allowed(
            &bincode::serialize(&ok_tx).unwrap(),
            &filters
        ));
        assert!(!SchedulerEngine::is_packet_allowed(
            &bincode::serialize(&blocked_tx).unwrap(),
            &filters
        ));
        assert!(!SchedulerEngine::is_packet_allowed(&[], &filters));
    }

    #[test]
    fn test_classify_tip_crank_responses_mev_13457() {
        assert_eq!(
            SchedulerEngine::classify_tip_crank_responses(&[]),
            TipCrankOutcome::RetryableFailure
        );
        assert_eq!(
            SchedulerEngine::classify_tip_crank_responses(&[ExecutionResponse {
                execution_slot: 1,
                not_included_reason: not_included_reasons::NONE,
                execution_status: execution_statuses::SUCCESS,
                cost_units: 1000,
                fee_payer_balance: 1_000_000,
            }]),
            TipCrankOutcome::Committed
        );
        assert_eq!(
            SchedulerEngine::classify_tip_crank_responses(&[ExecutionResponse {
                execution_slot: 1,
                not_included_reason: not_included_reasons::ACCOUNT_IN_USE,
                execution_status: execution_statuses::NOT_INCLUDED,
                cost_units: 0,
                fee_payer_balance: 0,
            }]),
            TipCrankOutcome::RetryableFailure
        );
        assert_eq!(
            SchedulerEngine::classify_tip_crank_responses(&[ExecutionResponse {
                execution_slot: 1,
                not_included_reason: not_included_reasons::INSTRUCTION_ERROR,
                execution_status: execution_statuses::NOT_INCLUDED,
                cost_units: 0,
                fee_payer_balance: 0,
            }]),
            TipCrankOutcome::NonRetryableFailure
        );
    }
}
