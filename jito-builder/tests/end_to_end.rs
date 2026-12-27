use {
    agave_scheduler_bindings::{
        ExecutionResponseRegion, ExecutionWorkerToPackMessage, LEADER_READY,
        PackToExecutionWorkerMessage, ProgressMessage, SharableTransactionRegion, TpuToPackMessage,
        execution_message_flags, processed_codes,
        worker_message_types::{ExecutionResponse, execution_statuses, not_included_reasons},
    },
    agave_scheduler_handshake::server::Server,
    bytes::Bytes,
    crossbeam_channel::unbounded,
    jito_builder::{
        bam::client::{BamClient, OutboundMsg},
        block_engine::{
            auth::format_auth_challenge,
            client::{BlockEngineClient, NormalBundle},
        },
        config::Config,
        scheduler::{
            engine::SchedulerEngine, ipc::connect as ipc_connect, progress::ProgressTracker,
        },
    },
    jito_protos::proto::{
        auth::{
            GenerateAuthChallengeRequest, GenerateAuthChallengeResponse, GenerateAuthTokensRequest,
            GenerateAuthTokensResponse, RefreshAccessTokenRequest, RefreshAccessTokenResponse,
            Token,
            auth_service_server::{AuthService, AuthServiceServer},
        },
        bam_api::{
            AuthChallengeRequest, AuthChallengeResponse, ConfigRequest, ConfigResponse,
            SchedulerMessage, SchedulerMessageV0, SchedulerResponse, SchedulerResponseV0,
            bam_node_api_server::{BamNodeApi, BamNodeApiServer},
            scheduler_message,
            scheduler_message_v0::Msg,
            scheduler_response_v0::Resp,
        },
        bam_types::{
            AtomicTxnBatch, AtomicTxnBatchResult, BuilderHeartBeat, MultipleAtomicTxnBatch,
            MultipleAtomicTxnBatchResult, Packet,
            atomic_txn_batch_result::Result as BatchResultEnum,
        },
        block_engine::{
            BlockBuilderFeeInfoRequest, BlockBuilderFeeInfoResponse, GetBlockEngineEndpointRequest,
            GetBlockEngineEndpointResponse, SubscribeBundlesRequest, SubscribeBundlesResponse,
            SubscribePacketsRequest, SubscribePacketsResponse,
            block_engine_validator_server::{BlockEngineValidator, BlockEngineValidatorServer},
        },
        bundle::{Bundle, BundleUuid},
        packet::{Packet as ProtoPacket, PacketBatch as ProtoPacketBatch},
    },
    prost_types::Timestamp,
    solana_keypair::Keypair,
    solana_pubkey::Pubkey,
    solana_signature::Signature,
    std::{
        str::FromStr,
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, AtomicU64, Ordering},
        },
        time::Duration,
    },
    tempfile::tempdir,
    tokio::sync::{mpsc, oneshot, watch},
    tonic::{Request, Response, Status},
};

// ---------------------------------------------------------------------------
// 1. Mock BAM Node Server Implementation
// ---------------------------------------------------------------------------

struct MockBamNode {
    challenge: String,
    auth_verified: Arc<AtomicBool>,
    received_batch_results: Arc<Mutex<Vec<AtomicTxnBatchResult>>>,
}

#[tonic::async_trait]
impl BamNodeApi for MockBamNode {
    async fn get_auth_challenge(
        &self,
        _request: Request<AuthChallengeRequest>,
    ) -> Result<Response<AuthChallengeResponse>, Status> {
        Ok(Response::new(AuthChallengeResponse {
            challenge_to_sign: self.challenge.clone(),
        }))
    }

    async fn get_builder_config(
        &self,
        _request: Request<ConfigRequest>,
    ) -> Result<Response<ConfigResponse>, Status> {
        Ok(Response::new(ConfigResponse::default()))
    }

    type InitSchedulerStreamStream =
        tokio_stream::wrappers::ReceiverStream<Result<SchedulerResponse, Status>>;

    async fn init_scheduler_stream(
        &self,
        request: Request<tonic::Streaming<SchedulerMessage>>,
    ) -> Result<Response<Self::InitSchedulerStreamStream>, Status> {
        let mut inbound = request.into_inner();
        let (out_tx, out_rx) = mpsc::channel(16);

        // First message must be AuthProof
        let first_msg = inbound
            .message()
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .ok_or_else(|| Status::invalid_argument("Missing first message"))?;

        if let Some(scheduler_message::VersionedMsg::V0(SchedulerMessageV0 {
            msg: Some(Msg::AuthProof(proof)),
        })) = first_msg.versioned_msg
        {
            let to_sign = BamClient::labeled_bytes(proof.challenge_to_sign.as_bytes());
            let pubkey = solana_pubkey::Pubkey::from_str(&proof.validator_pubkey)
                .map_err(|_| Status::unauthenticated("Invalid pubkey base58"))?;
            let signature = Signature::from_str(&proof.signature)
                .map_err(|_| Status::unauthenticated("Invalid signature base58"))?;

            if signature.verify(&pubkey.to_bytes(), &to_sign) {
                self.auth_verified.store(true, Ordering::SeqCst);
            }
        }

        // Send a heartbeat acknowledgement
        let hb_resp = SchedulerResponse {
            versioned_msg: Some(
                jito_protos::proto::bam_api::scheduler_response::VersionedMsg::V0(
                    SchedulerResponseV0 {
                        resp: Some(Resp::HeartBeat(BuilderHeartBeat {
                            time_sent_microseconds: 123456,
                        })),
                    },
                ),
            ),
        };
        let _ = out_tx.send(Ok(hb_resp)).await;

        let results_sink = self.received_batch_results.clone();
        tokio::spawn(async move {
            while let Ok(Some(msg)) = inbound.message().await {
                if let Some(scheduler_message::VersionedMsg::V0(SchedulerMessageV0 {
                    msg:
                        Some(Msg::MultipleAtomicTxnBatchResult(MultipleAtomicTxnBatchResult {
                            results,
                        })),
                })) = msg.versioned_msg
                {
                    results_sink.lock().unwrap().extend(results);
                }
            }
        });

        Ok(Response::new(tokio_stream::wrappers::ReceiverStream::new(
            out_rx,
        )))
    }
}

// ---------------------------------------------------------------------------
// 2. End-to-End Integration Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_bam_auth_challenge_and_streaming() {
    let challenge = "test-challenge-uuid-99".to_string();
    let auth_verified = Arc::new(AtomicBool::new(false));
    let mock_node = MockBamNode {
        challenge: challenge.clone(),
        auth_verified: auth_verified.clone(),
        received_batch_results: Arc::new(Mutex::new(Vec::new())),
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(BamNodeApiServer::new(mock_node))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let identity = Arc::new(Keypair::new());
    let url = format!("http://127.0.0.1:{}", local_addr.port());
    let (_url_tx, url_rx) = watch::channel(Some(url));
    let (_id_tx, id_rx) = watch::channel(Some(identity));
    let (batch_tx, _batch_rx) = unbounded();
    let (_outbound_tx, outbound_rx) = mpsc::channel(100);
    let (shutdown_tx, shutdown_rx) = oneshot::channel();

    let client_handle = tokio::spawn(async move {
        BamClient::run(url_rx, id_rx, batch_tx, outbound_rx, shutdown_rx).await;
    });

    // Wait up to 2 seconds for client to authenticate with mock BAM node
    for _ in 0..20 {
        if auth_verified.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    assert!(
        auth_verified.load(Ordering::SeqCst),
        "BAM Client failed to sign and verify challenge proof"
    );

    let _ = shutdown_tx.send(());
    let _ = client_handle.await;
}

#[test]
fn test_end_to_end_scheduler_batch_pipeline() {
    let dir = tempdir().unwrap();
    let ipc_path = dir.path().join("scheduler_bindings.ipc");

    let mut server = Server::new(&ipc_path).unwrap();
    let server_handle = std::thread::spawn(move || {
        let mut server_session = server.accept().unwrap();

        // 1. Send progress message indicating LEADER_READY
        let progress = ProgressMessage {
            leader_state: LEADER_READY,
            current_slot_progress: 0,
            epoch: 1,
            current_slot: 100,
            next_leader_slot: 104,
            leader_range_end: 104,
            remaining_cost_units: 48_000_000,
            remaining_allocated_accounts_data_size: 10_000_000,
            latest_blockhash: [7; 32],
            target_bank_time_ms: 0,
        };
        server_session.progress_tracker.try_write(progress).unwrap();

        // 2. Wait for pack_to_worker message dispatched by jito-builder
        let mut received_msg: Option<PackToExecutionWorkerMessage> = None;
        for _ in 0..100 {
            if let Some(msg) = server_session.workers[0].pack_to_worker.try_read() {
                received_msg = Some(msg);
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }

        let pack_msg = received_msg.expect("Expected PackToExecutionWorkerMessage");
        assert_eq!(pack_msg.max_working_slot, 100);
        assert_ne!(
            pack_msg.flags & execution_message_flags::ALL_OR_NOTHING,
            0,
            "Must set ALL_OR_NOTHING flag"
        );
        assert_eq!(pack_msg.batch.num_transactions, 1);

        // 3. Simulate worker execution response by allocating ExecutionResponse in shared memory
        let resp = ExecutionResponse {
            execution_slot: 100,
            not_included_reason: not_included_reasons::NONE,
            execution_status: execution_statuses::SUCCESS,
            cost_units: 5000,
            fee_payer_balance: 1_000_000,
        };
        let responses = [resp];
        let bytes = unsafe {
            core::slice::from_raw_parts(
                responses.as_ptr() as *const u8,
                core::mem::size_of_val(&responses),
            )
        };
        let ptr = server_session
            .tpu_to_pack
            .allocator
            .allocate(bytes.len() as u32)
            .unwrap();
        let responses_offset = unsafe {
            core::ptr::copy_nonoverlapping(bytes.as_ptr(), ptr.as_ptr(), bytes.len());
            server_session.tpu_to_pack.allocator.offset(ptr)
        };

        let worker_response = ExecutionWorkerToPackMessage {
            batch: pack_msg.batch,
            processed_code: processed_codes::PROCESSED,
            responses: ExecutionResponseRegion {
                num_transaction_responses: 1,
                transaction_responses_offset: responses_offset,
            },
        };
        server_session.workers[0]
            .worker_to_pack
            .try_write(worker_response)
            .unwrap();

        (server_session, pack_msg)
    });

    // Client side: connect to IPC
    let client_session = ipc_connect(&ipc_path, 1).unwrap();
    let progress_tracker = ProgressTracker::new(client_session.progress_tracker);

    let (batch_tx, batch_rx) = unbounded();
    let (outbound_tx, mut outbound_rx) = mpsc::channel(100);
    let (_id_tx, id_rx) = watch::channel(Some(Arc::new(Keypair::new())));
    let (_tm_tx, tm_rx) = watch::channel(None);
    let config = Config {
        ledger: dir.path().to_path_buf(),
        admin_rpc_path: None,
        ipc_socket_path: Some(ipc_path.clone()),
        bam_url: None,
        bam_direct: false,
        cluster: None,
        bam_node_registry_url: None,
        block_engine_url: None,
        disable_block_engine_autoconfig: false,
        relayer_url: None,
        filter_keys: Vec::new(),
        keypair: None,
        num_workers: 1,
        block_builder: None,
        block_builder_commission: 0,
        tip_payment_program: None,
        tip_distribution_program: None,
        merkle_root_upload_authority: None,
        commission_bps: 0,
    };

    let mut engine = SchedulerEngine::new(
        client_session.allocator,
        progress_tracker,
        client_session.workers,
        batch_rx,
        outbound_tx,
        id_rx,
        tm_rx,
        config,
    );

    // Enqueue 1 batch from BAM
    let dummy_tx_bytes = vec![1, 2, 3, 4, 5, 6, 7, 8];
    let batch = MultipleAtomicTxnBatch {
        batches: vec![AtomicTxnBatch {
            seq_id: 42,
            max_schedule_slot: 100,
            packets: vec![Packet {
                data: Bytes::from(dummy_tx_bytes),
                meta: None,
            }],
        }],
        mss_padding: Bytes::new(),
    };
    batch_tx.send(batch).unwrap();

    let (engine_shutdown_tx, engine_shutdown_rx) = oneshot::channel();
    let engine_thread = std::thread::spawn(move || {
        engine.run(engine_shutdown_rx);
    });

    // Check that outbound_rx receives the committed batch result!
    let outbound_res = outbound_rx.blocking_recv().expect("Expected OutboundMsg");
    match outbound_res {
        OutboundMsg::BatchResult(res) => {
            assert_eq!(res.seq_id, 42);
            match res.result {
                Some(BatchResultEnum::Committed(committed)) => {
                    assert_eq!(committed.transaction_results.len(), 1);
                    assert_eq!(committed.transaction_results[0].cus_consumed, 5000);
                    assert_eq!(
                        committed.transaction_results[0].feepayer_balance_lamports,
                        1_000_000
                    );
                    assert!(committed.transaction_results[0].execution_success);
                }
                _ => panic!("Expected committed batch result"),
            }
        }
        _ => panic!("Expected BatchResult outbound message"),
    }

    let _ = engine_shutdown_tx.send(());
    let _ = engine_thread.join();
    let _ = server_handle.join();
}

// ---------------------------------------------------------------------------
// 3. Normal Block Engine JWT Auth + Bundle/Packet Streaming Integration Test
// ---------------------------------------------------------------------------

struct MockBlockEngineAuth {
    challenge: String,
    expected_token: String,
    verified: Arc<AtomicBool>,
}

#[tonic::async_trait]
impl AuthService for MockBlockEngineAuth {
    async fn generate_auth_challenge(
        &self,
        _request: Request<GenerateAuthChallengeRequest>,
    ) -> Result<Response<GenerateAuthChallengeResponse>, Status> {
        Ok(Response::new(GenerateAuthChallengeResponse {
            challenge: self.challenge.clone(),
        }))
    }

    async fn generate_auth_tokens(
        &self,
        request: Request<GenerateAuthTokensRequest>,
    ) -> Result<Response<GenerateAuthTokensResponse>, Status> {
        let req = request.into_inner();
        let pubkey = Pubkey::try_from(req.client_pubkey.as_slice())
            .map_err(|_| Status::invalid_argument("Invalid client_pubkey"))?;
        let expected_challenge = format_auth_challenge(&pubkey, &self.challenge);
        if req.challenge != expected_challenge {
            return Err(Status::unauthenticated("Challenge mismatch"));
        }
        let sig = Signature::try_from(req.signed_challenge.as_slice())
            .map_err(|_| Status::invalid_argument("Invalid signature bytes"))?;
        if !sig.verify(pubkey.as_ref(), req.challenge.as_bytes()) {
            return Err(Status::unauthenticated("Ed25519 signature invalid"));
        }
        self.verified.store(true, Ordering::SeqCst);

        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        let expires = Some(Timestamp {
            seconds: now_secs.saturating_add(3600),
            nanos: 0,
        });
        Ok(Response::new(GenerateAuthTokensResponse {
            access_token: Some(Token {
                value: self.expected_token.clone(),
                expires_at_utc: expires,
            }),
            refresh_token: Some(Token {
                value: "refresh-token-xyz".into(),
                expires_at_utc: expires,
            }),
        }))
    }

    async fn refresh_access_token(
        &self,
        _request: Request<RefreshAccessTokenRequest>,
    ) -> Result<Response<RefreshAccessTokenResponse>, Status> {
        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        Ok(Response::new(RefreshAccessTokenResponse {
            access_token: Some(Token {
                value: self.expected_token.clone(),
                expires_at_utc: Some(Timestamp {
                    seconds: now_secs.saturating_add(3600),
                    nanos: 0,
                }),
            }),
        }))
    }
}

struct MockBlockEngineServer {
    expected_bearer: String,
    builder_pubkey: Pubkey,
}

impl MockBlockEngineServer {
    fn check_bearer<T>(&self, req: &Request<T>) -> Result<(), Status> {
        let auth = req
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        if auth != self.expected_bearer {
            return Err(Status::unauthenticated("Invalid Bearer token"));
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl BlockEngineValidator for MockBlockEngineServer {
    type SubscribePacketsStream =
        tokio_stream::wrappers::ReceiverStream<Result<SubscribePacketsResponse, Status>>;
    type SubscribeBundlesStream =
        tokio_stream::wrappers::ReceiverStream<Result<SubscribeBundlesResponse, Status>>;

    async fn subscribe_packets(
        &self,
        request: Request<SubscribePacketsRequest>,
    ) -> Result<Response<Self::SubscribePacketsStream>, Status> {
        self.check_bearer(&request)?;
        let (tx, rx) = mpsc::channel(8);
        let _ = tx
            .send(Ok(SubscribePacketsResponse {
                header: None,
                batch: Some(ProtoPacketBatch {
                    packets: vec![ProtoPacket {
                        data: Bytes::from_static(&[9, 9, 9, 9]),
                        meta: None,
                    }],
                }),
            }))
            .await;
        // Keep sender alive briefly via spawned task
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(2)).await;
            drop(tx);
        });
        Ok(Response::new(tokio_stream::wrappers::ReceiverStream::new(
            rx,
        )))
    }

    async fn subscribe_bundles(
        &self,
        request: Request<SubscribeBundlesRequest>,
    ) -> Result<Response<Self::SubscribeBundlesStream>, Status> {
        self.check_bearer(&request)?;
        let (tx, rx) = mpsc::channel(8);
        let _ = tx
            .send(Ok(SubscribeBundlesResponse {
                bundles: vec![BundleUuid {
                    uuid: "bundle-uuid-001".into(),
                    bundle: Some(Bundle {
                        header: None,
                        packets: vec![
                            ProtoPacket {
                                data: Bytes::from_static(&[1, 2, 3, 4]),
                                meta: None,
                            },
                            ProtoPacket {
                                data: Bytes::from_static(&[5, 6, 7, 8]),
                                meta: None,
                            },
                        ],
                    }),
                }],
            }))
            .await;
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(2)).await;
            drop(tx);
        });
        Ok(Response::new(tokio_stream::wrappers::ReceiverStream::new(
            rx,
        )))
    }

    async fn get_block_builder_fee_info(
        &self,
        request: Request<BlockBuilderFeeInfoRequest>,
    ) -> Result<Response<BlockBuilderFeeInfoResponse>, Status> {
        self.check_bearer(&request)?;
        Ok(Response::new(BlockBuilderFeeInfoResponse {
            pubkey: self.builder_pubkey.to_string(),
            commission: 5,
        }))
    }

    async fn get_block_engine_endpoints(
        &self,
        _request: Request<GetBlockEngineEndpointRequest>,
    ) -> Result<Response<GetBlockEngineEndpointResponse>, Status> {
        Ok(Response::new(GetBlockEngineEndpointResponse::default()))
    }
}

#[tokio::test]
async fn test_block_engine_jwt_auth_and_bundle_streaming() {
    let auth_verified = Arc::new(AtomicBool::new(false));
    let expected_token = "jwt-access-token-777".to_string();
    let expected_builder = Pubkey::new_unique();

    let auth_svc = MockBlockEngineAuth {
        challenge: "be-challenge-42".into(),
        expected_token: expected_token.clone(),
        verified: auth_verified.clone(),
    };
    let be_svc = MockBlockEngineServer {
        expected_bearer: format!("Bearer {expected_token}"),
        builder_pubkey: expected_builder,
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(AuthServiceServer::new(auth_svc))
            .add_service(BlockEngineValidatorServer::new(be_svc))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let identity = Arc::new(Keypair::new());
    let (_id_tx, id_rx) = watch::channel(Some(identity));
    let bam_connected = Arc::new(AtomicBool::new(false));
    let (bundle_tx, bundle_rx) = unbounded();
    let (packet_tx, packet_rx) = unbounded();
    let (fee_tx, fee_rx) = watch::channel(None);
    let (shutdown_tx, shutdown_rx) = oneshot::channel();

    let url = format!("http://127.0.0.1:{port}");
    let handle = tokio::spawn(async move {
        BlockEngineClient::run(
            Some(url),
            true,
            id_rx,
            bam_connected,
            bundle_tx,
            packet_tx,
            fee_tx,
            shutdown_rx,
        )
        .await;
    });

    let bundle = tokio::task::spawn_blocking(move || {
        bundle_rx.recv_timeout(Duration::from_secs(3)).unwrap()
    })
    .await
    .unwrap();
    assert!(auth_verified.load(Ordering::SeqCst));
    assert_eq!(bundle.uuid, "bundle-uuid-001");
    assert_eq!(bundle.packets.len(), 2);

    let pkts = tokio::task::spawn_blocking(move || {
        packet_rx.recv_timeout(Duration::from_secs(3)).unwrap()
    })
    .await
    .unwrap();
    assert_eq!(pkts.len(), 1);

    let fee_info = (*fee_rx.borrow()).expect("Expected BlockBuilderFeeInfo");
    assert_eq!(fee_info.block_builder, expected_builder);
    assert_eq!(fee_info.block_builder_commission, 5);

    let _ = shutdown_tx.send(());
    let _ = handle.await;
}

#[test]
fn test_end_to_end_normal_bundle_and_tpu_execution() {
    let dir = tempdir().unwrap();
    let ipc_path = dir.path().join("scheduler_bindings.ipc");

    let mut server = Server::new(&ipc_path).unwrap();
    let server_handle = std::thread::spawn(move || {
        let mut server_session = server.accept().unwrap();

        let progress = ProgressMessage {
            leader_state: LEADER_READY,
            current_slot_progress: 0,
            epoch: 2,
            current_slot: 200,
            next_leader_slot: 204,
            leader_range_end: 204,
            remaining_cost_units: 48_000_000,
            remaining_allocated_accounts_data_size: 10_000_000,
            latest_blockhash: [9; 32],
            target_bank_time_ms: 0,
        };
        server_session.progress_tracker.try_write(progress).unwrap();

        // Inject 1 zero-copy TPU packet via `tpu_to_pack`
        let tpu_bytes = [42u8; 12];
        let tpu_ptr = server_session
            .tpu_to_pack
            .allocator
            .allocate(tpu_bytes.len() as u32)
            .unwrap();
        let tpu_offset = unsafe {
            core::ptr::copy_nonoverlapping(tpu_bytes.as_ptr(), tpu_ptr.as_ptr(), tpu_bytes.len());
            server_session.tpu_to_pack.allocator.offset(tpu_ptr)
        };
        server_session
            .tpu_to_pack
            .producer
            .try_write(TpuToPackMessage {
                transaction: SharableTransactionRegion {
                    offset: tpu_offset,
                    length: tpu_bytes.len() as u32,
                },
                flags: 0,
                src_addr: [0; 16],
            })
            .unwrap();

        // Expect 2 worker messages: 1 normal 2-tx bundle (ALL_OR_NOTHING) + 1 normal TPU batch (flags == 0)
        let mut seen_bundle = false;
        let mut seen_tpu = false;
        for _ in 0..200 {
            if let Some(pack_msg) = server_session.workers[0].pack_to_worker.try_read() {
                if pack_msg.flags & execution_message_flags::ALL_OR_NOTHING != 0 {
                    assert_eq!(pack_msg.batch.num_transactions, 2);
                    seen_bundle = true;
                } else {
                    assert_eq!(pack_msg.flags, 0);
                    assert_eq!(pack_msg.batch.num_transactions, 1);
                    seen_tpu = true;
                }

                let n = pack_msg.batch.num_transactions as usize;
                let resps: Vec<ExecutionResponse> = (0..n)
                    .map(|_| ExecutionResponse {
                        execution_slot: 200,
                        not_included_reason: not_included_reasons::NONE,
                        execution_status: execution_statuses::SUCCESS,
                        cost_units: 3000,
                        fee_payer_balance: 500_000,
                    })
                    .collect();
                let byte_len = core::mem::size_of_val(resps.as_slice());
                let ptr = server_session
                    .tpu_to_pack
                    .allocator
                    .allocate(byte_len as u32)
                    .unwrap();
                let resp_offset = unsafe {
                    core::ptr::copy_nonoverlapping(
                        resps.as_ptr() as *const u8,
                        ptr.as_ptr(),
                        byte_len,
                    );
                    server_session.tpu_to_pack.allocator.offset(ptr)
                };
                server_session.workers[0]
                    .worker_to_pack
                    .try_write(ExecutionWorkerToPackMessage {
                        batch: pack_msg.batch,
                        processed_code: processed_codes::PROCESSED,
                        responses: ExecutionResponseRegion {
                            num_transaction_responses: n as u8,
                            transaction_responses_offset: resp_offset,
                        },
                    })
                    .unwrap();

                if seen_bundle && seen_tpu {
                    break;
                }
            }
            std::thread::sleep(Duration::from_millis(5));
        }

        assert!(
            seen_bundle,
            "Expected ALL_OR_NOTHING normal bundle dispatch"
        );
        assert!(seen_tpu, "Expected zero-copy TPU packet dispatch");
        server_session
    });

    let client_session = ipc_connect(&ipc_path, 1).unwrap();
    let progress_tracker = ProgressTracker::new(client_session.progress_tracker);
    let (_bam_batch_tx, bam_batch_rx) = unbounded();
    let (outbound_tx, _outbound_rx) = mpsc::channel(32);
    let (_id_tx, id_rx) = watch::channel(Some(Arc::new(Keypair::new())));
    let (_tm_tx, tm_rx) = watch::channel(None);
    let (normal_bundle_tx, normal_bundle_rx) = unbounded();
    let (_normal_pkt_tx, normal_pkt_rx) = unbounded();
    let (_fee_tx, fee_rx) = watch::channel(None);

    let committed_bundles = Arc::new(AtomicU64::new(0));
    let committed_packets = Arc::new(AtomicU64::new(0));

    let config = Config {
        ledger: dir.path().to_path_buf(),
        admin_rpc_path: None,
        ipc_socket_path: Some(ipc_path.clone()),
        bam_url: None,
        bam_direct: false,
        cluster: None,
        bam_node_registry_url: None,
        block_engine_url: None,
        disable_block_engine_autoconfig: false,
        relayer_url: None,
        filter_keys: Vec::new(),
        keypair: None,
        num_workers: 1,
        block_builder: None,
        block_builder_commission: 0,
        tip_payment_program: None,
        tip_distribution_program: None,
        merkle_root_upload_authority: None,
        commission_bps: 0,
    };

    let mut engine = SchedulerEngine::new(
        client_session.allocator,
        progress_tracker,
        client_session.workers,
        bam_batch_rx,
        outbound_tx,
        id_rx,
        tm_rx,
        config,
    )
    .with_tpu_to_pack(client_session.tpu_to_pack)
    .with_normal_execution(
        Arc::new(AtomicBool::new(false)),
        normal_bundle_rx,
        normal_pkt_rx,
        fee_rx,
    )
    .with_execution_counters(committed_bundles.clone(), committed_packets.clone());

    normal_bundle_tx
        .send(NormalBundle {
            uuid: "normal-bundle-42".into(),
            packets: vec![
                Bytes::from_static(&[1, 2, 3]),
                Bytes::from_static(&[4, 5, 6]),
            ],
        })
        .unwrap();

    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let engine_thread = std::thread::spawn(move || engine.run(shutdown_rx));

    for _ in 0..100 {
        if committed_bundles.load(Ordering::Relaxed) >= 1
            && committed_packets.load(Ordering::Relaxed) >= 1
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    assert_eq!(committed_bundles.load(Ordering::Relaxed), 1);
    assert_eq!(committed_packets.load(Ordering::Relaxed), 1);

    let _ = shutdown_tx.send(());
    let _ = engine_thread.join();
    let _ = server_handle.join();
}
