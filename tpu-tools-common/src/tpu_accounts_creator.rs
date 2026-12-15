use {
    crate::{
        accounts_creator::{Error, MAX_CREATE_ACC_IX_PER_TX, TpuTransport},
        accounts_file::{AccountsFile, write_accounts_file},
        blockhash_updater::BlockhashUpdater,
    },
    chrono::Utc,
    log::{debug, error, info, warn},
    solana_commitment_config::CommitmentConfig,
    solana_hash::Hash,
    solana_keypair::{Keypair, Signature},
    solana_net_utils::sockets::bind_to,
    solana_rpc_client::nonblocking::rpc_client::RpcClient,
    solana_rpc_client_api::response::{
        TransactionConfirmationStatus,
        transaction::{Transaction, versioned::VersionedTransaction},
    },
    solana_signer::Signer,
    solana_system_interface::instruction as system_instruction,
    solana_tpu_client_next::client_builder::{ClientBuilder, ClientError, TransactionSender},
    std::{
        collections::{HashMap, VecDeque},
        num::NonZero,
        path::Path,
        sync::Arc,
    },
    tokio::{
        sync::mpsc::error::TrySendError,
        time::{self, Duration, Instant, MissedTickBehavior, timeout},
    },
    tokio_util::sync::CancellationToken,
};

const MAX_INITIAL_BLOCKHASH_WAIT: Duration = Duration::from_secs(10);

pub(crate) async fn create(
    rpc_client: Arc<RpcClient>,
    authority: Keypair,
    num_payers: usize,
    balance: u64,
    TpuTransport {
        leader_updater,
        bind,
        stake_identity,
        leader_send_fanout,
        max_connections,
        config,
        cancel,
        ..
    }: TpuTransport,
) -> Result<AccountsFile, Error> {
    let mut state = CreationState::new(num_payers, config.resend_interval(leader_send_fanout));
    let socket = bind_to(bind.ip(), bind.port()).map_err(Error::Bind)?;
    let (sender, client) = ClientBuilder::new(leader_updater)
        .bind_socket(socket)
        .identity(stake_identity.as_ref())
        .leader_send_fanout(leader_send_fanout)
        .max_cache_size(NonZero::new(max_connections).unwrap())
        .sender_channel_size(config.max_in_flight_transactions)
        .build()?;
    let result = state
        .run(rpc_client, &authority, balance, &sender, &config, &cancel)
        .await
        .and_then(|()| state.finish(Path::new(".")));
    drop(sender);
    if let Err(err) = client.shutdown().await {
        warn!("Account-creation TPU client shutdown failed: {err}");
    }
    result
}

struct PendingTransaction {
    transaction: VersionedTransaction,
    group: usize,
    last_valid_block_height: u64,
    first_sent_at: Instant,
}

struct ObservedStatus {
    finalized: bool,
    failed: bool,
}

#[derive(Debug, PartialEq, Eq)]
enum Action {
    Created,
    Failed,
    Expired,
    Resend,
    Wait,
}

fn classify(
    entry: &PendingTransaction,
    status: Option<ObservedStatus>,
    finalized_block_height: u64,
    resend_due: bool,
    now: Instant,
    resend_interval: Duration,
) -> Action {
    if let Some(status) = status {
        return match (status.finalized, status.failed) {
            (true, false) => Action::Created,
            (true, true) => Action::Failed,
            (false, _) => Action::Wait,
        };
    }
    if finalized_block_height > entry.last_valid_block_height {
        Action::Expired
    } else if resend_due && now.duration_since(entry.first_sent_at) >= resend_interval {
        Action::Resend
    } else {
        Action::Wait
    }
}

#[derive(Debug, Default)]
struct Counters {
    sends: usize,
    resends: usize,
    full_channel: usize,
    finalized_payers: usize,
    failed_transactions: usize,
    expired_transactions: usize,
    failed_status_requests: usize,
    client_closed: bool,
}

struct CreationState {
    groups: Vec<Vec<Keypair>>,
    to_sign: VecDeque<usize>,
    /// Signed funding transactions tracked until RPC reports finalization or we detect expiry.
    /// Signing adds an entry before the TPU send attempt, so a full queue leaves it here for retry.
    pending: HashMap<Signature, PendingTransaction>,
    created: Vec<usize>,
    failed: Vec<usize>,
    resend_interval: Duration,
    last_progress: Instant,
    counters: Counters,
}

impl CreationState {
    fn new(num_payers: usize, resend_interval: Duration) -> Self {
        let mut remaining = num_payers;
        let mut groups = Vec::new();
        while remaining > 0 {
            let count = remaining.min(MAX_CREATE_ACC_IX_PER_TX);
            groups.push((0..count).map(|_| Keypair::new()).collect());
            remaining = remaining.saturating_sub(count);
        }
        let to_sign = (0..groups.len()).collect();
        Self {
            groups,
            to_sign,
            pending: HashMap::new(),
            created: Vec::new(),
            failed: Vec::new(),
            resend_interval,
            last_progress: Instant::now(),
            counters: Counters::default(),
        }
    }

    async fn run(
        &mut self,
        rpc_client: Arc<RpcClient>,
        authority: &Keypair,
        balance: u64,
        sender: &TransactionSender,
        config: &crate::accounts_creator::TpuAccountCreationConfig,
        cancel: &CancellationToken,
    ) -> Result<(), Error> {
        let refresh_interval = if config.blockhash_refresh_interval.is_zero() {
            config.status_poll_interval
        } else {
            config.blockhash_refresh_interval
        };
        if self.to_sign.is_empty() && self.pending.is_empty() {
            return Ok(());
        }
        let initial_wait = config.stall_timeout.min(MAX_INITIAL_BLOCKHASH_WAIT);
        let (blockhashes, updater_task) = timeout(
            initial_wait,
            BlockhashUpdater::spawn(
                rpc_client.clone(),
                CommitmentConfig::finalized(),
                Some(refresh_interval),
                cancel.clone(),
            ),
        )
        .await
        .map_err(|_| Error::InitialBlockhashTimeout(initial_wait))??;
        self.last_progress = Instant::now();
        let mut finalized_height = 0;
        let mut last_resend = Instant::now();
        let mut funding_tick = time::interval(config.status_poll_interval);
        let height_on_funding_tick = config.expiry_check_interval.is_zero();
        let height_period = if height_on_funding_tick {
            config.status_poll_interval
        } else {
            config.expiry_check_interval
        };
        let mut height_tick = time::interval(height_period);
        height_tick.reset_after(config.status_poll_interval);
        let mut stats_tick = time::interval(Duration::from_secs(5));
        stats_tick.reset();
        height_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        stats_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);

        while !self.pending.is_empty() || !self.to_sign.is_empty() {
            tokio::select! {
                _ = funding_tick.tick() => {
                    if height_on_funding_tick && !self.pending.is_empty() {
                        Self::update_finalized_height(&rpc_client, &mut finalized_height).await;
                    }
                    let resend_due = last_resend.elapsed() >= self.resend_interval;
                    if resend_due {
                        last_resend = Instant::now();
                    }
                    let retries = self
                        .process_pending_transactions(&rpc_client, finalized_height, resend_due)
                        .await;
                    let (blockhash, last_valid_block_height) = *blockhashes.borrow();
                    if !self.send_funding_transactions(
                        authority,
                        balance,
                        sender,
                        config,
                        (blockhash, last_valid_block_height),
                        finalized_height,
                        retries,
                    ) {
                        break;
                    }
                    funding_tick.reset();
                }
                _ = height_tick.tick(), if !height_on_funding_tick => {
                    Self::update_finalized_height(&rpc_client, &mut finalized_height).await;
                }
                _ = stats_tick.tick() => {
                    info!(
                        "TPU account creation: {:?}; {} pending, {} waiting",
                        self.counters, self.pending.len(), self.to_sign.len()
                    );
                }
                _ = cancel.cancelled() => {
                    info!("Account creation cancelled; saving completed and pending accounts");
                    break;
                }
            }
        }
        drop(blockhashes);
        if let Err(err) = updater_task.await {
            warn!("Funding blockhash updater task failed: {err}");
        }
        Ok(())
    }

    /// Returns false if funding has stalled or the TPU sender has closed.
    fn send_funding_transactions(
        &mut self,
        authority: &Keypair,
        balance: u64,
        sender: &TransactionSender,
        config: &crate::accounts_creator::TpuAccountCreationConfig,
        (blockhash, last_valid_block_height): (Hash, u64),
        finalized_height: u64,
        retries: Vec<Signature>,
    ) -> bool {
        if self.last_progress.elapsed() >= config.stall_timeout {
            error!("TPU account creation stalled");
            return false;
        }
        for signature in retries {
            if !self.send(sender, &signature, true) {
                return false;
            }
        }
        while last_valid_block_height >= finalized_height
            && self.pending.len() < config.max_in_flight_transactions
            && !self.to_sign.is_empty()
            && self.last_progress.elapsed() < config.stall_timeout
        {
            let signature = self.sign(authority, balance, blockhash, last_valid_block_height);
            if !self.send(sender, &signature, false) {
                return false;
            }
        }
        true
    }

    /// Polls pending signatures and returns those due for resend.
    async fn process_pending_transactions(
        &mut self,
        rpc_client: &RpcClient,
        finalized_height: u64,
        resend_due: bool,
    ) -> Vec<Signature> {
        let mut retries = Vec::new();
        let signatures: Vec<_> = self.pending.keys().copied().collect();
        for chunk in signatures.chunks(256) {
            let response = match rpc_client.get_signature_statuses(chunk).await {
                Ok(response) if response.value.len() == chunk.len() => response,
                result => {
                    debug!("Funding status request failed or returned the wrong count: {result:?}");
                    self.counters.failed_status_requests =
                        self.counters.failed_status_requests.saturating_add(1);
                    continue;
                }
            };
            for (signature, status) in chunk.iter().zip(response.value) {
                let observed = status.as_ref().map(|status| ObservedStatus {
                    finalized: status.confirmation_status()
                        == TransactionConfirmationStatus::Finalized,
                    failed: status.err.is_some(),
                });
                match classify(
                    &self.pending[signature],
                    observed,
                    finalized_height,
                    resend_due,
                    Instant::now(),
                    self.resend_interval,
                ) {
                    Action::Created => {
                        let entry = self.pending.remove(signature).unwrap();
                        self.counters.finalized_payers = self
                            .counters
                            .finalized_payers
                            .saturating_add(self.groups[entry.group].len());
                        self.created.push(entry.group);
                        self.last_progress = Instant::now();
                    }
                    Action::Failed => {
                        let entry = self.pending.remove(signature).unwrap();
                        error!(
                            "Funding transaction {signature} failed: {:?}",
                            status.unwrap().err
                        );
                        self.failed.push(entry.group);
                        self.counters.failed_transactions =
                            self.counters.failed_transactions.saturating_add(1);
                    }
                    Action::Expired => {
                        let entry = self.pending.remove(signature).unwrap();
                        self.to_sign.push_front(entry.group);
                        self.counters.expired_transactions =
                            self.counters.expired_transactions.saturating_add(1);
                    }
                    Action::Resend => retries.push(*signature),
                    Action::Wait => {}
                }
            }
        }
        retries
    }

    async fn update_finalized_height(rpc_client: &RpcClient, finalized_height: &mut u64) {
        match rpc_client
            .get_block_height_with_commitment(CommitmentConfig::finalized())
            .await
        {
            Ok(height) => *finalized_height = (*finalized_height).max(height),
            Err(err) => debug!("Funding block height request failed: {err}"),
        }
    }

    fn sign(
        &mut self,
        authority: &Keypair,
        balance: u64,
        blockhash: Hash,
        last_valid_block_height: u64,
    ) -> Signature {
        let group = self
            .to_sign
            .pop_front()
            .expect("a group is waiting to be signed");
        let instructions: Vec<_> = self.groups[group]
            .iter()
            .map(|payer| {
                system_instruction::transfer(&authority.pubkey(), &payer.pubkey(), balance)
            })
            .collect();
        let transaction: VersionedTransaction = Transaction::new_signed_with_payer(
            &instructions,
            Some(&authority.pubkey()),
            &[authority],
            blockhash,
        )
        .into();
        let signature = transaction.signatures[0];
        self.pending.insert(
            signature,
            PendingTransaction {
                transaction,
                group,
                last_valid_block_height,
                first_sent_at: Instant::now(),
            },
        );
        signature
    }

    fn send(&mut self, sender: &TransactionSender, signature: &Signature, resend: bool) -> bool {
        let bytes = wincode::serialize(&self.pending[signature].transaction)
            .expect("funding transaction must serialize");
        if resend {
            self.counters.resends = self.counters.resends.saturating_add(1);
        } else {
            self.counters.sends = self.counters.sends.saturating_add(1);
        }
        match sender.try_send_transaction(bytes) {
            Ok(()) => true,
            Err(ClientError::TrySendError(TrySendError::Full(_))) => {
                self.counters.full_channel = self.counters.full_channel.saturating_add(1);
                true
            }
            Err(err) => {
                error!("Account-creation TPU client closed: {err}");
                self.counters.client_closed = true;
                false
            }
        }
    }

    fn take_payers(&mut self, groups: &[usize]) -> Vec<Keypair> {
        groups
            .iter()
            .flat_map(|group| std::mem::take(&mut self.groups[*group]))
            .collect()
    }

    fn finish(mut self, directory: &Path) -> Result<AccountsFile, Error> {
        info!("TPU account creation finished: {:?}", self.counters);
        if self.created.len() == self.groups.len() {
            return Ok(AccountsFile {
                payers: self.groups.into_iter().flatten().collect(),
            });
        }
        let timestamp = Utc::now().format("%Y-%m-%dT%H-%M-%S%.9f").to_string();
        let created = std::mem::take(&mut self.created);
        let pending: Vec<_> = self.pending.values().map(|entry| entry.group).collect();
        for (prefix, groups) in [
            ("accounts-dump", created),
            ("accounts-unconfirmed", pending),
        ] {
            if !groups.is_empty() {
                let path = directory.join(format!("{prefix}-{timestamp}.json"));
                warn!(
                    "Saving {} account-creation groups to {}",
                    groups.len(),
                    path.display()
                );
                write_accounts_file(
                    path,
                    AccountsFile {
                        payers: self.take_payers(&groups),
                    },
                );
            }
        }
        Err(Error::CreateAccountFailure)
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            accounts_creator::{TpuAccountCreationConfig, Transport, create_tpu_transport},
            accounts_file::read_accounts_file,
            cli::LeaderTracker,
            leader_updater::LeaderUpdaterFactory,
        },
        async_trait::async_trait,
        serde_json::{Value, json},
        solana_rpc_client::{
            rpc_client::RpcClientConfig,
            rpc_sender::{RpcSender, RpcTransportStats},
        },
        solana_rpc_client_api::request::RpcRequest,
        solana_tpu_client_next::client_builder::Client,
        std::{
            net::{Ipv4Addr, UdpSocket},
            num::NonZeroUsize,
            sync::Mutex,
        },
    };

    #[derive(Clone, Copy)]
    enum Reply {
        Missing,
        Finalized,
        Failed,
        RequestError,
        Cancel,
    }

    struct Script {
        replies: VecDeque<Reply>,
        default_reply: Reply,
        finalized_height: u64,
        requests: Vec<Vec<String>>,
        completed_requests: usize,
        cancel: CancellationToken,
    }

    impl Script {
        fn new(replies: Vec<Reply>) -> Self {
            Self {
                replies: replies.into(),
                default_reply: Reply::Finalized,
                finalized_height: 0,
                requests: Vec::new(),
                completed_requests: 0,
                cancel: CancellationToken::new(),
            }
        }
    }

    struct ScriptedSender(Arc<Mutex<Script>>);

    #[async_trait]
    impl RpcSender for ScriptedSender {
        fn get_transport_stats(&self) -> RpcTransportStats {
            RpcTransportStats::default()
        }

        fn url(&self) -> String {
            "http://scripted.invalid".to_string()
        }

        async fn send(
            &self,
            request: RpcRequest,
            params: Value,
        ) -> solana_rpc_client_api::client_error::Result<Value> {
            let (reply, count, cancel) = {
                let mut script = self.0.lock().unwrap();
                match request {
                    RpcRequest::GetLatestBlockhash => {
                        assert_eq!(params[0], json!(CommitmentConfig::finalized()));
                        return Ok(json!({"context": {"slot": 1}, "value": {
                            "blockhash": Hash::new_unique().to_string(),
                            "lastValidBlockHeight": 10,
                        }}));
                    }
                    RpcRequest::GetBlockHeight => {
                        return Ok(json!(script.finalized_height));
                    }
                    RpcRequest::GetSignatureStatuses => {
                        let signatures: Vec<String> =
                            serde_json::from_value(params[0].clone()).unwrap();
                        let count = signatures.len();
                        script.requests.push(signatures);
                        let reply = script.replies.pop_front().unwrap_or(script.default_reply);
                        (reply, count, script.cancel.clone())
                    }
                    _ => panic!("unexpected RPC request: {request:?}"),
                }
            };
            if matches!(reply, Reply::Cancel) {
                cancel.cancel();
                time::sleep(Duration::from_millis(5)).await;
            }
            {
                let mut script = self.0.lock().unwrap();
                script.completed_requests = script.completed_requests.checked_add(1).unwrap();
            }
            if matches!(reply, Reply::RequestError) {
                return Err(std::io::Error::other("scripted status failure").into());
            }
            let value = match reply {
                Reply::Missing | Reply::Cancel => Value::Null,
                Reply::Finalized => json!({
                    "slot": 1, "confirmations": null, "status": {"Ok": null},
                    "err": null, "confirmationStatus": "finalized",
                }),
                Reply::Failed => json!({
                    "slot": 1, "confirmations": null,
                    "status": {"Err": "InsufficientFundsForFee"},
                    "err": "InsufficientFundsForFee", "confirmationStatus": "finalized",
                }),
                Reply::RequestError => unreachable!(),
            };
            Ok(json!({"context": {"slot": 1}, "value": vec![value; count]}))
        }
    }

    async fn client(capacity: usize) -> (TransactionSender, Client, UdpSocket) {
        let unused = bind_to(Ipv4Addr::LOCALHOST.into(), 0).unwrap();
        let factory = LeaderUpdaterFactory::Pinned {
            address: unused.local_addr().unwrap(),
        };
        let (sender, client) = ClientBuilder::new(factory.create_updater().await.unwrap())
            .bind_socket(bind_to(Ipv4Addr::LOCALHOST.into(), 0).unwrap())
            .max_cache_size(NonZeroUsize::new(1).unwrap())
            .sender_channel_size(capacity)
            .max_reconnect_attempts(0)
            .build()
            .unwrap();
        (sender, client, unused)
    }

    fn rpc_client(script: Arc<Mutex<Script>>) -> RpcClient {
        RpcClient::new_sender(
            ScriptedSender(script),
            RpcClientConfig::with_commitment(CommitmentConfig::processed()),
        )
    }

    async fn run_script(
        num_payers: usize,
        script: Arc<Mutex<Script>>,
        config: TpuAccountCreationConfig,
    ) -> CreationState {
        let cancel = script.lock().unwrap().cancel.clone();
        let rpc = rpc_client(script);
        let (sender, client, _unused) = client(config.max_in_flight_transactions).await;
        let mut state = CreationState::new(num_payers, Duration::from_millis(1));
        state
            .run(Arc::new(rpc), &Keypair::new(), 1, &sender, &config, &cancel)
            .await
            .unwrap();
        drop(sender);
        client.shutdown().await.unwrap();
        state
    }

    fn config() -> TpuAccountCreationConfig {
        TpuAccountCreationConfig {
            max_in_flight_transactions: 2,
            status_poll_interval: Duration::from_millis(1),
            expiry_check_interval: Duration::ZERO,
            blockhash_refresh_interval: Duration::from_millis(10),
            stall_timeout: Duration::from_secs(2),
            ..TpuAccountCreationConfig::default()
        }
    }

    #[tokio::test]
    async fn initial_blockhash_timeout_reaches_the_caller() {
        let stall_timeout = Duration::from_millis(20);
        let rpc = Arc::new(RpcClient::new_mock("fails".to_string()));
        let Transport::Tpu(mut transport) = create_tpu_transport(
            rpc.clone(),
            String::new(),
            LeaderTracker::PinnedLeaderTracker {
                address: "127.0.0.1:9".parse().unwrap(),
            },
            "127.0.0.1:0".parse().unwrap(),
            None,
            1,
            1,
            CancellationToken::new(),
        )
        .await
        .unwrap() else {
            unreachable!()
        };
        transport.config.stall_timeout = stall_timeout;
        let result = create(rpc, Keypair::new(), 1, 1, *transport).await;
        assert!(
            matches!(result, Err(Error::InitialBlockhashTimeout(wait)) if wait == stall_timeout)
        );
    }

    #[test]
    fn classification_priorities_and_resend_age() {
        let mut state = CreationState::new(1, Duration::from_secs(1));
        let signature = state.sign(&Keypair::new(), 1, Hash::new_unique(), 10);
        let entry = &state.pending[&signature];
        let interval = Duration::from_secs(1);
        let now = entry.first_sent_at + interval;
        for (finalized, failed, expected) in [
            (true, false, Action::Created),
            (true, true, Action::Failed),
            (false, false, Action::Wait),
            (false, true, Action::Wait),
        ] {
            let status = ObservedStatus { finalized, failed };
            assert_eq!(
                classify(entry, Some(status), 11, true, now, interval),
                expected
            );
        }
        assert_eq!(
            classify(entry, None, 11, true, now, interval),
            Action::Expired
        );
        assert_eq!(
            classify(entry, None, 10, true, now, interval),
            Action::Resend
        );
        assert_eq!(
            classify(entry, None, 10, false, now, interval),
            Action::Wait
        );
        assert_eq!(
            classify(entry, None, 10, true, entry.first_sent_at, interval),
            Action::Wait
        );
    }

    #[tokio::test]
    async fn finalized_accounts_respect_window_and_requested_count() {
        let script = Arc::new(Mutex::new(Script::new(vec![])));
        let config = TpuAccountCreationConfig {
            expiry_check_interval: Duration::from_secs(2),
            ..config()
        };
        let state = run_script(64, script.clone(), config).await;
        assert_eq!(state.counters.sends, 4);
        assert_eq!(state.counters.finalized_payers, 64);
        assert!(
            script
                .lock()
                .unwrap()
                .requests
                .iter()
                .all(|chunk| chunk.len() <= 2)
        );
        let accounts = state.finish(Path::new(".")).unwrap();
        let unique: std::collections::HashSet<_> =
            accounts.payers.iter().map(Signer::pubkey).collect();
        assert_eq!(accounts.payers.len(), 64);
        assert_eq!(unique.len(), 64);
    }

    #[tokio::test]
    async fn status_requests_are_chunked_at_256_signatures() {
        let script = Arc::new(Mutex::new(Script::new(vec![])));
        let rpc = rpc_client(script.clone());
        let mut state = CreationState::new(0, Duration::ZERO);
        let authority = Keypair::new();
        let hash = Hash::new_unique();
        for group in 0..257 {
            state.groups.push(vec![Keypair::new()]);
            state.to_sign.push_back(group);
            state.sign(&authority, 1, hash, 10);
        }

        state.process_pending_transactions(&rpc, 0, false).await;
        assert_eq!(state.created.len(), 257);
        let sizes: Vec<_> = script
            .lock()
            .unwrap()
            .requests
            .iter()
            .map(Vec::len)
            .collect();
        assert_eq!(sizes, vec![256, 1]);
    }

    #[tokio::test]
    async fn missing_status_resends_same_signature() {
        let script = Arc::new(Mutex::new(Script::new(vec![
            Reply::Missing,
            Reply::Finalized,
        ])));
        let state = run_script(1, script.clone(), config()).await;
        assert_eq!(state.counters.resends, 1);
        let script = script.lock().unwrap();
        assert_eq!(script.requests[0], script.requests[1]);
    }

    #[tokio::test]
    async fn expired_transaction_is_signed_again_with_the_same_transfers() {
        let rpc = rpc_client(Arc::new(Mutex::new(Script::new(vec![Reply::Missing]))));
        let mut state = CreationState::new(2, Duration::ZERO);
        let authority = Keypair::new();
        let original = state.sign(&authority, 1, Hash::new_unique(), 10);
        let original_message = state.pending[&original].transaction.message.clone();

        let retries = state.process_pending_transactions(&rpc, 11, true).await;
        assert!(retries.is_empty());
        assert!(state.pending.is_empty());

        let (sender, client, _unused) = client(1).await;
        let fresh_hash = Hash::new_unique();
        state.send_funding_transactions(
            &authority,
            1,
            &sender,
            &config(),
            (fresh_hash, 20),
            11,
            retries,
        );
        let (signature, entry) = state.pending.iter().next().unwrap();
        let message = &entry.transaction.message;
        assert_ne!(*signature, original);
        assert_eq!(message.recent_blockhash(), &fresh_hash);
        assert_eq!(
            message.static_account_keys(),
            original_message.static_account_keys()
        );
        assert_eq!(message.instructions(), original_message.instructions());
        client.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn failed_status_requests_make_no_expiry_or_resend_decisions() {
        let mut script = Script::new(vec![
            Reply::RequestError,
            Reply::RequestError,
            Reply::Finalized,
        ]);
        script.finalized_height = 11;
        let script = Arc::new(Mutex::new(script));
        let state = run_script(1, script.clone(), config()).await;
        assert_eq!(state.counters.failed_status_requests, 2);
        assert_eq!(state.counters.expired_transactions, 0);
        assert_eq!(state.counters.resends, 0);
        let script = script.lock().unwrap();
        assert_eq!(script.requests.len(), 3);
        assert_eq!(script.requests[0], script.requests[1]);
        assert_eq!(script.requests[1], script.requests[2]);
        assert_eq!(state.created.len(), 1);
    }

    #[tokio::test]
    async fn execution_failure_is_not_retried() {
        let script = Arc::new(Mutex::new(Script::new(vec![Reply::Failed])));
        let state = run_script(1, script, config()).await;
        assert_eq!(state.failed.len(), 1);
        assert_eq!(state.counters.sends, 1);
        assert!(state.pending.is_empty());
        assert!(matches!(
            state.finish(Path::new(".")),
            Err(Error::CreateAccountFailure)
        ));
    }

    #[tokio::test]
    async fn cancellation_waits_for_outstanding_status_request() {
        let script = Arc::new(Mutex::new(Script::new(vec![Reply::Cancel])));
        let state = run_script(64, script.clone(), config()).await;
        assert_eq!(script.lock().unwrap().completed_requests, 1);
        assert_eq!(state.pending.len(), 2);
        assert_eq!(state.to_sign.len(), 2);
    }

    #[tokio::test]
    async fn stall_preserves_pending_groups() {
        let mut script = Script::new(vec![]);
        script.default_reply = Reply::Missing;
        let mut config = config();
        config.stall_timeout = Duration::from_millis(20);
        let state = run_script(64, Arc::new(Mutex::new(script)), config).await;
        assert_eq!(state.pending.len(), 2);
        assert_eq!(state.to_sign.len(), 2);
        assert!(state.created.is_empty());
    }

    #[tokio::test]
    async fn full_channel_keeps_transactions_pending_and_closed_client_stops_funding() {
        let (sender, client, _unused) = client(1).await;
        let mut state = CreationState::new(42, Duration::from_secs(1));
        let authority = Keypair::new();
        let first = state.sign(&authority, 1, Hash::new_unique(), 10);
        let second = state.sign(&authority, 1, Hash::new_unique(), 10);
        assert!(state.send(&sender, &first, false));
        assert!(state.send(&sender, &second, false));
        assert_eq!(state.counters.full_channel, 1);
        assert_eq!(state.pending.len(), 2);
        client.shutdown().await.unwrap();

        let mut state = CreationState::new(64, Duration::from_secs(1));
        let script = Arc::new(Mutex::new(Script::new(vec![])));
        let rpc = rpc_client(script);
        state
            .run(
                Arc::new(rpc),
                &authority,
                1,
                &sender,
                &config(),
                &CancellationToken::new(),
            )
            .await
            .unwrap();
        assert!(state.counters.client_closed);
        assert_eq!(state.pending.len(), 1);
        assert_eq!(state.to_sign.len(), 3);
    }

    #[test]
    fn recovery_files_separate_created_pending_failed_and_unsigned_groups() {
        let mut state = CreationState::new(65, Duration::from_secs(1));
        let expected_created: Vec<_> = state.groups[0].iter().map(Signer::pubkey).collect();
        let expected_pending: Vec<_> = state.groups[2].iter().map(Signer::pubkey).collect();
        let authority = Keypair::new();
        let created = state.sign(&authority, 1, Hash::new_unique(), 10);
        let failed = state.sign(&authority, 1, Hash::new_unique(), 10);
        state.sign(&authority, 1, Hash::new_unique(), 10);
        state
            .created
            .push(state.pending.remove(&created).unwrap().group);
        state
            .failed
            .push(state.pending.remove(&failed).unwrap().group);
        let directory = std::env::temp_dir().join(format!("tpu-recovery-{}", authority.pubkey()));
        std::fs::create_dir(&directory).unwrap();
        assert!(state.finish(&directory).is_err());
        let files: Vec<_> = std::fs::read_dir(&directory)
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(files.len(), 2);
        for file in files {
            let accounts = read_accounts_file(file.path());
            let pubkeys: Vec<_> = accounts.payers.iter().map(Signer::pubkey).collect();
            if file
                .file_name()
                .to_str()
                .unwrap()
                .starts_with("accounts-dump-")
            {
                assert_eq!(pubkeys, expected_created);
            } else {
                assert_eq!(pubkeys, expected_pending);
            }
        }
        std::fs::remove_dir_all(directory).unwrap();
    }
}
