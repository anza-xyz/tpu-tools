use {
    crate::{
        accounts_creator::{Error, MAX_CREATE_ACC_IX_PER_TX, TpuTransport},
        accounts_file::{AccountsFile, write_accounts_file},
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
        time::{Duration, Instant, sleep},
    },
    tokio_util::sync::CancellationToken,
};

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

    async fn run(
        &mut self,
        rpc_client: &RpcClient,
        authority: &Keypair,
        balance: u64,
        sender: &TransactionSender,
        config: &crate::accounts_creator::TpuAccountCreationConfig,
        cancel: &CancellationToken,
    ) {
        let mut blockhash: Option<(Hash, u64, Instant)> = None;
        let mut finalized_height = 0;
        let mut last_height_check: Option<Instant> = None;
        let mut last_resend = Instant::now();
        let mut last_report = Instant::now();
        loop {
            if self.pending.is_empty() && self.to_sign.is_empty() {
                break;
            }
            if cancel.is_cancelled() {
                info!("Account creation cancelled; saving completed and pending accounts");
                break;
            }
            if self.last_progress.elapsed() >= config.stall_timeout {
                error!("TPU account creation stalled");
                break;
            }
            if self.pending.len() < config.max_in_flight_transactions && !self.to_sign.is_empty() {
                if blockhash.as_ref().is_none_or(|(_, _, fetched)| {
                    fetched.elapsed() >= config.blockhash_refresh_interval
                }) {
                    match rpc_client
                        .get_latest_blockhash_with_commitment(CommitmentConfig::finalized())
                        .await
                    {
                        Ok((hash, height)) => blockhash = Some((hash, height, Instant::now())),
                        Err(err) => {
                            debug!("Funding blockhash request failed: {err}");
                            blockhash = None;
                        }
                    }
                }
                if let Some((hash, height, _)) = blockhash {
                    while height >= finalized_height
                        && self.pending.len() < config.max_in_flight_transactions
                        && !self.to_sign.is_empty()
                        && !cancel.is_cancelled()
                        && self.last_progress.elapsed() < config.stall_timeout
                    {
                        let signature = self.sign(authority, balance, hash, height);
                        if !self.send(sender, &signature, false) {
                            return;
                        }
                    }
                }
            }
            tokio::select! {
                _ = cancel.cancelled() => continue,
                _ = sleep(config.status_poll_interval) => {}
            }
            if last_height_check
                .is_none_or(|checked| checked.elapsed() >= config.expiry_check_interval)
            {
                last_height_check = Some(Instant::now());
                match rpc_client
                    .get_block_height_with_commitment(CommitmentConfig::finalized())
                    .await
                {
                    Ok(height) => finalized_height = finalized_height.max(height),
                    Err(err) => debug!("Funding block height request failed: {err}"),
                }
            }
            let resend_due = last_resend.elapsed() >= self.resend_interval;
            if resend_due {
                last_resend = Instant::now();
            }
            let signatures: Vec<_> = self.pending.keys().copied().collect();
            for chunk in signatures.chunks(256) {
                if cancel.is_cancelled() {
                    break;
                }
                let response = match rpc_client.get_signature_statuses(chunk).await {
                    Ok(response) if response.value.len() == chunk.len() => response,
                    result => {
                        debug!(
                            "Funding status request failed or returned the wrong count: {result:?}"
                        );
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
                            blockhash = None;
                        }
                        Action::Resend if !cancel.is_cancelled() => {
                            if !self.send(sender, signature, true) {
                                return;
                            }
                        }
                        Action::Resend | Action::Wait => {}
                    }
                }
            }
            if last_report.elapsed() >= Duration::from_secs(5) {
                info!(
                    "TPU account creation: {:?}; {} pending, {} waiting",
                    self.counters,
                    self.pending.len(),
                    self.to_sign.len()
                );
                last_report = Instant::now();
            }
        }
    }
}

pub(crate) async fn create(
    rpc_client: Arc<RpcClient>,
    authority: Keypair,
    num_payers: usize,
    balance: u64,
    transport: TpuTransport,
) -> Result<AccountsFile, Error> {
    let TpuTransport {
        leader_updater,
        bind,
        stake_identity,
        leader_send_fanout,
        max_connections,
        config,
        cancel,
    } = transport;
    config.validate()?;
    if cancel.is_cancelled() {
        return Err(Error::CreateAccountFailure);
    }
    let mut state = CreationState::new(num_payers, config.resend_interval(leader_send_fanout));
    let socket = bind_to(bind.ip(), bind.port()).map_err(Error::Bind)?;
    let (sender, client) = ClientBuilder::new(leader_updater)
        .bind_socket(socket)
        .identity(stake_identity.as_ref())
        .leader_send_fanout(leader_send_fanout)
        .max_cache_size(NonZero::new(max_connections).unwrap())
        .sender_channel_size(config.max_in_flight_transactions)
        .build()?;
    state
        .run(&rpc_client, &authority, balance, &sender, &config, &cancel)
        .await;
    let result = state.finish(Path::new("."));
    drop(sender);
    if let Err(err) = client.shutdown().await {
        warn!("Account-creation TPU client shutdown failed: {err}");
    }
    result
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            accounts_creator::TpuAccountCreationConfig, accounts_file::read_accounts_file,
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
        heights: VecDeque<u64>,
        requests: Vec<Vec<String>>,
        blockhash_requests: usize,
        completed_requests: usize,
        cancel: CancellationToken,
    }

    impl Script {
        fn new(replies: Vec<Reply>) -> Self {
            Self {
                replies: replies.into(),
                default_reply: Reply::Finalized,
                heights: VecDeque::new(),
                requests: Vec::new(),
                blockhash_requests: 0,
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
                        script.blockhash_requests =
                            script.blockhash_requests.checked_add(1).unwrap();
                        return Ok(json!({"context": {"slot": 1}, "value": {
                            "blockhash": Hash::new_unique().to_string(),
                            "lastValidBlockHeight": if script.blockhash_requests == 1 { 10 } else { 100 },
                        }}));
                    }
                    RpcRequest::GetBlockHeight => {
                        return Ok(json!(script.heights.pop_front().unwrap_or(0)));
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
                sleep(Duration::from_millis(5)).await;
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

    async fn run_script(
        num_payers: usize,
        script: Arc<Mutex<Script>>,
        config: TpuAccountCreationConfig,
    ) -> CreationState {
        let cancel = script.lock().unwrap().cancel.clone();
        let rpc = RpcClient::new_sender(ScriptedSender(script), RpcClientConfig::default());
        let (sender, client, _unused) = client(config.max_in_flight_transactions).await;
        let mut state = CreationState::new(num_payers, Duration::from_millis(1));
        state
            .run(&rpc, &Keypair::new(), 1, &sender, &config, &cancel)
            .await;
        drop(sender);
        client.shutdown().await.unwrap();
        state
    }

    fn config() -> TpuAccountCreationConfig {
        TpuAccountCreationConfig {
            max_in_flight_transactions: 2,
            status_poll_interval: Duration::from_millis(1),
            expiry_check_interval: Duration::ZERO,
            blockhash_refresh_interval: Duration::from_secs(10),
            stall_timeout: Duration::from_secs(2),
            ..TpuAccountCreationConfig::default()
        }
    }

    #[test]
    fn classification_priorities_and_resend_age() {
        let mut state = CreationState::new(1, Duration::from_secs(1));
        let signature = state.sign(&Keypair::new(), 1, Hash::new_unique(), 10);
        let entry = &state.pending[&signature];
        let interval = Duration::from_secs(1);
        let now = entry.first_sent_at + interval;
        for (status, expected) in [
            (
                ObservedStatus {
                    finalized: true,
                    failed: false,
                },
                Action::Created,
            ),
            (
                ObservedStatus {
                    finalized: true,
                    failed: true,
                },
                Action::Failed,
            ),
            (
                ObservedStatus {
                    finalized: false,
                    failed: false,
                },
                Action::Wait,
            ),
            (
                ObservedStatus {
                    finalized: false,
                    failed: true,
                },
                Action::Wait,
            ),
        ] {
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
        for (fanout, millis) in [(0, 1200), (1, 1200), (2, 2000), (3, 2800)] {
            assert_eq!(
                TpuAccountCreationConfig::default().resend_interval(fanout),
                Duration::from_millis(millis)
            );
        }
    }

    #[tokio::test]
    async fn finalized_accounts_respect_window_and_requested_count() {
        let script = Arc::new(Mutex::new(Script::new(vec![])));
        let state = run_script(64, script.clone(), config()).await;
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
        let mut config = config();
        config.max_in_flight_transactions = 257;
        let state = run_script(257 * 21, script.clone(), config).await;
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
    async fn expiry_refreshes_blockhash_and_signature() {
        let mut script = Script::new(vec![Reply::Missing, Reply::Missing, Reply::Finalized]);
        script.heights = VecDeque::from([10, 11, 11]);
        let script = Arc::new(Mutex::new(script));
        let state = run_script(1, script.clone(), config()).await;
        assert_eq!(state.counters.expired_transactions, 1);
        assert_eq!(state.counters.finalized_payers, 1);
        let script = script.lock().unwrap();
        assert_eq!(script.blockhash_requests, 2);
        assert_ne!(script.requests[1], script.requests[2]);
    }

    #[test]
    fn resigning_preserves_transfer_destinations() {
        let mut state = CreationState::new(21, Duration::from_secs(1));
        let authority = Keypair::new();
        let original = state.sign(&authority, 1, Hash::new_unique(), 10);
        let entry = state.pending.remove(&original).unwrap();
        state.to_sign.push_front(entry.group);
        let replacement = state.sign(&authority, 1, Hash::new_unique(), 20);
        assert_ne!(original, replacement);
        assert_eq!(
            entry.transaction.message.static_account_keys(),
            state.pending[&replacement]
                .transaction
                .message
                .static_account_keys()
        );
        assert_eq!(
            entry.transaction.message.instructions(),
            state.pending[&replacement]
                .transaction
                .message
                .instructions()
        );
        assert_eq!(state.groups[0].len(), 21);
    }

    #[tokio::test]
    async fn failed_status_requests_make_no_expiry_or_resend_decisions() {
        let mut script = Script::new(vec![
            Reply::RequestError,
            Reply::RequestError,
            Reply::Finalized,
        ]);
        script.heights = VecDeque::from([11, 11, 11]);
        let script = Arc::new(Mutex::new(script));
        let state = run_script(1, script.clone(), config()).await;
        assert_eq!(state.counters.failed_status_requests, 2);
        assert_eq!(state.counters.expired_transactions, 0);
        assert_eq!(state.counters.resends, 0);
        assert_eq!(script.lock().unwrap().blockhash_requests, 1);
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
    async fn full_channel_is_retried_and_closed_client_stops_creation() {
        let (sender, client, _unused) = client(1).await;
        let mut state = CreationState::new(42, Duration::from_secs(1));
        let authority = Keypair::new();
        let first = state.sign(&authority, 1, Hash::new_unique(), 10);
        let second = state.sign(&authority, 1, Hash::new_unique(), 10);
        assert!(state.send(&sender, &first, false));
        assert!(state.send(&sender, &second, false));
        assert_eq!(state.counters.full_channel, 1);
        client.shutdown().await.unwrap();
        assert!(!state.send(&sender, &first, true));
        assert!(state.counters.client_closed);
        assert_eq!(state.pending.len(), 2);
        let mut state = CreationState::new(64, Duration::from_secs(1));
        let script = Arc::new(Mutex::new(Script::new(vec![])));
        let rpc = RpcClient::new_sender(ScriptedSender(script), RpcClientConfig::default());
        state
            .run(
                &rpc,
                &authority,
                1,
                &sender,
                &config(),
                &CancellationToken::new(),
            )
            .await;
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
