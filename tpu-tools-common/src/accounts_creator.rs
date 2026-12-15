//! Payer account creation for TPU tools.
//!
//! This module creates funded payer accounts that transaction generators can
//! rotate through to avoid introducing unnecessary account contention, using
//! RPC or direct TPU submission.
#![allow(clippy::arithmetic_side_effects)]
use {
    crate::{
        accounts_file::{AccountsFile, write_accounts_file},
        blockhash_updater::{BlockhashUpdater, BlockhashUpdaterError},
        cli::LeaderTracker,
        leader_updater::{
            self, LEADER_TPU_CACHE_CONFIG, LeaderUpdateService, create_leader_updater,
        },
        tpu_accounts_creator,
    },
    chrono::prelude::Utc,
    futures::future::join_all,
    log::*,
    solana_commitment_config::CommitmentConfig,
    solana_hash::Hash,
    solana_keypair::Keypair,
    solana_pubkey::Pubkey,
    solana_rpc_client::nonblocking::rpc_client::RpcClient,
    solana_rpc_client_api::{
        client_error::Error as ClientError,
        response::transaction::{Transaction, versioned::VersionedTransaction},
    },
    solana_signer::{EncodableKey, Signer},
    solana_system_interface::instruction as system_instruction,
    solana_tpu_client_next::{client_builder::ClientBuilderError, leader_updater::LeaderUpdater},
    std::{net::SocketAddr, path::PathBuf, sync::Arc},
    thiserror::Error,
    tokio::time::{Duration, sleep, timeout},
    tokio_util::sync::{CancellationToken, DropGuard},
};

/// How many transactions send concurrently.
const MAX_RPC_SEND_TX_BATCH: usize = 64;
/// Maximum number of accounts that can be funded in one legacy transaction.
pub(crate) const MAX_CREATE_ACC_IX_PER_TX: usize = 21;
/// Used to sleep between accounts creation to avoid getting 429s from RPC.
const ACCOUNT_CREATION_SLEEP_INTERVAL: Duration = Duration::from_millis(150);
/// Max number of unsuccessful create accounts attempts.
/// The total time waiting for successful account creation is
/// `MAX_CONTINUOUS_FAILED_ATTEMPTS*ACCOUNT_CREATION_SLEEP_INTERVAL`
const MAX_CONTINUOUS_FAILED_ATTEMPTS: usize = 100;

struct AccountCreationTransaction {
    transaction: VersionedTransaction,
    new_accounts: Vec<Keypair>,
}

/// Transport used to submit account-creation transactions.
pub enum Transport {
    /// Submit and confirm transactions through RPC.
    Rpc,

    /// Submit transactions directly to the TPU.
    Tpu(Box<TpuTransport>),
}

/// TPU client settings and the leader update service owned by account creation.
pub struct TpuTransport {
    pub leader_updater: Box<dyn LeaderUpdater>,
    leader_service: Option<LeaderUpdateService>,
    // Also stop the tracker if its transport or the account-creation future is dropped.
    _tracker_guard: DropGuard,
    pub bind: SocketAddr,
    pub stake_identity: Option<Keypair>,
    pub leader_send_fanout: usize,
    pub max_connections: usize,
    pub config: TpuAccountCreationConfig,
    pub cancel: CancellationToken,
}

pub async fn create_tpu_transport(
    rpc_client: Arc<RpcClient>,
    websocket_url: String,
    leader_tracker: LeaderTracker,
    bind: SocketAddr,
    staked_identity_file: Option<PathBuf>,
    leader_send_fanout: usize,
    max_connections: usize,
    cancel: CancellationToken,
) -> Result<Transport, Error> {
    let stake_identity = staked_identity_file
        .map(|path| Keypair::read_from_file(&path).map_err(|_| Error::KeypairRead(path)))
        .transpose()?;
    let tracker_cancel = cancel.child_token();
    let tracker_guard = tracker_cancel.clone().drop_guard();
    let (leader_updater, leader_service) = create_leader_updater(
        rpc_client,
        leader_tracker,
        LEADER_TPU_CACHE_CONFIG,
        websocket_url,
        tracker_cancel,
    )
    .await?
    .into_parts();
    Ok(Transport::Tpu(Box::new(TpuTransport {
        leader_updater,
        leader_service,
        _tracker_guard: tracker_guard,
        bind,
        stake_identity,
        leader_send_fanout,
        max_connections,
        config: TpuAccountCreationConfig::default(),
        cancel,
    })))
}

/// Account-creation timing for Alpenglow clusters with 200 ms slots.
#[derive(Clone, Debug)]
pub struct TpuAccountCreationConfig {
    pub max_in_flight_transactions: usize,
    pub status_poll_interval: Duration,
    pub tpu_resend_margin: Duration,
    pub expiry_check_interval: Duration,
    pub blockhash_refresh_interval: Duration,
    /// Maximum wait for funding progress. The initial blockhash wait is also capped at 10 seconds.
    pub stall_timeout: Duration,
}

impl Default for TpuAccountCreationConfig {
    fn default() -> Self {
        Self {
            max_in_flight_transactions: 256,
            status_poll_interval: Duration::from_millis(200),
            tpu_resend_margin: Duration::from_millis(400),
            expiry_check_interval: Duration::from_secs(2),
            blockhash_refresh_interval: Duration::from_secs(2),
            stall_timeout: Duration::from_secs(60),
        }
    }
}

impl TpuAccountCreationConfig {
    pub fn resend_interval(&self, leader_send_fanout: usize) -> Duration {
        Duration::from_millis(800)
            .saturating_mul(u32::try_from(leader_send_fanout.max(1)).unwrap_or(u32::MAX))
            .saturating_add(self.tpu_resend_margin)
    }

    pub(crate) fn validate(&self) -> Result<(), Error> {
        if self.max_in_flight_transactions == 0 || self.status_poll_interval.is_zero() {
            return Err(Error::InvalidTpuConfig);
        }
        Ok(())
    }
}

#[derive(Error, Debug)]
pub enum Error {
    /// RPC client request failed.
    #[error(transparent)]
    ClientError(#[from] ClientError),

    /// The authority account could not be funded to the required balance.
    #[error("Failed to airdrop")]
    AirdropFailure,

    /// Account creation did not produce the requested number of payer accounts.
    #[error("Failed to create account")]
    CreateAccountFailure,

    #[error(transparent)]
    TpuClientBuilder(#[from] ClientBuilderError),

    #[error("Failed to bind TPU socket: {0}")]
    Bind(std::io::Error),

    #[error("Failed to read keypair file: {0}")]
    KeypairRead(PathBuf),

    #[error(transparent)]
    LeaderUpdater(#[from] leader_updater::Error),

    #[error("Timed out after {0:?} waiting for the initial finalized blockhash from RPC")]
    InitialBlockhashTimeout(Duration),

    #[error(transparent)]
    BlockhashUpdater(#[from] BlockhashUpdaterError),

    #[error("TPU in-flight capacity and status poll interval must be nonzero")]
    InvalidTpuConfig,
}

/// Creates funded payer accounts using the selected transaction transport.
///
/// The creator checks that the authority has enough lamports to fund the
/// requested accounts, requests an airdrop when needed, then sends batched
/// transfer transactions to fresh payer addresses using the selected transport.
pub struct AccountsCreator {
    funding: AccountFunding,
    transport: Transport,
}

struct AccountFunding {
    rpc_client: Arc<RpcClient>,
    authority: Keypair,
    num_payers: usize,
    initial_account_balance_lamports: u64,
}

impl AccountsCreator {
    /// Creates a new account creator.
    ///
    /// `initial_account_balance_lamports` is the target balance for each created
    /// payer account. `transport` selects how funding transactions are submitted.
    pub fn new(
        rpc_client: Arc<RpcClient>,
        authority: Keypair,
        num_payers: usize,
        initial_account_balance_lamports: u64,
        transport: Transport,
    ) -> Self {
        Self {
            funding: AccountFunding {
                rpc_client,
                authority,
                num_payers,
                initial_account_balance_lamports,
            },
            transport,
        }
    }

    /// Creates all requested payer accounts.
    ///
    /// On partial failure, created accounts are written to an
    /// `accounts-dump-*.json` file in the current directory before returning an
    /// error.
    pub async fn create(self) -> Result<AccountsFile, Error> {
        let Self { funding, transport } = self;
        match transport {
            Transport::Rpc => funding.create_with_rpc().await,
            Transport::Tpu(mut transport) => {
                let service = transport.leader_service.take();
                let result = async {
                    transport.config.validate()?;
                    if transport.cancel.is_cancelled() {
                        return Err(Error::CreateAccountFailure);
                    }
                    funding.ensure_authority_balance().await?;
                    tpu_accounts_creator::create(
                        funding.rpc_client,
                        funding.authority,
                        funding.num_payers,
                        funding.initial_account_balance_lamports,
                        *transport,
                    )
                    .await
                }
                .await;
                if let Some(service) = service
                    && let Err(err) = service.shutdown().await
                {
                    warn!("Account-creation leader tracker shutdown failed: {err}");
                }
                result
            }
        }
    }
}

impl AccountFunding {
    async fn create_with_rpc(&self) -> Result<AccountsFile, Error> {
        self.ensure_authority_balance().await?;
        let payers = self.create_payers().await;

        if payers.len() != self.num_payers {
            error!(
                "Failed to create all payers: {}/{} created",
                payers.len(),
                self.num_payers
            );
            if !payers.is_empty() {
                save_partial_results(payers);
            }
            return Err(Error::CreateAccountFailure);
        }

        info!("Payers have been created.");

        Ok(AccountsFile { payers })
    }

    async fn ensure_authority_balance(&self) -> Result<(), Error> {
        let authority_pubkey = self.authority.pubkey();
        let rpc_client = &*self.rpc_client;

        // Compute the minimum budget for payers
        let min_balance_to_create_account =
            self.request_funding_tx_fee().await? + self.initial_account_balance_lamports;
        let required_balance = self.num_payers as u64 * min_balance_to_create_account;
        let actual_balance = rpc_client.get_balance(&authority_pubkey).await?;
        info!("Authority balance {actual_balance}, min required balance {required_balance}");

        if actual_balance >= required_balance {
            return Ok(());
        }

        info!("Insufficient balance, requesting airdrop...");

        // The authority needs more SOL.
        let balance_shortage = required_balance.saturating_sub(actual_balance);
        let sig = rpc_client
            .request_airdrop(&authority_pubkey, balance_shortage)
            .await?;

        rpc_client
            .poll_for_signature_with_commitment(&sig, CommitmentConfig::finalized())
            .await?;

        let actual_balance = rpc_client.get_balance(&authority_pubkey).await?;
        info!("Balance after airdrop {actual_balance}");

        if actual_balance < required_balance {
            return Err(Error::AirdropFailure);
        }

        Ok(())
    }

    /// Estimate a funding transaction fee using the same single-signer shape.
    async fn request_funding_tx_fee(&self) -> Result<u64, Error> {
        let payer_pubkey = self.authority.pubkey();
        let instructions = vec![system_instruction::transfer(
            &payer_pubkey,
            &Pubkey::new_unique(),
            self.initial_account_balance_lamports,
        )];

        let blockhash = self.rpc_client.get_latest_blockhash().await?;
        let mut tx = Transaction::new_with_payer(&instructions, Some(&payer_pubkey));
        tx.message.recent_blockhash = blockhash;
        let fee = self
            .rpc_client
            .get_fee_for_versioned_message(&VersionedTransaction::from(tx).message)
            .await?;
        Ok(fee)
    }

    async fn create_payers(&self) -> Vec<Keypair> {
        create_accounts(
            &self.rpc_client,
            &[self.authority.insecure_clone()],
            self.num_payers,
            self.initial_account_balance_lamports,
            MAX_CONTINUOUS_FAILED_ATTEMPTS,
        )
        .await
    }
}

fn save_partial_results(payers: Vec<Keypair>) {
    let timestamp = Utc::now().format("%Y-%m-%dT%H-%M-%S").to_string();

    let file_name = format!("accounts-dump-{timestamp}.json");
    let mut path = PathBuf::from("./");
    path.push(file_name);
    info!("Save partial results to file: {path:?}.");
    let accounts = AccountsFile { payers };
    write_accounts_file(path, accounts);
}

fn create_transaction_batch(
    authorities: &[Keypair],
    blockhash: Hash,
    current_batch_size: usize,
    balance_lamports: u64,
) -> Vec<AccountCreationTransaction> {
    let mut authorities_iter = authorities.iter().cycle();
    let mut ix_batch = Vec::new();
    let mut remaining = current_batch_size;
    while remaining > 0 {
        let chunk = remaining.min(MAX_CREATE_ACC_IX_PER_TX);
        ix_batch.push(chunk);
        remaining -= chunk;
    }

    ix_batch
        .iter()
        .map(|ix_batch_size| {
            let mut ixs = Vec::new();
            let mut new_accounts = Vec::new();
            let authority = authorities_iter
                .next()
                .expect("Authorities slice should not be empty because it is cyclical.");
            for _ in 0..*ix_batch_size {
                let new_account = Keypair::new();
                let instruction = system_instruction::transfer(
                    &authority.pubkey(),
                    &new_account.pubkey(),
                    balance_lamports,
                );

                ixs.push(instruction);
                new_accounts.push(new_account);
            }

            let transaction = Transaction::new_signed_with_payer(
                &ixs,
                Some(&authority.pubkey()),
                &[authority],
                blockhash,
            )
            .into();

            AccountCreationTransaction {
                transaction,
                new_accounts,
            }
        })
        .collect()
}

async fn send_transaction_batch(
    rpc_client: &Arc<RpcClient>,
    transaction_batch: Vec<AccountCreationTransaction>,
) -> Vec<Keypair> {
    // send txs concurrently to RPC with confirmation
    let futures = transaction_batch
        .into_iter()
        .map(|account_creation_transaction| async move {
            let AccountCreationTransaction {
                transaction,
                new_accounts,
            } = account_creation_transaction;
            (
                rpc_client.send_and_confirm_transaction(&transaction).await,
                new_accounts,
            )
        });
    let results = join_all(futures).await;
    results
        .into_iter()
        .filter_map(|(result, new_accounts)| result.ok().map(|_| new_accounts))
        .flatten()
        .collect()
}

/// Calculate the batch_size dynamically.
/// Assuming rps is more or less constant, batch_size will converge to the mean rps.
fn calculate_batch_size(
    num_accounts: usize,
    num_created_accounts: usize,
    num_send_batch_attempts: usize,
) -> usize {
    let mean_num_success = num_created_accounts
        .checked_div(num_send_batch_attempts)
        .unwrap_or(std::cmp::min(num_accounts, MAX_RPC_SEND_TX_BATCH));

    std::cmp::min(mean_num_success + 1, num_accounts - num_created_accounts)
}

/// Create accounts with specified parameters.
/// In case of failure, might return less accounts than requested.
async fn create_accounts(
    rpc_client: &Arc<RpcClient>,
    authorities: &[Keypair],
    num_accounts: usize,
    balance_lamports: u64,
    max_continuos_failed_attempts: usize,
) -> Vec<Keypair> {
    // It makes sense to send concurrently subset
    // of transactions to avoid having expired block height exceed error.
    // Take into account that the total size of allocated memory in
    // the block is limited by MAX_BLOCK_ACCOUNTS_DATA_SIZE_DELTA
    // which is ~100MB on the moment of writing.

    let mut created_accounts = Vec::with_capacity(num_accounts);

    let mut num_send_batch_attempts = 0;
    let mut num_continuous_failed_attempts = 0;

    let initial_wait = ACCOUNT_CREATION_SLEEP_INTERVAL
        .saturating_mul(u32::try_from(max_continuos_failed_attempts).unwrap_or(u32::MAX));
    let updater_cancel = CancellationToken::new();
    let _updater_guard = updater_cancel.clone().drop_guard();
    let start_updater = BlockhashUpdater::spawn(
        rpc_client.clone(),
        rpc_client.commitment(),
        None,
        updater_cancel,
    );
    let Ok(Ok((blockhash_receiver, _updater_task))) = timeout(initial_wait, start_updater).await
    else {
        return created_accounts;
    };

    while created_accounts.len() < num_accounts {
        let num_created_accounts = created_accounts.len();
        if num_continuous_failed_attempts >= max_continuos_failed_attempts {
            error!(
                "Failed to create accounts. num_send_batch_attempts: {num_send_batch_attempts}, \
                 num_created_accounts: {num_created_accounts}.",
            );
            break;
        }

        let (blockhash, _) = *blockhash_receiver.borrow();

        let current_batch_size =
            calculate_batch_size(num_accounts, num_created_accounts, num_send_batch_attempts);
        debug!(
            "current_batch_size: {current_batch_size}, num_created_accounts: \
             {num_created_accounts}, num_continuous_failed_attempts: \
             {num_continuous_failed_attempts}."
        );

        let transaction_batch =
            create_transaction_batch(authorities, blockhash, current_batch_size, balance_lamports);
        let newly_created_accounts = send_transaction_batch(rpc_client, transaction_batch).await;
        num_continuous_failed_attempts = if newly_created_accounts.is_empty() {
            num_continuous_failed_attempts + 1
        } else {
            0
        };
        created_accounts.extend(newly_created_accounts);

        num_send_batch_attempts += 1;
        sleep(ACCOUNT_CREATION_SLEEP_INTERVAL).await;
    }
    created_accounts
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        async_trait::async_trait,
        solana_keypair::Keypair,
        solana_rpc_client::{
            mock_sender::MockSender,
            rpc_client::RpcClientConfig,
            rpc_sender::{RpcSender, RpcTransportStats},
        },
        solana_rpc_client_api::request::RpcRequest,
        std::{
            collections::HashMap,
            sync::{
                Arc, Mutex,
                atomic::{AtomicUsize, Ordering},
            },
        },
    };

    /// RpcSender that distributes transactions over MockSenders to model
    /// different RPC conditions on testnet.
    struct MultiMockSender {
        mock_senders: Vec<MockSender>,
        next_send_index: AtomicUsize,
        signature_senders: Mutex<HashMap<String, usize>>,
    }

    impl MultiMockSender {
        fn new(mock_senders: Vec<MockSender>) -> Self {
            Self {
                mock_senders,
                next_send_index: AtomicUsize::new(0),
                signature_senders: Mutex::new(HashMap::new()),
            }
        }

        fn get_next_send_index(&self) -> usize {
            self.next_send_index.fetch_add(1, Ordering::Relaxed) % self.mock_senders.len()
        }

        fn get_status_index(&self, params: &serde_json::Value) -> Option<usize> {
            let signature = params.as_array()?.first()?.as_array()?.first()?.as_str()?;
            self.signature_senders
                .lock()
                .unwrap()
                .get(signature)
                .copied()
        }
    }

    #[async_trait]
    impl RpcSender for MultiMockSender {
        fn get_transport_stats(&self) -> RpcTransportStats {
            RpcTransportStats::default()
        }

        async fn send(
            &self,
            request: RpcRequest,
            params: serde_json::Value,
        ) -> solana_rpc_client_api::client_error::Result<serde_json::Value> {
            if request == RpcRequest::SendTransaction {
                let index = self.get_next_send_index();
                let result = self.mock_senders[index].send(request, params).await;
                if let Ok(serde_json::Value::String(signature)) = &result {
                    self.signature_senders
                        .lock()
                        .unwrap()
                        .insert(signature.clone(), index);
                }
                return result;
            }

            if request == RpcRequest::GetSignatureStatuses
                && let Some(index) = self.get_status_index(&params)
            {
                return self.mock_senders[index].send(request, params).await;
            }

            self.mock_senders[0].send(request, params).await
        }

        fn url(&self) -> String {
            self.mock_senders[0].url()
        }
    }

    fn create_mock_rpc_client(urls: &[&str]) -> RpcClient {
        let mock_senders = urls.iter().map(MockSender::new).collect();
        let sender = MultiMockSender::new(mock_senders);
        RpcClient::new_sender(sender, RpcClientConfig::default())
    }

    /// Test that `create_accounts` creates required number of accounts if rpc requests
    /// always succeeds.
    #[tokio::test]
    async fn test_create_accounts_rpc_always_succeeds() {
        let rpc_client = Arc::new(RpcClient::new_mock("succeeds".to_string()));

        let accounts = create_accounts(&rpc_client, &[Keypair::new()], 128, 1, 10).await;

        assert_eq!(accounts.len(), 128);
    }

    /// Test that if rpc always fails, `create_accounts` returns correct error.
    #[tokio::test]
    async fn test_create_accounts_rpc_always_fails() {
        let rpc_client = Arc::new(RpcClient::new_mock("fails".to_string()));

        let accounts = create_accounts(&rpc_client, &[Keypair::new()], 128, 1, 10).await;

        assert_eq!(accounts.len(), 0);
    }

    #[tokio::test]
    async fn test_txn_size_within_txn_limit() {
        let rpc = Arc::new(RpcClient::new_mock("succeeds".to_string()));
        let blockhash = rpc.get_latest_blockhash().await.unwrap();

        let current_batch_size = MAX_CREATE_ACC_IX_PER_TX + 1;
        let authorities = [Keypair::new()];
        let balance_lamports = 10;
        let txn = create_transaction_batch(
            &authorities,
            blockhash,
            current_batch_size,
            balance_lamports,
        );

        assert!(
            !txn.is_empty(),
            "expected at least one transaction in the generated batch"
        );

        // Legacy packets are capped at 1232 bytes; `serialized_size` bounds the wire size for
        // these `VersionedTransaction` values.
        const SOLANA_TXN_MAX_BYTES: usize = 1232;

        for (i, account_creation_transaction) in txn.iter().enumerate() {
            let txn_size = wincode::serialized_size(&account_creation_transaction.transaction)
                .expect("transaction should be wincode-serializable")
                as usize;
            assert!(
                txn_size <= SOLANA_TXN_MAX_BYTES,
                "transaction[{i}] serialized size {txn_size} exceeds Solana limit \
                 {SOLANA_TXN_MAX_BYTES}"
            );

            match rpc
                .simulate_transaction(&account_creation_transaction.transaction)
                .await
            {
                Ok(result) => {
                    if let Some(err) = result.value.err {
                        error!(
                            "simulate_transaction failed for transaction[{i}]: {err:?}, logs={:?}",
                            result.value.logs
                        );
                    }
                }
                Err(err) => {
                    error!("simulate_transaction RPC error for transaction[{i}]: {err:?}");
                }
            }
        }
    }

    /// Test that if only send transaction rpc call always fails, `create_accounts` returns correct error.
    /// This is situation modeled with "malicious" mock which returns wrong signature for sendTransaction call,
    /// while other rpc calls are successful.
    #[tokio::test]
    async fn test_create_accounts_rpc_send_fails() {
        let rpc_client = Arc::new(RpcClient::new_mock("malicious".to_string()));

        let accounts = create_accounts(&rpc_client, &[Keypair::new()], 1, 1, 10).await;

        assert_eq!(accounts.len(), 0);
    }

    /// Tests that `create_accounts` can handle RPC errors correctly.
    /// Combines a successful RPC endpoint with endpoint that always fails.
    #[tokio::test]
    async fn test_create_accounts_half_rpc_succeeds() {
        let rpc_client = Arc::new(create_mock_rpc_client(&["succeeds", "fails"]));

        let accounts = create_accounts(&rpc_client, &[Keypair::new()], 12, 1, 10).await;

        assert_eq!(accounts.len(), 12);
    }

    /// Tests that `create_accounts` handles transaction errors correctly.
    /// Combines a successful RPC endpoint with endpoints where the `getSignatureStatuses` RPC call returns different transaction errors.
    #[tokio::test]
    async fn test_create_accounts_transaction_errors() {
        let rpc_client = Arc::new(create_mock_rpc_client(&[
            "succeeds",
            "succeeds",
            "succeeds",
            "account_in_use",
            "instruction_error",
            "sig_not_found",
        ]));

        let accounts = create_accounts(&rpc_client, &[Keypair::new()], 121, 1, 10).await;

        assert_eq!(accounts.len(), 121);
    }
}
