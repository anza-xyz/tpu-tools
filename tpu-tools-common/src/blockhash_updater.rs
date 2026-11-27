//! Background blockhash refresh for transaction generators.
//!
//! The updater polls RPC for the latest blockhash and sends changes through a
//! [`tokio::sync::watch`] channel.

use {
    log::*,
    solana_commitment_config::CommitmentConfig,
    solana_hash::Hash,
    solana_rpc_client::nonblocking::rpc_client::RpcClient,
    std::sync::Arc,
    thiserror::Error,
    tokio::{
        sync::watch,
        task::JoinHandle,
        time::{self, Duration, Instant},
    },
    tokio_util::sync::CancellationToken,
};

/// Config was introduced for test purposes.
#[derive(Clone, Copy, Debug)]
struct BlockhashUpdaterConfig {
    /// How often request the new blockhash.
    update_interval: Duration,
    /// If we fail to update blockhash for this period of time, we give up and report error.
    stuck_interval: Duration,
    /// When start to report warnings about blockhash not updating.
    not_updating_interval: Duration,
    /// How often to report blockhash errors if any.
    error_report_interval: Duration,
}

impl Default for BlockhashUpdaterConfig {
    fn default() -> Self {
        Self {
            update_interval: Duration::from_secs(1),
            stuck_interval: Duration::from_secs(120),
            not_updating_interval: Duration::from_secs(30),
            error_report_interval: Duration::from_secs(1),
        }
    }
}

#[derive(Error, Debug, PartialEq, Eq, Clone, Copy)]
pub enum BlockhashUpdaterError {
    #[error("Blockhash updater startup was cancelled.")]
    StartupCancelled,

    /// The blockhash did not change within the configured stuck interval.
    #[error("Blockhash is stuck.")]
    BlockhashStuck,
}

/// Publishes `(blockhash, last_valid_block_height)` from each changed RPC result.
///
/// The updater exits when all receivers for the watch channel have been
/// dropped, or returns [`BlockhashUpdaterError::BlockhashStuck`] if RPC keeps
/// failing or returns the same blockhash for too long.
pub struct BlockhashUpdater {
    rpc_client: Arc<RpcClient>,
    commitment: CommitmentConfig,
    sender: watch::Sender<(Hash, u64)>,
    config: BlockhashUpdaterConfig,
}

impl BlockhashUpdater {
    /// Polls for blockhashes at the requested commitment.
    pub fn new(
        rpc_client: Arc<RpcClient>,
        commitment: CommitmentConfig,
        sender: watch::Sender<(Hash, u64)>,
    ) -> Self {
        Self {
            rpc_client,
            commitment,
            sender,
            config: BlockhashUpdaterConfig::default(),
        }
    }

    /// Fetches the first non-default blockhash, then starts the refresh task.
    /// Cancellation before the first blockhash returns [`BlockhashUpdaterError::StartupCancelled`].
    /// After startup the same token stops the refresh task. Callers can set a separate startup timeout.
    pub(crate) async fn spawn(
        rpc_client: Arc<RpcClient>,
        commitment: CommitmentConfig,
        update_interval: Option<Duration>,
        cancel: CancellationToken,
    ) -> Result<(watch::Receiver<(Hash, u64)>, JoinHandle<()>), BlockhashUpdaterError> {
        let fetch_initial_blockhash = async {
            let mut retry_delay = Duration::from_millis(50);
            loop {
                if let Ok(new_blockhash) = rpc_client
                    .get_latest_blockhash_with_commitment(commitment)
                    .await
                    && new_blockhash.0 != Hash::default()
                {
                    break new_blockhash;
                }
                time::sleep(retry_delay).await;
                retry_delay = retry_delay.saturating_mul(2).min(Duration::from_secs(1));
            }
        };
        let initial_blockhash = cancel
            .run_until_cancelled(fetch_initial_blockhash)
            .await
            .ok_or(BlockhashUpdaterError::StartupCancelled)?;
        let (sender, receiver) = watch::channel(initial_blockhash);
        let mut updater = Self::new(rpc_client, commitment, sender);
        if let Some(interval) = update_interval {
            updater.config.update_interval = interval;
        }
        let task = tokio::spawn(async move {
            if let Some(Err(err)) = cancel.run_until_cancelled(updater.run()).await {
                warn!("Blockhash updater stopped: {err}");
            }
        });
        Ok((receiver, task))
    }

    /// Runs the updater until the watch channel is closed or the blockhash is
    /// considered stuck.
    pub async fn run(self) -> Result<(), BlockhashUpdaterError> {
        let mut last_update = *self.sender.borrow();
        let mut blockhash_last_updated = Instant::now();
        let mut last_error_log = Instant::now();
        let mut interval = time::interval(self.config.update_interval);
        loop {
            interval.tick().await;
            if self.sender.is_closed() {
                break;
            }

            if let Ok(new_blockhash) = self
                .rpc_client
                .get_latest_blockhash_with_commitment(self.commitment)
                .await
                && new_blockhash != last_update
            {
                if new_blockhash.0 != last_update.0 {
                    blockhash_last_updated = Instant::now();
                }
                if self.sender.send(new_blockhash).is_err() {
                    break;
                }
                last_update = new_blockhash;
            }
            if blockhash_last_updated.elapsed() > self.config.stuck_interval {
                return Err(BlockhashUpdaterError::BlockhashStuck);
            } else if blockhash_last_updated.elapsed() > self.config.not_updating_interval
                && last_error_log.elapsed() >= self.config.error_report_interval
            {
                last_error_log = Instant::now();
                let last_updated_s = blockhash_last_updated.elapsed().as_secs();
                warn!("Blockhash is not updating for {last_updated_s} s.");
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        serde_json::{self, json},
        solana_rpc_client::mock_sender::PUBKEY,
        solana_rpc_client_api::{
            request::RpcRequest,
            response::{Response, RpcBlockhash, RpcResponseContext},
        },
        solana_sha256_hasher::hash,
        std::collections::HashMap,
        tokio::{sync::watch, task, time::sleep},
    };

    // Lower than default values to avoid long running unit tests.
    fn test_config() -> BlockhashUpdaterConfig {
        BlockhashUpdaterConfig {
            update_interval: Duration::from_millis(200),
            stuck_interval: Duration::from_millis(600),
            not_updating_interval: Duration::from_millis(300),
            error_report_interval: Duration::from_millis(1000),
        }
    }

    fn test_updater(
        rpc_client: Arc<RpcClient>,
        sender: watch::Sender<(Hash, u64)>,
        config: BlockhashUpdaterConfig,
    ) -> BlockhashUpdater {
        BlockhashUpdater {
            config,
            ..BlockhashUpdater::new(rpc_client, CommitmentConfig::finalized(), sender)
        }
    }

    #[tokio::test]
    async fn cancellation_stops_startup_and_refresh() {
        let cancel = CancellationToken::new();
        let start = BlockhashUpdater::spawn(
            Arc::new(RpcClient::new_mock("fails".to_string())),
            CommitmentConfig::finalized(),
            None,
            cancel.clone(),
        );
        tokio::pin!(start);
        assert!(
            time::timeout(Duration::from_millis(1), &mut start)
                .await
                .is_err()
        );
        cancel.cancel();
        assert_eq!(
            time::timeout(Duration::from_secs(1), start)
                .await
                .unwrap()
                .unwrap_err(),
            BlockhashUpdaterError::StartupCancelled
        );

        let cancel = CancellationToken::new();
        let (receiver, task) = BlockhashUpdater::spawn(
            Arc::new(RpcClient::new_mock("succeeds".to_string())),
            CommitmentConfig::finalized(),
            Some(Duration::from_secs(60)),
            cancel.clone(),
        )
        .await
        .unwrap();
        cancel.cancel();
        time::timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap();
        assert!(receiver.has_changed().is_err());
    }

    #[tokio::test]
    async fn test_blockhash_updates_successfully() {
        let rpc_blockhash = hash(&[1u8]);
        let mut mocks = HashMap::new();
        mocks.insert(
            RpcRequest::GetLatestBlockhash,
            json!(Response {
                context: RpcResponseContext {
                    slot: 1,
                    api_version: None
                },
                value: json!(RpcBlockhash {
                    blockhash: rpc_blockhash.to_string(),
                    last_valid_block_height: 42,
                }),
            }),
        );
        let rpc_client = Arc::new(RpcClient::new_mock_with_mocks("".to_string(), mocks));
        let (sender, receiver) = watch::channel((Hash::default(), 0));
        let updater_config = test_config();
        let updater = test_updater(rpc_client, sender, updater_config);
        let handle = task::spawn(async move { updater.run().await });
        // sleep to let updater task entering the update loop.
        sleep(updater_config.update_interval / 2).await;
        let blockhash = *receiver.borrow();
        assert_eq!(blockhash, (rpc_blockhash, 42));
        drop(receiver);
        let result = handle.await.expect("task should not panic.");
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn publishes_last_valid_block_height_with_hash() {
        let hash = Hash::new_unique();
        let mocks = [42, 43]
            .into_iter()
            .map(|height| {
                (
                    RpcRequest::GetLatestBlockhash,
                    json!({
                        "context": { "slot": 1 },
                        "value": { "blockhash": hash.to_string(), "lastValidBlockHeight": height },
                    }),
                )
            })
            .collect();
        let rpc_client = Arc::new(RpcClient::new_mock_with_mocks_map("succeeds", mocks));
        let (sender, mut receiver) = watch::channel((Hash::default(), 0));
        let updater = test_updater(rpc_client, sender, test_config());
        let handle = task::spawn(updater.run());
        for expected_height in [42, 43] {
            time::timeout(Duration::from_secs(2), receiver.changed())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(*receiver.borrow_and_update(), (hash, expected_height));
        }
        drop(receiver);
        assert_eq!(handle.await.unwrap(), Ok(()));
    }

    #[tokio::test]
    async fn test_blockhash_updates_stuck() {
        let rpc_client = Arc::new(RpcClient::new_mock("fails".to_string()));
        let (sender, receiver) = watch::channel((Hash::default(), 0));
        let updater = test_updater(rpc_client, sender, test_config());
        let handle = task::spawn(async move { updater.run().await });
        assert_eq!(*receiver.borrow(), (Hash::default(), 0));
        let err = handle.await.expect("task should not panic.");
        assert_eq!(err, Err(BlockhashUpdaterError::BlockhashStuck));
    }

    #[tokio::test]
    async fn test_blockhash_updates_stuck_recover() {
        // MockRpcClient will first return specified response and later will always send
        // the same PUBKEY hash.
        let expected_blockhash: Hash = PUBKEY.parse().unwrap();
        let mut mocks = HashMap::new();
        mocks.insert(
            RpcRequest::GetLatestBlockhash,
            json!(Response {
                context: RpcResponseContext {
                    slot: 1,
                    api_version: None
                },
                value: serde_json::value::Value::Null,
            }),
        );
        let rpc_client = Arc::new(RpcClient::new_mock_with_mocks("".to_string(), mocks));
        let (sender, receiver) = watch::channel((Hash::default(), 0));
        let updater_config = test_config();
        let updater = test_updater(rpc_client, sender, updater_config);
        let handle = task::spawn(async move { updater.run().await });
        // sleep to let updater task entering the update loop.
        sleep(updater_config.update_interval / 2).await;
        let blockhash = *receiver.borrow();
        assert_eq!(
            (Hash::default(), 0),
            blockhash,
            "Cannot update blockhash because rpc_client returns Null."
        );

        sleep(updater_config.update_interval).await;
        let blockhash = *receiver.borrow();
        assert_eq!(expected_blockhash, blockhash.0);
        drop(receiver);
        let result = handle.await.expect("task should not panic.");
        assert!(result.is_ok());
    }
}
