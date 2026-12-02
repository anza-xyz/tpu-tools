//! Account file helpers for TPU tools.
//!
//! Account files store payer keypairs that can be reused between benchmark
//! runs, avoiding repeated account creation on public clusters.
use {
    crate::{
        accounts_creator::{
            AccountsCreator, Error as AccountsCreatorError, Transport, create_tpu_transport,
        },
        cli::{AccountCreationTransport, LeaderTracker, WriteAccounts},
    },
    log::error,
    serde::{Deserialize, Serialize},
    solana_keypair::Keypair,
    solana_rpc_client::nonblocking::rpc_client::RpcClient,
    solana_rpc_client_api::client_error::Error as RpcClientError,
    solana_signer::Signer,
    std::{fs::File, io::Write, net::SocketAddr, path::PathBuf, sync::Arc},
    thiserror::Error,
    tokio_util::sync::CancellationToken,
};

#[derive(Debug, Error)]
pub enum Error {
    /// Payer account creation failed.
    #[error(transparent)]
    AccountsCreatorError(#[from] AccountsCreatorError),

    /// A keypair file could not be read.
    #[error("Failed to read keypair file")]
    KeypairReadFailure,

    /// Created or loaded payer accounts did not match the requested count or
    /// balance.
    #[error("Accounts validation failed")]
    AccountsValidationFailure,

    /// The requested validator identity was not found among staked nodes.
    #[error("Could not find validator identity among staked nodes")]
    FindValidatorIdentityFailure,

    /// RPC client request failed.
    #[error(transparent)]
    RpcClientError(#[from] RpcClientError),
}

/// Payer accounts used by TPU tools.
///
/// Multiple payers are used so generated transactions can rotate accounts and
/// reduce account-in-use conflicts.
#[derive(Default, Debug, PartialEq)]
pub struct AccountsFile {
    /// Accounts used to pay for transactions.
    /// Many are used to avoid introducing dependencies between transactions.
    pub payers: Vec<Keypair>,
}

/// Reads payer accounts from a JSON account file.
///
/// The file format matches the JSON produced by [`write_accounts_file`].
/// This function panics with path and parse context if the file cannot be read
/// or decoded.
pub fn read_accounts_file(path: PathBuf) -> AccountsFile {
    let file_content = std::fs::read_to_string(&path).unwrap_or_else(|err| {
        panic!("Failed to read the accounts file.\nPath: {path:?}\nError: {err}")
    });
    serde_json::from_str::<AccountsFileRaw>(&file_content)
        .unwrap_or_else(|err| {
            panic!(
                "Failed to parse accounts file.\nPath: {path:?}\nError: \
                 {err}\nContent:\n{file_content}"
            )
        })
        .into()
}

/// Writes payer accounts to a JSON account file.
///
/// This function panics with path context if the file cannot be created or
/// written.
pub fn write_accounts_file(path: PathBuf, accounts: AccountsFile) {
    let accounts_file_raw: AccountsFileRaw = accounts.into();
    let file_content = serde_json::to_string(&accounts_file_raw)
        .unwrap_or_else(|err| panic!("Failed to serialize the accounts file.\nError: {err}"));
    let mut file = File::create(path.clone())
        .unwrap_or_else(|err| panic!("Failed to create a file.\nPath: {path:?}\nError: {err}"));

    file.write_all(file_content.as_bytes())
        .unwrap_or_else(|err| {
            panic!(
                "Failed to write the accounts file.\nPath: {path:?}\nError: \
                 {err}\nContent:\n{file_content}"
            )
        });
}

/// Creates payer accounts for a single run without saving them.
///
/// When `validate_accounts` is true, the created payer count and balances are
/// checked through RPC before returning.
pub async fn create_ephemeral_accounts(
    rpc_client: Arc<RpcClient>,
    authority: Keypair,
    num_payers: usize,
    payers_account_balance_lamports: u64,
    validate_accounts: bool,
    transport: Transport,
) -> Result<AccountsFile, Error> {
    let accounts_creator = AccountsCreator::new(
        rpc_client.clone(),
        authority,
        num_payers,
        payers_account_balance_lamports,
        transport,
    );
    let accounts = accounts_creator.create().await?;
    if validate_accounts
        && !validate_payers(
            &accounts,
            rpc_client,
            num_payers,
            payers_account_balance_lamports,
        )
        .await?
    {
        return Err(Error::AccountsValidationFailure);
    }

    Ok(accounts)
}

/// Creates payer accounts and persists them to an account file.
///
/// This is useful for public clusters where repeated account creation is slow
/// or expensive.
pub async fn create_file_persisted_accounts(
    rpc_client: Arc<RpcClient>,
    authority: Keypair,
    accounts_file: PathBuf,
    num_payers: usize,
    payers_account_balance: u64,
    validate_accounts: bool,
    transport: Transport,
) -> Result<(), Error> {
    let accounts = create_ephemeral_accounts(
        rpc_client,
        authority,
        num_payers,
        payers_account_balance,
        validate_accounts,
        transport,
    )
    .await?;

    write_accounts_file(accounts_file, accounts);

    Ok(())
}

/// Creates and persists accounts, owning any leader service needed for TPU delivery.
pub async fn write_accounts(
    rpc_client: Arc<RpcClient>,
    websocket_url: String,
    authority: Keypair,
    options: WriteAccounts,
    validate_accounts: bool,
    cancel: CancellationToken,
) -> Result<(), Error> {
    options.warn_ignored_tpu_options();
    let transport = match options.account_params.account_creation_transport {
        AccountCreationTransport::Tpu => {
            create_tpu_transport(
                rpc_client.clone(),
                websocket_url,
                options
                    .leader_tracker
                    .unwrap_or(LeaderTracker::WsLeaderTracker),
                options.bind.unwrap_or(SocketAddr::from(([0, 0, 0, 0], 0))),
                options.staked_identity_file,
                2,
                16,
                cancel,
            )
            .await?
        }
        AccountCreationTransport::Rpc => Transport::Rpc,
    };

    create_file_persisted_accounts(
        rpc_client,
        authority,
        options.accounts_file,
        options.account_params.num_payers,
        options.account_params.payer_account_balance,
        validate_accounts,
        transport,
    )
    .await
}

async fn validate_payers(
    AccountsFile { payers, .. }: &AccountsFile,
    rpc_client: Arc<RpcClient>,
    desired_num: usize,
    desired_balance_lamports: u64,
) -> Result<bool, Error> {
    if payers.len() < desired_num {
        error!(
            "Insufficient number of payers {}, while expected {}",
            payers.len(),
            desired_num
        );
        return Ok(false);
    }
    for payer in payers {
        let balance_lamports: u64 = rpc_client.get_balance(&payer.pubkey()).await?;
        if balance_lamports < desired_balance_lamports {
            error!(
                "Insufficient balance {} lamports for account {}.",
                balance_lamports,
                payer.pubkey()
            );
            return Ok(false);
        }
    }
    Ok(true)
}

impl From<AccountsFileRaw> for AccountsFile {
    fn from(AccountsFileRaw { payers }: AccountsFileRaw) -> Self {
        let payers = payers.into_iter().map(Into::into).collect();
        Self { payers }
    }
}

#[derive(Deserialize, Serialize)]
struct AccountsFileRaw {
    #[serde(default)]
    payers: Vec<KeypairRaw>,
}

impl From<AccountsFile> for AccountsFileRaw {
    fn from(AccountsFile { payers }: AccountsFile) -> Self {
        AccountsFileRaw {
            payers: payers.iter().map(KeypairRaw::from).collect(),
        }
    }
}

#[derive(Deserialize, Serialize)]
struct KeypairRaw {
    #[serde(rename = "publicKey")]
    pub _pubkey: String,
    #[serde(rename = "secretKey")]
    pub secret_key: Vec<u8>,
}

impl From<KeypairRaw> for Keypair {
    fn from(raw: KeypairRaw) -> Self {
        assert_eq!(raw.secret_key.len(), 64);
        Self::new_from_array(raw.secret_key[..32].try_into().unwrap())
    }
}

impl From<&Keypair> for KeypairRaw {
    fn from(keypair: &Keypair) -> Self {
        Self {
            _pubkey: keypair.pubkey().to_string(),
            secret_key: keypair.to_bytes().to_vec(),
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*, solana_rpc_client_api::request::RpcRequest, solana_signer::Signer,
        std::collections::HashMap,
    };

    #[tokio::test]
    async fn test_create_ephemeral_accounts_with_rpc() {
        let mocks = HashMap::from([(
            RpcRequest::GetBalance,
            serde_json::json!({
                "context": { "slot": 1 },
                "value": 1_000_000_000,
            }),
        )]);
        let rpc_client = Arc::new(RpcClient::new_mock_with_mocks(
            "succeeds".to_string(),
            mocks,
        ));
        let accounts =
            create_ephemeral_accounts(rpc_client, Keypair::new(), 2, 1, true, Transport::Rpc)
                .await
                .unwrap();

        assert_eq!(accounts.payers.len(), 2);
        assert_ne!(accounts.payers[0].pubkey(), accounts.payers[1].pubkey());
    }

    async fn cancelled_transport() -> Transport {
        let cancel = CancellationToken::new();
        cancel.cancel();
        create_tpu_transport(
            Arc::new(RpcClient::new_mock("fails".to_string())),
            "ws://127.0.0.1:8900".to_string(),
            LeaderTracker::PinnedLeaderTracker {
                address: "127.0.0.1:9".parse().unwrap(),
            },
            "127.0.0.1:0".parse().unwrap(),
            None,
            1,
            1,
            cancel,
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn test_cancelled_tpu_creation_fails_before_funding_or_validation() {
        let rpc_client = Arc::new(RpcClient::new_mock("fails".to_string()));
        let result = create_ephemeral_accounts(
            rpc_client,
            Keypair::new(),
            2,
            1,
            true,
            cancelled_transport().await,
        )
        .await;

        assert!(matches!(
            result,
            Err(Error::AccountsCreatorError(
                AccountsCreatorError::CreateAccountFailure
            ))
        ));
    }

    #[tokio::test]
    async fn test_cancelled_tpu_creation_does_not_write_accounts_file() {
        let rpc_client = Arc::new(RpcClient::new_mock("fails".to_string()));
        let authority = Keypair::new();
        let accounts_file = std::env::temp_dir().join(format!(
            "cancelled-tpu-accounts-{}.json",
            authority.pubkey()
        ));
        let result = create_file_persisted_accounts(
            rpc_client,
            authority,
            accounts_file.clone(),
            2,
            1,
            true,
            cancelled_transport().await,
        )
        .await;

        assert!(matches!(
            result,
            Err(Error::AccountsCreatorError(
                AccountsCreatorError::CreateAccountFailure
            ))
        ));
        assert!(!accounts_file.exists());
    }

    #[tokio::test]
    async fn test_rpc_write_ignores_tpu_identity_and_leader_tracker() {
        let socket =
            solana_net_utils::sockets::bind_to(std::net::Ipv4Addr::LOCALHOST.into(), 0).unwrap();
        let address = socket.local_addr().unwrap();
        let authority = Keypair::new();
        let path = std::env::temp_dir().join(format!("rpc-accounts-{}.json", authority.pubkey()));
        let mocks = HashMap::from([(
            RpcRequest::GetBalance,
            serde_json::json!({"context": {"slot": 1}, "value": 1_000_000_000}),
        )]);
        let rpc = Arc::new(RpcClient::new_mock_with_mocks(
            "succeeds".to_string(),
            mocks,
        ));
        write_accounts(
            rpc,
            "not-a-websocket-url".to_string(),
            authority,
            WriteAccounts {
                accounts_file: path.clone(),
                account_params: crate::cli::AccountParams {
                    num_payers: 2,
                    payer_account_balance: 1,
                    account_creation_transport: AccountCreationTransport::Rpc,
                },
                bind: Some(address),
                staked_identity_file: Some(path.with_extension("missing-identity")),
                leader_tracker: Some(LeaderTracker::CustomLeaderTracker {
                    bind_address: address,
                }),
            },
            true,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(read_accounts_file(path.clone()).payers.len(), 2);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn test_deserialize_full_accounts_file() {
        let keypair = Keypair::new();
        let pubkey = keypair.pubkey().to_string();
        let secretkey: Vec<u8> = keypair.to_bytes().to_vec();
        let json_data = serde_json::json!({
            "payers": [
                {
                    "publicKey": pubkey,
                    "secretKey": secretkey,
                },
                {
                    "publicKey": pubkey,
                    "secretKey": secretkey,
                },
            ],
        })
        .to_string();

        let accounts = serde_json::from_str::<AccountsFileRaw>(&json_data)
            .expect("The test json should be properly formatted.");
        let actual = AccountsFile::from(accounts);
        assert_eq!(
            actual,
            AccountsFile {
                payers: vec![keypair.insecure_clone(), keypair.insecure_clone()],
            }
        );
    }

    #[tokio::test]
    async fn test_validate_payers_checks_lamports_balance() {
        let rpc_client = Arc::new(RpcClient::new_mock("succeeds".to_string()));
        let accounts = AccountsFile {
            payers: vec![Keypair::new()],
        };

        // Mock RPC returns a balance of 50 lamports. A desired balance above the
        // actual must fail validation; equal to it must pass.
        assert!(
            !validate_payers(&accounts, rpc_client.clone(), 1, 100)
                .await
                .unwrap(),
            "payer with 50 lamports must fail a 100 lamports balance check"
        );
        assert!(
            validate_payers(&accounts, rpc_client.clone(), 1, 50)
                .await
                .unwrap(),
            "payer with 50 lamports must pass a 50 lamports balance check"
        );
    }

    #[test]
    fn test_serialize_full_accounts_file() {
        let keypair = Keypair::new();
        let pubkey = keypair.pubkey().to_string();
        let secretkey = format!("{:?}", keypair.to_bytes());
        let expected = AccountsFile {
            payers: vec![keypair.insecure_clone(), keypair.insecure_clone()],
        };

        let accounts_file_raw: AccountsFileRaw = expected.into();
        let actual_json_data = serde_json::to_string(&accounts_file_raw).unwrap();

        // we cannot use json! macro because it doesn't guarantee the order of fields.
        let mut json_data = format!(
            r#"
        {{
            "payers": [
                {{
                    "publicKey": "{pubkey}",
                    "secretKey": {secretkey}
                }},
                {{
                    "publicKey": "{pubkey}",
                    "secretKey": {secretkey}
                }}
            ]
        }}
        "#
        );
        json_data.retain(|c| !c.is_ascii_whitespace());

        assert_eq!(actual_json_data, json_data);
    }
}
