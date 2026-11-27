use {
    crate::priority_fee::PriorityFeeMode,
    clap::{Args, Parser, Subcommand, crate_description, crate_name, crate_version, value_parser},
    solana_clap_v3_utils::{
        input_parsers::parse_url_or_moniker, input_validators::normalize_to_url_if_moniker,
    },
    solana_commitment_config::CommitmentConfig,
    solana_pubkey::Pubkey,
    solana_tpu_tools_common::cli::{
        AccountParams, DeleteAccounts, LeaderTracker, ReadAccounts, WriteAccounts,
    },
    std::{
        net::SocketAddr,
        num::{NonZeroU64, NonZeroUsize},
        path::PathBuf,
    },
    tokio::time::Duration,
};

fn parse_and_normalize_url(addr: &str) -> Result<String, String> {
    match parse_url_or_moniker(addr) {
        Ok(parsed) => Ok(normalize_to_url_if_moniker(&parsed)),
        Err(e) => Err(format!("Invalid URL or moniker: {e}")),
    }
}

fn parse_endpoint_config(config: &str) -> Result<EndpointConfig, String> {
    let (bind, staked_identity_file) = config
        .split_once(',')
        .map_or((config, None), |(bind, keypair)| (bind, Some(keypair)));
    let bind = bind
        .parse::<SocketAddr>()
        .map_err(|err| format!("Invalid endpoint bind address: {err}"))?;
    let staked_identity_file = staked_identity_file
        .filter(|path| !path.is_empty())
        .map(PathBuf::from);
    Ok(EndpointConfig {
        bind,
        staked_identity_file,
    })
}

#[derive(Parser, Debug, PartialEq)]
#[clap(name = crate_name!(),
    version = crate_version!(),
    about = crate_description!(),
    rename_all = "kebab-case"
)]
pub struct ClientCliParameters {
    #[clap(
        long = "url",
        short = 'u',
        value_parser = parse_and_normalize_url,
        help = "URL for Solana's JSON RPC or moniker (or their first letter):\n\
        [mainnet-beta, testnet, devnet, localhost]"
    )]
    pub json_rpc_url: String,

    #[clap(
        long,
        default_value = "confirmed",
        value_parser = value_parser!(CommitmentConfig),
        help = "Block commitment config for getting latest blockhash.\n\
        [possible values: processed, confirmed, finalized]"
    )]
    pub commitment_config: CommitmentConfig,

    // Cannot use value_parser to read keypair file because Keypair is not Clone.
    #[clap(
        long,
        help = "Keypair file of authority. If not provided, create a new one.\nIf authority has \
                insufficient funds, client will try airdrop."
    )]
    pub authority: Option<PathBuf>,

    #[clap(
        long,
        help = "Validate the created accounts number, size, balance.\nMight be time consuming, so \
                recommended only for debugging purposes."
    )]
    pub validate_accounts: bool,

    #[clap(
        long,
        hide = true,
        help = "Use the internal mock RpcClient for local stress testing against a mock QUIC \
                server. Intended for testing only."
    )]
    pub mock_rpc: bool,

    #[clap(subcommand)]
    pub command: Command,
}

#[derive(Subcommand, Debug, PartialEq)]
pub enum Command {
    #[clap(about = "Create accounts without saving them and run")]
    Run {
        #[clap(flatten)]
        account_params: AccountParams,

        #[clap(flatten)]
        execution_params: CliExecutionParams,

        #[clap(flatten)]
        transaction_params: TransactionParams,
    },

    #[clap(about = "Read accounts from provided accounts file and run")]
    ReadAccountsRun {
        #[clap(flatten)]
        read_accounts: ReadAccounts,

        #[clap(flatten)]
        execution_params: CliExecutionParams,

        #[clap(flatten)]
        transaction_params: TransactionParams,
    },

    #[clap(about = "Create accounts and save them to a file, skipping the execution")]
    WriteAccounts(WriteAccounts),

    #[clap(about = "Transfer all lamports from account-file payers to a recipient")]
    DeleteAccounts(DeleteAccounts),
}

#[derive(Args, Clone, Debug, PartialEq, Eq)]
#[clap(rename_all = "kebab-case")]
pub struct CliExecutionParams {
    // Cannot use value_parser to read keypair file because Keypair is not Clone.
    #[clap(
        long = "staked-identity-file",
        help = "Validator identity keypair file for staked connection. Spawns one tpu-client-next \
                instance per occurrence. Repeat the same file to get multiple connections under \
                one identity, or use different files for distinct stake allocations. Without this \
                flag a single unstaked instance is used."
    )]
    pub staked_identity_files: Vec<PathBuf>,

    /// Address to bind on, default will listen on all available interfaces, 0 that
    /// OS will choose the port.
    #[clap(long, help = "bind", default_value = "0.0.0.0:0")]
    pub bind: SocketAddr,

    #[clap(
        long = "endpoint-config",
        value_parser = parse_endpoint_config,
        conflicts_with_all = ["bind", "staked_identity_files"],
        help = "Endpoint configuration in the form <bind>[,<staked_identity_file>]. Can be \
                repeated to use several endpoints, each with its own optional keypair. Cannot be \
                combined with --bind or --staked-identity-file."
    )]
    pub endpoint_configs: Vec<EndpointConfig>,

    #[clap(
        long,
        value_parser = parse_duration,
        help = "If specified, limits the benchmark execution to the specified duration. May be \
                combined with --num-transactions; whichever limit is reached first stops the run."
    )]
    pub duration: Option<Duration>,

    #[clap(
        long,
        value_parser = value_parser!(NonZeroU64),
        help = "If specified, limits the benchmark to sending this many transactions. May be \
                combined with --duration; whichever limit is reached first stops the run."
    )]
    pub num_transactions: Option<NonZeroU64>,

    #[clap(
        long,
        value_parser = value_parser!(NonZeroU64),
        help = "Optional global target send rate in transactions per second. When set, \
                transaction-bench switches to paced sending."
    )]
    pub target_tps: Option<NonZeroU64>,

    #[clap(
        long,
        value_parser = value_parser!(NonZeroU64),
        help = "Override the QUIC initial congestion window (in bytes) passed to tpu-client-next. \
                Larger values skip TCP-style slow-start at connection startup so that \
                transactions can be sent as fast as possible immediately. Defaults to \
                tpu-client-next's built-in value (128 * PACKET_DATA_SIZE)."
    )]
    pub initial_congestion_window: Option<NonZeroU64>,

    #[clap(
        long,
        default_value_t = 0,
        help = "After the generator finishes, keep the scheduler channels open for up to this \
                many seconds so tpu-client-next's worker queues and quinn send buffers can flush \
                in-flight transactions before teardown. 0 (default) tears down immediately. \
                Recommended when using --num-transactions, which otherwise drops the last \
                in-flight batches."
    )]
    pub drain_seconds: u64,

    #[clap(
        long,
        default_value = "16",
        help = "Max number of connections to keep open."
    )]
    pub num_max_open_connections: NonZeroUsize,

    #[clap(
        long,
        default_value = "8",
        value_parser = value_parser!(NonZeroUsize),
        help = "Size of the workers pull, controls how many transactions batches are generated in \
                parallel."
    )]
    pub workers_pull_size: NonZeroUsize,

    #[clap(
        long,
        default_value_t = 1,
        help = "To how many future leaders the transactions should be sent. The connection fanout \
                is set send_fanout + 1."
    )]
    pub send_fanout: usize,

    #[clap(
        long,
        help = "Sets compute-unit-price (microlamports) for transactions."
    )]
    pub compute_unit_price: Option<u64>,

    #[clap(flatten)]
    pub priority_fee_params: PriorityFeeParams,

    #[clap(subcommand)]
    pub leader_tracker: LeaderTracker,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EndpointConfig {
    pub bind: SocketAddr,
    pub staked_identity_file: Option<PathBuf>,
}

#[derive(Args, Clone, Debug, PartialEq)]
#[clap(rename_all = "kebab-case")]
pub struct TransactionParams {
    #[clap(flatten)]
    pub simple_transfer_tx_params: SimpleTransferTxParams,

    #[clap(flatten)]
    pub padding_params: InstructionPaddingParams,

    #[clap(long, help = "Generate and send transfer transactions in V1 format.")]
    pub use_txv1: bool,

    #[clap(
        long,
        default_value_t = 0.0,
        value_parser = parse_duplicate_fraction,
        help = "Fraction of sent transactions that are byte-identical copies of an already sent \
                transaction, in [0.0, 1.0).\n0.0 (default) sends only unique transactions. 0.5 \
                sends every transaction twice, 0.667 three times.\nDuplicates are cheap to \
                produce, so the send rate (--target-tps) counts them and only the unique remainder \
                is signed."
    )]
    pub duplicate_fraction: f64,
    //TODO(klykov): memo
}

#[derive(Args, Clone, Debug, PartialEq, Eq)]
#[clap(rename_all = "kebab-case")]
pub struct InstructionPaddingParams {
    #[clap(
        long,
        help = "If set, wraps all transfer instructions in the instruction padding program, with \
                the given amount of padding bytes in instruction data."
    )]
    pub instruction_padding_data_size: Option<u32>,

    #[clap(
        long,
        requires = "instruction_padding_data_size",
        help = "Optionally specify the instruction padding program id. Defaults to the SPL \
                instruction padding program."
    )]
    pub instruction_padding_program_id: Option<Pubkey>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstructionPaddingConfig {
    pub program_id: Pubkey,
    pub data_size: u32,
    pub loaded_accounts_data_size_limit: u32,
}

// In case of plain transfer transaction, set loaded account data size to 30 KiB.
// It is large enough yet smaller than 32 KiB page size, so it would cost 0 extra CU.
pub(crate) const TRANSFER_TRANSACTION_LOADED_ACCOUNTS_DATA_SIZE: u32 = 30 * 1024;
// In case of padding program usage, we need to take into account program size too.
const PADDING_PROGRAM_ACCOUNT_DATA_SIZE: u32 = 28 * 1024;

fn get_padded_transaction_loaded_accounts_data_size() -> u32 {
    TRANSFER_TRANSACTION_LOADED_ACCOUNTS_DATA_SIZE + PADDING_PROGRAM_ACCOUNT_DATA_SIZE
}

impl TransactionParams {
    pub fn instruction_padding_config(&self) -> Option<InstructionPaddingConfig> {
        self.padding_params
            .instruction_padding_data_size
            .map(|data_size| InstructionPaddingConfig {
                program_id: self
                    .padding_params
                    .instruction_padding_program_id
                    .unwrap_or(spl_instruction_padding_interface::ID),
                data_size,
                loaded_accounts_data_size_limit: get_padded_transaction_loaded_accounts_data_size(),
            })
    }
}

#[derive(Args, Clone, Debug, PartialEq, Eq)]
#[clap(rename_all = "kebab-case")]
pub struct SimpleTransferTxParams {
    #[clap(
        long = "max-lamports-to-transfer",
        alias = "lamports-to-transfer",
        default_value_t = DEFAULT_MAX_LAMPORTS_TO_TRANSFER,
        value_parser = value_parser!(u64).range(513..),
        help = "Max lamports to transfer in a transfer instruction. For each transfer instruction \
                in a generated batch, select a unique random value from the range [1, this value]\n\
                to provide more entropy for transactions. Defaults to 65536.\n"
    )]
    pub max_lamports_to_transfer: u64,

    #[clap(long, default_value = "600", help = "Transfer transaction CU budget.")]
    pub transfer_tx_cu_budget: u32,

    #[clap(
        long,
        default_value = "1",
        help = "Number of send instructions per transaction."
    )]
    pub num_send_instructions_per_tx: usize,

    #[clap(
        long,
        value_parser = value_parser!(NonZeroUsize),
        help = "Number of transactions per generated batch. Defaults to \
                ceil(target-tps / (500 * number of schedulers)), clamped to 8..=64, \
                or 64 without --target-tps. Worker channel capacity is max(16, 2 * batch size). \
                This also affects the maximum valid --num-conflict-groups value: \
                num-send-instructions-per-tx * tx-batch-size."
    )]
    pub tx_batch_size: Option<NonZeroUsize>,

    #[clap(
        long,
        value_parser = value_parser!(NonZeroUsize),
        help = "Number of unique destination accounts per batch.\n\
                When set, destinations repeat to create account conflicts.\n\
                Lower value = more conflicts. Default: all destinations unique.\n\
                Destinations are reused cyclically across all transfer instructions\n\
                in the batch, so lower values create more account conflicts.\n\
                Must be <= num-send-instructions-per-tx * tx-batch-size."
    )]
    pub num_conflict_groups: Option<NonZeroUsize>,
}

const DEFAULT_MAX_LAMPORTS_TO_TRANSFER: u64 = 65_536;

fn parse_duplicate_fraction(s: &str) -> Result<f64, String> {
    let fraction = s
        .parse::<f64>()
        .map_err(|err| format!("failed to parse duplicate fraction: {err}"))?;
    if !(0.0..1.0).contains(&fraction) {
        return Err(format!(
            "--duplicate-fraction must be in [0.0, 1.0), got {fraction}; 1.0 would require an \
             infinite number of copies per unique transaction"
        ));
    }
    Ok(fraction)
}

fn parse_duration(s: &str) -> Result<Duration, &'static str> {
    s.parse::<u64>()
        .map(Duration::from_secs)
        .map_err(|_| "failed to parse duration")
}

pub fn build_cli_parameters() -> ClientCliParameters {
    ClientCliParameters::parse()
}

/// CLI flags controlling the additional priority fee component. Flattened into [`CliExecutionParams`];
/// convert to a runtime [`PriorityFeeMode`] via [`TryFrom`].
#[derive(Args, Clone, Debug, PartialEq, Eq)]
#[clap(rename_all = "kebab-case")]
pub struct PriorityFeeParams {
    #[clap(
        long,
        default_value_t = 0,
        help = "Max additional priority fee (microlamports) on top of \
                --compute-unit-price.\nRandom mode (default): each tx gets base + \
                rand(0..=N).\nScheduled mode (with --priority-fee-schedule-period-ms): fee cycles \
                0..=N,\nadvancing one step every period. 0 = no additional component.\nWhen > 0 \
                and --compute-unit-price is unset, base defaults to 1."
    )]
    pub random_compute_unit_price_max: u64,

    #[clap(
        long,
        value_parser = value_parser!(NonZeroU64),
        help = "Switch priority fee from random to deterministic scheduled mode.\n\
                The fee ramps linearly from 0 to --random-compute-unit-price-max\n\
                over N milliseconds, then resets and repeats (sawtooth). Both\n\
                endpoints (0 and max) are observed exactly. Requires\n\
                --random-compute-unit-price-max > 0 (no effect otherwise).\n\
                N = 1 is degenerate (no resolvable ramp in a 1 ms window)."
    )]
    pub priority_fee_schedule_period_ms: Option<NonZeroU64>,
}

/// Resolve the parsed CLI args to a [`PriorityFeeMode`], rejecting
/// `--priority-fee-schedule-period-ms` without a positive
/// `--random-compute-unit-price-max` (silent no-op otherwise).
impl TryFrom<&PriorityFeeParams> for PriorityFeeMode {
    type Error = String;

    fn try_from(params: &PriorityFeeParams) -> Result<Self, Self::Error> {
        match (
            params.random_compute_unit_price_max,
            params.priority_fee_schedule_period_ms,
        ) {
            (0, Some(_)) => Err("--priority-fee-schedule-period-ms has no effect when \
                                 --random-compute-unit-price-max is 0; set it to a positive value"
                .to_string()),
            (0, None) => Ok(PriorityFeeMode::None),
            (max, Some(period)) => Ok(PriorityFeeMode::Scheduled {
                max,
                period_ms: period.get(),
            }),
            (max, None) => Ok(PriorityFeeMode::Random { max }),
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        clap::Parser,
        solana_native_token::LAMPORTS_PER_SOL,
        solana_tpu_tools_common::cli::AccountCreationTransport,
        std::net::{IpAddr, Ipv4Addr},
    };

    #[test]
    fn test_account_creation_transport_selection() {
        for transport in ["tpu", "rpc", "invalid"] {
            let mut run_args = vec!["test", "-ul", "run"];
            run_args.extend([
                "--account-creation-transport",
                transport,
                "ws-leader-tracker",
            ]);
            let write_args = vec![
                "test",
                "-ul",
                "write-accounts",
                "--accounts-file",
                "accounts.json",
                "--account-creation-transport",
                transport,
            ];

            for args in [run_args, write_args] {
                let result = ClientCliParameters::try_parse_from(args);
                let expected = match transport {
                    "tpu" => AccountCreationTransport::Tpu,
                    "rpc" => AccountCreationTransport::Rpc,
                    _ => {
                        assert!(result.is_err());
                        continue;
                    }
                };
                let account_params = match result.unwrap().command {
                    Command::Run { account_params, .. } => account_params,
                    Command::WriteAccounts(write_accounts) => write_accounts.account_params,
                    _ => panic!("expected account-creation command"),
                };
                assert_eq!(account_params.account_creation_transport, expected);
            }
        }
    }

    #[test]
    fn test_write_accounts_tpu_options() {
        let trackers = [
            (
                vec!["pinned-leader-tracker", "127.0.0.1:8009"],
                LeaderTracker::PinnedLeaderTracker {
                    address: "127.0.0.1:8009".parse().unwrap(),
                },
            ),
            (vec!["ws-leader-tracker"], LeaderTracker::WsLeaderTracker),
            (
                vec![
                    "yellowstone-leader-tracker",
                    "http://localhost:10000",
                    "token",
                ],
                LeaderTracker::YellowstoneLeaderTracker {
                    url: "http://localhost:10000".to_string(),
                    token: Some("token".to_string()),
                },
            ),
            (
                vec!["custom-leader-tracker", "127.0.0.1:9000"],
                LeaderTracker::CustomLeaderTracker {
                    bind_address: "127.0.0.1:9000".parse().unwrap(),
                },
            ),
        ];
        for (tracker_args, expected_tracker) in trackers {
            let mut args = vec![
                "test",
                "-ul",
                "write-accounts",
                "--accounts-file",
                "accounts.json",
                "--bind",
                "[::1]:0",
                "--staked-identity-file",
                "identity.json",
            ];
            args.extend(tracker_args);
            let parameters = ClientCliParameters::try_parse_from(args).unwrap();
            let Command::WriteAccounts(write_accounts) = parameters.command else {
                panic!("expected write-accounts command");
            };
            assert_eq!(write_accounts.bind, Some("[::1]:0".parse().unwrap()));
            assert_eq!(
                write_accounts.staked_identity_file,
                Some(PathBuf::from("identity.json"))
            );
            assert_eq!(write_accounts.leader_tracker, Some(expected_tracker));
        }
    }

    #[test]
    fn test_write_accounts_rejects_invalid_bind() {
        assert!(
            ClientCliParameters::try_parse_from([
                "test",
                "-ul",
                "write-accounts",
                "--accounts-file",
                "accounts.json",
                "--bind",
                "invalid",
            ])
            .is_err()
        );
    }

    fn get_common_account_params() -> (Vec<&'static str>, AccountParams) {
        (
            vec!["--num-payers", "256", "--payer-account-balance", "1"],
            AccountParams {
                num_payers: 256,
                payer_account_balance: LAMPORTS_PER_SOL,
                account_creation_transport: AccountCreationTransport::Tpu,
            },
        )
    }

    fn get_common_execution_params(keypair_file_name: &str) -> (Vec<&str>, CliExecutionParams) {
        (
            vec![
                "--staked-identity-file",
                keypair_file_name,
                "--duration",
                "120",
                "--send-fanout",
                "2",
                "--compute-unit-price",
                "1000",
                "pinned-leader-tracker",
                "127.0.0.1:8009",
            ],
            CliExecutionParams {
                staked_identity_files: vec![PathBuf::from(&keypair_file_name)],
                bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(0, 0, 0, 0)), 0),
                endpoint_configs: vec![],
                duration: Some(Duration::from_secs(120)),
                num_transactions: None,
                target_tps: None,
                initial_congestion_window: None,
                drain_seconds: 0,
                leader_tracker: LeaderTracker::PinnedLeaderTracker {
                    address: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 8009),
                },
                num_max_open_connections: NonZeroUsize::new(16).unwrap(),
                workers_pull_size: NonZeroUsize::new(8).unwrap(),
                send_fanout: 2,
                compute_unit_price: Some(1000),
                priority_fee_params: PriorityFeeParams {
                    random_compute_unit_price_max: 0,
                    priority_fee_schedule_period_ms: None,
                },
            },
        )
    }

    #[test]
    fn test_run_command() {
        let keypair_file_name = "/home/testUser/masterKey.json";

        let mut args = vec![
            "test",
            "-ul",
            "--authority",
            keypair_file_name,
            "run",
            "--max-lamports-to-transfer",
            "1000",
            "--transfer-tx-cu-budget",
            "600",
        ];
        let (account_args, account_params) = get_common_account_params();
        args.extend(account_args.iter());
        let (exec_args, execution_params) = get_common_execution_params(keypair_file_name);
        args.extend(exec_args.iter());

        let expected_parameters = ClientCliParameters {
            json_rpc_url: "http://localhost:8899".to_string(),
            commitment_config: CommitmentConfig::confirmed(),
            command: Command::Run {
                transaction_params: TransactionParams {
                    simple_transfer_tx_params: SimpleTransferTxParams {
                        max_lamports_to_transfer: 1000,
                        transfer_tx_cu_budget: 600,
                        num_send_instructions_per_tx: 1,
                        tx_batch_size: None,
                        num_conflict_groups: None,
                    },
                    padding_params: InstructionPaddingParams {
                        instruction_padding_data_size: None,
                        instruction_padding_program_id: None,
                    },
                    use_txv1: false,
                    duplicate_fraction: 0.0,
                },
                account_params,
                execution_params,
            },
            authority: Some(PathBuf::from(&keypair_file_name)),
            validate_accounts: false,
            mock_rpc: false,
        };
        let actual = ClientCliParameters::try_parse_from(args).unwrap();

        assert_eq!(actual, expected_parameters);
    }

    #[test]
    fn test_read_accounts_run_command() {
        let keypair_file_name = "/home/testUser/masterKey.json";
        let accounts_file_name = "/home/testUser/accountsFile.json";

        let mut args = vec![
            "test",
            "-ul",
            "--authority",
            keypair_file_name,
            "read-accounts-run",
            "--accounts-file",
            accounts_file_name,
            "--transfer-tx-cu-budget",
            "1000",
            "--num-send-instructions-per-tx",
            "2",
        ];
        let (exec_args, execution_params) = get_common_execution_params(keypair_file_name);
        args.extend(exec_args.iter());

        let expected_parameters = ClientCliParameters {
            json_rpc_url: "http://localhost:8899".to_string(),
            commitment_config: CommitmentConfig::confirmed(),
            command: Command::ReadAccountsRun {
                read_accounts: ReadAccounts {
                    accounts_file: accounts_file_name.into(),
                },

                transaction_params: TransactionParams {
                    simple_transfer_tx_params: SimpleTransferTxParams {
                        max_lamports_to_transfer: DEFAULT_MAX_LAMPORTS_TO_TRANSFER,
                        transfer_tx_cu_budget: 1000,
                        num_send_instructions_per_tx: 2,
                        tx_batch_size: None,
                        num_conflict_groups: None,
                    },
                    padding_params: InstructionPaddingParams {
                        instruction_padding_data_size: None,
                        instruction_padding_program_id: None,
                    },
                    use_txv1: false,
                    duplicate_fraction: 0.0,
                },
                execution_params,
            },
            authority: Some(PathBuf::from(&keypair_file_name)),
            validate_accounts: false,
            mock_rpc: false,
        };
        let cli = ClientCliParameters::try_parse_from(args);
        assert!(cli.is_ok(), "Unexpected error {:?}", cli.err());
        let actual = cli.unwrap();

        assert_eq!(actual, expected_parameters);
    }

    #[test]
    fn test_instruction_padding_config_defaults_program_id() {
        let params = TransactionParams {
            simple_transfer_tx_params: SimpleTransferTxParams {
                max_lamports_to_transfer: DEFAULT_MAX_LAMPORTS_TO_TRANSFER,
                transfer_tx_cu_budget: 600,
                num_send_instructions_per_tx: 1,
                tx_batch_size: None,
                num_conflict_groups: None,
            },
            padding_params: InstructionPaddingParams {
                instruction_padding_data_size: Some(128),
                instruction_padding_program_id: None,
            },
            use_txv1: false,
            duplicate_fraction: 0.0,
        };

        let padding_config = params.instruction_padding_config().unwrap();

        assert_eq!(
            padding_config.program_id,
            spl_instruction_padding_interface::ID
        );
        assert_eq!(padding_config.data_size, 128);
        assert_eq!(padding_config.loaded_accounts_data_size_limit, 58 * 1024);
    }

    #[test]
    fn test_parse_multiple_endpoint_configs() {
        let keypair_file_name = "/home/testUser/masterKey.json";
        let mut args = vec![
            "test",
            "-ul",
            "--authority",
            keypair_file_name,
            "run",
            "--endpoint-config",
            "127.0.0.1:9000,/home/testUser/key1.json",
            "--endpoint-config",
            "127.0.0.1:9001",
            "--lamports-to-transfer",
            "1000",
            "--transfer-tx-cu-budget",
            "600",
        ];
        let (account_args, _account_params) = get_common_account_params();
        args.extend(account_args.iter());
        args.extend([
            "--duration",
            "120",
            "--send-fanout",
            "2",
            "--compute-unit-price",
            "1000",
            "pinned-leader-tracker",
            "127.0.0.1:8009",
        ]);

        let actual = ClientCliParameters::try_parse_from(args).unwrap();
        let Command::Run {
            execution_params, ..
        } = actual.command
        else {
            panic!("expected run command");
        };

        assert_eq!(
            execution_params.endpoint_configs,
            vec![
                EndpointConfig {
                    bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9000),
                    staked_identity_file: Some(PathBuf::from("/home/testUser/key1.json")),
                },
                EndpointConfig {
                    bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9001),
                    staked_identity_file: None,
                },
            ]
        );
    }

    #[test]
    fn test_endpoint_config_conflicts_with_legacy_endpoint_flags() {
        let keypair_file_name = "/home/testUser/masterKey.json";
        let mut base_args = vec![
            "test",
            "-ul",
            "--authority",
            keypair_file_name,
            "run",
            "--endpoint-config",
            "127.0.0.1:9000,/home/testUser/key1.json",
            "--lamports-to-transfer",
            "1000",
            "--transfer-tx-cu-budget",
            "600",
        ];
        let (account_args, _account_params) = get_common_account_params();
        base_args.extend(account_args.iter());
        base_args.extend([
            "--duration",
            "120",
            "--send-fanout",
            "2",
            "--compute-unit-price",
            "1000",
        ]);

        let mut args = base_args.clone();
        args.extend(["--bind", "0.0.0.0:0"]);
        args.extend(["pinned-leader-tracker", "127.0.0.1:8009"]);
        assert!(ClientCliParameters::try_parse_from(args).is_err());

        let mut args = base_args;
        args.extend(["--staked-identity-file", "/home/testUser/key2.json"]);
        args.extend(["pinned-leader-tracker", "127.0.0.1:8009"]);
        assert!(ClientCliParameters::try_parse_from(args).is_err());
    }

    #[test]
    fn test_target_tps_execution_param() {
        let keypair_file_name = "/home/testUser/masterKey.json";

        let mut args = vec![
            "test",
            "-ul",
            "--authority",
            keypair_file_name,
            "run",
            "--max-lamports-to-transfer",
            "1000",
            "--transfer-tx-cu-budget",
            "600",
            "--target-tps",
            "100",
        ];
        let (account_args, account_params) = get_common_account_params();
        args.extend(account_args.iter());
        let (exec_args, mut execution_params) = get_common_execution_params(keypair_file_name);
        args.extend(exec_args.iter());
        execution_params.target_tps = Some(NonZeroU64::new(100).unwrap());

        let actual = ClientCliParameters::try_parse_from(args).unwrap();
        let Command::Run {
            account_params: actual_account_params,
            execution_params: actual_execution_params,
            ..
        } = actual.command
        else {
            panic!("expected run command");
        };

        assert_eq!(actual_account_params, account_params);
        assert_eq!(actual_execution_params, execution_params);
    }

    #[test]
    fn test_use_txv1_transaction_param() {
        let keypair_file_name = "/home/testUser/masterKey.json";

        let mut args = vec![
            "test",
            "-ul",
            "--authority",
            keypair_file_name,
            "run",
            "--use-txv1",
        ];
        let (account_args, _account_params) = get_common_account_params();
        args.extend(account_args.iter());
        let (exec_args, _execution_params) = get_common_execution_params(keypair_file_name);
        args.extend(exec_args.iter());

        let actual = ClientCliParameters::try_parse_from(args).unwrap();
        let Command::Run {
            transaction_params, ..
        } = actual.command
        else {
            panic!("expected run command");
        };

        assert!(transaction_params.use_txv1);
    }

    #[test]
    fn test_write_accounts_command() {
        let keypair_file_name = "/home/testUser/masterKey.json";
        let accounts_file_name = "/home/testUser/accountsFile.json";

        let mut args = vec![
            "test",
            "-ul",
            "--authority",
            keypair_file_name,
            "write-accounts",
            "--accounts-file",
            accounts_file_name,
        ];

        let (account_args, account_params) = get_common_account_params();
        args.extend(account_args.iter());

        let expected_parameters = ClientCliParameters {
            json_rpc_url: "http://localhost:8899".to_string(),
            commitment_config: CommitmentConfig::confirmed(),
            command: Command::WriteAccounts(WriteAccounts {
                accounts_file: accounts_file_name.into(),
                account_params,
                bind: None,
                staked_identity_file: None,
                leader_tracker: None,
            }),
            authority: Some(PathBuf::from(&keypair_file_name)),
            validate_accounts: false,
            mock_rpc: false,
        };
        let cli = ClientCliParameters::try_parse_from(args);
        assert!(cli.is_ok(), "Unexpected error {:?}", cli.err());
        let actual = cli.unwrap();

        assert_eq!(actual, expected_parameters);
    }

    #[test]
    fn test_delete_accounts_command() {
        let keypair_file_name = "/home/testUser/masterKey.json";
        let accounts_file_name = "/home/testUser/accountsFile.json";
        let recipient = Pubkey::new_unique();
        let recipient_string = recipient.to_string();

        let args = vec![
            "test",
            "-ul",
            "--authority",
            keypair_file_name,
            "delete-accounts",
            "--accounts-file",
            accounts_file_name,
            "--recipient",
            &recipient_string,
        ];

        const MAX_RPC_SEND_TX_BATCH: usize = 60;
        let expected_parameters = ClientCliParameters {
            json_rpc_url: "http://localhost:8899".to_string(),
            commitment_config: CommitmentConfig::confirmed(),
            command: Command::DeleteAccounts(DeleteAccounts {
                accounts_file: accounts_file_name.into(),
                recipient: recipient_string.clone(),
                txn_batch_size: MAX_RPC_SEND_TX_BATCH,
            }),
            authority: Some(PathBuf::from(&keypair_file_name)),
            validate_accounts: false,
            mock_rpc: false,
        };
        let cli = ClientCliParameters::try_parse_from(args);
        assert!(cli.is_ok(), "Unexpected error {:?}", cli.err());
        let actual = cli.unwrap();

        assert_eq!(actual, expected_parameters);
    }

    #[test]
    fn test_tx_batch_size_override() {
        for batch_size in ["1", "512"] {
            let cli = ClientCliParameters::try_parse_from([
                "test",
                "-ul",
                "read-accounts-run",
                "--accounts-file",
                "accounts.json",
                "--tx-batch-size",
                batch_size,
                "ws-leader-tracker",
            ])
            .unwrap();
            let Command::ReadAccountsRun {
                transaction_params, ..
            } = cli.command
            else {
                panic!("Expected read-accounts-run");
            };
            assert_eq!(
                transaction_params.simple_transfer_tx_params.tx_batch_size,
                Some(batch_size.parse::<NonZeroUsize>().unwrap())
            );
        }

        assert!(
            ClientCliParameters::try_parse_from([
                "test",
                "-ul",
                "read-accounts-run",
                "--accounts-file",
                "accounts.json",
                "--tx-batch-size",
                "0",
                "ws-leader-tracker",
            ])
            .is_err()
        );
    }

    #[test]
    fn test_conflict_groups_accepts_default_tx_batch_size() {
        let keypair_file_name = "/home/testUser/masterKey.json";
        let (account_args, _account_params) = get_common_account_params();
        let (exec_args, _execution_params) = get_common_execution_params(keypair_file_name);

        let mut base_args = vec!["test", "-ul", "--authority", keypair_file_name, "run"];
        base_args.extend(account_args.iter());

        // ok: both flags present
        let mut args = base_args.clone();
        args.extend(["--tx-batch-size", "64", "--num-conflict-groups", "4"]);
        args.extend(exec_args.iter());
        assert!(ClientCliParameters::try_parse_from(args).is_ok());

        // ok: num-conflict-groups uses the default generated batch size.
        let mut args = base_args.clone();
        args.extend(["--num-conflict-groups", "4"]);
        args.extend(exec_args.iter());
        assert!(ClientCliParameters::try_parse_from(args).is_ok());

        // err: num-conflict-groups = 0
        let mut args = base_args.clone();
        args.extend(["--tx-batch-size", "64", "--num-conflict-groups", "0"]);
        args.extend(exec_args.iter());
        assert!(ClientCliParameters::try_parse_from(args).is_err());
    }

    #[test]
    fn test_priority_fee_params_try_into_mode() {
        let params = |max: u64, period: Option<u64>| PriorityFeeParams {
            random_compute_unit_price_max: max,
            priority_fee_schedule_period_ms: period.map(|p| NonZeroU64::new(p).unwrap()),
        };

        // Random max = 0 with no schedule => None.
        assert_eq!(
            PriorityFeeMode::try_from(&params(0, None)).unwrap(),
            PriorityFeeMode::None
        );

        // Random max > 0 with no schedule => Random.
        assert_eq!(
            PriorityFeeMode::try_from(&params(100, None)).unwrap(),
            PriorityFeeMode::Random { max: 100 }
        );

        // Random max > 0 with schedule => Scheduled.
        assert_eq!(
            PriorityFeeMode::try_from(&params(10, Some(5))).unwrap(),
            PriorityFeeMode::Scheduled {
                max: 10,
                period_ms: 5
            }
        );

        // Scheduling with random max = 0 must be rejected: silently no-op
        // was the bug, see PR #56 review.
        assert!(PriorityFeeMode::try_from(&params(0, Some(5))).is_err());
    }

    #[test]
    fn test_mock_rpc_flag() {
        let keypair_file_name = "/home/testUser/masterKey.json";

        let mut args = vec![
            "test",
            "--mock-rpc",
            "-ul",
            "--authority",
            keypair_file_name,
            "run",
        ];
        let (account_args, _account_params) = get_common_account_params();
        args.extend(account_args.iter());
        let (exec_args, _execution_params) = get_common_execution_params(keypair_file_name);
        args.extend(exec_args.iter());

        let actual = ClientCliParameters::try_parse_from(args).unwrap();
        assert!(actual.mock_rpc);
    }

    /// Check that cannot use `write` subcommand together with parameters from `TransactionParams`
    #[test]
    fn test_write_accounts_file_conflict() {
        let keypair_file_name = "/home/testUser/masterKey.json";
        let accounts_file_name = "/home/testUser/accountsFile.json";

        let mut args = vec![
            "test",
            "-ul",
            "--authority",
            keypair_file_name,
            "write-accounts",
            "--num-accounts-per-tx",
            "100",
            "--accounts-file",
            accounts_file_name,
        ];

        let (account_args, _account_params) = get_common_account_params();
        args.extend(account_args.iter());

        let cli = ClientCliParameters::try_parse_from(args);
        assert!(cli.is_err());
    }
}
