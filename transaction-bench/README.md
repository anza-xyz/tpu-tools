## Overview

`solana-transaction-bench` is a load-generation tool for Solana validators and clusters. It
generates transfer transactions, and sends them over QUIC to current and upcoming TPU leaders.

For testnet, the recommended workflow is to create payer accounts once with `write-accounts`, then
reuse them with `read-accounts-run`. For private or local clusters, `run` can create ephemeral payer
accounts and start the benchmark in one command.

### Account creation transport

`run` and `write-accounts` accept `--account-creation-transport <tpu|rpc>`,
defaulting to `tpu`. TPU creation sends funding transactions directly to leaders,
polls RPC for finalized status, and resends missing transactions. Expired
transactions are re-signed for the same payer accounts. There is no RPC send
fallback yet. Use `--account-creation-transport rpc` for the existing RPC funding
behavior.

This tool targets Alpenglow clusters only, with a fixed 200 ms block/slot time.
During `run`, TPU account creation uses a fixed fanout of 1. The
`--send-fanout` option applies only to benchmark transactions. Account creation
uses the benchmark's leader tracker configuration and connection limit, along
with the first endpoint's bind IP (port 0) and stake identity.

If creation stalls for 60 seconds without a newly finalized payer, or the TPU
client closes, creation fails. API-level cancellation stops the blockhash updater
and lets outstanding transaction status requests finish. On failure or cancellation, finalized
payers are saved to `accounts-dump-<timestamp>.json` and pending payers to
`accounts-unconfirmed-<timestamp>.json`. Keep both files: pending transfers may
still land. Expiry-based re-signing can occasionally fund a payer twice; the
funds remain in that payer account.

`write-accounts` also accepts `--bind` (defaults to `0.0.0.0:0`),
`--staked-identity-file`, and an optional leader-tracker subcommand:
`pinned-leader-tracker`, `ws-leader-tracker` (the default),
`yellowstone-leader-tracker`, or `custom-leader-tracker`.
RPC account creation needs no leader tracker and ignores these TPU options,
logging a warning if any are explicitly supplied.

### Testing TPU account creation locally

Start the local validator yourself, then run the opt-in integration test:

```shell
export TPU_TEST_RPC_URL="${TPU_TEST_RPC_URL:-http://127.0.0.1:8899}"
export TPU_TEST_ADDRESS="${TPU_TEST_ADDRESS:-}"
export TPU_TEST_AUTHORITY="${TPU_TEST_AUTHORITY:-$PWD/funded-keypair.json}"
export TPU_TEST_ACCOUNTS_FILE="${TPU_TEST_ACCOUNTS_FILE:-$PWD/new-tpu-test-accounts.json}"

solana --url "$TPU_TEST_RPC_URL" --commitment finalized \
  airdrop 1 "$(solana-keygen pubkey "$TPU_TEST_AUTHORITY")"
cargo test -p solana-transaction-bench --test create_accounts_tpu -- --ignored
```

When `TPU_TEST_ADDRESS` is empty or unset, the test discovers the RPC node's
advertised TPU QUIC address using `getIdentity` and `getClusterNodes`. Set it
explicitly if the advertised address is not reachable from the test machine.
The test logs the selected address and account-creation progress. The test creates
22 payers, checks every balance, and retains their keypairs in the specified new
file. It does not start a validator. RPC fallback testing belongs to stage C.

When running this command directly, provide an existing authority keypair and a
new output path. The setup requests a 1 SOL airdrop and waits for finalization,
so the local validator must support airdrops and the Solana CLI must be installed.
This leaves enough balance for the authority to remain rent-exempt after funding
the 22 payers. The creator's automatic top-up currently budgets transfers and
fees but does not reserve the authority's rent-exempt minimum; relying on that
top-up alone can leave a nonzero balance below the minimum after batched funding.

`scripts/check-transaction-bench-readme.sh` prepares missing authority and connection
keypair files and executes this test as well as the benchmark examples. Generated
files are retained in its printed artifact directory. Existing keypairs are reused,
not overwritten. Set `TPU_TEST_ADDRESS` to override the discovered TPU QUIC address;
`TPU_TEST_RPC_URL`, `TPU_TEST_AUTHORITY`, and `TPU_TEST_ACCOUNTS_FILE` can also be
overridden. Relative test paths are resolved from the directory where the checker
is invoked. Generated connection identities are unstaked; provide `VALIDATOR_IDENTITY`
to use an existing staked identity. The checker does not start a validator, deploy
the padding program, or configure Yellowstone. `HELP_ONLY=1` skips the integration
test and checks benchmark help without contacting the validator.

After setup, the checker continues through example failures and prints a final
PASS/FAIL/SKIP summary by README heading and block number, including totals and
failed-log paths. It also saves the summary as `summary.txt` in the artifact
directory and exits nonzero if any example failed. Examples needing a missing
accounts file or one whose creation failed are skipped. Counts are per shell
block, not individual Rust tests; help-only passes check CLI parsing, not delivery.
Build or global setup errors still stop the checker before examples run.

### Usage Examples

#### Local Validator

Use `run` on a private or local cluster when it is acceptable to create fresh payer accounts for a
single benchmark run. This example funds `256` payer accounts, validates them, and sends transfer
transactions for `30` seconds using a staked QUIC connection. It assumes the local validator config
lives at `../solana/config`, with the faucet payer at `faucet.json` and the validator identity at
`bootstrap-validator/identity.json`. `pinned-leader-tracker` sends all transactions to the chosen
node.

```shell
args=(
  -ul
  --authority "$validator_config_dir/faucet.json"
  --validate-accounts
  run
  --account-creation-transport rpc
  --num-payers 256
  --payer-account-balance 1SOL
  --duration 30
  --staked-identity-file "$validator_config_dir/bootstrap-validator/identity.json"
  --transfer-tx-cu-budget 600
  pinned-leader-tracker "127.0.0.1:8002"
)
solana-transaction-bench "${args[@]}"
```

#### Cluster with saved accounts

On public clusters such as testnet, it is more convinient to create payer accounts once and reuse
them across benchmark runs. This avoids repeatedly funding accounts and makes runs easier to
restart. Use enough payer accounts for the load you want to generate: `1024` is a reasonable
starting point for high-throughput tests.

```shell
create_accounts_args=(
  -u "$URL"
  --authority "$FUNDER_KEYPAIR"
  --validate-accounts
  write-accounts
  --account-creation-transport rpc
  --accounts-file accounts.json
  --num-payers 1024
  --payer-account-balance 1SOL
)
solana-transaction-bench "${create_accounts_args[@]}"
```

After `accounts.json` is created, use `read-accounts-run` to start sending transactions. A high
`--max-lamports-to-transfer` value gives the generator enough unique transfer amounts from the
inclusive range `1..=max` to avoid duplicate transactions within generated batches. The default is
`65536`. Here we use `ws-leader-tracker` to keep track of leaders using websocket.

```shell
run_args=(
  -u "$URL"
  --authority "$FUNDER_KEYPAIR"
  read-accounts-run
  --accounts-file accounts.json
  --duration 30
  --staked-identity-file "$VALIDATOR_IDENTITY"
  --num-max-open-connections 16
  --workers-pull-size 8
  --send-fanout 1
  --transfer-tx-cu-budget 350
  --max-lamports-to-transfer 65536
  --num-send-instructions-per-tx 1
  ws-leader-tracker
)
solana-transaction-bench "${run_args[@]}"
```

#### Multiple Staked Identities

Pass `--staked-identity-file` more than once to spawn multiple
`tpu-client-next` instances. Repeat the same keypair to open multiple clients
under one identity, or pass different keypairs when you want to use distinct
stake allocations.

```shell
args=(
  -u "$URL"
  read-accounts-run
  --accounts-file accounts.json
  --duration 30
  --staked-identity-file ./identity-a.json
  --staked-identity-file ./identity-b.json
  --staked-identity-file ./identity-c.json
  --send-fanout 1
  ws-leader-tracker
)
solana-transaction-bench "${args[@]}"
```

#### Target TPS

Use `--target-tps` to pace transaction generation instead of sending as fast as
the generator and connection workers allow. When `--tx-batch-size` is omitted,
the generated batch size is `ceil(target_tps / (500 * num_schedulers))`, clamped
to 8–64 transactions. This targets one batch every 2 ms per scheduler as a sizing
heuristic. Actual generation pacing follows the resolved batch size and target
TPS; clamping can make the interval per scheduler differ from 2 ms.
Each configured endpoint runs one scheduler. Without
`--target-tps`, the batch size defaults to 64. An explicit `--tx-batch-size`
overrides this calculation and is not clamped.

Each connection worker's channel capacity is `max(16, 2 * batch_size)`.
For example, 40,000 TPS with one scheduler uses batches of 64 transactions
and a worker channel capacity of 128. The resolved sizes are logged at startup.

```shell
args=(
  -u "$URL"
  read-accounts-run
  --accounts-file accounts.json
  --duration 30
  --target-tps 5000
  --transfer-tx-cu-budget 600
  --send-fanout 2
  ws-leader-tracker
)
solana-transaction-bench "${args[@]}"
```

#### Priority Fees

Use `--compute-unit-price` to set a fixed base compute-unit price in microlamports. To vary the
price per transaction, set `--random-compute-unit-price-max`: by default each transaction gets an
additional random value in `0..=N` on top of the base. Add `--priority-fee-schedule-period-ms` to
switch from random selection to a deterministic sawtooth schedule that ramps the additional value
from `0` to max over the period, then resets and repeats. When priority-fee mode is enabled and
`--compute-unit-price` is omitted, the base defaults to `1`. `--priority-fee-schedule-period-ms`
requires a positive `--random-compute-unit-price-max`; a `1` millisecond period is degenerate and
does not produce a meaningful ramp.

```shell
args=(
  -u "$URL"
  read-accounts-run
  --accounts-file accounts.json
  --duration 30
  --target-tps 5000
  --compute-unit-price 1000
  --random-compute-unit-price-max 5000
  --priority-fee-schedule-period-ms 2000
  --transfer-tx-cu-budget 600
  --send-fanout 2
  ws-leader-tracker
)
solana-transaction-bench "${args[@]}"
```

When priority-fee mode is active, the tool emits the `transaction-bench-priority-fees` datapoint
with `total_priority_fees`, the sum of selected compute-unit prices, and `tx_count` for the
reporting interval.

#### Large Transactions

Increase transaction size by adding more transfer instructions per transaction or by wrapping
transfers with the SPL instruction padding program. When instruction padding is enabled, the padding
program must exist on the target cluster; pass `--instruction-padding-program-id` if you are using a
custom deployment. Set `INSTRUCTION_PADDING_PROGRAM_ID` to an already deployed program.
The README checker can also derive it from `INSTRUCTION_PADDING_KEYPAIR` (default:
`../solana/tmp/spl_instruction_padding.json`). Without a configured deployment,
this example sends four transfer instructions without padding and prints a notice.
When padding is enabled, the tool checks that program account before sending.

Note: multiple transfer instructions per transaction are supported without Transaction V1 by setting
`--num-send-instructions-per-tx`. The `--use-txv1` flag in this example only switches generated
transactions to Transaction V1 format. Transaction V1 is available only when the target Agave
cluster supports it and the `enable_tx_v1` feature is activated, so verify cluster support before
using `--use-txv1` on external clusters.

```shell
args=(
  -u "$URL"
  read-accounts-run
  --accounts-file accounts.json
  --duration 30
  --num-send-instructions-per-tx 4
  --transfer-tx-cu-budget 12000
  --use-txv1
  --send-fanout 2
)
padding_program_id="${INSTRUCTION_PADDING_PROGRAM_ID:-${instruction_padding_program_id:-}}"
if [[ -n "$padding_program_id" ]]; then
  args+=(--instruction-padding-data-size 512 --instruction-padding-program-id "$padding_program_id")
else
  echo "No padding program configured; running four transfers per transaction without padding."
fi
args+=(ws-leader-tracker)
solana-transaction-bench "${args[@]}"
```

<details>
<summary>How to install the padding program</summary>

```shell
git clone https://github.com/solana-program/instruction-padding.git
cd instruction-padding
cargo build-sbf
solana -u "$URL" program deploy spl_instruction_padding.so --program-id spl_instruction_padding.json -k config/faucet.json
```

</details>

#### Transaction Conflicts

Use `--num-conflict-groups` to intentionally reuse destination accounts within each generated
batch. Lower conflict group counts create more account conflicts. Use `--tx-batch-size` to override
the generated batch size described under [Target TPS](#target-tps).
`--num-conflict-groups` must be no greater than `--num-send-instructions-per-tx * --tx-batch-size`.

```shell
args=(
  -u "$URL"
  read-accounts-run
  --accounts-file accounts.json
  --duration 30
  --tx-batch-size 64
  --num-conflict-groups 4
  --num-send-instructions-per-tx 1
  --transfer-tx-cu-budget 600
  --send-fanout 2
  ws-leader-tracker
)
solana-transaction-bench "${args[@]}"
```

#### Use yellowstone-grpc

Use `yellowstone-leader-tracker` when you want to receive slot updates from a Yellowstone gRPC
endpoint instead of the RPC websocket. The Yellowstone URL is a gRPC endpoint, and the token is
passed as the second positional argument.

The README checker skips this optional example in execute mode by default because
it requires a separately installed Yellowstone/Geyser plugin. Set `RUN_GRPC=1`
to enable it, together with `YELLOWSTONE_GRPC_URL` and `YELLOWSTONE_GRPC_TOKEN`
for your deployment. When enabled, failures are reported as FAIL, but remaining
examples still run. Help-only mode always checks this example's CLI arguments.

```shell
args=(
  -u "$URL"
  --authority "$FUNDER_KEYPAIR"
  read-accounts-run
  --accounts-file accounts.json
  --duration 30
  --staked-identity-file "$VALIDATOR_IDENTITY"
  --send-fanout 1
  yellowstone-leader-tracker "$YELLOWSTONE_GRPC_URL" "$YELLOWSTONE_GRPC_TOKEN"
)
solana-transaction-bench "${args[@]}"
```

#### Clean Up After All Examples

Only after finishing all benchmarks, use `delete-accounts` to drain the saved payers.
Later `read-accounts-run` commands cannot use these payers until they are funded again.
The payer accounts are loaded from the same JSON format produced by `write-accounts`;
`--authority` pays transaction fees, and `--recipient` receives the payer balances.

```shell
delete_accounts_args=(
  -u "$URL"
  --authority "$FUNDER_KEYPAIR"
  delete-accounts
  --accounts-file accounts.json
  --recipient "$RECIPIENT_PUBKEY"
)
solana-transaction-bench "${delete_accounts_args[@]}"
```
