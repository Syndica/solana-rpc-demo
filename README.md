# Solana RPC Demo

Rust CLI tool that demonstrates Solana JSON-RPC and WebSocket subscription methods.

This uses the `solana-client` library to invoke every RPC method at a custom URL and compare its outputs to those of the public testnet endpoint.

## Quick Start

```bash
# Run all HTTP RPC methods
SOLANA_RPC_URL=http://localhost:8899 cargo r

# Run a specific WebSocket subscription
SOLANA_RPC_URL=http://localhost:8899 cargo run -- ws -m slot-subscribe
```

## Environment Variables

| Variable                  | Default              | Description                                         |
| ------------------------- | -------------------- | --------------------------------------------------- |
| `SOLANA_CLUSTER`          | `testnet`            | Cluster to use: `mainnet-beta`, `testnet`, `devnet` |
| `SOLANA_RPC_URL`          | Derived from cluster | Override the RPC endpoint URL                       |
| `RPC_OUTPUT_DIR`          | `rpc_outputs/`       | Directory where method outputs are written          |
| `SOLANA_RPC_TIMEOUT_SECS` | `10`                 | HTTP request timeout in seconds                     |


## Scripts

- `websockets.sh`: Runs every websocket method, displaying each one's output for 5 seconds.
- `solana-cli.sh`: Automates several invocations of the `solana` CLI to demonstrate many commands that use different RPC methods.


## HTTP RPC Methods

All methods run sequentially with `cargo run`. Results are printed to stdout and saved to `RPC_OUTPUT_DIR`.

| Method                                   | Description                                                          |
| ---------------------------------------- | -------------------------------------------------------------------- |
| `getVersion`                             | Node software version                                                |
| `getIdentity`                            | Node identity pubkey                                                 |
| `getGenesisHash`                         | Genesis block hash                                                   |
| `getHealth`                              | Node health status                                                   |
| `getSlot`                                | Current slot                                                         |
| `getBlockHeight`                         | Current block height                                                 |
| `getTransactionCount`                    | Total transaction count                                              |
| `getEpochInfo`                           | Current epoch info                                                   |
| `getLatestBlockhash`                     | Latest blockhash                                                     |
| `isBlockhashValid`                       | Check if a blockhash is still valid                                  |
| `getFeeForMessage`                       | Fee estimate for a message                                           |
| `getMinimumBalanceForRentExemption`      | Minimum lamports for rent exemption                                  |
| `getStakeMinimumDelegation`              | Minimum stake delegation                                             |
| `getEpochSchedule`                       | Epoch schedule parameters                                            |
| `getInflationGovernor`                   | Inflation governor settings                                          |
| `getInflationRate`                       | Current inflation rate                                               |
| `getClusterNodes`                        | Cluster node list                                                    |
| `getBalance`                             | Account balance (system program)                                     |
| `getAccountInfo`                         | Account data (system program)                                        |
| `getMultipleAccounts`                    | Multiple account lookup                                              |
| `getTokenAccountBalance`                 | SPL token account balance                                            |
| `getTokenSupply`                         | Token mint supply                                                    |
| `getBlockTime`                           | Block timestamp                                                      |
| `getFirstAvailableBlock`                 | Earliest available block                                             |
| `minimumLedgerSlot`                      | Minimum ledger slot                                                  |
| `getBlocks`                              | Confirmed blocks in a range                                          |
| `getBlocksWithLimit`                     | Confirmed blocks with limit                                          |
| `getMaxRetransmitSlot`                   | Max retransmit slot                                                  |
| `getMaxShredInsertSlot`                  | Max shred insert slot                                                |
| `getSignaturesForAddress`                | Recent signatures for an address                                     |
| `getTransaction`                         | Transaction details by signature                                     |
| `getBlock`                               | Full block data                                                      |
| `getRecentPerformanceSamples`            | Recent performance samples                                           |
| `getRecentPrioritizationFees`            | Recent prioritization fees                                           |
| `getInflationReward`                     | Inflation rewards                                                    |
| `getBlockProduction`                     | Block production stats                                               |
| `getSlotLeader`                          | Current slot leader                                                  |
| `getSlotLeaders`                         | Upcoming slot leaders                                                |
| `getLeaderSchedule`                      | Leader schedule for current epoch                                    |
| `getVoteAccounts`                        | Vote account list                                                    |
| `getProgramAccounts`                     | Accounts owned by a program                                          |
| `getLargestAccounts`                     | Largest accounts by balance                                          |
| `getSupply`                              | Total SOL supply                                                     |
| `getTokenAccountsByOwner`                | Token accounts for an owner                                          |
| `getTokenAccountsByDelegate`             | Token accounts for a delegate                                        |
| `getTokenLargestAccounts`                | Largest token accounts for a mint                                    |
| `sendTransaction` (expected failure)     | Submit a transaction with insufficient funds (rejected by preflight) |
| `sendTransaction` (success)              | Submit a valid transaction                                           |
| `simulateTransaction` (expected failure) | Simulate a transaction with insufficient funds                       |
| `simulateTransaction` (success)          | Simulate a valid transaction                                         |

## Airdrop (curl only)

The `requestAirdrop` RPC method is not exercised during the comparison run because it
is not reliably available on all clusters. To test it manually against your RPC:

```bash
# Request 1 SOL airdrop
curl -s $SOLANA_RPC_URL -X POST -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":1,"method":"requestAirdrop",
       "params":["<WALLET_PUBKEY>", 1000000000]}'
```

Or via the Solana CLI:

```bash
solana airdrop 1 <WALLET_PUBKEY> --url $SOLANA_RPC_URL
```

> **Note:** Airdrop only works on devnet/testnet and local validators. The CLI may
> not support it on all custom endpoints.

## WebSocket Subscriptions

Run a single subscription with:

```bash
cargo run -- ws -m <method>
```

Available methods:

| CLI value                 | Description                                        |
| ------------------------- | -------------------------------------------------- |
| `slot-subscribe`          | Stream slot/parent/root updates                    |
| `root-subscribe`          | Stream finalized root slot numbers                 |
| `vote-subscribe`          | Stream vote transactions (requires validator flag) |
| `signature-subscribe`     | Watch a recent signature for status changes        |
| `account-subscribe`       | Watch system program account for changes           |
| `program-subscribe`       | Watch system program for owned account changes     |
| `logs-subscribe`          | Stream all transaction logs                        |
| `block-subscribe`         | Stream block updates (requires validator flag)     |
| `slots-updates-subscribe` | Stream detailed slot update events                 |

> `vote-subscribe` and `block-subscribe` require the validator to run with `--rpc-pubsub-enable-vote-subscription` and `--rpc-pubsub-enable-block-subscription` respectively. These will return "Method not found" on public RPC nodes.

## Notes

- A keypair is cached in `keypair.json` (gitignored) for methods that need a signer.
- Public RPC nodes may block or rate-limit some methods (`getProgramAccounts`, `getLargestAccounts`).
- Expected errors (rate limits, unfunded keypairs, disabled endpoints) are logged as info rather than errors.
- Each RPC call displays its inputs so you can see exactly what parameters were sent.
