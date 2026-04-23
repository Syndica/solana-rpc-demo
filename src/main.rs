use clap::{Parser, Subcommand, ValueEnum};
use colored::Colorize;
use futures_util::StreamExt;
use solana_client::client_error::{ClientError, ClientErrorKind, reqwest};
use solana_client::nonblocking::pubsub_client::PubsubClient as AsyncPubsubClient;
use solana_client::nonblocking::rpc_client::RpcClient as AsyncRpcClient;
use solana_client::pubsub_client::PubsubClient;
use solana_client::rpc_client::RpcClient;
use solana_client::rpc_config::{
    RpcAccountInfoConfig, RpcBlockSubscribeConfig, RpcBlockSubscribeFilter,
    RpcLargestAccountsConfig, RpcProgramAccountsConfig, RpcSignatureSubscribeConfig,
    RpcSimulateTransactionConfig, RpcTransactionLogsConfig, RpcTransactionLogsFilter,
};
use solana_client::rpc_request::TokenAccountsFilter;
use solana_client::rpc_response::UiAccountEncoding;
use solana_client::rpc_response::{RpcResult, RpcSimulateTransactionResult};
use solana_commitment_config::CommitmentConfig;
use solana_instruction::{AccountMeta, Instruction};
use solana_keypair::{Keypair, read_keypair_file, write_keypair_file};
use solana_message::Message;
use solana_pubkey::Pubkey;
use solana_signature::Signature;
use solana_signer::Signer;
use solana_system_interface::{instruction::transfer, program as system_program};
use solana_transaction::Transaction;
use solana_transaction_status_client_types::{TransactionDetails, UiTransactionEncoding};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Serialize;
use serde_json::Value as JsonValue;

/// Global log file handle. Initialised once in `main()` via `init_log_file()`.
static LOG_FILE: LazyLock<Mutex<Option<fs::File>>> = LazyLock::new(|| Mutex::new(None));

/// Initialise the global log file with a timestamped name and return (path, timestamp).
fn init_log_file() -> (String, u64) {
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let name = format!("log-{ts}.txt");
    let file = fs::File::create(&name).expect("failed to create log file");
    *LOG_FILE.lock().unwrap() = Some(file);
    (name, ts)
}

/// Write a line to the log file (if open). ANSI colour codes are stripped.
fn log_to_file(line: &str) {
    let Ok(mut guard) = LOG_FILE.lock() else {
        return;
    };
    let Some(ref mut f) = *guard else {
        return;
    };
    let _ = writeln!(f, "{}", strip_ansi(line));
}

/// Strip ANSI escape sequences from a string.
fn strip_ansi(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\x1b' {
            // skip until 'm' (end of SGR sequence)
            for inner in chars.by_ref() {
                if inner == 'm' {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

/// Like `println!` but also appends the uncoloured text to the log file.
macro_rules! tee_println {
    () => {{
        println!();
        $crate::log_to_file("");
    }};
    ($($arg:tt)*) => {{
        let plain = format!($($arg)*);
        println!("{plain}");
        $crate::log_to_file(&plain);
    }};
}

#[derive(Parser)]
#[command(about = "Solana RPC method demo — compares testnet vs SOLANA_RPC_URL")]
struct Cli {
    /// Path to wallet 1 keypair file (created if absent)
    #[arg(long = "w1", default_value = "./wallet-1.json")]
    wallet1: PathBuf,
    /// Path to wallet 2 keypair file (created if absent)
    #[arg(long = "w2", default_value = "./wallet-2.json")]
    wallet2: PathBuf,
    /// Show comparison column in summary and diff output for mismatched responses
    #[arg(short, long)]
    verbose: bool,
    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand)]
enum Commands {
    /// Subscribe to a websocket method
    Ws {
        /// The websocket method to subscribe to
        #[arg(short, long)]
        method: WsMethod,
    },
    /// [signatureSubscribe]: Send a transaction and confirm it via signatureSubscribe
    SendAndConfirmSignatureSubscribe,
    /// [logsSubscribe]: Send a memo transaction and watch its logs via logsSubscribe
    SendAndLogLogsSubscribe,
    /// [accountSubscribe]: Watch an account for deposit via accountSubscribe
    DepositWatchAccountSubscribe,
    /// [programSubscribe]: Stream Vote program account changes via programSubscribe
    StreamVoteAccountChanges,
    /// [blockSubscribe]: Live TPS meter from block notifications via blockSubscribe
    LiveTpsBlockSubscribe,
}

#[allow(clippy::enum_variant_names)]
#[derive(Clone, ValueEnum)]
enum WsMethod {
    SlotSubscribe,
    RootSubscribe,
    VoteSubscribe,
    SignatureSubscribe,
    AccountSubscribe,
    ProgramSubscribe,
    LogsSubscribe,
    BlockSubscribe,
    SlotsUpdatesSubscribe,
}

const TESTNET_RPC_URL: &str = "https://api.testnet.solana.com";

#[tokio::main]
async fn main() {
    let cli = Cli::parse();

    let custom_rpc_url = match std::env::var("SOLANA_RPC_URL") {
        Ok(url) if !url.is_empty() => url,
        _ => {
            eprintln!(
                "{}",
                "error: SOLANA_RPC_URL environment variable is required for comparison mode.".red()
            );
            eprintln!("Usage: SOLANA_RPC_URL=<your-rpc-url> cargo run");
            std::process::exit(1);
        }
    };

    let wallet1 = get_or_create_wallet(&cli.wallet1);
    let wallet2 = get_or_create_wallet(&cli.wallet2);

    match cli.command {
        Some(Commands::Ws { method }) => {
            let ws_url = rpc_url_to_ws_url(&custom_rpc_url);
            println!("ws_url: {ws_url}");
            run_ws_method(&ws_url, &method, &wallet1);
        }
        Some(Commands::SendAndConfirmSignatureSubscribe) => {
            run_send_and_confirm_signature_subscribe(&custom_rpc_url, &wallet1).await;
        }
        Some(Commands::SendAndLogLogsSubscribe) => {
            run_send_and_log_logs_subscribe(&custom_rpc_url, &wallet1).await;
        }
        Some(Commands::DepositWatchAccountSubscribe) => {
            run_deposit_watch_account_subscribe(&custom_rpc_url, &wallet1, &wallet2.pubkey()).await;
        }
        Some(Commands::StreamVoteAccountChanges) => {
            run_stream_accounts_program_subscribe(&custom_rpc_url).await;
        }
        Some(Commands::LiveTpsBlockSubscribe) => {
            run_live_tps_block_subscribe(&custom_rpc_url).await;
        }
        None => {
            let (log_path, log_ts) = init_log_file();
            tee_println!("log file: {log_path}");
            tee_println!("{} {}", "Testnet RPC:".cyan().bold(), TESTNET_RPC_URL);
            tee_println!("{} {}", "Custom RPC: ".cyan().bold(), custom_rpc_url);
            tee_println!();
            run_rpc_methods_comparison_v2(
                TESTNET_RPC_URL,
                &custom_rpc_url,
                &wallet1,
                &wallet2,
                log_ts,
                cli.verbose,
            )
            .await;
        }
    }
}

fn rpc_url_to_ws_url(rpc_url: &str) -> String {
    rpc_url
        .replacen("https://", "wss://", 1)
        .replacen("http://", "ws://", 1)
}

fn run_ws_method(ws_url: &str, method: &WsMethod, wallet1: &Keypair) {
    match method {
        WsMethod::SlotSubscribe => ws_slot_subscribe(ws_url),
        WsMethod::RootSubscribe => ws_root_subscribe(ws_url),
        WsMethod::VoteSubscribe => ws_vote_subscribe(ws_url),
        WsMethod::SignatureSubscribe => ws_signature_subscribe(ws_url, &wallet1.pubkey()),
        WsMethod::AccountSubscribe => ws_account_subscribe(ws_url, &wallet1.pubkey()),
        WsMethod::ProgramSubscribe => ws_program_subscribe(ws_url),
        WsMethod::LogsSubscribe => ws_logs_subscribe(ws_url),
        WsMethod::BlockSubscribe => ws_block_subscribe(ws_url),
        WsMethod::SlotsUpdatesSubscribe => ws_slots_updates_subscribe(ws_url),
    }
}

async fn run_rpc_methods_comparison_v2(
    testnet_url: &str,
    custom_url: &str,
    wallet1: &Keypair,
    wallet2: &Keypair,
    log_ts: u64,
    verbose: bool,
) {
    let wallet1_pubkey = wallet1.pubkey();
    let wallet2_pubkey = wallet2.pubkey();

    let out_dir = PathBuf::from(
        std::env::var("RPC_OUTPUT_DIR").unwrap_or_else(|_| "rpc_outputs".to_string()),
    );
    fs::create_dir_all(&out_dir).expect("failed to create rpc output dir");
    let timeout_secs: u64 = std::env::var("SOLANA_RPC_TIMEOUT_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(60);
    tee_println!("rpc_timeout_secs: {timeout_secs}\n");

    let testnet_client = AsyncRpcClient::new_with_timeout_and_commitment(
        testnet_url.to_string(),
        Duration::from_secs(timeout_secs),
        CommitmentConfig::confirmed(),
    );

    // Require wallet1 to have at least 0.5 SOL on testnet before proceeding.
    const MIN_BALANCE_LAMPORTS: u64 = 500_000_000;
    match testnet_client.get_balance(&wallet1_pubkey).await {
        Ok(balance) if balance < MIN_BALANCE_LAMPORTS => {
            eprintln!(
                "{}",
                format!(
                    "error: wallet1 ({}) has only {} lamports (< 0.5 SOL) on testnet.",
                    wallet1_pubkey, balance
                )
                .red()
            );
            eprintln!(
                "Please airdrop SOL before running: solana airdrop 1 {} --url {testnet_url}",
                wallet1_pubkey
            );
            std::process::exit(1);
        }
        Ok(_) => {}
        Err(e) => {
            eprintln!("warning: could not check wallet1 balance on testnet: {e:?}");
        }
    }

    let custom_client = AsyncRpcClient::new_with_timeout_and_commitment(
        custom_url.to_string(),
        Duration::from_secs(timeout_secs),
        CommitmentConfig::confirmed(),
    );

    // Check wallet1 balance on custom RPC as well.
    match custom_client.get_balance(&wallet1_pubkey).await {
        Ok(balance) if balance < MIN_BALANCE_LAMPORTS => {
            eprintln!(
                "{}",
                format!(
                    "error: wallet1 ({}) has only {} lamports (< 0.5 SOL) on custom RPC.",
                    wallet1_pubkey, balance
                )
                .red()
            );
            eprintln!(
                "Please airdrop SOL before running: solana airdrop 1 {} --url {custom_url}",
                wallet1_pubkey
            );
            std::process::exit(1);
        }
        Ok(_) => {}
        Err(e) => {
            eprintln!("warning: could not check wallet1 balance on custom RPC: {e:?}");
        }
    }

    let mut rpc_compare =
        RpcCompare::new(&testnet_client, &custom_client, &out_dir, log_ts, verbose);
    let ctx = &mut rpc_compare;

    // ── Phase 1: Cluster information ─────────────────────────────────────
    tee_println!("\n{}", " Phase 1: Cluster Information ".cyan().bold());

    RpcCompare::simple_compare(ctx, "getVersion", call_get_version).await;
    ctx.identity_test().await;
    RpcCompare::simple_compare(ctx, "getHealth", call_get_health).await;
    RpcCompare::simple_compare(ctx, "getGenesisHash", call_get_genesis_hash).await;
    RpcCompare::ensured_compare(ctx, "getEpochInfo", call_get_epoch_info).await;
    RpcCompare::ensured_compare(ctx, "getBlockHeight", call_get_block_height).await;
    RpcCompare::ensured_compare(ctx, "getTransactionCount", call_get_transaction_count).await;

    // ── Phase 2: Blockhash & fee queries ─────────────────────────────────
    tee_println!("\n{}", " Phase 2: Blockhash & Fee Queries ".cyan().bold());

    let maybe_blockhash = ctx.compare_latest_blockhash().await;
    ctx.is_blockhash_valid_compare(maybe_blockhash).await;
    ctx.get_fee_for_message_compare().await;
    RpcCompare::simple_compare(
        ctx,
        "getMinimumBalanceForRentExemption",
        call_get_minimum_balance_for_rent_exemption,
    )
    .await;
    RpcCompare::simple_compare(
        ctx,
        "getStakeMinimumDelegation",
        call_get_stake_minimum_delegation,
    )
    .await;

    // ── Phase 3: Epoch & inflation ───────────────────────────────────────
    tee_println!("\n{}", " Phase 3: Epoch & Inflation ".cyan().bold());

    RpcCompare::simple_compare(ctx, "getEpochSchedule", call_get_epoch_schedule).await;
    RpcCompare::simple_compare(ctx, "getInflationGovernor", call_get_inflation_governor).await;
    RpcCompare::simple_compare(ctx, "getInflationRate", call_get_inflation_rate).await;

    // ── Phase 4: Network topology ────────────────────────────────────────
    tee_println!("\n{}", " Phase 4: Network Topology ".cyan().bold());

    RpcCompare::simple_compare(ctx, "getClusterNodes", call_get_cluster_nodes).await;

    // ── Phase 5: Simulate & send transactions (effects) ──────────────────
    tee_println!(
        "\n{}",
        " Phase 5: Simulate & Send Transactions ".cyan().bold()
    );

    RpcCompare::simulate_transaction_fail_compare(ctx, wallet1, &wallet2_pubkey).await;
    RpcCompare::simulate_transaction_success_compare(ctx, wallet1, &wallet2_pubkey).await;
    RpcCompare::send_transaction_validate_fail(ctx, wallet1, &wallet2_pubkey).await;
    RpcCompare::send_transaction_validate_success(ctx, wallet1, &wallet2_pubkey).await;

    // ── Phase 6: Account & balance state (reflects sent transactions) ────
    tee_println!("\n{}", " Phase 6: Account & Balance State ".cyan().bold());

    RpcCompare::standard_compare(ctx, "getBalance", |client| {
        call_get_balance(client, &wallet1_pubkey)
    })
    .await;
    RpcCompare::standard_compare(ctx, "getAccountInfo", |client| {
        call_get_account_info(client, &wallet1_pubkey)
    })
    .await;
    RpcCompare::standard_compare(ctx, "getMultipleAccounts", |client| {
        call_get_multiple_accounts(client, &wallet1_pubkey, &wallet2_pubkey)
    })
    .await;

    // ── Phase 7: Token queries ───────────────────────────────────────────
    tee_println!("\n{}", " Phase 7: Token Queries ".cyan().bold());

    RpcCompare::standard_compare(
        ctx,
        "getTokenAccountBalance",
        call_get_token_account_balance,
    )
    .await;
    RpcCompare::standard_compare(ctx, "getTokenSupply", call_get_token_supply).await;
    let token_owner = Pubkey::from_str_const("BBBATax9kikSHQp8UTcyQL3tfU3BmQD9yid5qhC7QEAA");
    RpcCompare::standard_compare(ctx, "getTokenAccountsByOwner", |client| {
        call_get_token_accounts_by_owner(client, &token_owner)
    })
    .await;
    RpcCompare::standard_compare(ctx, "getTokenAccountsByDelegate", |client| {
        call_get_token_accounts_by_delegate(client, &wallet1_pubkey)
    })
    .await;
    RpcCompare::standard_compare(
        ctx,
        "getTokenLargestAccounts",
        call_get_token_largest_accounts,
    )
    .await;

    // ── Phase 8: Ledger & slot queries ────────────────────────────────────
    tee_println!("\n{}", " Phase 8: Ledger & Slot Queries ".cyan().bold());
    RpcCompare::ensured_compare(ctx, "getBlockTime", call_get_block_time).await;
    RpcCompare::simple_compare(
        ctx,
        "getFirstAvailableBlock",
        call_get_first_available_block,
    )
    .await;
    RpcCompare::simple_compare(ctx, "minimumLedgerSlot", call_minimum_ledger_slot).await;
    RpcCompare::simple_compare(ctx, "getMaxRetransmitSlot", call_get_max_retransmit_slot).await;
    RpcCompare::ensured_compare(ctx, "getMaxShredInsertSlot", call_get_max_shred_insert_slot).await;

    let slot = ctx.compare_slot().await;
    ctx.compare_blocks(slot).await;
    ctx.compare_blocks_with_limit(slot).await;
    let (_block, sigs, address) = ctx.compare_block(slot).await;
    ctx.compare_block_commitment(slot).await;
    ctx.compare_signatures_for_address(&address).await;
    ctx.compare_transaction(&sigs[0]).await;
    let status_sigs: Vec<String> = sigs.iter().take(5).cloned().collect();
    ctx.compare_signature_statuses(&status_sigs).await;

    // ── Phase 9: Performance & fees ─────────────────────────────────────
    tee_println!("\n{}", " Phase 9: Performance & Fees ".cyan().bold());

    RpcCompare::ensured_compare(
        ctx,
        "getRecentPerformanceSamples",
        call_get_recent_performance_samples,
    )
    .await;
    RpcCompare::ensured_compare(ctx, "getRecentPrioritizationFees", |client| {
        call_get_recent_prioritization_fees(client, &wallet1_pubkey)
    })
    .await;

    // ── Phase 10: Rewards & production ───────────────────────────────────
    tee_println!("\n{}", " Phase 10: Rewards & Production ".cyan().bold());

    RpcCompare::standard_compare(ctx, "getInflationReward", |client| {
        call_get_inflation_reward(client, &wallet1_pubkey)
    })
    .await;
    RpcCompare::standard_compare(ctx, "getBlockProduction", call_get_block_production).await;

    // ── Phase 12: Leader & validator info ─────────────────────────────────
    tee_println!("\n{}", " Phase 12: Leader & Validator Info ".cyan().bold());

    RpcCompare::standard_compare(ctx, "getSlotLeader", call_get_slot_leader).await;
    RpcCompare::standard_compare(ctx, "getSlotLeaders", call_get_slot_leaders).await;
    RpcCompare::standard_compare(ctx, "getLeaderSchedule", call_get_leader_schedule).await;
    RpcCompare::standard_compare(ctx, "getVoteAccounts", call_get_vote_accounts).await;

    // ── Phase 13: Program & account lists ────────────────────────────────
    tee_println!("\n{}", " Phase 13: Program & Account Lists ".cyan().bold());

    RpcCompare::standard_compare(ctx, "getProgramAccounts", call_get_program_accounts).await;
    RpcCompare::standard_compare(ctx, "getLargestAccounts", call_get_largest_accounts).await;
    RpcCompare::standard_compare(ctx, "getSupply", call_get_supply).await;

    // Print summary table
    if verbose {
        print_summary(&ctx.results, verbose);
    }
}

// ---------------------------------------------------------------------------
// Comparison result type & display helpers
// ---------------------------------------------------------------------------

/// Result of calling an RPC method: either a stringified success value or an error description.
#[derive(Debug)]
enum RpcCallResult {
    Ok(String, JsonValue),
    Info(String),
    Err(String),
}

/// Create an `RpcCallResult::Ok` from any `Serialize + Debug` value.
/// Stores both a human-readable `Debug` string (for display) and a
/// `serde_json::Value` (for order-independent deep comparison).
fn rpc_ok<T: Serialize + std::fmt::Debug>(v: &T) -> RpcCallResult {
    let display = format!("{v:?}");
    let value = serde_json::to_value(v).unwrap_or_else(|_| JsonValue::String(display.clone()));
    RpcCallResult::Ok(display, value)
}

/// Returns `true` if the error is a 429 Too Many Requests rate-limit response.
fn is_rate_limit_error(err: &ClientError) -> bool {
    if let ClientErrorKind::Reqwest(ref reqwest_err) = *err.kind {
        reqwest_err.status() == Some(reqwest::StatusCode::TOO_MANY_REQUESTS)
    } else {
        false
    }
}

/// Retry an async RPC call indefinitely with exponential backoff when rate-limited (429).
/// Non-429 errors are returned immediately.
async fn retry_rpc<T, F, Fut>(mut f: F) -> Result<T, ClientError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, ClientError>>,
{
    let mut backoff = 1u64;
    loop {
        match f().await {
            Ok(v) => return Ok(v),
            Err(e) if is_rate_limit_error(&e) => {
                tee_println!(
                    "  {} Rate limited (429), retrying in {backoff}s...",
                    "⚠".yellow()
                );
                tokio::time::sleep(Duration::from_secs(backoff)).await;
                backoff = (backoff * 2).min(60);
            }
            Err(e) => return Err(e),
        }
    }
}

impl RpcCallResult {
    fn is_ok(&self) -> bool {
        matches!(self, RpcCallResult::Ok(..))
    }

    fn is_ok_and_eq(&self, other: &Self) -> bool {
        let RpcCallResult::Ok(_, value) = self else {
            return false;
        };

        let RpcCallResult::Ok(_, other_value) = other else {
            return false;
        };

        value == other_value
    }

    fn as_str(&self) -> &str {
        match self {
            RpcCallResult::Ok(s, _) | RpcCallResult::Info(s) | RpcCallResult::Err(s) => s,
        }
    }

    fn status_label(&self) -> colored::ColoredString {
        match self {
            RpcCallResult::Ok(..) => "OK".green(),
            RpcCallResult::Info(_) => "INFO".yellow(),
            RpcCallResult::Err(_) => "ERR".red(),
        }
    }
}

struct ComparisonResult {
    label: String,
    testnet_ok: bool,
    custom_ok: bool,
    match_status: MatchStatus,
}

enum MatchStatus {
    Match,
    Mismatch,
    BothErrored,
    OneErrored,
}

impl MatchStatus {
    fn display(&self) -> colored::ColoredString {
        match self {
            MatchStatus::Match => "MATCH".green().bold(),
            MatchStatus::Mismatch => "MISMATCH".yellow().bold(),
            MatchStatus::BothErrored => "BOTH ERR".red(),
            MatchStatus::OneErrored => "PARTIAL".yellow(),
        }
    }
}

fn truncate_str(s: &str, max_len: usize) -> String {
    if s.len() > max_len {
        format!("{}... (truncated)", &s[..max_len])
    } else {
        s.to_string()
    }
}

struct RpcCompare<'a> {
    custom_client: &'a AsyncRpcClient,
    testnet_client: &'a AsyncRpcClient,
    out_dir: &'a PathBuf,
    log_ts: u64,
    verbose: bool,
    results: Vec<ComparisonResult>,
}

impl<'a> RpcCompare<'a> {
    fn new(
        testnet_client: &'a AsyncRpcClient,
        custom_client: &'a AsyncRpcClient,
        out_dir: &'a PathBuf,
        log_ts: u64,
        verbose: bool,
    ) -> Self {
        Self {
            testnet_client,
            custom_client,
            out_dir,
            log_ts,
            verbose,
            results: Vec::new(),
        }
    }

    async fn compare_latest_blockhash(&mut self) -> Option<String> {
        let (inputs_display, (testnet_res, custom_res)) =
            self.ensured_request(call_get_latest_blockhash).await;

        let maybe_blockhash = testnet_res
            .is_ok_and_eq(&custom_res)
            .then_some(custom_res.as_str().to_string());

        self.display_comparison_save(
            "getLatestBlockhash",
            &inputs_display,
            &testnet_res,
            &custom_res,
        );
        // sleep 1s to avoid rate limiting
        tokio::time::sleep(Duration::from_secs(1)).await;

        maybe_blockhash
    }

    /// Compare getSlot across both endpoints and return the agreed-upon slot value.
    async fn compare_slot(&mut self) -> u64 {
        let (inputs_display, (testnet_res, custom_res)) = self.ensured_request(call_get_slot).await;

        let slot = match custom_res {
            RpcCallResult::Ok(_, ref value) => value.as_u64().expect("getSlot returned non-u64"),
            _ => panic!("getSlot failed on custom endpoint"),
        };

        self.display_comparison_save("getSlot", &inputs_display, &testnet_res, &custom_res);
        tokio::time::sleep(Duration::from_secs(1)).await;

        slot
    }

    /// Fetch a recent block from both endpoints, compare them, and return
    /// the full block value along with extracted signatures and an address
    /// for use by subsequent comparisons.
    async fn compare_block(&mut self, slot: u64) -> (JsonValue, Vec<String>, String) {
        let block_slot = slot;
        tokio::time::sleep(Duration::from_secs(1)).await; // ensure block is available on both endpoints

        let (inputs_display, (testnet_res, custom_res)) = self
            .ensured_request(|client| async move {
                let inputs = format!("slot={block_slot}");
                let res = call_get_block_impl(client, block_slot).await;
                (inputs, res)
            })
            .await;

        // Extract the block value, signatures, and an address from the custom result.
        let block_data = match custom_res {
            RpcCallResult::Ok(_, ref value) => {
                let (sigs, addr) = extract_block_data(value)
                    .expect("getBlock returned a block with no transactions/signatures");
                (value.clone(), sigs, addr)
            }
            _ => panic!("getBlock failed on custom endpoint"),
        };

        self.display_comparison_save("getBlock", &inputs_display, &testnet_res, &custom_res);
        tokio::time::sleep(Duration::from_secs(1)).await;

        block_data
    }

    /// Compare getBlockCommitment using a known slot.
    async fn compare_block_commitment(&mut self, slot: u64) {
        let (inputs_display, (testnet_res, custom_res)) = self
            .ensured_request(
                |client| async move { call_get_block_commitment_impl(client, slot).await },
            )
            .await;

        self.display_comparison_save(
            "getBlockCommitment",
            &inputs_display,
            &testnet_res,
            &custom_res,
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    /// Compare getSignaturesForAddress using an address derived from a block.
    async fn compare_signatures_for_address(&mut self, address: &str) {
        let addr = match Pubkey::from_str(address) {
            Ok(a) => a,
            Err(e) => {
                tee_println!(
                    "  {} skipping getSignaturesForAddress: bad address: {e}",
                    "⚠".yellow()
                );
                return;
            }
        };
        let (testnet_res, custom_res) = tokio::join!(
            call_get_signatures_for_address(self.testnet_client, &addr),
            call_get_signatures_for_address(self.custom_client, &addr),
        );
        let inputs = format!("address={address}");
        self.display_comparison_save(
            "getSignaturesForAddress",
            &inputs,
            &testnet_res.1,
            &custom_res.1,
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    /// Compare getTransaction using a signature derived from a block.
    /// Retries until both endpoints agree, since the transaction is known to exist.
    async fn compare_transaction(&mut self, signature: &str) {
        let sig = Signature::from_str(signature).expect("invalid signature from block");

        let (inputs_display, (testnet_res, custom_res)) = self
            .ensured_request(|client| async move {
                let inputs = format!("signature={sig}");
                let res = call_get_transaction_by_sig(client, &sig).await;
                (inputs, res)
            })
            .await;

        self.display_comparison_save("getTransaction", &inputs_display, &testnet_res, &custom_res);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    /// Compare getSignatureStatuses using signatures derived from a block.
    async fn compare_signature_statuses(&mut self, signatures: &[String]) {
        let sigs: Vec<Signature> = signatures
            .iter()
            .filter_map(|s| Signature::from_str(s).ok())
            .collect();
        if sigs.is_empty() {
            tee_println!(
                "  {} skipping getSignatureStatuses: no valid signatures",
                "⚠".yellow()
            );
            return;
        }
        RpcCompare::ensured_compare(self, "getSignatureStatuses", |client| {
            let sigs = sigs.clone();
            async move { call_get_signature_statuses(client, &sigs).await }
        })
        .await;
    }

    /// Compare getBlocks using a known slot, retrying to ensure match.
    async fn compare_blocks(&mut self, slot: u64) {
        RpcCompare::ensured_compare(self, "getBlocks", |client| async move {
            let start = slot.saturating_sub(50);
            let end = slot.saturating_sub(45);
            let inputs = format!("start={start}, end={end}");
            (inputs, call_get_blocks_impl(client, start, end).await)
        })
        .await;
    }

    /// Compare getBlocksWithLimit using a known slot, retrying to ensure match.
    async fn compare_blocks_with_limit(&mut self, slot: u64) {
        RpcCompare::ensured_compare(self, "getBlocksWithLimit", |client| async move {
            let limit: usize = 5;
            let start = slot.saturating_sub(50);
            let inputs = format!("start={start}, limit={limit}");
            (
                inputs,
                call_get_blocks_with_limit_impl(client, start, limit).await,
            )
        })
        .await;
    }

    fn display_comparison_save(
        &mut self,
        method: &'static str,
        inputs: &str,
        testnet_res: &RpcCallResult,
        custom_res: &RpcCallResult,
    ) {
        let cr = display_comparison(
            self.out_dir,
            self.log_ts,
            method,
            inputs,
            testnet_res,
            custom_res,
            self.verbose,
        );
        self.results.push(cr);
    }

    async fn parallel_execution<F, Fut>(
        &self,
        func: &F,
    ) -> ((String, RpcCallResult), (String, RpcCallResult))
    where
        F: Fn(&'a AsyncRpcClient) -> Fut,
        Fut: std::future::Future<Output = (String, RpcCallResult)>,
    {
        tokio::join!(func(self.testnet_client), func(self.custom_client))
    }

    async fn simple_compare<F, Fut>(&mut self, method: &'static str, func: F)
    where
        F: Fn(&'a AsyncRpcClient) -> Fut,
        Fut: std::future::Future<Output = (String, RpcCallResult)>,
    {
        let ((_, testnet_res), (_, custom_res)) = self.parallel_execution(&func).await;

        self.display_comparison_save(method, "[]", &testnet_res, &custom_res);
        // sleep 1s to avoid rate limiting
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    async fn ensured_request<F, Fut>(&mut self, func: F) -> (String, (RpcCallResult, RpcCallResult))
    where
        F: Fn(&'a AsyncRpcClient) -> Fut,
        Fut: std::future::Future<Output = (String, RpcCallResult)>,
    {
        let ((_, mut testnet_res), (mut custom_inputs, mut custom_res)) =
            self.parallel_execution(&func).await;

        let mut retries = 0;
        while retries < 10 {
            ((_, testnet_res), (custom_inputs, custom_res)) = self.parallel_execution(&func).await;

            if !testnet_res.is_ok_and_eq(&custom_res) {
                retries += 1;
                // sleep 1s to avoid rate limiting
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }

            break;
        }

        let inputs_display = if custom_inputs.is_empty() {
            "[]".to_string()
        } else {
            custom_inputs
        };

        (inputs_display, (testnet_res, custom_res))
    }

    async fn ensured_compare<F, Fut>(&mut self, method: &'static str, func: F)
    where
        F: Fn(&'a AsyncRpcClient) -> Fut,
        Fut: std::future::Future<Output = (String, RpcCallResult)>,
    {
        let (inputs_display, (testnet_res, custom_res)) = self.ensured_request(func).await;

        self.display_comparison_save(method, &inputs_display, &testnet_res, &custom_res);
        // sleep 1s to avoid rate limiting
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    async fn is_blockhash_valid_compare(&mut self, blockhash: Option<String>) {
        let blockhash = blockhash
            .as_deref()
            .map(solana_hash::Hash::from_str)
            .map(|r| r.expect("should be a valid blockhash"));

        let ((_, testnet_res), (custom_inputs, custom_res)) = match blockhash {
            Some(bh) => {
                tokio::join!(
                    call_is_blockhash_valid_impl(self.testnet_client, bh),
                    call_is_blockhash_valid_impl(self.custom_client, bh)
                )
            }
            None => {
                tokio::join!(
                    call_is_blockhash_valid(self.testnet_client),
                    call_is_blockhash_valid(self.custom_client)
                )
            }
        };

        let inputs_display = if custom_inputs.is_empty() {
            "[]".to_string()
        } else {
            custom_inputs
        };

        self.display_comparison_save(
            "isBlockhashValid",
            &inputs_display,
            &testnet_res,
            &custom_res,
        );
        // sleep 1s to avoid rate limiting
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    async fn get_fee_for_message_compare(&mut self) {
        let from = Pubkey::from_str("11111111111111111111111111111114").unwrap();
        let to = Pubkey::from_str("11111111111111111111111111111115").unwrap();
        let lamports: u64 = 1;
        let inputs = format!("from={from}, to={to}, lamports={lamports}");
        let (testnet_res, custom_res) = tokio::join!(
            call_get_fee_for_message_impl(self.testnet_client, from, to, lamports),
            call_get_fee_for_message_impl(self.custom_client, from, to, lamports)
        );

        self.display_comparison_save("getFeeForMessage", &inputs, &testnet_res, &custom_res);
        // sleep 1s to avoid rate limiting
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    /// Test getIdentity on both endpoints independently (identities will differ).
    async fn identity_test(&mut self) {
        let label = "getIdentity";
        let (_, testnet_res) = call_get_identity(self.testnet_client).await;
        let (_, custom_res) = call_get_identity(self.custom_client).await;

        let testnet_ok = testnet_res.is_ok();
        let custom_ok = custom_res.is_ok();

        tee_println!("{}", "─".repeat(80).dimmed());
        tee_println!("{}", label.cyan().bold());
        tee_println!("  {} {}", "Inputs:".dimmed(), "[]");
        tee_println!(
            "  {} [{}]: {}",
            "Testnet".blue().bold(),
            testnet_res.status_label(),
            truncate_str(testnet_res.as_str(), 200)
        );
        tee_println!(
            "  {} [{}]: {}",
            "Custom ".magenta().bold(),
            custom_res.status_label(),
            truncate_str(custom_res.as_str(), 200)
        );

        let match_status = if testnet_ok && custom_ok {
            MatchStatus::Match
        } else if !testnet_ok && !custom_ok {
            MatchStatus::BothErrored
        } else {
            MatchStatus::OneErrored
        };

        self.results.push(ComparisonResult {
            label: label.to_string(),
            testnet_ok,
            custom_ok,
            match_status,
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    async fn simulate_transaction_compare<F, Fut>(
        &mut self,
        label: &'static str,
        payer: &'a Keypair,
        recipient: &'a Pubkey,
        lamports: u64,
        func: F,
    ) where
        F: Fn(&'a AsyncRpcClient, &'a Keypair, &'a Pubkey, u64, solana_hash::Hash) -> Fut,
        Fut: std::future::Future<Output = RpcCallResult>,
    {
        let inputs = format!(
            "from={}, to={recipient}, lamports={lamports}",
            payer.pubkey()
        );
        let blockhash = {
            let (testnet_res, custom_res) = tokio::join!(
                self.testnet_client.get_latest_blockhash(),
                self.custom_client.get_latest_blockhash(),
            );
            testnet_res.unwrap_or(custom_res.unwrap())
        };
        let (mut testnet_res, mut custom_res) = tokio::join!(
            func(self.testnet_client, payer, recipient, lamports, blockhash),
            func(self.custom_client, payer, recipient, lamports, blockhash),
        );
        let mut retries = 0;
        while !testnet_res.is_ok_and_eq(&custom_res) && retries < 10 {
            retries += 1;
            tokio::time::sleep(Duration::from_secs(1)).await;
            (testnet_res, custom_res) = tokio::join!(
                func(self.testnet_client, payer, recipient, lamports, blockhash),
                func(self.custom_client, payer, recipient, lamports, blockhash),
            );
        }
        self.display_comparison_save(label, &inputs, &testnet_res, &custom_res);
        // sleep 1s to avoid rate limiting
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    async fn simulate_transaction_fail_compare(
        &mut self,
        payer: &'a Keypair,
        recipient: &'a Pubkey,
    ) {
        // Simulate sending far more lamports than available — simulation should report an error.
        let lamports: u64 = 999_999_000_000_000;
        self.simulate_transaction_compare(
            "simulateTransaction (expected failure)",
            payer,
            recipient,
            lamports,
            call_simulate_transaction_fail_impl,
        )
        .await;
    }

    async fn simulate_transaction_success_compare(
        &mut self,
        payer: &'a Keypair,
        recipient: &'a Pubkey,
    ) {
        let lamports: u64 = 10_000_000; // 0.01 SOL
        self.simulate_transaction_compare(
            "simulateTransaction (success)",
            payer,
            recipient,
            lamports,
            call_simulate_transaction_success_impl,
        )
        .await;
    }

    async fn send_transaction_validate_fail(&mut self, payer: &'a Keypair, recipient: &'a Pubkey) {
        let label = "sendTransaction (expected failure)";
        let lamports: u64 = 999_999_000_000_000;
        let inputs = format!(
            "from={}, to={recipient}, lamports={lamports}",
            payer.pubkey()
        );
        let (match_status, result) = match call_send_transaction_impl(
            self.custom_client,
            payer,
            recipient,
            lamports,
        )
        .await
        {
            Ok(sig) => (
                MatchStatus::Mismatch,
                RpcCallResult::Err(format!("unexpectedly succeeded: {sig:?}")),
            ),
            Err(e) => (
                MatchStatus::Match,
                RpcCallResult::Info(format!("correctly rejected: {e}")),
            ),
        };
        tee_println!("{}", "─".repeat(80).dimmed());
        tee_println!("{}", label.cyan().bold());
        tee_println!("  {} {}", "Inputs:".dimmed(), inputs);
        self.results.push(ComparisonResult {
            label: label.to_string(),
            testnet_ok: true,
            custom_ok: true,
            match_status,
        });
        tee_println!(
            "  {} [{}] {}",
            "Result:".dimmed(),
            result.status_label(),
            truncate_str(result.as_str(), MAX_PRINT_LENGTH)
        );
        // sleep 1s to avoid rate limiting
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    async fn send_transaction_validate_success(
        &mut self,
        payer: &'a Keypair,
        recipient: &'a Pubkey,
    ) {
        let label = "sendTransaction (success)";
        let lamports: u64 = 10_000_000; // 0.01 SOL
        let inputs = format!(
            "from={}, to={recipient}, lamports={lamports}",
            payer.pubkey()
        );
        let signature = match call_send_transaction_impl(
            self.custom_client,
            payer,
            recipient,
            lamports,
        )
        .await
        {
            Ok(sig) => sig,
            Err(e) => {
                tee_println!("{}", "─".repeat(80).dimmed());
                tee_println!("{}", label.cyan().bold());
                tee_println!("  {} {}", "Inputs:".dimmed(), inputs);
                tee_println!(
                    "  {} {:?}",
                    "Result:".dimmed(),
                    RpcCallResult::Err(format!("unexpectedly failed: {e}"))
                );
                self.results.push(ComparisonResult {
                    label: label.to_string(),
                    testnet_ok: true,
                    custom_ok: false,
                    match_status: MatchStatus::Mismatch,
                });
                return;
            }
        };

        tee_println!("{}", "─".repeat(80).dimmed());
        tee_println!("{}", label.cyan().bold());
        tee_println!("  {} {}", "Inputs:".dimmed(), inputs);

        let (match_status, result) = 'blk: {
            let mut retries = 0;
            while retries < 30 {
                let result = self
                    .custom_client
                    .get_signature_status_with_commitment(&signature, CommitmentConfig::processed())
                    .await;
                if result.is_ok_and(|r| r.is_some_and(|v| v.is_ok())) {
                    break 'blk (
                        MatchStatus::Match,
                        RpcCallResult::Info(signature.to_string()),
                    );
                }
                retries += 1;
                tokio::time::sleep(Duration::from_secs(1)).await;
            }

            (
                MatchStatus::Mismatch,
                RpcCallResult::Err("transaction not confirmed after 10 retries".to_string()),
            )
        };
        self.results.push(ComparisonResult {
            label: label.to_string(),
            testnet_ok: true,
            custom_ok: true,
            match_status,
        });
        tee_println!(
            "  {} [{}] {}",
            "Result:".dimmed(),
            result.status_label(),
            truncate_str(result.as_str(), MAX_PRINT_LENGTH)
        );
        // sleep 1s to avoid rate limiting
        // tokio::time::sleep(Duration::from_secs(1)).await;
    }

    async fn standard_compare<F, Fut>(&mut self, method: &'static str, func: F)
    where
        F: Fn(&'a AsyncRpcClient) -> Fut,
        Fut: std::future::Future<Output = (String, RpcCallResult)>,
    {
        let ((_, testnet_res), (custom_inputs, custom_res)) = self.parallel_execution(&func).await;

        let inputs_display = if custom_inputs.is_empty() {
            "[]".to_string()
        } else {
            custom_inputs
        };

        self.display_comparison_save(method, &inputs_display, &testnet_res, &custom_res);
        // sleep 1s to avoid rate limiting
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Produce a canonical JSON string where arrays are sorted and object keys are
/// ordered, so that two semantically-equal values always produce the same string.
fn canonical_json(v: &JsonValue) -> String {
    match v {
        JsonValue::Array(arr) => {
            let mut items: Vec<String> = arr.iter().map(canonical_json).collect();
            items.sort();
            format!("[{}]", items.join(","))
        }
        JsonValue::Object(obj) => {
            let mut entries: Vec<String> = obj
                .iter()
                .map(|(k, v)| {
                    format!(
                        "{}:{}",
                        serde_json::to_string(k).unwrap_or_default(),
                        canonical_json(v)
                    )
                })
                .collect();
            entries.sort();
            format!("{{{}}}", entries.join(","))
        }
        _ => serde_json::to_string(v).unwrap_or_default(),
    }
}

/// Keys to ignore when comparing RPC responses (they will always differ).
const IGNORED_COMPARE_KEYS: &[&str] = &["apiVersion"];

/// Deep-compare two `serde_json::Value` trees.  Arrays are compared as
/// multisets (order-independent) and objects are compared by key regardless
/// of insertion order.  Keys in `IGNORED_COMPARE_KEYS` are skipped.
fn deep_eq_unordered(a: &JsonValue, b: &JsonValue) -> bool {
    match (a, b) {
        (JsonValue::Array(arr_a), JsonValue::Array(arr_b)) => {
            if arr_a.len() != arr_b.len() {
                return false;
            }
            let sorted = |arr: &[JsonValue]| -> Vec<String> {
                let mut v: Vec<String> = arr.iter().map(canonical_json).collect();
                v.sort();
                v
            };
            sorted(arr_a) == sorted(arr_b)
        }
        (JsonValue::Object(obj_a), JsonValue::Object(obj_b)) => {
            let count = |o: &serde_json::Map<String, JsonValue>| -> usize {
                o.keys()
                    .filter(|k| !IGNORED_COMPARE_KEYS.contains(&k.as_str()))
                    .count()
            };
            if count(obj_a) != count(obj_b) {
                return false;
            }
            obj_a
                .iter()
                .filter(|(k, _)| !IGNORED_COMPARE_KEYS.contains(&k.as_str()))
                .all(|(k, v)| obj_b.get(k).is_some_and(|bv| deep_eq_unordered(v, bv)))
        }
        _ => a == b,
    }
}

/// Return a list of human-readable descriptions of where two `JsonValue` trees
/// differ.  Paths are expressed in dot-notation (e.g. `.foo.bar[2]`).
/// Keys in `IGNORED_COMPARE_KEYS` are skipped.
fn diff_json(path: &str, a: &JsonValue, b: &JsonValue) -> Vec<String> {
    let mut diffs = Vec::new();
    match (a, b) {
        (JsonValue::Object(obj_a), JsonValue::Object(obj_b)) => {
            let mut all_keys: Vec<&String> = obj_a
                .keys()
                .chain(obj_b.keys())
                .filter(|k| !IGNORED_COMPARE_KEYS.contains(&k.as_str()))
                .collect();
            all_keys.sort();
            all_keys.dedup();
            for k in all_keys {
                let child_path = if path.is_empty() {
                    k.clone()
                } else {
                    format!("{path}.{k}")
                };
                match (obj_a.get(k), obj_b.get(k)) {
                    (Some(va), Some(vb)) => {
                        diffs.extend(diff_json(&child_path, va, vb));
                    }
                    (Some(_), None) => {
                        diffs.push(format!(
                            "{child_path}: present in testnet, missing in custom"
                        ));
                    }
                    (None, Some(_)) => {
                        diffs.push(format!(
                            "{child_path}: missing in testnet, present in custom"
                        ));
                    }
                    (None, None) => unreachable!(),
                }
            }
        }
        (JsonValue::Array(arr_a), JsonValue::Array(arr_b)) => {
            if !deep_eq_unordered(a, b) {
                let label = if path.is_empty() { "(root)" } else { path };
                if arr_a.len() != arr_b.len() {
                    diffs.push(format!(
                        "{label}: array length differs (testnet={}, custom={})",
                        arr_a.len(),
                        arr_b.len()
                    ));
                }
                // Show the first concrete element-level difference.
                let trunc_val = |v: &JsonValue| -> String {
                    let s = serde_json::to_string(v).unwrap_or_else(|_| format!("{v:?}"));
                    truncate_str(&s, 200)
                };
                // Sort both sides canonically so index-based comparison is meaningful.
                let mut sorted_a: Vec<String> = arr_a.iter().map(canonical_json).collect();
                let mut sorted_b: Vec<String> = arr_b.iter().map(canonical_json).collect();
                sorted_a.sort();
                sorted_b.sort();
                // Items in testnet but not in custom.
                let mut only_testnet: Vec<&str> = Vec::new();
                let mut only_custom: Vec<&str> = Vec::new();
                let mut ia = 0;
                let mut ib = 0;
                while ia < sorted_a.len() && ib < sorted_b.len() {
                    match sorted_a[ia].cmp(&sorted_b[ib]) {
                        std::cmp::Ordering::Equal => {
                            ia += 1;
                            ib += 1;
                        }
                        std::cmp::Ordering::Less => {
                            only_testnet.push(&sorted_a[ia]);
                            ia += 1;
                        }
                        std::cmp::Ordering::Greater => {
                            only_custom.push(&sorted_b[ib]);
                            ib += 1;
                        }
                    }
                }
                for item in sorted_a.iter().skip(ia) {
                    only_testnet.push(item);
                }
                for item in sorted_b.iter().skip(ib) {
                    only_custom.push(item);
                }
                if let Some(first) = only_testnet.first() {
                    diffs.push(format!(
                        "{label}: first item only in testnet: {}",
                        truncate_str(first, 200)
                    ));
                }
                if let Some(first) = only_custom.first() {
                    diffs.push(format!(
                        "{label}: first item only in custom: {}",
                        truncate_str(first, 200)
                    ));
                }
                // For same-length arrays where elements differ pairwise, also
                // try positional comparison on original order.
                if arr_a.len() == arr_b.len() && only_testnet.is_empty() && only_custom.is_empty() {
                    for (i, (ea, eb)) in arr_a.iter().zip(arr_b.iter()).enumerate() {
                        if !deep_eq_unordered(ea, eb) {
                            let child = format!("{label}[{i}]");
                            diffs.push(format!(
                                "{child}: testnet={} | custom={}",
                                trunc_val(ea),
                                trunc_val(eb)
                            ));
                            break;
                        }
                    }
                }
            }
        }
        _ => {
            if a != b {
                let label = if path.is_empty() { "(root)" } else { path };
                let trunc = |v: &JsonValue| -> String {
                    let s = serde_json::to_string(v).unwrap_or_else(|_| format!("{v:?}"));
                    truncate_str(&s, 120)
                };
                diffs.push(format!(
                    "{label}: testnet={} | custom={}",
                    trunc(a),
                    trunc(b)
                ));
            }
        }
    }
    diffs
}

const MAX_PRINT_LENGTH: usize = 200;

fn display_comparison(
    out_dir: &Path,
    log_ts: u64,
    label: &str,
    inputs: &str,
    testnet_res: &RpcCallResult,
    custom_res: &RpcCallResult,
    verbose: bool,
) -> ComparisonResult {
    tee_println!("{}", "─".repeat(80).dimmed());
    tee_println!("{}", label.cyan().bold());
    tee_println!("  {} {}", "Inputs:".dimmed(), inputs);

    // Determine match status
    let match_status = match (testnet_res, custom_res) {
        (RpcCallResult::Ok(_, val_a), RpcCallResult::Ok(_, val_b)) => {
            if deep_eq_unordered(val_a, val_b) {
                MatchStatus::Match
            } else {
                MatchStatus::Mismatch
            }
        }
        (RpcCallResult::Err(_), RpcCallResult::Err(_)) => MatchStatus::BothErrored,
        (RpcCallResult::Info(_), RpcCallResult::Info(_)) => MatchStatus::Match,
        _ => MatchStatus::OneErrored,
    };

    tee_println!(
        "  {} [{}]: {}",
        "Testnet".blue().bold(),
        testnet_res.status_label(),
        truncate_str(testnet_res.as_str(), MAX_PRINT_LENGTH)
    );
    tee_println!(
        "  {} [{}]: {}",
        "Custom ".magenta().bold(),
        custom_res.status_label(),
        truncate_str(custom_res.as_str(), MAX_PRINT_LENGTH)
    );

    // On mismatch where both succeeded, show where they differ and write per-cluster files.
    if let (MatchStatus::Mismatch, RpcCallResult::Ok(_, val_a), RpcCallResult::Ok(_, val_b)) =
        (&match_status, testnet_res, custom_res)
    {
        if verbose {
            let diffs = diff_json("", val_a, val_b);
            if !diffs.is_empty() {
                tee_println!("  {} differences:", "Diff:".yellow().bold());
                for d in &diffs {
                    tee_println!("    {}", d.yellow());
                }
            }
        }

        // Sanitise label for filesystem (replace spaces, parens, etc.)
        let safe_label: String = label
            .chars()
            .map(|c| {
                if c.is_alphanumeric() || c == '-' {
                    c
                } else {
                    '_'
                }
            })
            .collect();

        // Write mismatch files into a per-run subdirectory: {out_dir}/{log_ts}/
        let mismatch_dir = out_dir.join(log_ts.to_string());
        if let Err(err) = fs::create_dir_all(&mismatch_dir) {
            tee_println!(
                "  {} create dir error: {err}",
                mismatch_dir.display().to_string().red()
            );
        }

        // Write individual cluster output files: {method}_{cluster}.txt
        let testnet_path = mismatch_dir.join(format!("{safe_label}_testnet.txt"));
        let custom_path = mismatch_dir.join(format!("{safe_label}_custom.txt"));

        let pretty_testnet = serde_json::to_string_pretty(val_a)
            .unwrap_or_else(|_| testnet_res.as_str().to_string());
        let pretty_custom =
            serde_json::to_string_pretty(val_b).unwrap_or_else(|_| custom_res.as_str().to_string());

        if let Err(err) = fs::write(&testnet_path, &pretty_testnet) {
            tee_println!(
                "  {} write error: {err}",
                testnet_path.display().to_string().red()
            );
        } else if verbose {
            tee_println!("  {} {}", "Wrote:".dimmed(), testnet_path.display());
        }
        if let Err(err) = fs::write(&custom_path, &pretty_custom) {
            tee_println!(
                "  {} write error: {err}",
                custom_path.display().to_string().red()
            );
        } else if verbose {
            tee_println!("  {} {}", "Wrote:".dimmed(), custom_path.display());
        }
    }

    // Write combined comparison output to file
    let path = out_dir.join(format!("{label}.txt"));
    let file_content = format!(
        "=== {label} ===\n\
         Inputs:  {inputs}\n\
         Testnet: {}\n\
         Custom:  {}\n\
         Status:  {}\n",
        testnet_res.as_str(),
        custom_res.as_str(),
        match &match_status {
            MatchStatus::Match => "MATCH",
            MatchStatus::Mismatch => "MISMATCH",
            MatchStatus::BothErrored => "BOTH ERRORED",
            MatchStatus::OneErrored => "PARTIAL (one errored)",
        }
    );
    if let Err(err) = fs::write(&path, &file_content) {
        tee_println!("  {} write error: {err}", label.red());
    }

    ComparisonResult {
        label: label.to_string(),
        testnet_ok: testnet_res.is_ok(),
        custom_ok: custom_res.is_ok(),
        match_status,
    }
}

fn print_summary(results: &[ComparisonResult], verbose: bool) {
    tee_println!("\n{}", "═".repeat(80).cyan());
    tee_println!("{}", " COMPARISON SUMMARY ".cyan().bold());
    tee_println!("{}", "═".repeat(80).cyan());

    if verbose {
        tee_println!(
            "  {:<40} {:>8} {:>8} {:>12}",
            "RPC Method".bold(),
            "Testnet".blue().bold(),
            "Custom".magenta().bold(),
            "Comparison".bold()
        );
    } else {
        tee_println!(
            "  {:<40} {:>8} {:>8}",
            "RPC Method".bold(),
            "Testnet".blue().bold(),
            "Custom".magenta().bold()
        );
    }
    tee_println!("  {}", "─".repeat(70).dimmed());

    let mut match_count = 0u32;
    let mut mismatch_count = 0u32;
    let mut error_count = 0u32;

    for r in results {
        let testnet_status = if r.testnet_ok {
            "OK".green()
        } else {
            "ERR".red()
        };
        let custom_status = if r.custom_ok {
            "OK".green()
        } else {
            "ERR".red()
        };

        match &r.match_status {
            MatchStatus::Match => match_count += 1,
            MatchStatus::Mismatch => mismatch_count += 1,
            MatchStatus::BothErrored | MatchStatus::OneErrored => error_count += 1,
        }

        if verbose {
            tee_println!(
                "  {:<40} {:>8} {:>8} {:>12}",
                r.label,
                testnet_status,
                custom_status,
                r.match_status.display()
            );
        } else {
            tee_println!(
                "  {:<40} {:>8} {:>8}",
                r.label,
                testnet_status,
                custom_status
            );
        }
    }

    tee_println!("  {}", "─".repeat(70).dimmed());
    tee_println!(
        "  Total: {} methods | {} match | {} mismatch | {} errors",
        results.len().to_string().bold(),
        match_count.to_string().green().bold(),
        mismatch_count.to_string().yellow().bold(),
        error_count.to_string().red().bold(),
    );
    tee_println!("{}\n", "═".repeat(80).cyan());
}

fn get_or_create_wallet(path: &Path) -> Keypair {
    if path.exists() {
        match read_keypair_file(path) {
            Ok(kp) => {
                tee_println!("loaded keypair from {}: {}", path.display(), kp.pubkey());
                return kp;
            }
            Err(e) => {
                tee_println!(
                    "failed to read {}: {e}; generating new keypair",
                    path.display()
                );
            }
        }
    }
    let kp = Keypair::new();
    if let Err(e) = write_keypair_file(&kp, path) {
        tee_println!("warning: could not write {}: {e}", path.display());
    } else {
        tee_println!("created new keypair in {}: {}", path.display(), kp.pubkey());
    }
    kp
}

async fn call_get_version(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    match retry_rpc(|| client.get_version()).await {
        Ok(v) => (String::new(), rpc_ok(&v)),
        Err(e) => (String::new(), RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_identity(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    match retry_rpc(|| client.get_identity()).await {
        Ok(v) => (String::new(), rpc_ok(&v)),
        Err(e) => (String::new(), RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_genesis_hash(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    match retry_rpc(|| client.get_genesis_hash()).await {
        Ok(v) => (String::new(), rpc_ok(&v)),
        Err(e) => (String::new(), RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_health(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    match retry_rpc(|| client.get_health()).await {
        Ok(v) => (String::new(), rpc_ok(&v)),
        Err(e) => {
            let err_debug = format!("{e:?}");
            if err_debug.contains("RPC response error -32005:") {
                (
                    String::new(),
                    RpcCallResult::Info(format!("NodeUnhealthy: {err_debug}")),
                )
            } else {
                (String::new(), RpcCallResult::Err(err_debug))
            }
        }
    }
}

async fn call_get_slot(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    match retry_rpc(|| client.get_slot()).await {
        Ok(v) => (String::new(), rpc_ok(&v)),
        Err(e) => (String::new(), RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_block_height(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    match retry_rpc(|| client.get_block_height()).await {
        Ok(v) => (String::new(), rpc_ok(&v)),
        Err(e) => (String::new(), RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_transaction_count(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    match retry_rpc(|| client.get_transaction_count()).await {
        Ok(v) => (String::new(), rpc_ok(&v)),
        Err(e) => (String::new(), RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_epoch_info(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    match retry_rpc(|| client.get_epoch_info()).await {
        Ok(v) => (String::new(), rpc_ok(&v)),
        Err(e) => (String::new(), RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_latest_blockhash(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    match retry_rpc(|| client.get_latest_blockhash()).await {
        Ok(v) => (String::new(), rpc_ok(&v)),
        Err(e) => (String::new(), RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_is_blockhash_valid(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    let blockhash = match retry_rpc(|| client.get_latest_blockhash()).await {
        Ok(h) => h,
        Err(e) => {
            return (
                "blockhash=(failed to derive)".into(),
                RpcCallResult::Err(format!("could not get blockhash: {e:?}")),
            );
        }
    };
    call_is_blockhash_valid_impl(client, blockhash).await
}

async fn call_is_blockhash_valid_impl(
    client: &AsyncRpcClient,
    blockhash: solana_hash::Hash,
) -> (String, RpcCallResult) {
    let inputs = format!("blockhash={blockhash}");
    match retry_rpc(|| client.is_blockhash_valid(&blockhash, client.commitment())).await {
        Ok(v) => (inputs, rpc_ok(&v)),
        Err(e) => (inputs, RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_fee_for_message_impl(
    client: &AsyncRpcClient,
    from: Pubkey,
    to: Pubkey,
    lamports: u64,
) -> RpcCallResult {
    let ix = transfer(&from, &to, lamports);
    let latest_blockhash = match retry_rpc(|| client.get_latest_blockhash()).await {
        Ok(h) => h,
        Err(e) => {
            return RpcCallResult::Err(format!("could not get blockhash: {e:?}"));
        }
    };
    let message = Message::new_with_blockhash(&[ix], Some(&from), &latest_blockhash);
    match retry_rpc(|| client.get_fee_for_message(&message)).await {
        Ok(v) => rpc_ok(&v),
        Err(e) => RpcCallResult::Err(format!("{e:?}")),
    }
}

async fn call_get_minimum_balance_for_rent_exemption(
    client: &AsyncRpcClient,
) -> (String, RpcCallResult) {
    let data_length: usize = 0;
    let inputs = format!("data_length={data_length}");
    match retry_rpc(|| client.get_minimum_balance_for_rent_exemption(data_length)).await {
        Ok(v) => (inputs, rpc_ok(&v)),
        Err(e) => (inputs, RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_stake_minimum_delegation(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    match retry_rpc(|| client.get_stake_minimum_delegation()).await {
        Ok(v) => (String::new(), rpc_ok(&v)),
        Err(e) => (String::new(), RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_epoch_schedule(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    match retry_rpc(|| client.get_epoch_schedule()).await {
        Ok(v) => (String::new(), rpc_ok(&v)),
        Err(e) => (String::new(), RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_inflation_governor(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    match retry_rpc(|| client.get_inflation_governor()).await {
        Ok(v) => (String::new(), rpc_ok(&v)),
        Err(e) => (String::new(), RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_inflation_rate(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    match retry_rpc(|| client.get_inflation_rate()).await {
        Ok(v) => (String::new(), rpc_ok(&v)),
        Err(e) => (String::new(), RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_cluster_nodes(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    match retry_rpc(|| client.get_cluster_nodes()).await {
        Ok(v) => (String::new(), rpc_ok(&v)),
        Err(e) => (String::new(), RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_balance(client: &AsyncRpcClient, pubkey: &Pubkey) -> (String, RpcCallResult) {
    let inputs = format!("pubkey={pubkey}");
    match retry_rpc(|| client.get_balance(pubkey)).await {
        Ok(v) => (inputs, rpc_ok(&v)),
        Err(e) => (inputs, RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_account_info(
    client: &AsyncRpcClient,
    pubkey: &Pubkey,
) -> (String, RpcCallResult) {
    let inputs = format!("pubkey={pubkey}");
    match retry_rpc(|| client.get_account(pubkey)).await {
        Ok(v) => (inputs, rpc_ok(&v)),
        Err(e) => (inputs, RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_multiple_accounts(
    client: &AsyncRpcClient,
    wallet1: &Pubkey,
    wallet2: &Pubkey,
) -> (String, RpcCallResult) {
    let inputs = format!("pubkeys=[{wallet1}, {wallet2}]");
    let pubkeys = vec![*wallet1, *wallet2];
    match retry_rpc(|| client.get_multiple_accounts(&pubkeys)).await {
        Ok(v) => (inputs, rpc_ok(&v)),
        Err(e) => (inputs, RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_token_account_balance(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    // First, find a real token account by querying the largest accounts for the wSOL mint.
    let mint = Pubkey::from_str("So11111111111111111111111111111111111111112").unwrap();
    let token_account = Pubkey::from_str("BxTYH4dfrLbxEgw52ow7aQDuTFVsvnXtg9zik2tbyKqM").unwrap();
    // let token_account = match retry_rpc(|| client.get_token_largest_accounts(&mint)).await {
    //     Ok(accounts) if !accounts.is_empty() => Pubkey::from_str(&accounts[0].address).unwrap(),
    //     Ok(_) => {
    //         return (
    //             format!("mint={mint}, token_account=(none found)"),
    //             RpcCallResult::Info(
    //                 "no token accounts found for wSOL mint; cannot test getTokenAccountBalance"
    //                     .to_string(),
    //             ),
    //         );
    //     }
    //     Err(e) => {
    //         return (
    //             format!("mint={mint}, token_account=(lookup failed)"),
    //             RpcCallResult::Err(format!(
    //                 "failed to discover a token account via getTokenLargestAccounts: {e:?}"
    //             )),
    //         );
    //     }
    // };

    let inputs = format!("mint={mint}, token_account={token_account}");
    match retry_rpc(|| client.get_token_account_balance(&token_account)).await {
        Ok(v) => (inputs, rpc_ok(&v)),
        Err(e) => (inputs, RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_token_supply(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    let mint = Pubkey::from_str("So11111111111111111111111111111111111111112").unwrap();
    let inputs = format!("mint={mint}");
    match retry_rpc(|| client.get_token_supply(&mint)).await {
        Ok(v) => (inputs, rpc_ok(&v)),
        Err(e) => (inputs, RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_block_time(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    let slot = match retry_rpc(|| client.get_slot()).await {
        Ok(v) => v,
        Err(e) => {
            return (
                "slot=(failed to derive)".into(),
                RpcCallResult::Err(format!("could not get slot: {e:?}")),
            );
        }
    };
    let inputs = format!("slot={slot}");
    match retry_rpc(|| client.get_block_time(slot)).await {
        Ok(v) => (inputs, rpc_ok(&v)),
        Err(e) => (inputs, RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_block_commitment_impl(
    client: &AsyncRpcClient,
    slot: u64,
) -> (String, RpcCallResult) {
    let inputs = format!("slot={slot}");
    let url = client.url();
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getBlockCommitment",
        "params": [slot]
    });
    let http_client = reqwest::Client::new();
    match http_client.post(&url).json(&body).send().await {
        Ok(resp) => match resp.json::<JsonValue>().await {
            Ok(json) => {
                if let Some(result) = json.get("result") {
                    (
                        inputs,
                        RpcCallResult::Ok(format!("{result}"), result.clone()),
                    )
                } else if let Some(err) = json.get("error") {
                    (inputs, RpcCallResult::Err(format!("{err}")))
                } else {
                    (
                        inputs,
                        RpcCallResult::Err(format!("unexpected response: {json}")),
                    )
                }
            }
            Err(e) => (inputs, RpcCallResult::Err(format!("parse error: {e}"))),
        },
        Err(e) => (inputs, RpcCallResult::Err(format!("request error: {e}"))),
    }
}

async fn call_get_first_available_block(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    match retry_rpc(|| client.get_first_available_block()).await {
        Ok(v) => (String::new(), rpc_ok(&v)),
        Err(e) => (String::new(), RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_minimum_ledger_slot(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    match retry_rpc(|| client.minimum_ledger_slot()).await {
        Ok(v) => (String::new(), rpc_ok(&v)),
        Err(e) => (String::new(), RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_blocks_impl(client: &AsyncRpcClient, start: u64, end: u64) -> RpcCallResult {
    match retry_rpc(|| client.get_blocks(start, Some(end))).await {
        Ok(v) => rpc_ok(&v),
        Err(e) => RpcCallResult::Err(format!("{e:?}")),
    }
}

async fn call_get_blocks_with_limit_impl(
    client: &AsyncRpcClient,
    start: u64,
    limit: usize,
) -> RpcCallResult {
    match retry_rpc(|| client.get_blocks_with_limit(start, limit)).await {
        Ok(v) => rpc_ok(&v),
        Err(e) => RpcCallResult::Err(format!("{e:?}")),
    }
}

async fn call_get_max_retransmit_slot(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    match retry_rpc(|| client.get_max_retransmit_slot()).await {
        Ok(v) => (String::new(), rpc_ok(&v)),
        Err(e) => (String::new(), RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_max_shred_insert_slot(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    match retry_rpc(|| client.get_max_shred_insert_slot()).await {
        Ok(v) => (String::new(), rpc_ok(&v)),
        Err(e) => (String::new(), RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_signatures_for_address(
    client: &AsyncRpcClient,
    address: &Pubkey,
) -> (String, RpcCallResult) {
    let inputs = format!("address={address}");
    match retry_rpc(|| client.get_signatures_for_address(address)).await {
        Ok(v) => (inputs, rpc_ok(&v)),
        Err(e) => (inputs, RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_block_impl(client: &AsyncRpcClient, slot: u64) -> RpcCallResult {
    match retry_rpc(|| client.get_block(slot)).await {
        Ok(v) => rpc_ok(&v),
        Err(e) => {
            let err_debug = format!("{e:?}");
            if err_debug.contains("BlockNotAvailable") {
                RpcCallResult::Info(err_debug)
            } else {
                RpcCallResult::Err(err_debug)
            }
        }
    }
}

/// Extract signatures and the first fee-payer address from a serialised block value.
/// Returns `(signatures, address)` if extraction succeeds.
fn extract_block_data(block_value: &JsonValue) -> Option<(Vec<String>, String)> {
    let txs = block_value.get("transactions").and_then(|v| v.as_array())?;
    let mut signatures: Vec<String> = Vec::new();
    let mut address: Option<String> = None;

    for tx in txs {
        // Each EncodedTransactionWithStatusMeta serialises as
        // { "transaction": ..., "meta": ..., "version": ... }
        let inner = tx.get("transaction")?;

        // For JSON-encoded transactions, inner is a UiTransaction with
        // "signatures" and "message" fields.
        if let Some(sigs) = inner.get("signatures").and_then(|v| v.as_array()) {
            for sig in sigs {
                if let Some(s) = sig.as_str() {
                    signatures.push(s.to_string());
                }
            }
        }

        // Extract the fee payer (first account key) from the first tx that has one.
        if address.is_none() {
            let keys = inner
                .pointer("/message/accountKeys")
                .and_then(|v| v.as_array());
            let Some(keys) = keys else {
                continue;
            };
            let Some(first) = keys.first().and_then(|k| k.as_str()) else {
                continue;
            };
            address = Some(first.to_string());
        }
    }

    let address = address?;
    if signatures.is_empty() {
        return None;
    }
    Some((signatures, address))
}

/// Fetch a transaction by a known signature (for use with block-derived data).
async fn call_get_transaction_by_sig(
    client: &AsyncRpcClient,
    signature: &Signature,
) -> RpcCallResult {
    match retry_rpc(|| client.get_transaction(signature, UiTransactionEncoding::Json)).await {
        Ok(v) => rpc_ok(&v),
        Err(e) => {
            let err_debug = format!("{e:?}");
            if err_debug.contains("TransactionNotFound") || err_debug.contains("not found") {
                RpcCallResult::Info(err_debug)
            } else {
                RpcCallResult::Err(err_debug)
            }
        }
    }
}

async fn call_get_recent_performance_samples(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    let limit: usize = 5;
    let inputs = format!("limit={limit}");
    match retry_rpc(|| client.get_recent_performance_samples(Some(limit))).await {
        Ok(v) => (inputs, rpc_ok(&v)),
        Err(e) => (inputs, RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_recent_prioritization_fees(
    client: &AsyncRpcClient,
    wallet1: &Pubkey,
) -> (String, RpcCallResult) {
    let inputs = format!("addresses=[{wallet1}]");
    let addresses = vec![*wallet1];
    match retry_rpc(|| client.get_recent_prioritization_fees(&addresses)).await {
        Ok(v) => (inputs, rpc_ok(&v)),
        Err(e) => (inputs, RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_inflation_reward(
    client: &AsyncRpcClient,
    wallet1: &Pubkey,
) -> (String, RpcCallResult) {
    let inputs = format!("addresses=[{wallet1}], epoch=None");
    let addresses = vec![*wallet1];
    match retry_rpc(|| client.get_inflation_reward(&addresses, None)).await {
        Ok(v) => (inputs, rpc_ok(&v)),
        Err(e) => {
            let err_debug = format!("{e:?}");
            if err_debug.contains("BlockNotAvailable") {
                (inputs, RpcCallResult::Info(err_debug))
            } else {
                (inputs, RpcCallResult::Err(err_debug))
            }
        }
    }
}

async fn call_get_block_production(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    match retry_rpc(|| client.get_block_production()).await {
        Ok(v) => (String::new(), rpc_ok(&v)),
        Err(e) => (String::new(), RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_slot_leader(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    let slot = match retry_rpc(|| client.get_slot()).await {
        Ok(v) => v,
        Err(e) => {
            return (
                "slot=(failed to derive)".into(),
                RpcCallResult::Err(format!("could not get slot: {e:?}")),
            );
        }
    };
    let inputs = format!("slot={slot}, limit=1");
    match retry_rpc(|| client.get_slot_leaders(slot, 1)).await {
        Ok(v) => {
            let leader = v.first().copied();
            (inputs, rpc_ok(&leader))
        }
        Err(e) => (inputs, RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_slot_leaders(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    let limit: u64 = 5;
    let start = match retry_rpc(|| client.get_slot()).await {
        Ok(v) => v,
        Err(e) => {
            return (
                format!("start=(failed to derive), limit={limit}"),
                RpcCallResult::Err(format!("could not get slot: {e:?}")),
            );
        }
    };
    let inputs = format!("start={start}, limit={limit}");
    match retry_rpc(|| client.get_slot_leaders(start, limit)).await {
        Ok(v) => (inputs, rpc_ok(&v)),
        Err(e) => (inputs, RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_leader_schedule(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    match retry_rpc(|| client.get_leader_schedule(None)).await {
        Ok(v) => (String::new(), rpc_ok(&v)),
        Err(e) => (String::new(), RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_vote_accounts(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    match retry_rpc(|| client.get_vote_accounts()).await {
        Ok(v) => (String::new(), rpc_ok(&v)),
        Err(e) => (String::new(), RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_program_accounts(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    // Jito Tip Payment: GJHtFqM9agxPmkeKjHny6qiRKrXZALvvFGiKf11QE7hy (~9 program accounts on testnet at time of writing)
    let program_id = Pubkey::from_str("GJHtFqM9agxPmkeKjHny6qiRKrXZALvvFGiKf11QE7hy").unwrap();
    let inputs = format!("program_id={program_id}");
    match retry_rpc(|| client.get_program_accounts(&program_id)).await {
        Ok(v) => {
            let display = format!(
                "total_accounts: {}, first_3: {:?}",
                v.len(),
                v.iter().take(3).collect::<Vec<_>>()
            );
            // Serialize just the pubkeys for order-independent comparison.
            let keys: Vec<String> = v.iter().map(|(pk, _)| pk.to_string()).collect();
            let value =
                serde_json::to_value(&keys).unwrap_or_else(|_| JsonValue::String(display.clone()));
            (inputs, RpcCallResult::Ok(display, value))
        }
        Err(e) => (inputs, RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_largest_accounts(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    let inputs = "commitment=confirmed".to_string();
    match client
        .get_largest_accounts_with_config(RpcLargestAccountsConfig {
            commitment: Some(CommitmentConfig::confirmed()),
            filter: Some(solana_client::rpc_config::RpcLargestAccountsFilter::Circulating),
            sort_results: None,
        })
        .await
    {
        Ok(v) => (inputs, rpc_ok(&v)),
        Err(e) => (inputs, RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_supply(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    match retry_rpc(|| client.supply()).await {
        Ok(v) => (String::new(), rpc_ok(&v)),
        Err(e) => (String::new(), RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_token_accounts_by_owner(
    client: &AsyncRpcClient,
    owner: &Pubkey,
) -> (String, RpcCallResult) {
    let token_program_id = Pubkey::from_str("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA").unwrap();
    let inputs = format!("owner={owner}, program={token_program_id}");
    match retry_rpc(|| {
        client.get_token_accounts_by_owner(owner, TokenAccountsFilter::ProgramId(token_program_id))
    })
    .await
    {
        Ok(v) => (inputs, rpc_ok(&v)),
        Err(e) => (inputs, RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_token_accounts_by_delegate(
    client: &AsyncRpcClient,
    delegate: &Pubkey,
) -> (String, RpcCallResult) {
    let token_program_id = Pubkey::from_str("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA").unwrap();
    let inputs = format!("delegate={delegate}, program={token_program_id}");
    match retry_rpc(|| {
        client.get_token_accounts_by_delegate(
            delegate,
            TokenAccountsFilter::ProgramId(token_program_id),
        )
    })
    .await
    {
        Ok(v) => (inputs, rpc_ok(&v)),
        Err(e) => (inputs, RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_get_token_largest_accounts(client: &AsyncRpcClient) -> (String, RpcCallResult) {
    let mint = Pubkey::from_str("So11111111111111111111111111111111111111112").unwrap();
    let inputs = format!("mint={mint}");
    match client.get_token_largest_accounts(&mint).await {
        Ok(v) => (inputs, rpc_ok(&v)),
        Err(e) => (inputs, RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_send_transaction_impl(
    client: &AsyncRpcClient,
    payer: &Keypair,
    recipient: &Pubkey,
    lamports: u64,
) -> solana_client::client_error::Result<Signature> {
    let blockhash = retry_rpc(|| client.get_latest_blockhash()).await?;
    let ix = transfer(&payer.pubkey(), recipient, lamports);
    let tx = Transaction::new_signed_with_payer(&[ix], Some(&payer.pubkey()), &[payer], blockhash);
    retry_rpc(|| client.send_transaction(&tx)).await
}

async fn call_get_signature_statuses(
    client: &AsyncRpcClient,
    signatures: &[Signature],
) -> (String, RpcCallResult) {
    let inputs = format!("signatures={:?}", signatures);
    match retry_rpc(|| client.get_signature_statuses(signatures)).await {
        Ok(v) => (inputs, rpc_ok(&v)),
        Err(e) => (inputs, RpcCallResult::Err(format!("{e:?}"))),
    }
}

async fn call_simulate_transaction_impl(
    client: &AsyncRpcClient,
    payer: &Keypair,
    recipient: &Pubkey,
    lamports: u64,
    blockhash: solana_hash::Hash,
) -> RpcResult<RpcSimulateTransactionResult> {
    let ix = transfer(&payer.pubkey(), recipient, lamports);

    let tx = Transaction::new_signed_with_payer(&[ix], Some(&payer.pubkey()), &[payer], blockhash);
    let config = RpcSimulateTransactionConfig {
        sig_verify: false,
        replace_recent_blockhash: true,
        commitment: Some(CommitmentConfig::confirmed()),
        ..RpcSimulateTransactionConfig::default()
    };
    retry_rpc(|| client.simulate_transaction_with_config(&tx, config.clone())).await
}

async fn call_simulate_transaction_fail_impl(
    client: &AsyncRpcClient,
    payer: &Keypair,
    recipient: &Pubkey,
    lamports: u64,
    blockhash: solana_hash::Hash,
) -> RpcCallResult {
    match call_simulate_transaction_impl(client, payer, recipient, lamports, blockhash).await {
        Ok(v) => {
            if v.value.err.is_some() {
                RpcCallResult::Info(format!("simulation failed as expected: {v:?}"))
            } else {
                RpcCallResult::Err(format!("simulation unexpectedly succeeded: {v:?}"))
            }
        }
        Err(e) => RpcCallResult::Info(format!("correctly rejected: {e}")),
    }
}

async fn call_simulate_transaction_success_impl(
    client: &AsyncRpcClient,
    payer: &Keypair,
    recipient: &Pubkey,
    lamports: u64,
    blockhash: solana_hash::Hash,
) -> RpcCallResult {
    match call_simulate_transaction_impl(client, payer, recipient, lamports, blockhash).await {
        Ok(v) => {
            if v.value.err.is_some() {
                RpcCallResult::Err(format!("simulation unexpectedly failed: {v:?}"))
            } else {
                rpc_ok(&v)
            }
        }
        Err(e) => RpcCallResult::Err(format!("{e:?}")),
    }
}

// ---------------------------------------------------------------------------
// Simple output helpers for WebSocket methods (non-comparison)
// ---------------------------------------------------------------------------

fn rpc_error(label: &str, err: &impl std::fmt::Debug) {
    println!("{label} error: {err:?}", label = label.red());
}

fn rpc_info(label: &str, msg: impl std::fmt::Display) {
    println!("{label} info: {msg}", label = label.yellow());
}

/// Send a transaction and confirm it via WebSocket `signatureSubscribe`.
///
/// Flow:
///   1. Create & sign a transfer transaction (signature is deterministic).
///   2. Open an async WebSocket `signatureSubscribe` for that signature.
///   3. Send the transaction via `sendTransaction`.
///   4. Await the WebSocket notification confirming the transaction landed.
async fn run_send_and_confirm_signature_subscribe(rpc_url: &str, payer: &Keypair) {
    let label = "send-and-confirm";
    let recipient = payer.pubkey();

    let client =
        AsyncRpcClient::new_with_commitment(rpc_url.to_string(), CommitmentConfig::confirmed());

    let amount_lamports: u64 = 100;
    let ix = transfer(&payer.pubkey(), &recipient, amount_lamports);

    let latest_blockhash = match retry_rpc(|| client.get_latest_blockhash()).await {
        Ok(h) => h,
        Err(e) => {
            println!(
                "{}: {} {e:?}",
                label.red(),
                "failed to get latest blockhash:".red()
            );
            return;
        }
    };

    let tx = Transaction::new_signed_with_payer(
        &[ix],
        Some(&payer.pubkey()),
        &[payer],
        latest_blockhash,
    );

    let signature = tx.signatures[0];
    println!(
        "{}: {} {} {} {}",
        label.cyan().bold(),
        "signed transfer of".bold(),
        format!("{amount_lamports} lamports").yellow(),
        "->".bold(),
        recipient.to_string().yellow(),
    );
    println!(
        "{}: {} {signature}",
        label.cyan().bold(),
        "signature:".bold(),
    );

    let ws_url = rpc_url_to_ws_url(rpc_url);
    let pubsub = match AsyncPubsubClient::new(&ws_url).await {
        Ok(ps) => ps,
        Err(e) => {
            println!(
                "{}: {} {e:?}",
                label.red(),
                "failed to connect WebSocket:".red()
            );
            return;
        }
    };

    // Subscribe before sending so we don't miss the notification.
    // The subscription is buffered and the RPC will hold the notification
    // until we read from the stream.
    let config = RpcSignatureSubscribeConfig {
        commitment: Some(CommitmentConfig::confirmed()),
        ..Default::default()
    };
    let (mut stream, _unsub) = match pubsub.signature_subscribe(&signature, Some(config)).await {
        Ok(sub) => sub,
        Err(e) => {
            println!(
                "{}: {} {e:?}",
                label.red(),
                "signatureSubscribe failed:".red()
            );
            return;
        }
    };

    println!(
        "{}: {} waiting for confirmation...",
        label.cyan().bold(),
        "signatureSubscribe active :".bold(),
    );

    match retry_rpc(|| client.send_transaction(&tx)).await {
        Ok(sig) => {
            println!(
                "{}: {} {sig}",
                label.cyan().bold(),
                "sendTransaction OK : sig:".bold(),
            );
        }
        Err(e) => {
            println!("{}: {} {e:?}", label.red(), "sendTransaction failed:".red(),);
            return;
        }
    }

    // The stream yields exactly one RpcSignatureResult and then the server
    // auto-cancels the subscription.
    let result = tokio::time::timeout(Duration::from_secs(30), stream.next()).await;

    match result {
        Ok(Some(response)) => {
            use solana_client::rpc_response::RpcSignatureResult;
            match response.value {
                RpcSignatureResult::ProcessedSignature(sig_result) => {
                    if sig_result.err.is_none() {
                        println!(
                            "{}: {}",
                            label.cyan().bold(),
                            "transaction confirmed successfully".green().bold(),
                        );
                    } else {
                        println!(
                            "{}: {} {:?}",
                            label.red(),
                            "transaction failed:".red(),
                            sig_result.err,
                        );
                    }
                }
                RpcSignatureResult::ReceivedSignature(_) => {
                    println!(
                        "{}: {}",
                        label.cyan().bold(),
                        "transaction received by validator".yellow(),
                    );
                }
            }
        }
        Ok(None) => {
            println!(
                "{}: {}",
                label.red(),
                "subscription stream closed without a notification".red(),
            );
        }
        Err(_) => {
            println!(
                "{}: {}",
                label.red(),
                "timed out waiting for confirmation (30s)".red(),
            );
        }
    }

    drop(stream);
    drop(_unsub);
    let _ = pubsub.shutdown().await;
}

/// Memo program v2 address.
const MEMO_PROGRAM_ID: Pubkey =
    solana_pubkey::Pubkey::from_str_const("MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr");

/// Send a memo transaction and watch its program logs via WebSocket `logsSubscribe`.
///
/// Flow:
///   1. Build a memo instruction with a dynamic message (unix timestamp).
///   2. Sign the transaction (memo-only, no transfer).
///   3. Open an async WebSocket `logsSubscribe` filtered by the payer's address.
///   4. Send the transaction via `sendTransaction`.
///   5. Stream logs until we see our transaction's signature, print each log line.
async fn run_send_and_log_logs_subscribe(rpc_url: &str, payer: &Keypair) {
    let label = "send-and-log";

    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let memo_msg = format!("solana-rpc-demo: {ts}");
    let memo_ix = Instruction {
        program_id: MEMO_PROGRAM_ID,
        accounts: vec![AccountMeta::new_readonly(payer.pubkey(), true)],
        data: memo_msg.clone().into_bytes(),
    };

    println!(
        "{}: {} \"{}\"",
        label.cyan().bold(),
        "memo:".bold(),
        memo_msg.yellow(),
    );

    let client =
        AsyncRpcClient::new_with_commitment(rpc_url.to_string(), CommitmentConfig::confirmed());

    let latest_blockhash = match retry_rpc(|| client.get_latest_blockhash()).await {
        Ok(h) => h,
        Err(e) => {
            println!(
                "{}: {} {e:?}",
                label.red(),
                "failed to get latest blockhash:".red()
            );
            return;
        }
    };

    let tx = Transaction::new_signed_with_payer(
        &[memo_ix],
        Some(&payer.pubkey()),
        &[payer],
        latest_blockhash,
    );

    let signature = tx.signatures[0];
    println!(
        "{}: {} {signature}",
        label.cyan().bold(),
        "signature:".bold(),
    );

    let ws_url = rpc_url_to_ws_url(rpc_url);
    let pubsub = match AsyncPubsubClient::new(&ws_url).await {
        Ok(ps) => ps,
        Err(e) => {
            println!(
                "{}: {} {e:?}",
                label.red(),
                "failed to connect WebSocket:".red()
            );
            return;
        }
    };

    // Subscribe *before* sending so we don't miss the notification.
    // Use Mentions([payer_pubkey]) to scope to our transactions only.
    let filter = RpcTransactionLogsFilter::Mentions(vec![payer.pubkey().to_string()]);
    let config = RpcTransactionLogsConfig {
        commitment: Some(CommitmentConfig::confirmed()),
    };
    let (mut stream, _unsub) = match pubsub.logs_subscribe(filter, config).await {
        Ok(sub) => sub,
        Err(e) => {
            println!("{}: {} {e:?}", label.red(), "logsSubscribe failed:".red());
            return;
        }
    };

    println!(
        "{}: {} waiting for logs...",
        label.cyan().bold(),
        "logsSubscribe active :".bold(),
    );

    match retry_rpc(|| client.send_transaction(&tx)).await {
        Ok(sig) => {
            println!(
                "{}: {} {sig}",
                label.cyan().bold(),
                "sendTransaction OK: sig:".bold(),
            );
        }
        Err(e) => {
            println!("{}: {} {e:?}", label.red(), "sendTransaction failed:".red());
            return;
        }
    }

    // Unlike signatureSubscribe, logsSubscribe is continuous and doesn't
    // auto-cancel after one notification. Other transactions mentioning our
    // address may appear too, so we filter by signature.
    let our_sig = signature.to_string();
    let result = tokio::time::timeout(Duration::from_secs(30), async {
        while let Some(response) = stream.next().await {
            let logs = &response.value;
            if logs.signature == our_sig {
                println!(
                    "{}: {}",
                    label.cyan().bold(),
                    "transaction logs received:".green().bold(),
                );
                for line in &logs.logs {
                    println!("  {}", line.dimmed());
                }
                if let Some(ref err) = logs.err {
                    println!("{}: {} {err:?}", label.red(), "transaction error:".red(),);
                }
                return;
            }
        }
    })
    .await;

    match result {
        Ok(_) => {
            println!("{}: {}", label.cyan().bold(), "done".green().bold(),);
        }
        Err(_) => {
            println!(
                "{}: {}",
                label.red(),
                "timed out waiting for logs (30s)".red(),
            );
        }
    }

    drop(stream);
    drop(_unsub);
    let _ = pubsub.shutdown().await;
}

/// Subscribe to the Vote program via `programSubscribe` with `jsonParsed`
/// encoding and pretty-print every account notification as JSON.
///
/// Flow:
///   1. Open an async WebSocket `programSubscribe` on the Vote program.
///   2. Pretty-print each `RpcKeyedAccount` notification as JSON.
///   3. Cap at 5 events or 15 s timeout.
///
/// On a testnet-following node validators are constantly voting, so
/// vote account notifications arrive within seconds.
async fn run_stream_accounts_program_subscribe(rpc_url: &str) {
    let label = "stream-accounts";

    let vote_program_id = Pubkey::from_str_const("Vote111111111111111111111111111111111111111");

    let ws_url = rpc_url_to_ws_url(rpc_url);
    let pubsub = match AsyncPubsubClient::new(&ws_url).await {
        Ok(ps) => ps,
        Err(e) => {
            println!(
                "{}: {} {e:?}",
                label.red(),
                "failed to connect WebSocket:".red()
            );
            return;
        }
    };

    let program_config = Some(RpcProgramAccountsConfig {
        filters: None,
        account_config: RpcAccountInfoConfig {
            commitment: Some(CommitmentConfig::confirmed()),
            encoding: Some(UiAccountEncoding::JsonParsed),
            data_slice: None,
            min_context_slot: None,
        },
        with_context: None,
        sort_results: None,
    });

    let (mut stream, _unsub) = match pubsub
        .program_subscribe(&vote_program_id, program_config)
        .await
    {
        Ok(sub) => sub,
        Err(e) => {
            println!(
                "{}: {} {e:?}",
                label.red(),
                "programSubscribe failed:".red()
            );
            return;
        }
    };

    println!(
        "{}: {} {} — {}",
        label.cyan().bold(),
        "programSubscribe active".bold(),
        "(Vote program, jsonParsed)".dimmed(),
        "waiting for vote account changes...".green(),
    );

    let max_events = 1u32;
    let mut event_count = 0u32;

    let result = tokio::time::timeout(Duration::from_secs(15), async {
        while let Some(response) = stream.next().await {
            event_count += 1;
            let keyed = &response.value;
            let slot = response.context.slot;

            let json =
                serde_json::to_string_pretty(&keyed).unwrap_or_else(|_| format!("{keyed:?}"));

            println!(
                "{}: {} {}",
                label.cyan().bold(),
                format!("[event #{event_count}]").bold(),
                format!("slot {slot}").dimmed(),
            );
            println!("{json}");

            if event_count >= max_events {
                return;
            }
        }
    })
    .await;

    match result {
        Ok(_) => {
            println!(
                "{}: {} {event_count} events streamed",
                label.cyan().bold(),
                "done —".green().bold(),
            );
        }
        Err(_) => {
            println!(
                "{}: {} ({event_count} events before timeout)",
                label.cyan().bold(),
                "15s timeout —".yellow().bold(),
            );
        }
    }

    drop(stream);
    drop(_unsub);
    let _ = pubsub.shutdown().await;
}

/// Live TPS meter using `blockSubscribe`.
///
/// Flow:
///   1. Open an async WebSocket `blockSubscribe` (all transactions, signatures only).
///   2. Collect blocks for 5 seconds (wall-clock), printing a per-second
///      summary each time the block timestamp ticks over.
///   3. After the timer expires, print the overall average TPS computed
///      from the first and last block timestamps.
async fn run_live_tps_block_subscribe(rpc_url: &str) {
    let label = "live-tps";

    let ws_url = rpc_url_to_ws_url(rpc_url);
    let pubsub = match AsyncPubsubClient::new(&ws_url).await {
        Ok(ps) => ps,
        Err(e) => {
            println!(
                "{}: {} {e:?}",
                label.red(),
                "failed to connect WebSocket:".red()
            );
            return;
        }
    };

    let config = Some(RpcBlockSubscribeConfig {
        commitment: Some(CommitmentConfig::confirmed()),
        encoding: Some(UiTransactionEncoding::Base64),
        transaction_details: Some(TransactionDetails::Signatures),
        show_rewards: Some(false),
        max_supported_transaction_version: Some(0),
    });

    let (mut stream, _unsub) = match pubsub
        .block_subscribe(RpcBlockSubscribeFilter::All, config)
        .await
    {
        Ok(sub) => sub,
        Err(e) => {
            println!("{}: {} {e:?}", label.red(), "blockSubscribe failed:".red());
            return;
        }
    };

    println!(
        "{}: {} {}",
        label.cyan().bold(),
        "blockSubscribe active:".bold(),
        "collecting blocks for 5s...".green(),
    );

    let mut current_second: Option<i64> = None;
    let mut txs_this_second: u64 = 0;
    let mut blocks_this_second: u32 = 0;

    let mut first_ts: Option<i64> = None;
    let mut last_ts: Option<i64> = None;
    let mut total_txs: u64 = 0;
    let mut total_blocks: u32 = 0;

    // Collect for exactly 5 seconds of wall-clock time.
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(response) = stream.next().await {
            let update = &response.value;

            let block = match &update.block {
                Some(b) => b,
                None => continue,
            };

            let tx_count = block.signatures.as_ref().map_or(0, |s| s.len()) as u64;
            let ts = match block.block_time {
                Some(t) => t,
                None => continue,
            };

            total_txs += tx_count;
            total_blocks += 1;
            if first_ts.is_none() {
                first_ts = Some(ts);
            }
            last_ts = Some(ts);

            match current_second {
                None => {
                    current_second = Some(ts);
                    txs_this_second = tx_count;
                    blocks_this_second = 1;
                }
                Some(cur) if ts == cur => {
                    txs_this_second += tx_count;
                    blocks_this_second += 1;
                }
                Some(_) => {
                    // Timestamp ticked: print summary for the previous second.
                    println!(
                        "{}: {txs_this_second:>5} txs across {blocks_this_second} blocks",
                        label.cyan().bold(),
                    );

                    current_second = Some(ts);
                    txs_this_second = tx_count;
                    blocks_this_second = 1;
                }
            }
        }
    })
    .await;

    // Flush the last partial second.
    if blocks_this_second > 0 {
        println!(
            "{}: {txs_this_second:>5} txs across {blocks_this_second} blocks",
            label.cyan().bold(),
        );
    }

    // Print aggregate TPS.
    match (first_ts, last_ts) {
        (Some(first), Some(last)) if last > first => {
            let dt = (last - first) as f64;
            let tps = total_txs as f64 / dt;
            println!(
                "{}: {} {tps:.1} tx/s ({total_txs} txs in {total_blocks} blocks over {dt:.0}s)",
                label.cyan().bold(),
                "average TPS:".green().bold(),
            );
        }
        _ => {
            println!(
                "{}: {total_txs} txs in {total_blocks} blocks (not enough time range for TPS)",
                label.cyan().bold(),
            );
        }
    }

    drop(stream);
    drop(_unsub);
    let _ = pubsub.shutdown().await;
}

/// Watch an account for a deposit via WebSocket `accountSubscribe`.
///
/// Flow:
///   1. Query the recipient's initial balance.
///   2. Open an async WebSocket `accountSubscribe` on the recipient.
///   3. Send a transfer from payer to recipient.
///   4. Await the account notification showing the updated balance.
///   5. Print before/after lamports with delta.
async fn run_deposit_watch_account_subscribe(rpc_url: &str, payer: &Keypair, recipient: &Pubkey) {
    let label = "deposit-watch";

    let client =
        AsyncRpcClient::new_with_commitment(rpc_url.to_string(), CommitmentConfig::confirmed());

    let initial_balance = match retry_rpc(|| client.get_balance(recipient)).await {
        Ok(b) => b,
        Err(e) => {
            println!(
                "{}: {} {e:?}",
                label.red(),
                "failed to get initial balance:".red()
            );
            return;
        }
    };

    println!(
        "{}: {} {} ({})",
        label.cyan().bold(),
        "watching account".bold(),
        recipient.to_string().yellow(),
        format!("balance: {initial_balance} lamports").dimmed(),
    );

    let ws_url = rpc_url_to_ws_url(rpc_url);
    let pubsub = match AsyncPubsubClient::new(&ws_url).await {
        Ok(ps) => ps,
        Err(e) => {
            println!(
                "{}: {} {e:?}",
                label.red(),
                "failed to connect WebSocket:".red()
            );
            return;
        }
    };

    let config = Some(RpcAccountInfoConfig {
        commitment: Some(CommitmentConfig::confirmed()),
        encoding: None,
        data_slice: None,
        min_context_slot: None,
    });
    let (mut stream, _unsub) = match pubsub.account_subscribe(recipient, config).await {
        Ok(sub) => sub,
        Err(e) => {
            println!(
                "{}: {} {e:?}",
                label.red(),
                "accountSubscribe failed:".red()
            );
            return;
        }
    };

    println!(
        "{}: {} waiting for account change...",
        label.cyan().bold(),
        "accountSubscribe active —".bold(),
    );

    let amount: u64 = 100;
    let ix = transfer(&payer.pubkey(), recipient, amount);

    let latest_blockhash = match retry_rpc(|| client.get_latest_blockhash()).await {
        Ok(h) => h,
        Err(e) => {
            println!(
                "{}: {} {e:?}",
                label.red(),
                "failed to get latest blockhash:".red()
            );
            return;
        }
    };

    let tx = Transaction::new_signed_with_payer(
        &[ix],
        Some(&payer.pubkey()),
        &[payer],
        latest_blockhash,
    );

    let signature = tx.signatures[0];
    println!(
        "{}: {} {} {} {} ({})",
        label.cyan().bold(),
        "sending".bold(),
        format!("{amount} lamports").yellow(),
        "→".bold(),
        recipient.to_string().yellow(),
        format!("sig: {signature}").dimmed(),
    );

    match retry_rpc(|| client.send_transaction(&tx)).await {
        Ok(sig) => {
            println!(
                "{}: {} {sig}",
                label.cyan().bold(),
                "sendTransaction OK — sig:".bold(),
            );
        }
        Err(e) => {
            println!("{}: {} {e:?}", label.red(), "sendTransaction failed:".red());
            return;
        }
    }

    // accountSubscribe is continuous, but we only need the first notification
    // triggered by our transfer.
    let result = tokio::time::timeout(Duration::from_secs(30), stream.next()).await;

    match result {
        Ok(Some(response)) => {
            let account = &response.value;
            let new_balance = account.lamports;
            let delta = new_balance as i64 - initial_balance as i64;
            let delta_str = if delta >= 0 {
                format!("+{delta}").green().bold().to_string()
            } else {
                format!("{delta}").red().bold().to_string()
            };

            println!(
                "{}: {}",
                label.cyan().bold(),
                "account updated:".green().bold(),
            );
            println!("  {} {} (Δ {})", "lamports:".bold(), new_balance, delta_str);
            println!("  {} {}", "owner:".bold(), account.owner);
            println!("  {} {}", "executable:".bold(), account.executable);
            println!(
                "  {} {}",
                "data:".bold(),
                format!("({} bytes)", account.space.unwrap_or(0)).dimmed(),
            );
        }
        Ok(None) => {
            println!(
                "{}: {}",
                label.red(),
                "subscription stream closed without a notification".red(),
            );
        }
        Err(_) => {
            println!(
                "{}: {}",
                label.red(),
                "timed out waiting for account change (30s)".red(),
            );
        }
    }

    drop(stream);
    drop(_unsub);
    let _ = pubsub.shutdown().await;
}

// ---------------------------------------------------------------------------
// WebSocket subscription methods
// ---------------------------------------------------------------------------

fn ws_slot_subscribe(ws_url: &str) {
    let label = "slotSubscribe";
    println!("{label}: subscribing...");

    let (_subscription, receiver) = match PubsubClient::slot_subscribe(ws_url) {
        Ok(sub) => sub,
        Err(e) => {
            rpc_error(label, &e);
            return;
        }
    };

    loop {
        match receiver.recv() {
            Ok(slot_info) => {
                println!(
                    "{label}: slot={} parent={} root={}",
                    slot_info.slot, slot_info.parent, slot_info.root
                );
            }
            Err(e) => {
                rpc_error(label, &e);
                break;
            }
        }
    }
}

fn ws_root_subscribe(ws_url: &str) {
    let label = "rootSubscribe";
    println!("{label}: subscribing...");

    let (_subscription, receiver) = match PubsubClient::root_subscribe(ws_url) {
        Ok(sub) => sub,
        Err(e) => {
            rpc_error(label, &e);
            return;
        }
    };

    loop {
        match receiver.recv() {
            Ok(root) => {
                println!("{label}: root={root}");
            }
            Err(e) => {
                rpc_error(label, &e);
                break;
            }
        }
    }
}

fn ws_vote_subscribe(ws_url: &str) {
    let label = "voteSubscribe";
    println!("{label}: subscribing...");

    let (_subscription, receiver) = match PubsubClient::vote_subscribe(ws_url) {
        Ok(sub) => sub,
        Err(e) => {
            rpc_error(label, &e);
            return;
        }
    };

    loop {
        match receiver.recv() {
            Ok(vote) => {
                println!(
                    "{label}: voter={} slots={:?} hash={} ts={:?}",
                    vote.vote_pubkey, vote.slots, vote.hash, vote.timestamp
                );
            }
            Err(e) => {
                rpc_error(label, &e);
                break;
            }
        }
    }
}

fn ws_signature_subscribe(ws_url: &str, wallet1: &Pubkey) {
    let label = "signatureSubscribe";

    // Use a recent signature from the system program to watch.
    // We need an HTTP RPC client to look one up first.
    let rpc_url = ws_url
        .replacen("wss://", "https://", 1)
        .replacen("ws://", "http://", 1);
    let rpc_client = RpcClient::new_with_commitment(rpc_url, CommitmentConfig::confirmed());

    let address = *wallet1;
    let signature = match rpc_client.get_signatures_for_address(&address) {
        Ok(sigs) => match sigs.first() {
            Some(info) => match Signature::from_str(&info.signature) {
                Ok(sig) => sig,
                Err(e) => {
                    rpc_error(label, &e);
                    return;
                }
            },
            None => {
                rpc_info(label, "no signatures found for system program");
                return;
            }
        },
        Err(e) => {
            rpc_error(label, &e);
            return;
        }
    };

    println!("{label}: subscribing to {signature}...");

    let (_subscription, receiver) =
        match PubsubClient::signature_subscribe(ws_url, &signature, None) {
            Ok(sub) => sub,
            Err(e) => {
                rpc_error(label, &e);
                return;
            }
        };

    loop {
        match receiver.recv() {
            Ok(response) => {
                println!("{label}: {response:?}");
            }
            Err(e) => {
                rpc_error(label, &e);
                break;
            }
        }
    }
}

fn ws_account_subscribe(ws_url: &str, wallet1: &Pubkey) {
    let label = "accountSubscribe";
    // Watch wallet1 for changes.
    let pubkey = *wallet1;
    println!("{label}: subscribing to {pubkey}...");

    let config = Some(RpcAccountInfoConfig {
        commitment: Some(CommitmentConfig::confirmed()),
        encoding: None,
        data_slice: None,
        min_context_slot: None,
    });

    let (_subscription, receiver) = match PubsubClient::account_subscribe(ws_url, &pubkey, config) {
        Ok(sub) => sub,
        Err(e) => {
            rpc_error(label, &e);
            return;
        }
    };

    loop {
        match receiver.recv() {
            Ok(response) => {
                println!(
                    "{label}: slot={} account={:?}",
                    response.context.slot, response.value
                );
            }
            Err(e) => {
                rpc_error(label, &e);
                break;
            }
        }
    }
}

fn ws_program_subscribe(ws_url: &str) {
    let label = "programSubscribe";
    // Watch the System Program for account changes.
    let program_id = system_program::id();
    println!("{label}: subscribing to program {program_id}...");

    let config = Some(RpcProgramAccountsConfig {
        filters: None,
        account_config: RpcAccountInfoConfig {
            commitment: Some(CommitmentConfig::confirmed()),
            encoding: None,
            data_slice: None,
            min_context_slot: None,
        },
        with_context: Some(true),
        sort_results: None,
    });

    let (_subscription, receiver) =
        match PubsubClient::program_subscribe(ws_url, &program_id, config) {
            Ok(sub) => sub,
            Err(e) => {
                rpc_error(label, &e);
                return;
            }
        };

    loop {
        match receiver.recv() {
            Ok(response) => {
                println!(
                    "{label}: slot={} pubkey={} owner={}",
                    response.context.slot, response.value.pubkey, response.value.account.owner
                );
            }
            Err(e) => {
                rpc_error(label, &e);
                break;
            }
        }
    }
}

fn ws_logs_subscribe(ws_url: &str) {
    let label = "logsSubscribe";
    println!("{label}: subscribing to all logs...");

    let filter = RpcTransactionLogsFilter::All;
    let config = RpcTransactionLogsConfig {
        commitment: Some(CommitmentConfig::confirmed()),
    };

    let (_subscription, receiver) = match PubsubClient::logs_subscribe(ws_url, filter, config) {
        Ok(sub) => sub,
        Err(e) => {
            rpc_error(label, &e);
            return;
        }
    };

    loop {
        match receiver.recv() {
            Ok(response) => {
                let logs = &response.value;
                println!(
                    "{label}: slot={} sig={} err={:?} logs_count={}",
                    response.context.slot,
                    logs.signature,
                    logs.err,
                    logs.logs.len()
                );
            }
            Err(e) => {
                rpc_error(label, &e);
                break;
            }
        }
    }
}

fn ws_block_subscribe(ws_url: &str) {
    let label = "blockSubscribe";
    println!("{label}: subscribing to all blocks...");

    let filter = RpcBlockSubscribeFilter::All;
    let config = Some(RpcBlockSubscribeConfig {
        commitment: Some(CommitmentConfig::confirmed()),
        encoding: Some(UiTransactionEncoding::Json),
        transaction_details: None,
        show_rewards: Some(false),
        max_supported_transaction_version: Some(0),
    });

    let (_subscription, receiver) = match PubsubClient::block_subscribe(ws_url, filter, config) {
        Ok(sub) => sub,
        Err(e) => {
            rpc_error(label, &e);
            return;
        }
    };

    loop {
        match receiver.recv() {
            Ok(response) => {
                let block = &response.value;
                println!(
                    "{label}: slot={} err={:?} block_present={}",
                    block.slot,
                    block.err,
                    block.block.is_some()
                );
            }
            Err(e) => {
                rpc_error(label, &e);
                break;
            }
        }
    }
}

fn ws_slots_updates_subscribe(ws_url: &str) {
    let label = "slotsUpdatesSubscribe";
    println!("{label}: subscribing...");

    let _subscription = match PubsubClient::slot_updates_subscribe(ws_url, |update| {
        println!("slotsUpdatesSubscribe: {update:?}");
    }) {
        Ok(sub) => sub,
        Err(e) => {
            rpc_error(label, &e);
            return;
        }
    };

    // The callback runs on a background thread; keep the main thread alive.
    // When the subscription handle drops the websocket closes, so we park here.
    loop {
        std::thread::park();
    }
}
