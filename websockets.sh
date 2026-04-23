#!/usr/bin/env bash

DURATION=${DURATION:-5s}

cargo build --release

# this loop runs all methods except:
# - signatureSubscribe: tested with send-and-confirm-signature-subscribe
# - accountSubscribe: tested with deposit-watch-account-subscribe
# - logsSubscribe: tested with `solana logs` and send-and-log-logs-subscribe
for i in slot-subscribe root-subscribe vote-subscribe  \
          signature-subscribe account-subscribe \
          program-subscribe \
          block-subscribe \
          slots-updates-subscribe; do
    echo -e "\n\n============================================================"
    echo -e "Running websocket method $i.\n"

    timeout --foreground $DURATION target/release/solana-rpc-demo ws -m "$i"
done

# test logsSubscribe with `solana logs`
echo -e "\n\n============================================================"
echo -e "Streaming logs with \`solana logs\`\n"
timeout --foreground 1s solana logs --include-votes

# tests signatureSubscribe, logSubscribe, accountSubscribe, and blockSubscribe
# with more interesting use-case based demos than the simple tests above
for i in send-and-confirm-signature-subscribe \
          send-and-log-logs-subscribe \
          deposit-watch-account-subscribe \
          stream-vote-account-changes \
          live-tps-block-subscribe; do
    echo -e "\n\n============================================================"
    echo -e "Running websocket demo $i.\n"

    target/release/solana-rpc-demo "$i"
    echo pausing for $DURATION before running next demo...
    sleep $DURATION
done
