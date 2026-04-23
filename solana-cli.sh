#!/usr/bin/env bash

solana-cli() {
    echo -e "\n\n─────────────────────────────────────────────────────────"
    echo -e "> solana $@"
    output=$(solana "$@")
    echo "$output" | head -n 15
    (( $(wc -l <<< "$output") > 15 )) && echo "...truncated"
    sleep 1s
}

for cmd in balance \
        cluster-version \
        gossip \
        genesis-hash \
        slot \
        block-height \
        transaction-count \
        epoch-info \
        stake-minimum-delegation \
        inflation \
        first-available-block \
        recent-prioritization-fees \
        block-production \
        leader-schedule \
        validators \
        largest-accounts \
        supply; do
    solana-cli $cmd
done

# requires args
address=$(solana address)
slot=$(solana slot)
solana-cli rent 1000
solana-cli account $address
solana-cli transaction-history $address
solana-cli block $slot
solana-cli block-time $slot
