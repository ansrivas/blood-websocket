#!/bin/sh
# Runs the Blood microbenchmarks and their Rust/tungstenite counterparts, then prints both tables.
set -e
cd "$(dirname "$0")/.."
echo "== Blood (blood bench) =="
blood bench bench/src/benches.blood --samples 15
echo
echo "== Rust/tungstenite =="
( cd bench/rust && cargo build --release --offline >/dev/null )
./bench/rust/target/release/microbench
