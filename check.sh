#!/bin/sh
set -eu

cd "$(dirname "$0")"

./format.sh --check
cargo check --lib
cargo check --lib --features tokio
cargo clippy --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --all-features --no-deps
