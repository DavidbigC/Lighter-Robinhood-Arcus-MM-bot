#!/bin/sh
# Static x86_64 Linux build from macOS. zig is used as the C cross-compiler
# (SQLite, bundled by rusqlite, needs libc headers macOS clang lacks; ring
# builds the same way). Requires zig in ~/.local/zig,
# `cargo install cargo-zigbuild`, and `rustup target add x86_64-unknown-linux-musl`.
# Uses the `deploy` profile (fat LTO, one codegen unit) and, via
# .cargo/config.toml, target-cpu x86-64-v3.
set -eu
PATH="$HOME/.local/zig:$PATH" cargo zigbuild --profile deploy --locked --target x86_64-unknown-linux-musl "$@"
BIN=target/x86_64-unknown-linux-musl/deploy/arcus-mm
file "$BIN"
shasum -a 256 "$BIN"
