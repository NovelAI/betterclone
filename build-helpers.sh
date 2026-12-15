#!/bin/sh
# Builds the remote helpers for Linux hosts: brclone without S3, statically linked,
# one for each machine type. See "Over ssh" in the README for what they are for.
# The helpers for macOS hosts are built on a Mac; see prebuilt-helpers/README.md.
#
#   rustup target add x86_64-unknown-linux-musl aarch64-unknown-linux-musl
#   ./build-helpers.sh target/helpers
#   BRCLONE_EMBED_HELPER="$(ls -d "$PWD"/target/helpers/* | paste -sd: -)" \
#       cargo build --release
#
# They are linked with rust-lld, the linker that comes with Rust. It links for
# either machine type from either, so no C toolchain for the other one is needed.
set -eu

out="${1:?usage: build-helpers.sh OUTDIR}"
mkdir -p "$out"
for arch in x86_64 aarch64; do
    target="$arch-unknown-linux-musl"
    RUSTFLAGS="${RUSTFLAGS:-} -C linker=rust-lld -C strip=symbols" \
        cargo build --release --locked --no-default-features --target "$target"
    cp "${CARGO_TARGET_DIR:-target}/$target/release/brclone" "$out/brclone-helper-$arch-linux"
done
