#!/usr/bin/env bash
# No argument builds the native binary. Pass one or more triples, or --all.
set -euo pipefail
cd "$(dirname "$0")/.."

targets=(x86_64-unknown-linux-musl aarch64-unknown-linux-musl aarch64-apple-darwin)
usage() {
    printf 'usage: %s [--all | TARGET ...]\nSupported targets: native, host triple, %s\n' "$0" "${targets[*]}"
}
if (( $# == 0 )); then
    set -- native
elif [[ $1 == --all && $# == 1 ]]; then
    set -- "${targets[@]}"
elif [[ $1 == --help || $1 == -h ]]; then
    usage
    exit 0
fi

# Let Cargo strip with the target toolchain, even for non-host formats.
export CARGO_PROFILE_RELEASE_STRIP=symbols
out=${CARGO_TARGET_DIR:-target}
build=(--locked --release --features quic -p axon-cli)
host=$(rustc -vV | awk '/^host:/{print $2}')
for target in "$@"; do
    case "$target" in
        native)
            cargo build "${build[@]}"
            binary=$out/release/axon
            ;;
        "$host"|"${targets[0]}"|"${targets[1]}"|"${targets[2]}")
            builder=build
            if [[ $target != "$host" ]] && command -v cargo-zigbuild >/dev/null 2>&1; then
                builder=zigbuild
            fi
            cargo "$builder" "${build[@]}" --target "$target"
            binary=$out/$target/release/axon
            ;;
        *)
            usage >&2
            exit 2
            ;;
    esac
    bytes=$(wc -c < "$binary")
    printf '%s (stripped) %d bytes\n' "$binary" "$bytes"
done
