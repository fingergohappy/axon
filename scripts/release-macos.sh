#!/usr/bin/env bash
# Builds the macOS tarballs of a tag. With --publish it adds them to the GitHub release of that
# tag, which the release workflow has made with the Linux packages.
set -euo pipefail
cd "$(dirname "$0")/.."

publish=
if [[ ${1:-} == --publish ]]; then
    publish=1
    shift
fi
tag=${1:?usage: release-macos.sh [--publish] TAG}
repo=fingergohappy/axon
out=$PWD/dist
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# The tag is built, whatever is checked out here.
git archive "refs/tags/$tag" | tar -x -C "$work"
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$PWD/target}
export MACOSX_DEPLOYMENT_TARGET=14.0 CARGO_PROFILE_RELEASE_STRIP=symbols
mkdir -p "$out"
# The names of the folders here stay out of the program. The last rule that fits wins.
mkdir -p "$CARGO_TARGET_DIR"
RUSTFLAGS=
for rule in "$HOME=/home" "${CARGO_HOME:-$HOME/.cargo}=/cargo" "$CARGO_TARGET_DIR=/target" "$work=/axon"; do
    dir=${rule%=*} name=${rule##*=}
    for path in "$dir" "$(cd "$dir" && pwd -P)"; do
        RUSTFLAGS+=" --remap-path-prefix=$path=$name"
    done
done
export RUSTFLAGS
files=()
for target in aarch64-apple-darwin x86_64-apple-darwin; do
    (cd "$work" && cargo build --locked --release --features quic -p axon-cli --target "$target")
    binary=$CARGO_TARGET_DIR/$target/release/axon
    lipo -archs "$binary" | grep -qx "$([[ $target == aarch64* ]] && echo arm64 || echo x86_64)"
    name=axon-$tag-$target
    mkdir -p "$work/stage/$name/completions"
    install -m 0755 "$binary" "$work/stage/$name/axon"
    cp "$work/completions/_axon" "$work/stage/$name/completions/"
    cp "$work"/{README.md,README.zh-CN.md,LICENSE} "$work/stage/$name/"
    COPYFILE_DISABLE=1 tar -C "$work/stage" -czf "$out/$name.tar.gz" "$name"
    files+=("$name.tar.gz")
done
cd "$out"
shasum -a 256 "${files[@]}"

if [[ $publish ]]; then
    gh release download "$tag" --repo "$repo" --pattern SHA256SUMS.txt --dir "$work"
    { grep -v -- '-apple-darwin' "$work/SHA256SUMS.txt"; shasum -a 256 "${files[@]}"; } | sort -k2 > "$work/sums"
    mv "$work/sums" "$work/SHA256SUMS.txt"
    gh release upload "$tag" --repo "$repo" --clobber "${files[@]}" "$work/SHA256SUMS.txt"
fi
