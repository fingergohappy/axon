#!/usr/bin/env bash
# Builds the macOS tarballs of a tag. With --publish it adds them to the draft that the release
# workflow has made with the Linux packages, signs every package and makes the release public.
# `axon update` installs nothing without its signature, so one that is missing stops all of it.
#
# Signing needs the keychain, so run it in a terminal of the Mac itself and not over ssh, with
#   SPARKLE_BIN   the folder of sign_update from https://github.com/sparkle-project/Sparkle/releases
#   AXON_ACCOUNT  what generate_keys was told to call the key: axon if this is not set
#
# Set AXON_IDENTITY to a "Developer ID Application" certificate, also without --publish: macOS then takes the next version
# for the same program, and does not ask again for what the user has allowed this one.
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
fail() { echo "release-macos.sh: $*" >&2; exit 1; }

# Better now than after the build.
if [[ $publish ]]; then
    sign_update=${SPARKLE_BIN:?the folder of sign_update}/sign_update
    [[ -x $sign_update ]] || fail "there is no $sign_update"
    is_draft=$(gh release view "$tag" --repo "$repo" --json isDraft --jq .isDraft) || fail "there is no draft of $tag"
    [[ $is_draft == true ]] || fail "$tag is public already"
    built=$(gh api "repos/$repo/commits/$tag" --jq .sha) || fail "GitHub does not know $tag"
    [[ $built == "$(git rev-parse "refs/tags/$tag^{commit}")" ]] || fail "$tag is another commit on GitHub"
    gh attestation verify --help > /dev/null 2>&1 || fail "this gh is too old for gh attestation"
fi

# The tag is built, whatever is checked out here.
git archive "refs/tags/$tag" | tar -x -C "$work"
# `axon update` installs only a program that says it has the version of the release.
grep -qx "version = \"${tag#v}\"" "$work/Cargo.toml" || fail "the version in Cargo.toml is not that of $tag"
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
    if [[ ${AXON_IDENTITY:-} ]]; then
        codesign --force --sign "$AXON_IDENTITY" --identifier com.axon.daemon --timestamp "$binary"
        codesign --verify --strict "$binary"
    fi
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

[[ $publish ]] || exit 0

all=$work/assets
# The packages of Linux write the rest of a test version in their own way, or leave it out.
version=${tag#v} rest=
if [[ $version == *-* ]]; then version=${version%%-*} rest='*'; fi
mkdir "$all"
gh release download "$tag" --repo "$repo" --dir "$all"
# What an earlier run has left.
rm -f "$all"/*.sig "$all"/*-apple-darwin.tar.gz
(cd "$all" && grep -v -- '-apple-darwin' SHA256SUMS.txt | shasum -a 256 -c -) || fail "the draft is damaged"
cp "${files[@]}" "$all/"
cd "$all"
rm SHA256SUMS.txt
shopt -s nullglob dotglob
for wanted in axon-"$tag"-{aarch64,x86_64}-{apple-darwin,unknown-linux-gnu,unknown-linux-musl}.tar.gz \
    "axon_$version${rest}_amd64.deb" "axon_$version${rest}_arm64.deb" "axon-$version-*.aarch64.rpm" "axon-$version-*.x86_64.rpm"; do
    found=($wanted)
    [[ ${#found[@]} == 1 && -f ${found[0]} ]] || fail "the release has no $wanted"
done
packages=(*)
[[ ${#packages[@]} == 10 ]] || fail "there are other files than the packages: ${packages[*]}"
# Whoever can write to the draft could have changed a package and its sum. Only our workflow, for this tag and this
# commit, can have said that it built this very file. One that was started by hand is only a try.
for file in "${packages[@]}"; do
    [[ $file == *-apple-darwin.tar.gz ]] && continue
    gh attestation verify "$file" --repo "$repo" --signer-workflow "$repo/.github/workflows/release.yml" \
        --source-ref "refs/tags/$tag" --source-digest "$built" --signer-digest "$built" --deny-self-hosted-runners \
        --format json --jq '.[].verificationResult | select(.signature.certificate.buildTrigger == "push")
            | .statement.subject[] | .digest.sha256 + "  " + .name' > "$work/origin" ||
        fail "our workflow has not built $file from $tag"
    [[ -s $work/origin ]] || fail "$file comes from a run that was started by hand"
    # Another package of the same build has an origin as well.
    grep -qxF -- "$(shasum -a 256 "$file")" "$work/origin" || fail "our workflow has built $file under another name"
done
shasum -a 256 "${packages[@]}" > "$work/sums"

# The key of the programs that are being published, not of what is checked out here.
key=$(sed -n 's/^const KEY: &str = "\(.*\)";$/\1/p' "$work/crates/axon-cli/src/update/source.rs")
[[ $key ]] || fail "the source of $tag names no key"
for file in "${packages[@]}"; do
    "$sign_update" --account "${AXON_ACCOUNT:-axon}" -p "$file" > "$file.sig" || fail "cannot sign $file"
done
xcrun swift "$work/scripts/check_signatures.swift" "$key" "${packages[@]}" || fail "not every signature is right"
mv "$work/sums" SHA256SUMS.txt

gh release upload "$tag" --repo "$repo" --clobber ./*
# What the others will get, and nothing else.
mkdir "$work/there"
gh release download "$tag" --repo "$repo" --dir "$work/there"
diff -r "$all" "$work/there" || fail "the files of the draft are not those that were signed here. Run this again"
gh release edit "$tag" --repo "$repo" --draft=false
