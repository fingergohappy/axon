#!/usr/bin/env bash
# Build, codesign, atomically install, and restart axon on macOS.
set -euo pipefail
cd "$(dirname "$0")/.."

if [[ "$(uname -s)" != "Darwin" ]]; then
    printf 'error: scripts/install-macos.sh only runs on macOS\n' >&2
    exit 1
fi

usage() {
    cat <<'EOF'
usage: scripts/install-macos.sh [OPTIONS]

Build axon, sign a staged copy with identifier com.axon.daemon, verify the
signature, back up the existing binary to <dest>.bak, atomically replace
<dest>, and restart the launchd service via `axon service restart`.

Options:
  -s, --sign <IDENTITY>  Signing identity (SHA-1, name, or '-' for ad-hoc).
                         When omitted, auto-selects the single valid
                         "Apple Development:" identity, falls back to ad-hoc
                         if none exist, or errors if multiple are found.
      --dest <PATH>      Install destination (default: ~/.local/bin/axon)
      --no-restart       Install binary without restarting com.axon.daemon
      --dry-run          Build, stage to temp file, sign, and verify only;
                         do not modify <dest>, create .bak, or restart
  -h, --help             Show this help
EOF
}

sign_identity=""
sign_mode=""
dest="$HOME/.local/bin/axon"
no_restart=0
dry_run=0

while (( $# > 0 )); do
    case "$1" in
        -s|--sign)
            if (( $# < 2 )) || [[ -z "$2" ]]; then
                printf 'error: %s requires an identity argument\n' "$1" >&2
                exit 2
            fi
            sign_identity="$2"
            if [[ "$sign_identity" == "-" ]]; then
                sign_mode="ad-hoc (explicit)"
            else
                sign_mode="explicit identity"
            fi
            shift 2
            ;;
        --dest)
            if (( $# < 2 )) || [[ -z "$2" ]]; then
                printf 'error: %s requires a path argument\n' "$1" >&2
                exit 2
            fi
            dest="$2"
            shift 2
            ;;
        --no-restart)
            no_restart=1
            shift
            ;;
        --dry-run)
            dry_run=1
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            printf 'error: unknown option: %s\n' "$1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

if [[ -z "$sign_identity" ]]; then
    if ! id_out=$(security find-identity -v -p codesigning 2>&1); then
        printf 'error: failed to query codesigning identities via security(1)\n' >&2
        exit 1
    fi
    cert_count=0
    cert_hash=""
    while IFS= read -r h; do
        [[ -z "$h" ]] && continue
        cert_count=$((cert_count + 1))
        cert_hash="$h"
    done < <(printf '%s\n' "$id_out" | awk '/^[[:space:]]*[0-9]+\)[[:space:]]+[0-9A-Fa-f]{40}[[:space:]]+"Apple Development:/ { if (!seen[$2]++) print $2 }')

    if (( cert_count == 1 )); then
        sign_identity="$cert_hash"
        sign_mode="Apple Development certificate"
    elif (( cert_count == 0 )); then
        printf 'warning: no valid Apple Development certificate found; falling back to ad-hoc signing\n' >&2
        sign_identity="-"
        sign_mode="ad-hoc (fallback)"
    else
        printf 'error: found %d valid Apple Development certificates; inspect with `security find-identity -v -p codesigning` and pass --sign <IDENTITY>\n' "$cert_count" >&2
        exit 1
    fi
fi

./scripts/build-release.sh
built_bin="${CARGO_TARGET_DIR:-target}/release/axon"
if [[ ! -f "$built_bin" ]]; then
    printf 'error: expected built binary not found at %s\n' "$built_bin" >&2
    exit 1
fi

tmp_bin=""
tmp_bak=""
trap 'rm -f "${tmp_bin:-}" "${tmp_bak:-}"' EXIT

if (( dry_run )); then
    tmp_bin=$(mktemp "${TMPDIR:-/tmp}/axon-macos-sign.XXXXXX")
else
    dest_dir=$(dirname "$dest")
    mkdir -p "$dest_dir"
    tmp_bin=$(mktemp "$dest_dir/.axon.new.XXXXXX")
fi

cp "$built_bin" "$tmp_bin"
chmod 755 "$tmp_bin"

if ! codesign --force --timestamp=none --identifier com.axon.daemon --sign "$sign_identity" "$tmp_bin"; then
    printf 'error: codesign failed (if signing with a keychain certificate over SSH, run locally in a GUI/login session so the keychain is unlocked)\n' >&2
    exit 1
fi

codesign --verify --strict "$tmp_bin"

if (( dry_run )); then
    printf 'dry-run ok: built, signed (%s, identifier=com.axon.daemon), and verified temp binary\n' "$sign_mode"
    exit 0
fi

if [[ -e "$dest" ]]; then
    tmp_bak=$(mktemp "$dest_dir/.axon.bak.XXXXXX")
    cp -p "$dest" "$tmp_bak"
    mv -f "$tmp_bak" "${dest}.bak"
    tmp_bak=""
fi

mv -f "$tmp_bin" "$dest"
tmp_bin=""

printf 'installed %s (signed: %s, identifier=com.axon.daemon)\n' "$dest" "$sign_mode"

if (( no_restart )); then
    printf 'skipping restart (--no-restart)\n'
elif [[ -f "$HOME/Library/LaunchAgents/com.axon.daemon.plist" ]]; then
    "$dest" service restart
else
    printf 'note: LaunchAgent not installed; run "%s service install" to install and start\n' "$dest"
fi
