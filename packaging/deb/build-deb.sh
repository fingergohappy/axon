#!/usr/bin/env bash
set -euo pipefail

: "${DEB_VERSION:?DEB_VERSION is required}"
: "${DEB_ARCH:?DEB_ARCH is required}"
: "${BIN_PATH:?BIN_PATH is required}"
: "${SRC_DIR:?SRC_DIR is required}"
: "${OUT_DIR:?OUT_DIR is required}"

STAGE=$(mktemp -d)
trap 'rm -rf "$STAGE"' EXIT

mkdir -p \
  "$STAGE/DEBIAN" \
  "$STAGE/usr/bin" \
  "$STAGE/usr/share/zsh/site-functions" \
  "$STAGE/usr/share/doc/axon"

install -m 0755 "$BIN_PATH" "$STAGE/usr/bin/axon"
install -m 0644 "$SRC_DIR/completions/_axon" "$STAGE/usr/share/zsh/site-functions/_axon"
install -m 0644 "$SRC_DIR/README.md" "$STAGE/usr/share/doc/axon/README.md"
install -m 0644 "$SRC_DIR/README.zh-CN.md" "$STAGE/usr/share/doc/axon/README.zh-CN.md"
install -m 0644 "$SRC_DIR/LICENSE" "$STAGE/usr/share/doc/axon/copyright"

INSTALLED_SIZE=$(du -sk "$STAGE/usr" | awk '{print $1}')

cat > "$STAGE/DEBIAN/control" <<EOF
Package: axon
Version: ${DEB_VERSION}
Section: utils
Priority: optional
Architecture: ${DEB_ARCH}
Installed-Size: ${INSTALLED_SIZE}
Maintainer: finger <fingergohappy@163.com>
Homepage: https://github.com/fingergohappy/axon
Description: Decentralized Rust Agent Mesh daemon, native PTY host, and cross-machine dispatch bus
 Axon is a zero-SPOF, single-binary Rust daemon and CLI providing native PTY
 hosting (axon-shim), owner-authoritative P2P mesh routing, cross-machine agent
 dispatch and watchdog supervision, global search, session history resume, and
 opt-in reboot persistence.
EOF
chmod 0644 "$STAGE/DEBIAN/control"

mkdir -p "$OUT_DIR"
DEB_FILE="$OUT_DIR/axon_${DEB_VERSION}_${DEB_ARCH}.deb"
dpkg-deb --root-owner-group --build "$STAGE" "$DEB_FILE"
ls -lh "$DEB_FILE"
