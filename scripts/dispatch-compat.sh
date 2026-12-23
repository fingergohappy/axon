#!/usr/bin/env bash
# dispatch-compat.sh <target> <doc_path> [headline] [axon options]
# Target must come first. Legacy routes accept positional arguments only.
set -euo pipefail
if (( $# < 2 )) || [[ -z $1 || $1 == -* || -z $2 ]]; then
    echo 'usage: dispatch-compat.sh <target> <doc_path> [headline] [axon options]' >&2
    exit 2
fi
target=$1
socket=${AXON_SOCK:-$HOME/.local/state/axon/axon.sock}

legacy() {
    local name=$1 script=dispatch.sh dir
    shift
    if (( $# > 3 )) || [[ $2 == -* || ${3:-} == -* ]]; then
        echo 'legacy dispatch accepts only <target> <doc_path> [headline]' >&2
        exit 2
    fi
    if [[ $name == remote-dispatch ]]; then
        script=remote-dispatch.sh
        shift
        if [[ $target == *:* ]]; then
            set -- "${target%%:*}" "${target#*:}" "$@"
        else
            set -- "${target%@*}" "${target##*@}" "$@"
        fi
    fi
    if command -v "$name" >/dev/null; then
        exec "$name" "$@"
    fi
    for dir in "${AXON_LEGACY_SKILLS_DIR:-}" "${CODEX_HOME:+$CODEX_HOME/skills}" \
        "$HOME/.codex/skills" "$HOME/.gemini/config/skills" "$HOME/.claude/skills"; do
        if [[ -n $dir && -f $dir/$name/scripts/$script ]]; then
            exec bash "$dir/$name/scripts/$script" "$@"
        fi
    done
    echo "$name not found" >&2
    exit 127
}

daemon_unavailable() {
    echo 'axon daemon not running' >&2
    exit 1
}

# PaneTarget reserves these prefixes case-insensitively, even for numeric IDs.
shopt -s nocasematch
if [[ $target =~ ^[a-zA-Z0-9_][a-zA-Z0-9._-]*[:@]%[0-9]+$ ||
      $target =~ ^[^:]+:[^:]+:[0-9]+\.[0-9]+$ ]]; then
    legacy remote-dispatch "$@"
elif [[ $target == *%* || $target =~ ^[0-9]+$ ]]; then
    legacy tmux-dispatch "$@"
elif [[ $target == native:* || $target == local:* ]]; then
    [[ -S $socket ]] || daemon_unavailable
elif [[ $target =~ ^[^:]+:[^:]+\.[0-9]+$ ]]; then
    legacy tmux-dispatch "$@"
elif [[ ! -S $socket ]]; then
    # A bare name or host:number is ambiguous. Only fall back for those
    # forms, never for explicit native/local targets or named remote panes.
    if [[ $target != *:* ]]; then
        legacy tmux-dispatch "$@"
    elif [[ $target =~ ^[a-zA-Z0-9_][a-zA-Z0-9._-]*:[0-9]+$ ]]; then
        legacy remote-dispatch "$@"
    fi
    daemon_unavailable
fi
exec axon dispatch "$@"
