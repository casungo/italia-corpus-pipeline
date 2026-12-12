#!/bin/sh
set -eu

if [ "${1:-}" = "--help" ]; then
    cat <<'EOF'
Usage: docker run IMAGE [--once | COMMAND ARGS...]

The first run builds Normattiva history immediately. Later checks follow
RUN_DAYS and RUN_AT. Pass --once for one cycle. Publication requires a target.
EOF
    exit 0
fi

if [ "${1:-}" = "--once" ]; then
    set -- --once
elif [ "$#" -gt 0 ]; then
    exec "$@"
else
    set -- --loop
fi

exec python -m italia_corpus \
    --download-cache "${DOWNLOAD_CACHE_PATH:-/data/download-cache}" \
    "${ROOT_PATH:-/data/work}" "$@"
