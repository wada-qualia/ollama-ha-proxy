#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="$SCRIPT_DIR/../.env"

GATEWAY_URL="http://localhost:18080"
if [[ -f "$ENV_FILE" ]]; then
  val=$(grep -E '^GATEWAY_URL=' "$ENV_FILE" | tail -1 | cut -d= -f2-)
  [[ -n "$val" ]] && GATEWAY_URL="$val"
fi

curl -N "${GATEWAY_URL}/v1/chat/completions" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gpt-oss:20b",
    "messages": [{"role": "user", "content": "How are u?"}],
    "stream": true
  }'
