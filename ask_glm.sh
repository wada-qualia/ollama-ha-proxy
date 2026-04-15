#!/usr/bin/env bash
# Usage: ./ask_glm.sh "your question"
#        echo "your question" | ./ask_glm.sh
PROMPT="${1:-$(cat)}"
curl -sN http://localhost:4000/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer ${LITELLM_MASTER_KEY:-sk-1234}" \
  -d "{\"model\":\"glm47\",\"messages\":[{\"role\":\"user\",\"content\":$(printf '%s' "$PROMPT" | python3 -c 'import json,sys; print(json.dumps(sys.stdin.read()))')}],\"stream\":true}" \
| grep --line-buffered -oP '(?<="content":")[^"]*' \
| while IFS= read -r chunk; do printf '%s' "$chunk"; done
echo
