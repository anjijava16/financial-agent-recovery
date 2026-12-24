#!/usr/bin/env bash
# docker compose with both environment files. Compose passes each container only the key it needs.
set -euo pipefail
cd "$(dirname "$0")/.."
exec docker compose --env-file .env --env-file secrets/keys.env "$@"
