#!/usr/bin/env bash
# Rendu de docker-compose.yml verifie par scripts/test-compose-garde.py (04/12/2026). Sans Docker daemon.
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose -f docker-compose.yml config --format json | python3 -I scripts/test-compose-garde.py
