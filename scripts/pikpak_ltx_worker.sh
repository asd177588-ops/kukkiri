#!/usr/bin/env bash
# SPDX-FileCopyrightText: Kruk2 and contributors
# SPDX-License-Identifier: AGPL-3.0-only

# Pull a PikPak folder and remove mosaics with one Kukkiri process.
# Usage: scripts/pikpak_ltx_worker.sh --source INCOMING --dest DONE --kukkiri /root/kukkiri/.venv/bin/kukkiri
set -eu
cd "$(dirname "$0")/.."
exec python3 scripts/pikpak_ltx_worker.py "$@"
