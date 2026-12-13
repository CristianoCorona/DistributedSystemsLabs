#!/usr/bin/env bash
# Quick live comparison of Chord and the hybrid (about 30 seconds):
#   demo/bench-quick.sh      # from lab03/
# One ring of 32 nodes per implementation, 300 lookups each, 20 ms per RPC,
# no failure experiment. Prints the summary table; the full results used in
# the report are in bench-results/ (summary.md and the PNG charts).
set -euo pipefail
cd "${1:-$(dirname "$0")/..}" # lab03/
go run ./cmd/bench -sizes 32 -impls chord,kad-plain,kad -lookups 300 -kill "" \
	-warmup 4s -idle 2s -port 18000 -out /tmp/bench-quick 2> /dev/null
