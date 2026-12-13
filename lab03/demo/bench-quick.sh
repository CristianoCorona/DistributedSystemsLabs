#!/usr/bin/env bash
# Quick live version of the study in KADEMLIA.md (about 30 seconds):
#   demo/bench-quick.sh      # from lab03/
# One ring of 32 nodes per implementation, 200 lookups each, 20 ms per RPC.
# Prints the mean hops per lookup of Chord, the naive hybrid and the hybrid
# with piggyback.
set -euo pipefail
cd "${1:-$(dirname "$0")/..}" # lab03/
go run ./cmd/bench -sizes 32 -lookups 200 -warmup 3s -port 18000 -out /tmp/bench-quick 2> /dev/null
