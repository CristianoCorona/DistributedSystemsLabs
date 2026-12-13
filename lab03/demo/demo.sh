#!/usr/bin/env bash
# Local demo of the Chord + Kademlia hybrid: NODES clients in one tmux window.
#
#   demo/demo.sh             # hybrid (chordkad_client), from lab03/
#   IMPL=chord demo/demo.sh  # plain Chord, same layout
#
# Pane 1 creates the ring, the others join through it JOIN_DELAY s apart. In a
# pane: type commands (StoreFile hello.txt, Lookup hello.txt, PrintState);
# Ctrl+C kills the node; Enter restarts it and it joins the ring again.
# Env: NODES (default 8), BASE_PORT (default 4170), FLAGS (extra flags),
# JOIN_DELAY seconds between joins (default 2), NO_ATTACH=1 to start the
# session without attaching to it.
set -euo pipefail

# lab03/ is the parent of this script's directory, wherever it is run from.
LAB=$(cd "${1:-$(dirname "$0")/..}" && pwd)
IMPL=${IMPL:-chordkad}
NODES=${NODES:-8}
BASE_PORT=${BASE_PORT:-4170}
FLAGS=${FLAGS:-}
SESSION="demo-$IMPL"
WORK="/tmp/demo-$IMPL"

# Build once, outside the panes.
mkdir -p "$WORK"
(cd "$LAB" && go build -o "$WORK/client" "./cmd/${IMPL}_client")

# Sample files to store, in the directory every node runs from.
cd "$WORK"
rm -rf filestore ./*.log
echo "Hello from the ring!" > hello.txt
echo "Kademlia finds the way, Chord decides the owner." > kademlia.txt
for i in 1 2 3 4 5; do echo "file number $i" > "file$i.txt"; done

COMMON="--ts 1000 --tff 300 --tcp 1000 -r 4 $FLAGS"

# pane_cmd i: the loop that runs node i. The first start of node 1 creates
# the ring; every other start (and every restart) joins through a neighbour,
# so a restarted node 1 rejoins the ring instead of creating a second one.
pane_cmd() {
	local i=$1 port=$((BASE_PORT + $1)) join=$((BASE_PORT + ($1 == 0 ? 1 : 0)))
	local first="./client -a 127.0.0.1 -p $port $COMMON"
	[ "$i" -ne 0 ] && first="$first --ja 127.0.0.1 --jp $join"
	local again="./client -a 127.0.0.1 -p $port $COMMON --ja 127.0.0.1 --jp $join"
	# trap: Ctrl+C stops the client, not this loop (a handler, not an
	# ignore, so the client still gets the default SIGINT behaviour).
	echo "cd $WORK; trap 'echo' INT; $first; while true; do echo '--- node stopped: press Enter to restart it ---'; read; $again; done"
}

tmux kill-session -t "$SESSION" 2> /dev/null || true
# Remember the first pane by its id (%N): "$SESSION:0.0" would break with a
# tmux config that numbers windows or panes from 1 (base-index 1).
FIRST_PANE=$(tmux new-session -d -P -F '#{pane_id}' -s "$SESSION" -x 240 -y 60 "$(pane_cmd 0)")
tmux select-pane -t "$SESSION" -T "node 1: 127.0.0.1:$BASE_PORT (creates the ring)"
for ((i = 1; i < NODES; i++)); do
	sleep "${JOIN_DELAY:-2}" # let the ring absorb the previous join (stabilize runs every second)
	tmux split-window -t "$SESSION" "$(pane_cmd $i)"
	tmux select-layout -t "$SESSION" tiled > /dev/null
	tmux select-pane -t "$SESSION" -T "node $((i + 1)): 127.0.0.1:$((BASE_PORT + i))"
done
tmux set -t "$SESSION" pane-border-status top
tmux set -t "$SESSION" pane-border-format " #{pane_title} "
tmux set -t "$SESSION" mouse on # click a pane to type in it
tmux select-pane -t "$FIRST_PANE"
if [ -n "${NO_ATTACH:-}" ]; then echo "session $SESSION started (tmux attach -t $SESSION)"; elif [ -n "${TMUX:-}" ]; then tmux switch-client -t "$SESSION"; else tmux attach -t "$SESSION"; fi
