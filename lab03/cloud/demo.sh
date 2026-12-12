#!/bin/bash
# Run on the laptop: opens a tmux session with 8 panes, one Chord node each,
# spread round-robin over the EC2 instances given as public IPs. With four
# instances, each runs two nodes (ports 5000 and 5001):
#
#   cloud/demo.sh <public-ip-1> [<public-ip-2> ...]
#
# Pane 1 (instance 1, port 5000) creates the ring; the others join through it,
# at its private IP, a few seconds apart. Every pane runs pane.sh over SSH:
# Ctrl+C kills the node, Enter restarts it and it joins the ring again.
# KEY is the SSH key (default ~/.ssh/labsuser.pem), NODES the number of panes
# (default 8), CHORD_FLAGS extra flags for every node.
set -euo pipefail

if [ $# -lt 1 ]; then
	sed -n '2,12p' "$0" | sed 's/^# \{0,1\}//'
	exit 1
fi
KEY=${KEY:-~/.ssh/labsuser.pem}
NODES=${NODES:-8}
SESSION=chord
hosts=("$@")
ssh_opts="-i $KEY -o StrictHostKeyChecking=accept-new"
cloud='~/DistributedSystemsLabs/lab03/cloud'

# The nodes reach each other at private IPs: the security group lets the
# Chord ports through only between members of the group, which means traffic
# sent to private addresses. Ask each instance for its own.
privates=()
for host in "${hosts[@]}"; do
	# shellcheck disable=SC2086
	privates+=("$(ssh $ssh_opts "ec2-user@$host" "$cloud/node.sh ip")")
	echo "$host -> private ${privates[-1]}"
done

# Every node first joins through node 1 (first instance, port 5000). After a
# restart, node 1 joins through node 2, and every other node through node 1.
first=${privates[0]}:5000
second=${privates[1 % ${#hosts[@]}]}:$((5000 + 1 / ${#hosts[@]}))

tmux kill-session -t "$SESSION" 2> /dev/null || true
for ((i = 0; i < NODES; i++)); do
	host=${hosts[i % ${#hosts[@]}]}
	port=$((5000 + i / ${#hosts[@]}))
	if [ "$i" -eq 0 ]; then
		args="$port - $second"
	else
		args="$port $first $first"
	fi
	# Staggered starts: each node joins a ring that has already stabilized.
	# ssh -t: docker run -it needs a terminal.
	pane_cmd="ssh -t $ssh_opts ec2-user@$host \"sleep $((2 * i)); CHORD_FLAGS='${CHORD_FLAGS:-}' $cloud/pane.sh $args\"; bash"
	if [ "$i" -eq 0 ]; then
		tmux new-session -d -s "$SESSION" -x 240 -y 60 "$pane_cmd"
	else
		tmux split-window -t "$SESSION" "$pane_cmd"
		tmux select-layout -t "$SESSION" tiled
	fi
	tmux select-pane -t "$SESSION" -T "node $((i + 1)): $host:$port"
done
tmux set -t "$SESSION" pane-border-status top
tmux set -t "$SESSION" pane-border-format " #{pane_title} "
tmux set -t "$SESSION" mouse on
tmux attach -t "$SESSION"
