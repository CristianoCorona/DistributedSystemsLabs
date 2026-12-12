#!/bin/bash
# Runs one node in a loop, for a demo pane (demo.sh starts it over SSH):
# when the node stops (Ctrl+C, Quit, crash) it asks whether to restart it.
#
#   pane.sh <port> <join> <rejoin>
#
# <join> is the node to join at the first start, as ip:port, or "-" to create
# the ring. <rejoin> is the node to join through at every restart: a restarted
# node must join the existing ring, even the one that created it. If that node
# is down too, type another ip:port at the prompt.
set -uo pipefail

if [ $# -ne 3 ]; then
	sed -n '2,10p' "$0" | sed 's/^# \{0,1\}//'
	exit 1
fi
port=$1 target=$2 rejoin=$3
node_sh=$(dirname "$0")/node.sh

while true; do
	if [ "$target" = - ]; then
		"$node_sh" "$port"
	else
		"$node_sh" "$port" "${target%:*}" "${target##*:}"
	fi
	echo
	read -r -p "Node stopped. Enter = restart and join via $rejoin, or type ip:port: " answer || exit
	target=${answer:-$rejoin}
done
