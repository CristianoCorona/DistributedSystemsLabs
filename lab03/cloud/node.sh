#!/bin/bash
# Starts one Chord node in a Docker container on this EC2 instance, with its
# shell in the foreground (Ctrl+C or Quit stops it; up-arrow + Enter restarts).
#
#   node.sh <port>                         create a new ring
#   node.sh <port> <join-ip> <join-port>   join the ring through another node
#   node.sh ip                             print this instance's private IP
#
# The node advertises the instance's private IP (-a), the address the other
# instances reach it at, and listens on 0.0.0.0 inside the container (-b):
# the private IP belongs to the host, not to the container, and Docker
# forwards the published port to the container. Extra flags for chord_client
# go in CHORD_FLAGS, e.g. CHORD_FLAGS="-rt 1500" for nodes in other regions.
set -euo pipefail

# The private IPv4 address, from the instance metadata service (IMDSv2: a
# token first, then the request). Falls back to the source address of the
# default route, which is the same on an EC2 instance, and outside EC2 (a
# rehearsal on other machines) to the first address of the host.
private_ip() {
	local token
	token=$(curl -sf -m 2 -X PUT http://169.254.169.254/latest/api/token \
		-H "X-aws-ec2-metadata-token-ttl-seconds: 60") &&
		curl -sf -m 2 -H "X-aws-ec2-metadata-token: $token" \
			http://169.254.169.254/latest/meta-data/local-ipv4 && return
	if command -v ip > /dev/null; then
		ip -4 route get 1.1.1.1 | awk '{for (i = 1; i < NF; i++) if ($i == "src") print $(i + 1)}'
	else
		hostname -I | awk '{print $1}'
	fi
}

if [ "${1:-}" = ip ]; then
	private_ip
	exit
fi
if [ $# -ne 1 ] && [ $# -ne 3 ]; then
	sed -n '2,8p' "$0" | sed 's/^# \{0,1\}//'
	exit 1
fi

port=$1
ip=$(private_ip)
join=()
if [ $# -eq 3 ]; then
	join=(-ja "$2" -jp "$3")
fi

# One directory per node on the host, mounted as the container's working
# directory: the stored files (filestore/) and the log (chord_client.log)
# survive the container, and can be inspected from the host.
run_dir=~/chord/node-$port
mkdir -p "$run_dir" ~/chord/files

echo "Node $ip:$port ${join[*]:+(joining ${2}:${3})}"
echo "Log: tail -f $run_dir/chord_client.log    Files: ls $run_dir/filestore/*"

# --init: a tiny init process forwards Ctrl+C to the node (PID 1 in a
# container ignores signals it has no handler for). --rm: the container is
# removed when the node stops, so the same name can be reused at once.
# The -ts/-tff/-tcp/-r values are the ones used in the demo; CHORD_FLAGS
# comes last, so it can override them.
# shellcheck disable=SC2086
exec docker run -it --rm --init \
	--name "chord-$port" \
	-p "$port:$port" \
	-v "$run_dir:/app/run" \
	-v ~/chord/files:/app/files:ro \
	-w /app/run \
	chord /app/chord_client \
	-a "$ip" -b 0.0.0.0 -p "$port" "${join[@]}" \
	--ts 1000 --tff 300 --tcp 1000 -r 3 ${CHORD_FLAGS:-}
