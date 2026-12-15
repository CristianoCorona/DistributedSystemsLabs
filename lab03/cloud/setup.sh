#!/bin/bash
# One-time setup of an EC2 instance (Amazon Linux 2023) for the Chord nodes:
# installs Docker and git, clones the repository, builds the image and creates
# a few sample files to store. Safe to run again: each step skips what is
# already done. Run it from anywhere:
#
#   curl -fsSL https://raw.githubusercontent.com/CristianoCorona/DistributedSystemsLabs/Lab03-cloud/lab03/cloud/setup.sh | bash
#
# BRANCH selects the branch to clone (default Lab03-cloud).
set -euo pipefail

BRANCH=${BRANCH:-Lab03-cloud}
REPO=https://github.com/CristianoCorona/DistributedSystemsLabs.git

# Docker and git. The repository is public, so no key is needed to clone.
if ! command -v docker > /dev/null || ! command -v git > /dev/null; then
	sudo dnf install -y docker git
fi
sudo systemctl enable --now docker   # start Docker now and at every boot
sudo usermod -aG docker "$USER"      # docker without sudo, from the next login

# The code: clone once, then pull the branch.
if [ ! -d ~/DistributedSystemsLabs ]; then
	git clone -b "$BRANCH" "$REPO" ~/DistributedSystemsLabs
else
	git -C ~/DistributedSystemsLabs fetch origin "$BRANCH"
	git -C ~/DistributedSystemsLabs checkout "$BRANCH"
	git -C ~/DistributedSystemsLabs pull --ff-only origin "$BRANCH"
fi

# The image. sudo because the docker group applies only to new logins.
sudo docker build -t chord ~/DistributedSystemsLabs/lab03

# Files to store from the Chord shell: they are mounted in every container at
# /app/files, so "StoreFile /app/files/hello.txt" works on any node.
mkdir -p ~/chord/files
host=$(hostname -s)
echo "Hello from $host" > ~/chord/files/hello.txt
echo "Distributed hash tables are resilient!" > ~/chord/files/dht.txt
for i in 1 2 3 4 5; do
	echo "File $i, written on $host" > ~/chord/files/file$i.txt
done

echo
echo "Done. Log out and in again (docker without sudo), then start a node with:"
echo "  ~/DistributedSystemsLabs/lab03/cloud/node.sh 5000"
