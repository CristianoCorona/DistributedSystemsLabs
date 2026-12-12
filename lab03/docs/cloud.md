# Running on AWS (bonus: moving to the cloud)

The Chord nodes run in Docker containers on several EC2 instances of the AWS Academy Learner
Lab, so the ring spans different machines. Nothing in the protocol is specific to AWS: the
cloud only changes which address a node listens on and which one it gives to the others.
The setup reuses the one of Lab 01 (Docker on EC2, see [lab01/docs/aws.md](../../lab01/docs/aws.md))
and Lab 02 (several instances that talk over private IPs).

## Layout

```
laptop ── SSH (public IPs) ──┬── instance 1 ── container chord-5000, container chord-5001
                             ├── instance 2 ── container chord-5000, container chord-5001
                             ├── instance 3 ── ...
                             └── instance 4 ── ...
          Chord RPCs between nodes: private IPs (172.31.x.y:5000-5001)
```

The demo uses four `t3.micro` instances with two nodes each: eight nodes, on four
machines. The scripts accept any number of instances (one node per instance with eight, if the
lab allows that many running at once).

### Two addresses per node: `-a` and `-b`

A Chord node has an address it **advertises** (it is in its `NodeRef`, the other nodes store
it in their finger tables and successor lists, and its ID is the hash of it) and an address it
**listens** on. Locally they are the same. In a container on EC2 they cannot be:

- The other instances must reach the node at the **instance's private IP**, so that is `-a`.
  It cannot be the public IP: the security group lets the Chord ports through only for traffic
  between members of the group, which is traffic sent to private addresses (same reasoning as
  Lab 02). Private IPs also survive Stop/Start, public ones change at every session.
- The private IP belongs to the instance, not to the container: inside the container's network
  namespace, listening on it fails with `cannot assign requested address`. So the node listens
  on `-b 0.0.0.0`, and `docker run -p 5000:5000` forwards the instance's port to the container.

`-b` is optional and defaults to `-a`, so local runs and `test.py` are unchanged. The
alternative, `docker run --network host`, would need no flag, but it gives up the container's
network isolation and the explicit port mapping; with `-b` the container behaves like any
other published service.

### RPC timeout: `--rt`

Every RPC (dial, send, reply) has a deadline, 500 ms by default, which is also how long a dead
node takes to be detected. Inside one region a round trip is under a millisecond, so the
default is fine. Nodes in different regions (round trips of 100-300 ms) would need more, for
example `CHORD_FLAGS="--rt 1500"`; the Learner Lab only allows `us-east-1` and `us-west-2`,
so a two-region ring is possible but not needed for the demo.

## Scripts

All in [`cloud/`](../cloud):

| Script | Where | What it does |
|---|---|---|
| `setup.sh` | each instance, once | installs Docker and git, clones the repository, builds the `chord` image, writes sample files to `~/chord/files` |
| `node.sh` | each instance | starts one node in a container: `node.sh <port>` creates a ring, `node.sh <port> <ip> <port>` joins one; `node.sh ip` prints the private IP |
| `pane.sh` | each instance (from `demo.sh`) | runs `node.sh` in a loop: when the node stops, Enter restarts it and it joins the ring again |
| `demo.sh` | laptop | opens a tmux session with eight panes, one node each, spread over the instances |

Each node's working directory is `~/chord/node-<port>` on the instance, mounted in the
container: its log (`chord_client.log`) and stored files (`filestore/`) survive the container
and can be read from the instance. `~/chord/files` is mounted read-only at `/app/files`, so
`StoreFile /app/files/hello.txt` works from any node.

## One-time setup

**Key.** As in Lab 01: lab page → *AWS Details* → *Download PEM*, then
`mv ~/Downloads/labsuser.pem ~/.ssh/ && chmod 400 ~/.ssh/labsuser.pem`.

**Security group.** One group for all the instances, with two inbound rules:

| Type | Port | Source |
|---|---|---|
| SSH | 22 | your IPv4 address, `/32` (`curl -4 ifconfig.me`; not the IPv6 the console may propose) |
| Custom TCP | 5000-5009 | the security group itself (`sg-...`) |

The Chord ports are never open to the internet: the nodes have no authentication, so anyone
who could reach them could store files or join the ring. The Lab 02 group (SSH from your IP,
All TCP from the group itself) already satisfies both rules.

**Instances.** EC2 → *Launch instance*, *Number of instances: 4*:

| Setting | Value |
|---|---|
| AMI | Amazon Linux 2023, 64-bit (x86) |
| Instance type | `t3.micro` |
| Key pair | `vockey` |
| Network | default VPC, *Auto-assign public IP: Enable* |
| Security group | the one above |
| Storage | 8 GiB gp3 (default) |

The Lab 02 instances can be reused (same group, same key): `setup.sh` adds Docker and switches
the clone to this branch.

**Software.** On each instance (`ssh -i ~/.ssh/labsuser.pem ec2-user@<public-ip>`):

```bash
curl -fsSL https://raw.githubusercontent.com/CristianoCorona/DistributedSystemsLabs/Lab03-cloud/lab03/cloud/setup.sh | bash
exit    # log in again, so that docker works without sudo
```

The build takes a few minutes on a `t3.micro` (most of it is pulling the Go image). The
repository is public, so no deploy key is needed.

## Every session

1. Lab page → *Start Lab* (it also renews the timer: do it shortly before the demo). The lab
   starts the stopped instances again; copy their new **public** IPs from the EC2 list.
2. If you are on another network, update the SSH rule with your new IPv4 address.
3. On the laptop, from `lab03/`:

   ```bash
   cloud/demo.sh <public-ip-1> <public-ip-2> <public-ip-3> <public-ip-4>
   ```

   It asks each instance for its private IP, then opens eight panes. Pane titles say which
   node is which (`node 3: <public-ip>:5000`). Node 1 creates the ring; the others join
   through it, two seconds apart, so the ring is complete after about 15 seconds, and the
   finger tables after one round of fix fingers (160 × 300 ms ≈ 50 s).

After a `git pull` on an instance, rebuild the image there:
`docker build -t chord ~/DistributedSystemsLabs/lab03` (or run `setup.sh` again).

Without tmux, the same works by hand: one SSH session per node,
`~/DistributedSystemsLabs/lab03/cloud/node.sh 5000` on the first instance, and
`node.sh <port> <private-ip-of-first> 5000` everywhere else.

## Demo scenes

| Scene | What to do | What it shows |
|---|---|---|
| Ring across machines | `PrintState` in a few panes | successors and fingers point to `172.31.x.y` addresses of other instances |
| Store and look up | `StoreFile /app/files/dht.txt` in one pane, `Lookup dht.txt` in a pane on another instance | the owner is found in a few hops over the network; the reply names the owner |
| Files on disk | on the owner's instance: `ls ~/chord/node-<port>/filestore/*` | the primary there; replicas on the next `r` nodes of the ring, wherever they run |
| Crash | Ctrl+C in the owner's pane, then `Lookup dht.txt` elsewhere | the successor serves it from its replica, then promotes it to primary |
| Restart | Enter in the stopped pane | the node joins again (through node 1, or node 2 for node 1 itself) and gets its keys back |
| Machine failure | EC2 → *Stop instance* on one instance | two nodes disappear at once; the ring repairs itself, and every file survives because a file has `r` + 1 = 4 copies on consecutive nodes |

A node's log: `tail -f ~/chord/node-<port>/chord_client.log` on its instance (times in UTC).

## End of a session

1. In each pane, `Quit` (or Ctrl+C), then Ctrl+C at the restart prompt; `tmux kill-session -t chord`.
2. EC2 → select the instances → *Instance state* → *Stop instance* (not *Terminate*: that
   deletes the disk, the image and the clone).
3. Lab page → *End Lab*.

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| `ssh` hangs | the SSH rule has an IPv6 address, or your IPv4 address changed |
| `Join failed: ... i/o timeout` | the security group has no rule for ports 5000-5009 from itself, or the join IP is a public one |
| `Join failed: ... connection refused` | the node to join is not running (yet): wait, or type another `ip:port` at the prompt |
| `listening on 172.31...: cannot assign requested address` | `-b 0.0.0.0` missing: start nodes with `node.sh` |
| `docker: permission denied` | log in again after `setup.sh`, or use `sudo docker` |
| `Conflict. The container name "/chord-5000" is already in use` | a node is still running on that port: `docker rm -f chord-5000` |
| `Unable to find image 'chord:latest'` | the image was not built on this instance: run `setup.sh` |
| Console errors with `voc-cancel-cred` | the lab session ended: *Start Lab*, then open the console from the lab page |
