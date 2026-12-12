import subprocess
import time
import os
import sys

# CLIENT selects the implementation under test: ./cmd/chord_client (default)
# or ./cmd/chordkad_client, the Chord + Kademlia clone, which has the same
# flags and commands. Example: CLIENT=./cmd/chordkad_client python3 test.py
CLIENT = os.environ.get("CLIENT", "./cmd/chord_client")
BINARY = "./chord"
IP = "127.0.0.1"
BASE_PORT = 5170
NUM_NODES = 8

# Evenly spaced deterministic 160-bit hex IDs (40 hex chars) for predictable ownership
NODE_IDS = [
    f"{i * 2:01x}" + "0" * 38 + "1" for i in range(NUM_NODES)
]

class ChordNodeProc:
    def __init__(self, idx, join_port=None):
        self.idx = idx
        self.port = BASE_PORT + idx
        self.node_id = NODE_IDS[idx]
        cmd = [
            BINARY,
            "-a", IP,
            "-p", str(self.port),
            "-i", self.node_id,
            "--ts", "200",
            "--tff", "100",
            "--tcp", "200",
            "-r", "4",
        ]
        if join_port is not None:
            cmd.extend(["--ja", IP, "--jp", str(join_port)])

        self.proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )

    def send_cmd(self, command, wait=0.4):
        if self.proc.poll() is not None:
            return ""
        self.proc.stdin.write(command + "\n")
        self.proc.stdin.flush()
        time.sleep(wait)
        # Non-blocking read of available stdout lines
        output = []
        os.set_blocking(self.proc.stdout.fileno(), False)
        while True:
            line = self.proc.stdout.readline()
            if not line:
                break
            output.append(line.strip())
        os.set_blocking(self.proc.stdout.fileno(), True)
        return "\n".join(output)

    def kill(self):
        if self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait()


def run_tests():
    print("[1/5] Building binary...")
    subprocess.run(["go", "build", "-o", BINARY, CLIENT], check=True)

    test_file = "lab3_sample_payload.txt"
    expected_content = "Distributed hash tables are resilient!"
    with open(test_file, "w") as f:
        f.write(expected_content)

    nodes = []
    try:
        print("[2/5] Starting 8-node ring...")
        nodes.append(ChordNodeProc(0))
        time.sleep(0.4)
        for i in range(1, NUM_NODES):
            nodes.append(ChordNodeProc(i, join_port=BASE_PORT))
            time.sleep(0.2)
        print("[3/5] Waiting 3s for ring stabilization and finger tables...")
        time.sleep(3.0)

        print("[4/5] Testing StoreFile and Lookup from different nodes...")
        store_out = nodes[1].send_cmd(f"StoreFile {test_file}", wait=0.5)
        print(f"  StoreFile output:\n  {store_out}")

        lookup_out = nodes[6].send_cmd(f"Lookup {test_file}", wait=0.5)
        print(f"  Lookup output from Node 6:\n  {lookup_out}")
        assert expected_content in lookup_out, "FAIL: File content not returned on Lookup!"
        print("  PASS: Basic StoreFile & Lookup succeeded.")

        print("[5/5] Testing Fault Tolerance (Bonus Section 3): Killing owner candidates...")
        # Identify which node port appeared in lookup_out and kill it
        killed_idx = None
        for idx, n in enumerate(nodes):
            if str(n.port) in lookup_out:
                print(f"  Killing primary owner Node {idx} (port {n.port})...")
                n.kill()
                killed_idx = idx
                break

        assert killed_idx is not None, "Could not determine owner port from Lookup output."
        time.sleep(2.5)  # Allow check_predecessor and stabilize to heal ring

        survivor = nodes[(killed_idx + 2) % NUM_NODES]
        recovery_out = survivor.send_cmd(f"Lookup {test_file}", wait=0.5)
        print(f"  Post-crash Lookup output from Node {survivor.idx}:\n  {recovery_out}")
        assert expected_content in recovery_out, "FAIL: File lost after primary owner crashed!"
        print("  PASS: Fault-tolerant replication preserved file after node crash!")

    finally:
        for n in nodes:
            n.kill()
        if os.path.exists(test_file):
            os.remove(test_file)
            pass


if __name__ == "__main__":
    run_tests()
