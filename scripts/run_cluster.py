"""
scripts/run_cluster.py
Launches the whole mini-ceph cluster as REAL separate OS processes
communicating over localhost HTTP:
  - 3 metadata server replicas (Raft cluster), ports 9001-9003
  - 5 storage data nodes, ports 8001-8005

Usage:
    python3 scripts/run_cluster.py start      # launches everything, blocks
    python3 scripts/run_cluster.py            # same as start
"""
import os
import shutil
import subprocess
import sys
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
DATA = os.path.join(ROOT, "data")
PY = sys.executable

META_PORTS = [9001, 9002, 9003]
NODE_PORTS = [8001, 8002, 8003, 8004, 8005]
META_URLS = [f"http://localhost:{p}" for p in META_PORTS]
META_URLS_CSV = ",".join(META_URLS)


def clean_data():
    if os.path.exists(DATA):
        shutil.rmtree(DATA)
    os.makedirs(DATA, exist_ok=True)


def start_cluster(replication=3, write_q=2, read_q=2, n_nodes=5, fresh=True):
    if fresh:
        clean_data()
    procs = []
    env = dict(os.environ, PYTHONUNBUFFERED="1")

    for i, port in enumerate(META_PORTS, start=1):
        data_dir = os.path.join(DATA, f"meta{i}")
        cmd = [PY, "-m", "metadata.metadata_server",
               "--id", f"http://localhost:{port}", "--port", str(port),
               "--peers", META_URLS_CSV, "--data-dir", data_dir,
               "--replication", str(replication), "--write-quorum", str(write_q),
               "--read-quorum", str(read_q)]
        p = subprocess.Popen(cmd, cwd=ROOT, env=env)
        procs.append(("meta%d" % i, p))

    time.sleep(1.0)

    for i, port in enumerate(NODE_PORTS[:n_nodes], start=1):
        data_dir = os.path.join(DATA, f"N{i}")
        cmd = [PY, "-m", "node.storage_node", "--id", f"N{i}", "--port", str(port),
               "--data-dir", data_dir, "--metadata", META_URLS_CSV]
        p = subprocess.Popen(cmd, cwd=ROOT, env=env)
        procs.append((f"N{i}", p))

    return procs


def stop_cluster(procs):
    for name, p in procs:
        p.terminate()
    for name, p in procs:
        try:
            p.wait(timeout=5)
        except Exception:
            p.kill()


if __name__ == "__main__":
    procs = start_cluster()
    print(f"Cluster started: {len(procs)} processes. Metadata: {META_URLS_CSV}")
    print("Press Ctrl+C to stop.")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("Stopping cluster...")
        stop_cluster(procs)
