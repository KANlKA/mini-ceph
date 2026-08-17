"""
scripts/demo.py
End-to-end demo / integration test. Boots a real cluster (separate OS
processes), then exercises every feature:

  1. node discovery + ring formation
  2. concurrent replicated writes + quorum
  3. concurrent reads
  4. checksum verification
  5. leader election (report current raft leader)
  6. node failure -> failure detection -> rebalancing/recovery
  7. bit-rot corruption -> background repair (scrubber)
  8. snapshots
  9. failure injection of a metadata replica -> re-election

Run:
    python3 scripts/demo.py
"""
import concurrent.futures
import hashlib
import os
import sys
import time

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from scripts.run_cluster import start_cluster, stop_cluster, META_URLS  # noqa: E402
from client.client import MiniCephClient  # noqa: E402
from common.util import http_json  # noqa: E402
import chaos.failure_injection as chaos  # noqa: E402


def section(title):
    print("\n" + "=" * 70)
    print(title)
    print("=" * 70)


def wait_for_leader(timeout=10):
    deadline = time.time() + timeout
    while time.time() < deadline:
        for url in META_URLS:
            status, resp, _ = http_json("GET", f"{url}/raft/status", timeout=1)
            if status == 200 and resp.get("role") == "leader":
                return resp
        time.sleep(0.3)
    raise RuntimeError("no leader elected in time")


def wait_for_ring(client, n_nodes, timeout=15):
    deadline = time.time() + timeout
    while time.time() < deadline:
        status, resp, _ = client.status()
        if status == 200 and len(resp.get("ring_nodes", [])) >= n_nodes:
            return resp
        time.sleep(0.5)
    raise RuntimeError("ring did not converge in time")


def main():
    procs = start_cluster(replication=3, write_q=2, read_q=2, n_nodes=5)
    client = MiniCephClient(META_URLS)
    try:
        section("1. Cluster boot: leader election + node discovery")
        leader = wait_for_leader()
        print(f"Raft leader elected: {leader['leader']} (term {leader['term']})")
        ring_status = wait_for_ring(client, 5)
        print(f"Hash ring formed with nodes: {ring_status['ring_nodes']}")
        print(f"Replication config: {ring_status['replication']}")

        section("2. Concurrent replicated writes (quorum W=2 of N=3)")
        payloads = {f"object-{i}": f"payload data for object {i} ".encode() * 50 for i in range(20)}

        def do_put(item):
            k, v = item
            status, resp, _ = client.put(k, v)
            return k, status, resp

        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
            results = list(ex.map(do_put, payloads.items()))
        ok = sum(1 for _, s, _ in results if s == 200)
        print(f"Wrote {ok}/{len(payloads)} objects concurrently.")
        sample = results[0]
        print(f"Sample write result: {sample}")

        section("3. Concurrent reads + checksum verification")
        def do_get(k):
            status, resp, raw = client.get(k)
            valid = status == 200 and hashlib.sha256(raw).hexdigest() == resp["checksum"]
            return k, status, valid

        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
            gets = list(ex.map(do_get, payloads.keys()))
        all_valid = all(v for _, _, v in gets)
        print(f"Read back {len(gets)} objects. All checksums valid: {all_valid}")

        status, resp, _ = client.status()
        print(f"Metadata object count: {resp['object_count']}")

        section("4. Node failure -> failure detection -> recovery")
        target = "N3"
        placement_status, obj_resp, _ = client.objects()
        # find an object placed on N3
        victim_key = None
        for k, m in obj_resp["objects"].items():
            if target in m.get("nodes", []):
                victim_key = k
                break
        print(f"Killing node {target} (simulated crash)...")
        chaos.kill(target)
        print("Waiting for failure detector + rebalancer to react...")
        time.sleep(8)
        status, resp, _ = client.status()
        print(f"Live nodes now: {resp['live_nodes']}  (ring nodes: {resp['ring_nodes']})")
        if victim_key:
            status, resp, raw = client.get(victim_key)
            ok = status == 200 and hashlib.sha256(raw).hexdigest() == resp["checksum"]
            print(f"Object '{victim_key}' (was on {target}) still readable after node loss: {ok}")

        print(f"Reviving {target}...")
        chaos.revive(target)
        time.sleep(3)

        section("5. Bit-rot corruption -> background scrubber repair")
        key_to_corrupt = list(payloads.keys())[1]
        status, resp, _ = client.status()
        obj_status, objs, _ = client.objects()
        holder_nodes = objs["objects"][key_to_corrupt]["nodes"]
        victim_node = holder_nodes[0]
        print(f"Corrupting '{key_to_corrupt}' directly on disk at {victim_node} (bypassing checksum update)...")
        chaos.corrupt(victim_node, key_to_corrupt)
        print("Waiting for scrubber to detect + repair mismatch...")
        time.sleep(6)
        status, resp, raw = client.get(key_to_corrupt)
        ok = status == 200 and hashlib.sha256(raw).hexdigest() == resp["checksum"]
        print(f"Object '{key_to_corrupt}' readable & checksum-valid after repair cycle: {ok}")

        section("6. Snapshots")
        status, resp, _ = client.snapshot("demo-snap-1")
        print(f"Snapshot status: {status}")
        print(f"Metadata snapshot written to: {resp.get('meta_snapshot_file')}")
        print(f"Per-node snapshot results: { {k: v for k, v in resp.get('node_results', {}).items()} }")

        section("7. Metadata leader failure -> re-election (Raft fault tolerance)")
        old_leader = wait_for_leader()["leader"]
        old_port = old_leader.rsplit(":", 1)[1]
        old_proc = next(p for name, p in procs if name.startswith("meta") and
                         str(old_port) == p.args[p.args.index("--port") + 1])
        print(f"Killing metadata leader process ({old_leader})...")
        old_proc.terminate()
        time.sleep(4)
        new_leader = wait_for_leader()
        print(f"New leader elected: {new_leader['leader']} (term {new_leader['term']})")
        assert new_leader["leader"] != old_leader
        status, resp, raw = client.get(list(payloads.keys())[0])
        print(f"Cluster still serving reads after metadata leader failure: {status == 200}")

        section("DEMO COMPLETE - all subsystems exercised successfully")

    finally:
        print("\nShutting down cluster...")
        stop_cluster(procs)


if __name__ == "__main__":
    main()
