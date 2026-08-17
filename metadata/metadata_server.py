"""
metadata/metadata_server.py
The metadata server: runs as a Raft-replicated cluster (typically 3 or 5
instances). The leader serves the client-facing Storage API; followers
redirect. Responsibilities:

  * node discovery + heartbeats + failure detection
  * consistent hash ring / data partitioning
  * replication placement + quorum reads/writes
  * rebalancing on membership change
  * background repair (scrubbing + read-repair)
  * snapshots
  * metadata durability via Raft log

Run:
    python3 -m metadata.metadata_server --id http://localhost:9001 --port 9001 \
        --peers http://localhost:9001,http://localhost:9002,http://localhost:9003 \
        --data-dir ./data/meta1 --replication 3 --write-quorum 2 --read-quorum 2
"""
import argparse
import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from common.util import ConsistentHashRing, sha256_hex, http_json  # noqa: E402
from metadata.raft import RaftNode  # noqa: E402


HEARTBEAT_TIMEOUT = 4.0     # seconds without a heartbeat -> node considered dead
FAILURE_CHECK_INTERVAL = 1.0
REBALANCE_INTERVAL = 2.0
SCRUB_INTERVAL = 3.0


class ClusterState:
    """The Raft-replicated state machine: ring membership + object metadata.
    Mutated ONLY through apply() so every replica converges identically."""

    def __init__(self):
        self.lock = threading.RLock()
        self.ring = ConsistentHashRing()
        self.node_addrs: dict[str, tuple] = {}   # node_id -> (host, port)
        self.objects: dict[str, dict] = {}        # key -> meta dict

    def apply(self, command: dict):
        op = command["op"]
        with self.lock:
            if op == "add_node":
                self.node_addrs[command["node_id"]] = (command["host"], command["port"])
                self.ring.add_node(command["node_id"])
            elif op == "remove_node":
                self.node_addrs.pop(command["node_id"], None)
                self.ring.remove_node(command["node_id"])
            elif op == "put_meta":
                self.objects[command["key"]] = command["meta"]
            elif op == "delete_meta":
                self.objects.pop(command["key"], None)
            # "noop" / "snapshot_marker" -> nothing to apply

    def node_url(self, node_id):
        h, p = self.node_addrs[node_id]
        return f"http://{h}:{p}"


class MetadataServer:
    def __init__(self, my_url, peer_urls, data_dir, replication=3, write_q=2, read_q=2):
        self.my_url = my_url
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        self.state = ClusterState()
        self.N = replication
        self.W = write_q
        self.R = read_q

        peers = {u: u for u in peer_urls}
        self.raft = RaftNode(my_url, peers, self.state.apply, data_dir)

        # liveness tracking is LOCAL to whichever replica is leader; not part
        # of the raft log (too high-frequency). Membership *changes* (a node
        # confirmed dead/newly seen) ARE proposed through raft so all
        # replicas agree on ring membership.
        self.last_heartbeat: dict[str, float] = {}
        self.hb_lock = threading.Lock()

        self.running = True
        threading.Thread(target=self._failure_detector_loop, daemon=True).start()
        threading.Thread(target=self._rebalancer_loop, daemon=True).start()
        threading.Thread(target=self._scrubber_loop, daemon=True).start()

    # ---------------------------------------------------------------
    # Node discovery + heartbeats + failure detection
    # ---------------------------------------------------------------
    def handle_node_heartbeat(self, node_id, host, port):
        with self.hb_lock:
            self.last_heartbeat[node_id] = time.time()
        if node_id not in self.state.node_addrs:
            print(f"[meta {self.my_url}] discovered new node {node_id} @ {host}:{port} -> joining ring")
            self.raft.propose({"op": "add_node", "node_id": node_id, "host": host, "port": port})

    def _failure_detector_loop(self):
        while self.running:
            time.sleep(FAILURE_CHECK_INTERVAL)
            if not self.raft.is_leader():
                continue
            now = time.time()
            with self.hb_lock:
                stale = [nid for nid, ts in self.last_heartbeat.items()
                         if now - ts > HEARTBEAT_TIMEOUT and nid in self.state.node_addrs]
            for nid in stale:
                print(f"[meta {self.my_url}] !! node {nid} missed heartbeats -> marking DEAD, removing from ring")
                self.raft.propose({"op": "remove_node", "node_id": nid})
                with self.hb_lock:
                    self.last_heartbeat.pop(nid, None)

    def live_nodes(self):
        """Nodes currently in the ring AND heartbeating recently."""
        now = time.time()
        with self.hb_lock:
            return [n for n in self.state.node_addrs
                    if now - self.last_heartbeat.get(n, 0) <= HEARTBEAT_TIMEOUT]

    # ---------------------------------------------------------------
    # Placement
    # ---------------------------------------------------------------
    def placement_for(self, key, count):
        return self.state.ring.get_preference_list(key, count)

    # ---------------------------------------------------------------
    # Replicated PUT / GET / DELETE  (quorum)
    # ---------------------------------------------------------------
    def put_object_replicated(self, key, data: bytes):
        if not self.raft.is_leader():
            return 421, {"error": "not leader", "leader": self.raft.leader_id}
        live = set(self.live_nodes())
        prefs = [n for n in self.placement_for(key, self.N) if n in live]
        if len(prefs) < self.W:
            return 503, {"error": f"not enough live nodes for write quorum "
                                   f"(need {self.W}, have {len(prefs)})"}
        checksum = sha256_hex(data)
        old = self.state.objects.get(key)
        version = (old["version"] + 1) if old else 1

        acks = []
        results = {}

        def push(node_id):
            url = self.state.node_url(node_id)
            status, resp, _ = http_json("PUT", f"{url}/objects/{key}", raw_body=data,
                                         headers={"X-Version": str(version)}, timeout=3)
            results[node_id] = (status, resp)

        threads = [threading.Thread(target=push, args=(n,)) for n in prefs]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=3.5)

        acked = [n for n, (s, r) in results.items() if s == 200]
        if len(acked) < self.W:
            return 500, {"error": f"write quorum not met: {len(acked)}/{self.W}", "results": results}

        meta = {"key": key, "checksum": checksum, "size": len(data), "version": version,
                "nodes": prefs, "mode": "replicated", "updated_at": time.time(), "deleted": False}
        ok = self.raft.propose({"op": "put_meta", "key": key, "meta": meta})
        if not ok:
            return 500, {"error": "metadata commit failed (no raft quorum)"}
        return 200, {"status": "ok", "key": key, "version": version, "checksum": checksum,
                      "replicas_acked": acked, "write_quorum": self.W}

    def get_object_replicated(self, key):
        meta = self.state.objects.get(key)
        if not meta or meta.get("deleted"):
            return 404, {"error": "not found"}, None
        live = set(self.live_nodes())
        candidates = [n for n in meta["nodes"] if n in live]
        results = {}

        def fetch(node_id):
            url = self.state.node_url(node_id)
            status, _, raw = http_json("GET", f"{url}/objects/{key}", timeout=3)
            results[node_id] = (status, raw)

        threads = [threading.Thread(target=fetch, args=(n,)) for n in candidates]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=3.5)

        good = {n: raw for n, (s, raw) in results.items()
                if s == 200 and sha256_hex(raw) == meta["checksum"]}
        if len(good) < min(self.R, len(candidates) or 1):
            # fall back: accept if at least one good copy found, else fail
            if not good:
                return 503, {"error": f"read quorum not met, 0 valid copies among {len(candidates)}"}, None

        # read-repair: any live node holding a WRONG or missing copy gets fixed
        best_node = next(iter(good))
        for n in candidates:
            s, raw = results[n]
            if s != 200 or sha256_hex(raw) != meta["checksum"]:
                self._repair_node(key, n, best_node, meta)

        data = next(iter(good.values()))
        return 200, {"version": meta["version"], "checksum": meta["checksum"]}, data

    def delete_object(self, key):
        if not self.raft.is_leader():
            return 421, {"error": "not leader", "leader": self.raft.leader_id}
        meta = self.state.objects.get(key)
        if not meta:
            return 404, {"error": "not found"}
        for n in meta.get("nodes", []):
            try:
                url = self.state.node_url(n)
                http_json("DELETE", f"{url}/objects/{key}", timeout=2)
            except Exception:
                pass
        self.raft.propose({"op": "delete_meta", "key": key})
        return 200, {"status": "deleted"}

    def _repair_node(self, key, bad_node, good_node, meta):
        try:
            good_url = self.state.node_url(good_node)
            bad_url = self.state.node_url(bad_node)
            http_json("POST", f"{bad_url}/pull/{key}",
                      {"source_url": good_url, "version": meta["version"]}, timeout=4)
            print(f"[meta {self.my_url}] repaired {key} on {bad_node} from {good_node}")
        except Exception as e:
            print(f"[meta {self.my_url}] repair failed for {key} on {bad_node}: {e}")

    # ---------------------------------------------------------------
    # Rebalancing  (runs on leader, triggered by ring membership changes)
    # ---------------------------------------------------------------
    def _rebalancer_loop(self):
        last_ring_snapshot = None
        while self.running:
            time.sleep(REBALANCE_INTERVAL)
            if not self.raft.is_leader():
                continue
            current = tuple(self.state.ring.nodes())
            if current == last_ring_snapshot:
                continue
            last_ring_snapshot = current
            if not current:
                continue
            self._rebalance_once()

    def _rebalance_once(self):
        live = set(self.live_nodes())
        moved = 0
        for key, meta in list(self.state.objects.items()):
            if meta.get("deleted"):
                continue
            desired = [n for n in self.placement_for(key, self.N) if n in live]
            current = meta.get("nodes", [])
            if set(desired) == set(current):
                continue
            missing = [n for n in desired if n not in current]
            if not missing:
                continue
            source_candidates = [n for n in current if n in live]
            if not source_candidates:
                continue
            source = source_candidates[0]
            source_url = self.state.node_url(source)
            for target in missing:
                target_url = self.state.node_url(target)
                status, _, _ = http_json("POST", f"{target_url}/pull/{key}",
                                          {"source_url": source_url, "version": meta["version"]}, timeout=5)
                if status == 200:
                    moved += 1
            new_meta = dict(meta)
            new_meta["nodes"] = desired
            self.raft.propose({"op": "put_meta", "key": key, "meta": new_meta})
        if moved:
            print(f"[meta {self.my_url}] rebalance: moved {moved} replica(s) to restore placement")

    # ---------------------------------------------------------------
    # Background repair / scrubbing
    # ---------------------------------------------------------------
    def _scrubber_loop(self):
        while self.running:
            time.sleep(SCRUB_INTERVAL)
            if not self.raft.is_leader():
                continue
            self._scrub_once()

    def _scrub_once(self):
        live = set(self.live_nodes())
        for key, meta in list(self.state.objects.items()):
            if meta.get("deleted"):
                continue
            good_node = None
            bad_nodes = []
            for n in meta.get("nodes", []):
                if n not in live:
                    continue
                url = self.state.node_url(n)
                status, resp, _ = http_json("GET", f"{url}/checksum/{key}", timeout=2)
                if status == 200 and resp and resp.get("checksum") == meta["checksum"]:
                    good_node = n
                elif status == 200:
                    bad_nodes.append(n)
            if good_node and bad_nodes:
                for bn in bad_nodes:
                    print(f"[meta {self.my_url}] scrubber found checksum mismatch for '{key}' on {bn} -> repairing")
                    self._repair_node(key, bn, good_node, meta)

    # ---------------------------------------------------------------
    # Snapshots
    # ---------------------------------------------------------------
    def take_snapshot(self, name):
        if not self.raft.is_leader():
            return 421, {"error": "not leader", "leader": self.raft.leader_id}
        results = {}
        for nid in self.live_nodes():
            url = self.state.node_url(nid)
            status, resp, _ = http_json("POST", f"{url}/snapshot/{name}", {}, timeout=5)
            results[nid] = resp if status == 200 else {"error": status}
        meta_snap_path = os.path.join(self.data_dir, f"meta_snapshot_{name}.json")
        with self.state.lock:
            snap = {"ring": self.state.ring.snapshot(), "node_addrs": self.state.node_addrs,
                    "objects": self.state.objects, "taken_at": time.time()}
        with open(meta_snap_path, "w") as f:
            json.dump(snap, f, indent=2)
        self.raft.propose({"op": "noop", "note": f"snapshot:{name}"})
        return 200, {"status": "snapshot_taken", "name": name, "node_results": results,
                      "meta_snapshot_file": meta_snap_path}

    # ---------------------------------------------------------------
    def status(self):
        return {
            "raft": self.raft.status(),
            "ring_nodes": self.state.ring.nodes(),
            "live_nodes": self.live_nodes(),
            "object_count": len([o for o in self.state.objects.values() if not o.get("deleted")]),
            "replication": {"N": self.N, "W": self.W, "R": self.R},
        }


# ======================================================================
# HTTP layer
# ======================================================================
SERVER: MetadataServer = None


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def _send(self, code, payload=None, raw=None, headers=None):
        self.send_response(code)
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        if raw is not None:
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
        else:
            body = json.dumps(payload if payload is not None else {}).encode()
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    def _json_body(self):
        length = int(self.headers.get("Content-Length", 0))
        raw = self.rfile.read(length) if length else b""
        try:
            return json.loads(raw) if raw else {}
        except Exception:
            return {}

    def _raw_body(self):
        length = int(self.headers.get("Content-Length", 0))
        return self.rfile.read(length) if length else b""

    def do_POST(self):
        path = self.path
        if path == "/raft/request_vote":
            b = self._json_body()
            r = SERVER.raft.handle_request_vote(b["term"], b["candidate_id"],
                                                 b["last_log_index"], b["last_log_term"])
            return self._send(200, r)
        if path == "/raft/append_entries":
            b = self._json_body()
            r = SERVER.raft.handle_append_entries(b["term"], b["leader_id"], b["prev_log_index"],
                                                   b["prev_log_term"], b["entries"], b["leader_commit"])
            return self._send(200, r)
        if path == "/internal/heartbeat":
            if not SERVER.raft.is_leader():
                return self._send(421, {"error": "not leader", "leader": SERVER.raft.leader_id})
            b = self._json_body()
            SERVER.handle_node_heartbeat(b["node_id"], b["host"], b["port"])
            return self._send(200, {"status": "ack"})
        if path.startswith("/api/put/"):
            key = path[len("/api/put/"):]
            data = self._raw_body()
            code, resp = SERVER.put_object_replicated(key, data)
            return self._send(code, resp)
        if path.startswith("/api/delete/"):
            key = path[len("/api/delete/"):]
            code, resp = SERVER.delete_object(key)
            return self._send(code, resp)
        if path.startswith("/api/snapshot/"):
            name = path[len("/api/snapshot/"):]
            code, resp = SERVER.take_snapshot(name)
            return self._send(code, resp)
        return self._send(404, {"error": "unknown route"})

    def do_GET(self):
        path = self.path
        if path.startswith("/api/get/"):
            key = path[len("/api/get/"):]
            meta = SERVER.state.objects.get(key)
            code, resp, data = SERVER.get_object_replicated(key)
            headers = {"X-Meta": json.dumps(resp)}
            if code == 200:
                return self._send(200, raw=data, headers=headers)
            return self._send(code, resp)
        if path == "/api/status":
            return self._send(200, SERVER.status())
        if path == "/api/objects":
            objs = {k: v for k, v in SERVER.state.objects.items() if not v.get("deleted")}
            return self._send(200, {"objects": objs})
        if path == "/raft/status":
            return self._send(200, SERVER.raft.status())
        return self._send(404, {"error": "unknown route"})


def run(my_url, port, peer_urls, data_dir, replication, write_q, read_q):
    global SERVER
    SERVER = MetadataServer(my_url, peer_urls, data_dir, replication, write_q, read_q)
    host = "0.0.0.0"
    server = ThreadingHTTPServer((host, port), Handler)
    print(f"[meta {my_url}] metadata server listening on :{port}")
    server.serve_forever()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", required=True, help="this node's own URL, e.g. http://localhost:9001")
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--peers", required=True, help="comma-separated URLs of ALL metadata replicas incl. self")
    ap.add_argument("--data-dir", required=True)
    ap.add_argument("--replication", type=int, default=3)
    ap.add_argument("--write-quorum", type=int, default=2)
    ap.add_argument("--read-quorum", type=int, default=2)
    args = ap.parse_args()
    run(args.id, args.port, args.peers.split(","), args.data_dir,
        args.replication, args.write_quorum, args.read_quorum)
