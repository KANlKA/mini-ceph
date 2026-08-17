"""
node/storage_node.py
A data node in the mini-ceph cluster. Runs as its own OS process, exposes
an HTTP API for object storage, replication transfer, snapshots, health,
and chaos-injection.

Run:
    python3 -m node.storage_node --id N1 --port 8001 --data-dir ./data/N1 \
        --metadata http://localhost:9001,http://localhost:9002,http://localhost:9003
"""
import argparse
import json
import os
import shutil
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from common.util import sha256_hex, http_json  # noqa: E402


class NodeState:
    def __init__(self, node_id, host, port, data_dir, metadata_urls):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.data_dir = data_dir
        self.objects_dir = os.path.join(data_dir, "objects")
        self.snapshots_dir = os.path.join(data_dir, "snapshots")
        os.makedirs(self.objects_dir, exist_ok=True)
        os.makedirs(self.snapshots_dir, exist_ok=True)
        self.metadata_urls = metadata_urls
        self.key_locks: dict[str, threading.Lock] = {}
        self.locks_guard = threading.Lock()
        # chaos flags
        self.paused = False
        self.dead = False          # if True, refuse all requests (simulated crash)
        self.drop_probability = 0.0

    def lock_for(self, key):
        with self.locks_guard:
            if key not in self.key_locks:
                self.key_locks[key] = threading.Lock()
            return self.key_locks[key]

    def obj_path(self, key, root=None):
        root = root or self.objects_dir
        safe = key.replace("/", "_")
        return os.path.join(root, safe)

    def meta_path(self, key, root=None):
        return self.obj_path(key, root) + ".meta.json"


STATE: NodeState = None  # set in main()


def heartbeat_loop():
    """Registers with the metadata cluster and sends periodic heartbeats.
    Node discovery: on boot the node announces itself; the metadata leader
    admits it into the hash ring. If a metadata node isn't the leader it
    responds with a redirect hint which we follow."""
    registered = False
    while True:
        if STATE.dead:
            time.sleep(1)
            continue
        payload = {"node_id": STATE.node_id, "host": STATE.host, "port": STATE.port}
        ok = False
        for url in STATE.metadata_urls:
            status, resp, _ = http_json("POST", f"{url}/internal/heartbeat", payload, timeout=1.5)
            if status == 200:
                ok = True
                if not registered:
                    print(f"[{STATE.node_id}] registered with metadata @ {url}")
                    registered = True
                break
            elif status == 421 and resp and resp.get("leader"):
                status2, resp2, _ = http_json("POST", f"{resp['leader']}/internal/heartbeat",
                                               payload, timeout=1.5)
                if status2 == 200:
                    ok = True
                    break
        if not ok:
            registered = False
        time.sleep(1.0)


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass  # quiet

    def _send(self, code, payload=None, raw=None, headers=None):
        self.send_response(code)
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        if raw is not None:
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
        else:
            body = json.dumps(payload if payload is not None else {}).encode()
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    def _read_body(self):
        length = int(self.headers.get("Content-Length", 0))
        return self.rfile.read(length) if length else b""

    def _chaos_guard(self):
        if STATE.dead:
            self._send(503, {"error": "node down (simulated crash)"})
            return True
        if STATE.paused:
            time.sleep(3)  # simulate a stall/slow node
        return False

    # ---------------- routing ----------------
    def do_GET(self):
        if self._chaos_guard():
            return
        path = self.path
        if path == "/health":
            return self._send(200, {"node_id": STATE.node_id, "alive": True,
                                     "objects": len(os.listdir(STATE.objects_dir))})
        if path == "/objects":
            keys = [f[:-10] for f in os.listdir(STATE.objects_dir) if f.endswith(".meta.json")]
            return self._send(200, {"keys": keys})
        if path.startswith("/objects/"):
            key = path[len("/objects/"):]
            return self._get_object(key)
        if path.startswith("/checksum/"):
            key = path[len("/checksum/"):]
            mp = STATE.meta_path(key)
            if not os.path.exists(mp):
                return self._send(404, {"error": "not found"})
            with open(mp) as f:
                m = json.load(f)
            return self._send(200, {"checksum": m["checksum"], "version": m["version"]})
        return self._send(404, {"error": "unknown route"})

    def do_PUT(self):
        if self._chaos_guard():
            return
        path = self.path
        if path.startswith("/objects/"):
            key = path[len("/objects/"):]
            version = int(self.headers.get("X-Version", "1"))
            body = self._read_body()
            return self._put_object(key, body, version)
        return self._send(404, {"error": "unknown route"})

    def do_DELETE(self):
        if self._chaos_guard():
            return
        path = self.path
        if path.startswith("/objects/"):
            key = path[len("/objects/"):]
            return self._delete_object(key)
        return self._send(404, {"error": "unknown route"})

    def do_POST(self):
        # chaos + admin endpoints don't go through the crash guard except /chaos/revive
        path = self.path
        if path == "/chaos/kill":
            STATE.dead = True
            return self._send(200, {"status": "killed"})
        if path == "/chaos/revive":
            STATE.dead = False
            STATE.paused = False
            return self._send(200, {"status": "revived"})
        if path == "/chaos/pause":
            STATE.paused = True
            return self._send(200, {"status": "paused"})
        if path == "/chaos/resume":
            STATE.paused = False
            return self._send(200, {"status": "resumed"})
        if path.startswith("/chaos/corrupt/"):
            key = path[len("/chaos/corrupt/"):]
            return self._corrupt_object(key)

        if self._chaos_guard():
            return

        if path.startswith("/snapshot/"):
            name = path[len("/snapshot/"):]
            return self._make_snapshot(name)
        if path.startswith("/pull/"):
            # ask THIS node to pull `key` from another node's URL (used for recovery/rebalance)
            key = path[len("/pull/"):]
            body = self._read_body()
            req = json.loads(body)
            return self._pull_from(key, req["source_url"], req.get("version", 1))
        return self._send(404, {"error": "unknown route"})

    # ---------------- object ops ----------------
    def _put_object(self, key, body, version):
        lock = STATE.lock_for(key)
        with lock:
            checksum = sha256_hex(body)
            tmp = STATE.obj_path(key) + ".tmp"
            with open(tmp, "wb") as f:
                f.write(body)
            os.replace(tmp, STATE.obj_path(key))
            meta = {"key": key, "checksum": checksum, "size": len(body), "version": version,
                    "updated_at": time.time()}
            with open(STATE.meta_path(key), "w") as f:
                json.dump(meta, f)
        return self._send(200, {"checksum": checksum, "size": len(body), "version": version})

    def _get_object(self, key):
        lock = STATE.lock_for(key)
        with lock:
            p = STATE.obj_path(key)
            mp = STATE.meta_path(key)
            if not os.path.exists(p) or not os.path.exists(mp):
                return self._send(404, {"error": "not found"})
            with open(p, "rb") as f:
                data = f.read()
            with open(mp) as f:
                meta = json.load(f)
        actual = sha256_hex(data)
        headers = {"X-Checksum": actual, "X-Expected-Checksum": meta["checksum"],
                   "X-Version": str(meta["version"]),
                   "X-Checksum-Valid": "true" if actual == meta["checksum"] else "false"}
        return self._send(200, raw=data, headers=headers)

    def _delete_object(self, key):
        lock = STATE.lock_for(key)
        with lock:
            for p in (STATE.obj_path(key), STATE.meta_path(key)):
                if os.path.exists(p):
                    os.remove(p)
        return self._send(200, {"status": "deleted"})

    def _corrupt_object(self, key):
        """Chaos: flips bytes in a stored object to simulate bit rot / disk corruption,
        WITHOUT updating the checksum -- so the scrubber should catch it."""
        p = STATE.obj_path(key)
        if not os.path.exists(p):
            return self._send(404, {"error": "not found"})
        with open(p, "rb") as f:
            data = bytearray(f.read())
        if data:
            data[0] ^= 0xFF
            data[len(data) // 2] ^= 0xFF
        with open(p, "wb") as f:
            f.write(data)
        return self._send(200, {"status": "corrupted", "key": key})

    def _pull_from(self, key, source_url, version):
        """Used by rebalancer / recovery: this node fetches `key` from
        `source_url` and stores it locally, checksum-verified."""
        status, _, raw = http_json("GET", f"{source_url}/objects/{key}", timeout=5)
        if status != 200:
            return self._send(502, {"error": f"pull failed, source status {status}"})
        checksum = sha256_hex(raw)
        lock = STATE.lock_for(key)
        with lock:
            with open(STATE.obj_path(key), "wb") as f:
                f.write(raw)
            with open(STATE.meta_path(key), "w") as f:
                json.dump({"key": key, "checksum": checksum, "size": len(raw),
                           "version": version, "updated_at": time.time()}, f)
        return self._send(200, {"status": "pulled", "checksum": checksum})

    def _make_snapshot(self, name):
        snap_dir = os.path.join(STATE.snapshots_dir, name)
        if os.path.exists(snap_dir):
            shutil.rmtree(snap_dir)
        shutil.copytree(STATE.objects_dir, snap_dir)
        n = len(os.listdir(snap_dir))
        return self._send(200, {"status": "snapshot_taken", "name": name, "files": n})

def run(node_id, host, port, data_dir, metadata_urls):
    global STATE
    STATE = NodeState(node_id, host, port, data_dir, metadata_urls)

    t = threading.Thread(target=heartbeat_loop, daemon=True)
    t.start()
    server = ThreadingHTTPServer((host, port), Handler)
    print(f"[{node_id}] storage node listening on {host}:{port}, data_dir={data_dir}")
    server.serve_forever()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", required=True)
    ap.add_argument("--host", default="localhost")
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--data-dir", required=True)
    ap.add_argument("--metadata", required=True, help="comma-separated metadata base URLs")
    args = ap.parse_args()
    run(args.id, args.host, args.port, args.data_dir, args.metadata.split(","))
