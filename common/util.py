"""
common/util.py
Shared utilities for mini-ceph: consistent hashing ring, checksums,
tiny JSON-over-HTTP client, and data models.
"""
import hashlib
import bisect
import json
import time
import urllib.request
import urllib.error
import threading
from dataclasses import dataclass, field, asdict
from typing import Optional


# --------------------------------------------------------------------------
# Checksums
# --------------------------------------------------------------------------
def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


# --------------------------------------------------------------------------
# Consistent Hash Ring (with virtual nodes)
# --------------------------------------------------------------------------
class ConsistentHashRing:
    """
    Classic consistent hashing ring with virtual nodes for even distribution.
    Physical node -> VNODES points on a 2**32 ring. Lookup walks clockwise
    from hash(key) and returns the first N distinct physical nodes it meets.
    Thread-safe (guarded by an RLock) because the metadata server mutates it
    concurrently with client lookups.
    """

    def __init__(self, vnodes: int = 100):
        self.vnodes = vnodes
        self._ring: list[int] = []          # sorted list of hash points
        self._point_to_node: dict[int, str] = {}
        self._nodes: set[str] = set()
        self._lock = threading.RLock()

    @staticmethod
    def _hash(key: str) -> int:
        return int(hashlib.md5(key.encode()).hexdigest(), 16)

    def add_node(self, node_id: str):
        with self._lock:
            if node_id in self._nodes:
                return
            self._nodes.add(node_id)
            for i in range(self.vnodes):
                point = self._hash(f"{node_id}#vnode#{i}")
                bisect.insort(self._ring, point)
                self._point_to_node[point] = node_id

    def remove_node(self, node_id: str):
        with self._lock:
            if node_id not in self._nodes:
                return
            self._nodes.discard(node_id)
            for i in range(self.vnodes):
                point = self._hash(f"{node_id}#vnode#{i}")
                if point in self._point_to_node:
                    del self._point_to_node[point]
                    idx = bisect.bisect_left(self._ring, point)
                    if idx < len(self._ring) and self._ring[idx] == point:
                        self._ring.pop(idx)

    def nodes(self) -> list[str]:
        with self._lock:
            return sorted(self._nodes)

    def get_preference_list(self, key: str, count: int) -> list[str]:
        """Return up to `count` distinct physical nodes for `key`, walking
        clockwise around the ring starting at hash(key). This is the
        replica placement list: index 0 is primary, rest are replicas."""
        with self._lock:
            if not self._ring:
                return []
            h = self._hash(key)
            idx = bisect.bisect_right(self._ring, h) % len(self._ring)
            result = []
            seen = set()
            n = len(self._ring)
            for i in range(n):
                point = self._ring[(idx + i) % n]
                node = self._point_to_node[point]
                if node not in seen:
                    seen.add(node)
                    result.append(node)
                if len(result) == count:
                    break
            return result

    def snapshot(self):
        with self._lock:
            return {"nodes": sorted(self._nodes), "vnodes": self.vnodes}

    def load_snapshot(self, snap):
        with self._lock:
            self._ring.clear()
            self._point_to_node.clear()
            self._nodes.clear()
        for n in snap.get("nodes", []):
            self.add_node(n)


# --------------------------------------------------------------------------
# Tiny JSON HTTP client (stdlib only)
# --------------------------------------------------------------------------
def http_json(method: str, url: str, payload: Optional[dict] = None,
              raw_body: Optional[bytes] = None, timeout: float = 2.0,
              headers: Optional[dict] = None, return_headers: bool = False):
    """POST/GET/DELETE helper. Returns (status_code, parsed_json_or_None, raw_bytes)
    or, if return_headers=True, (status_code, parsed_json_or_None, raw_bytes, response_headers)."""
    data = None
    hdrs = dict(headers or {})
    if raw_body is not None:
        data = raw_body
        hdrs.setdefault("Content-Type", "application/octet-stream")
    elif payload is not None:
        data = json.dumps(payload).encode()
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read()
            try:
                parsed = json.loads(body) if body and resp.headers.get_content_type() == "application/json" else None
            except Exception:
                parsed = None
            if return_headers:
                return resp.status, parsed, body, dict(resp.headers)
            return resp.status, parsed, body
    except urllib.error.HTTPError as e:
        body = e.read()
        try:
            parsed = json.loads(body) if body else None
        except Exception:
            parsed = None
        if return_headers:
            return e.code, parsed, body, dict(e.headers or {})
        return e.code, parsed, body
    except Exception as e:
        if return_headers:
            return 0, {"error": str(e)}, b"", {}
        return 0, {"error": str(e)}, b""


# --------------------------------------------------------------------------
# Data models
# --------------------------------------------------------------------------
@dataclass
class ObjectMeta:
    key: str
    checksum: str
    size: int
    version: int
    nodes: list          # preference list at time of write (primary first)
    mode: str = "replicated"
    updated_at: float = field(default_factory=time.time)
    deleted: bool = False


@dataclass
class NodeInfo:
    node_id: str
    host: str
    port: int
    last_heartbeat: float
    alive: bool = True
    joined_at: float = field(default_factory=time.time)

    @property
    def base_url(self):
        return f"http://{self.host}:{self.port}"
