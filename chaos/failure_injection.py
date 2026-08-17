"""
chaos/failure_injection.py
Chaos tools to exercise the failure-handling machinery: crash a node,
pause/stall a node (simulated slow network), corrupt stored bytes without
updating its checksum (bit-rot simulation), and revive a node.
"""
import argparse
import sys
import os

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from common.util import http_json  # noqa: E402

NODE_URLS = {f"N{i}": f"http://localhost:{8000+i}" for i in range(1, 6)}


def kill(node_id):
    return http_json("POST", f"{NODE_URLS[node_id]}/chaos/kill", {})

def revive(node_id):
    return http_json("POST", f"{NODE_URLS[node_id]}/chaos/revive", {})

def pause(node_id):
    return http_json("POST", f"{NODE_URLS[node_id]}/chaos/pause", {})

def resume(node_id):
    return http_json("POST", f"{NODE_URLS[node_id]}/chaos/resume", {})

def corrupt(node_id, key):
    return http_json("POST", f"{NODE_URLS[node_id]}/chaos/corrupt/{key}", {})


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("action", choices=["kill", "revive", "pause", "resume", "corrupt"])
    ap.add_argument("node")
    ap.add_argument("--key", default=None)
    args = ap.parse_args()
    fn = {"kill": kill, "revive": revive, "pause": pause, "resume": resume}.get(args.action)
    if args.action == "corrupt":
        print(corrupt(args.node, args.key))
    else:
        print(fn(args.node))
