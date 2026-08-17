"""
client/client.py
Storage API client. Talks to any metadata replica; follows 421 "not
leader" redirects automatically (a real client would cache the leader).
"""
import argparse
import json
import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from common.util import http_json  # noqa: E402


class MiniCephClient:
    def __init__(self, seed_urls):
        self.seed_urls = list(seed_urls)
        self.leader = None

    def _urls_to_try(self):
        ordered = []
        if self.leader:
            ordered.append(self.leader)
        ordered += [u for u in self.seed_urls if u != self.leader]
        return ordered

    def _request(self, method, path, payload=None, raw_body=None, headers=None):
        last = (0, {"error": "no metadata servers reachable"}, b"")
        for url in self._urls_to_try():
            status, resp, raw, rheaders = http_json(method, f"{url}{path}", payload, raw_body,
                                                      timeout=5, headers=headers, return_headers=True)
            if status == 421 and resp and resp.get("leader"):
                self.leader = resp["leader"]
                status, resp, raw, rheaders = http_json(method, f"{self.leader}{path}", payload,
                                                          raw_body, timeout=5, headers=headers,
                                                          return_headers=True)
                return self._merge_meta(status, resp, raw, rheaders)
            if status != 0:
                if status == 200:
                    self.leader = url
                return self._merge_meta(status, resp, raw, rheaders)
            last = (status, resp, raw)
        return last

    @staticmethod
    def _merge_meta(status, resp, raw, rheaders):
        # GET /api/get/<key> returns raw object bytes with metadata in X-Meta header
        if resp is None and rheaders.get("X-Meta"):
            try:
                resp = json.loads(rheaders["X-Meta"])
            except Exception:
                pass
        return status, resp, raw

    def put(self, key, data: bytes):
        return self._request("POST", f"/api/put/{key}", raw_body=data)

    def get(self, key):
        status, resp, raw = self._request("GET", f"/api/get/{key}")
        return status, resp, raw

    def delete(self, key):
        return self._request("POST", f"/api/delete/{key}")

    def snapshot(self, name):
        return self._request("POST", f"/api/snapshot/{name}")

    def status(self):
        return self._request("GET", "/api/status")

    def objects(self):
        return self._request("GET", "/api/objects")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--metadata", default="http://localhost:9001,http://localhost:9002,http://localhost:9003")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("put")
    p.add_argument("key")
    p.add_argument("file")

    g = sub.add_parser("get")
    g.add_argument("key")
    g.add_argument("--out", default=None)

    d = sub.add_parser("delete")
    d.add_argument("key")

    s = sub.add_parser("snapshot")
    s.add_argument("name")

    sub.add_parser("status")
    sub.add_parser("objects")

    args = ap.parse_args()
    client = MiniCephClient(args.metadata.split(","))

    if args.cmd == "put":
        with open(args.file, "rb") as f:
            data = f.read()
        status, resp, _ = client.put(args.key, data)
        print(status, json.dumps(resp, indent=2))
    elif args.cmd == "get":
        status, resp, raw = client.get(args.key)
        print(status, json.dumps(resp, indent=2) if isinstance(resp, dict) else resp)
        if status == 200 and args.out:
            with open(args.out, "wb") as f:
                f.write(raw)
    elif args.cmd == "delete":
        status, resp, _ = client.delete(args.key)
        print(status, json.dumps(resp, indent=2))
    elif args.cmd == "snapshot":
        status, resp, _ = client.snapshot(args.name)
        print(status, json.dumps(resp, indent=2))
    elif args.cmd == "status":
        status, resp, _ = client.status()
        print(status, json.dumps(resp, indent=2))
    elif args.cmd == "objects":
        status, resp, _ = client.objects()
        print(status, json.dumps(resp, indent=2))


if __name__ == "__main__":
    main()
