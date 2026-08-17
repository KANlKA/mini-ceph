"""
metadata/raft.py
A working (simplified but faithful) implementation of Raft consensus:
leader election with randomized timeouts + terms, and log replication with
majority commit. Used by the metadata cluster to keep the hash ring / object
metadata consistent and highly-available across metadata-server replicas.

Not full production Raft (no log compaction snapshotting of huge logs, no
persistent WAL fsync) but implements the core safety properties:
  - single leader per term
  - votes granted at most once per term
  - leader completeness via up-to-date log check in RequestVote
  - commit only after majority replication
  - followers apply committed entries in order
"""
import json
import os
import random
import threading
import time
from enum import Enum

from common.util import http_json


class Role(Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


class RaftNode:
    def __init__(self, node_id: str, peers: dict, apply_callback, persist_dir: str,
                 election_timeout_range=(1.5, 3.0), heartbeat_interval=0.4):
        """
        node_id: this node's URL, e.g. "http://localhost:9001"
        peers: {node_id: url} for ALL nodes including self
        apply_callback(entry_dict): invoked in log order once an entry commits
        """
        self.id = node_id
        self.peers = peers  # includes self
        self.apply_callback = apply_callback
        self.persist_dir = persist_dir
        os.makedirs(persist_dir, exist_ok=True)
        self.state_file = os.path.join(persist_dir, "raft_state.json")

        self.lock = threading.RLock()
        self.role = Role.FOLLOWER
        self.current_term = 0
        self.voted_for = None
        self.log: list[dict] = []   # [{term, command}]
        self.commit_index = -1
        self.last_applied = -1

        # leader-only volatile state
        self.next_index = {}
        self.match_index = {}

        self.leader_id = None
        self.election_timeout_range = election_timeout_range
        self.heartbeat_interval = heartbeat_interval
        self._reset_election_deadline()
        self._load()

        self.running = True
        threading.Thread(target=self._election_timer_loop, daemon=True).start()

    # ---------------- persistence ----------------
    def _load(self):
        if os.path.exists(self.state_file):
            try:
                with open(self.state_file) as f:
                    d = json.load(f)
                self.current_term = d.get("current_term", 0)
                self.voted_for = d.get("voted_for")
                self.log = d.get("log", [])
            except Exception:
                pass

    def _persist(self):
        with open(self.state_file, "w") as f:
            json.dump({"current_term": self.current_term, "voted_for": self.voted_for,
                       "log": self.log}, f)

    # ---------------- election ----------------
    def _reset_election_deadline(self):
        lo, hi = self.election_timeout_range
        self._election_deadline = time.time() + random.uniform(lo, hi)

    def _election_timer_loop(self):
        while self.running:
            time.sleep(0.05)
            with self.lock:
                if self.role != Role.LEADER and time.time() > self._election_deadline:
                    self._start_election()

    def _start_election(self):
        self.role = Role.CANDIDATE
        self.current_term += 1
        self.voted_for = self.id
        self._persist()
        self._reset_election_deadline()
        term = self.current_term
        votes = {self.id}
        last_log_index = len(self.log) - 1
        last_log_term = self.log[-1]["term"] if self.log else 0
        print(f"[raft {self.id}] starting election for term {term}")

        def request_vote(peer_url):
            status, resp, _ = http_json("POST", f"{peer_url}/raft/request_vote", {
                "term": term, "candidate_id": self.id,
                "last_log_index": last_log_index, "last_log_term": last_log_term,
            }, timeout=0.8)
            if status == 200 and resp and resp.get("vote_granted"):
                with self.lock:
                    if self.role == Role.CANDIDATE and self.current_term == term:
                        votes.add(peer_url)
                        if len(votes) > len(self.peers) / 2:
                            self._become_leader()
            elif status == 200 and resp and resp.get("term", 0) > self.current_term:
                with self.lock:
                    self._step_down(resp["term"])

        threads = []
        for pid, url in self.peers.items():
            if url == self.id:
                continue
            t = threading.Thread(target=request_vote, args=(url,), daemon=True)
            t.start()
            threads.append(t)

    def _become_leader(self):
        if self.role != Role.CANDIDATE:
            return
        self.role = Role.LEADER
        self.leader_id = self.id
        for pid, url in self.peers.items():
            self.next_index[url] = len(self.log)
            self.match_index[url] = -1
        print(f"[raft {self.id}] *** became LEADER for term {self.current_term} ***")
        threading.Thread(target=self._leader_heartbeat_loop, args=(self.current_term,), daemon=True).start()

    def _step_down(self, new_term):
        if new_term > self.current_term:
            self.current_term = new_term
            self.voted_for = None
            self._persist()
        self.role = Role.FOLLOWER
        self._reset_election_deadline()

    # ---------------- RPC handlers (called by HTTP layer) ----------------
    def handle_request_vote(self, term, candidate_id, last_log_index, last_log_term):
        with self.lock:
            if term > self.current_term:
                self._step_down(term)
            if term < self.current_term:
                return {"term": self.current_term, "vote_granted": False}
            my_last_index = len(self.log) - 1
            my_last_term = self.log[-1]["term"] if self.log else 0
            log_ok = (last_log_term > my_last_term or
                      (last_log_term == my_last_term and last_log_index >= my_last_index))
            if (self.voted_for in (None, candidate_id)) and log_ok:
                self.voted_for = candidate_id
                self._persist()
                self._reset_election_deadline()
                return {"term": self.current_term, "vote_granted": True}
            return {"term": self.current_term, "vote_granted": False}

    def handle_append_entries(self, term, leader_id, prev_log_index, prev_log_term,
                               entries, leader_commit):
        with self.lock:
            if term < self.current_term:
                return {"term": self.current_term, "success": False}
            self._step_down(term)
            self.leader_id = leader_id
            self._reset_election_deadline()

            if prev_log_index >= 0:
                if prev_log_index >= len(self.log) or self.log[prev_log_index]["term"] != prev_log_term:
                    return {"term": self.current_term, "success": False}

            insert_at = prev_log_index + 1
            for i, entry in enumerate(entries):
                idx = insert_at + i
                if idx < len(self.log):
                    if self.log[idx]["term"] != entry["term"]:
                        self.log = self.log[:idx]
                        self.log.append(entry)
                else:
                    self.log.append(entry)
            self._persist()

            if leader_commit > self.commit_index:
                self.commit_index = min(leader_commit, len(self.log) - 1)
                self._apply_committed()
            return {"term": self.current_term, "success": True}

    def _apply_committed(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.log[self.last_applied]
            try:
                self.apply_callback(entry["command"])
            except Exception as e:
                print(f"[raft {self.id}] apply error: {e}")

    # ---------------- leader replication ----------------
    def _leader_heartbeat_loop(self, my_term):
        while self.running:
            with self.lock:
                if self.role != Role.LEADER or self.current_term != my_term:
                    return
            self._replicate_to_all()
            time.sleep(self.heartbeat_interval)

    def _replicate_to_all(self):
        with self.lock:
            if self.role != Role.LEADER:
                return
            term = self.current_term
            log_copy = list(self.log)
            commit_index = self.commit_index
        for pid, url in self.peers.items():
            if url == self.id:
                continue
            threading.Thread(target=self._replicate_to_peer,
                              args=(url, term, log_copy, commit_index), daemon=True).start()

    def _replicate_to_peer(self, url, term, log_copy, commit_index):
        with self.lock:
            ni = self.next_index.get(url, len(log_copy))
        prev_log_index = ni - 1
        prev_log_term = log_copy[prev_log_index]["term"] if prev_log_index >= 0 and prev_log_index < len(log_copy) else 0
        entries = log_copy[ni:]
        status, resp, _ = http_json("POST", f"{url}/raft/append_entries", {
            "term": term, "leader_id": self.id, "prev_log_index": prev_log_index,
            "prev_log_term": prev_log_term, "entries": entries, "leader_commit": commit_index,
        }, timeout=1.0)
        if status != 200 or resp is None:
            return
        with self.lock:
            if resp.get("term", 0) > self.current_term:
                self._step_down(resp["term"])
                return
            if self.role != Role.LEADER or self.current_term != term:
                return
            if resp.get("success"):
                self.match_index[url] = ni + len(entries) - 1
                self.next_index[url] = self.match_index[url] + 1
                self._advance_commit_index()
            else:
                self.next_index[url] = max(0, self.next_index.get(url, 1) - 1)

    def _advance_commit_index(self):
        n = len(self.peers)
        for idx in range(len(self.log) - 1, self.commit_index, -1):
            if self.log[idx]["term"] != self.current_term:
                continue
            count = 1  # self
            for url in self.peers.values():
                if url != self.id and self.match_index.get(url, -1) >= idx:
                    count += 1
            if count > n / 2:
                self.commit_index = idx
                self._apply_committed()
                break

    # ---------------- client-facing ----------------
    def propose(self, command: dict, timeout=3.0) -> bool:
        """Leader-only: append `command` to the log and wait for it to commit."""
        with self.lock:
            if self.role != Role.LEADER:
                return False
            entry = {"term": self.current_term, "command": command}
            self.log.append(entry)
            self._persist()
            target_index = len(self.log) - 1
        self._replicate_to_all()
        deadline = time.time() + timeout
        while time.time() < deadline:
            with self.lock:
                if self.commit_index >= target_index:
                    return True
                if self.role != Role.LEADER:
                    return False
            time.sleep(0.02)
        return False

    def is_leader(self):
        with self.lock:
            return self.role == Role.LEADER

    def get_leader_url(self):
        with self.lock:
            return self.leader_id if self.role == Role.LEADER else self.leader_id

    def status(self):
        with self.lock:
            return {"id": self.id, "role": self.role.value, "term": self.current_term,
                    "leader": self.leader_id, "log_len": len(self.log),
                    "commit_index": self.commit_index}
