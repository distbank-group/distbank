"""DistBank 单个副本节点核心实现（主从同步、选主、多数派提交、线性读、迁移、HTTP API）。

设计原则（专为课程答辩优化）：
- 每个核心原理对应一段 15~30 行以内、直接可贴 PPT 的清晰代码；
- 明确区分 3 个核心投票副本（node1/node2/node3，Quorum=2）和 1 个迁移实验用新副本（node4）；
- 选举超时只用单调时钟 time.monotonic()，排序与冲突只用 (term, index) + version + Lamport 逻辑时钟，
  物理时钟仅作日志展示与反面对比实验。
"""

from __future__ import annotations

import http.client
import json
import logging
import os
import random
import signal
import sys
import threading
import time
import urllib.parse
import uuid
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Deque, Dict, List, Optional, Tuple

from .ledger import BankLedger, HotspotGuard
from .storage import DiskStore, state_checksum

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("bank.node")


def parse_map(raw: str) -> Dict[str, str]:
    out: Dict[str, str] = {}
    for item in raw.split(","):
        item = item.strip()
        if item:
            k, v = item.split("=", 1)
            out[k.strip()] = v.strip().rstrip("/")
    return out


class BankNode:
    """单个银行副本节点（角色：FOLLOWER / CANDIDATE / LEADER / SYNCING）。"""

    def __init__(
        self,
        node_id: str,
        peers: Dict[str, str],
        voters: List[str],
        data_dir: str,
        net_sim_url: Optional[str] = None,
        is_new_node: bool = False,
        quorum: Optional[int] = None,
    ) -> None:
        self.node_id = node_id
        self.peers = dict(peers)
        self.voters = list(voters)
        self.net_sim_url = net_sim_url.rstrip("/") if net_sim_url else None
        self.quorum = int(quorum) if quorum is not None else (len(self.voters) // 2 + 1)

        self.store = DiskStore(data_dir)
        self.ledger = BankLedger()
        self.hotspot = HotspotGuard(enabled=True)

        self._lock = threading.RLock()
        self._write_lock = threading.Lock()  # 串行化 Leader 写请求，路径极简清晰
        self._stop = threading.Event()
        self._pool = ThreadPoolExecutor(max_workers=16)

        # 时钟与因果追踪：单调时钟给定时器，可偏移物理时钟做 Topic 8 对比，Lamport 时钟记因果链
        self.wall_offset: float = 0.0
        self.lamport: int = 0
        self.trace: Deque[Dict[str, Any]] = deque(maxlen=300)

        # 从磁盘恢复持久化状态（Topic 4 核心：重启内存全丢，靠磁盘 meta + snapshot + WAL 重建）
        meta = self.store.load_meta()
        self.term: int = int(meta["term"])
        self.voted_for: Optional[str] = meta["voted_for"]
        self.snap_index: int = 0
        self.snap_term: int = 0
        self.log: List[Dict[str, Any]] = []
        self.commit_index: int = 0
        self.last_applied: int = 0

        snap = self.store.load_snapshot()
        if snap is not None:
            self.snap_index = int(snap["last_index"])
            self.snap_term = int(snap["last_term"])
            self.ledger.restore_state(snap["state"])
            self.commit_index = self.snap_index
            self.last_applied = self.snap_index

        self.log = [e for e in self.store.load_wal() if int(e["index"]) > self.snap_index]

        # 新节点初始处于 SYNCING（不投票、不对外提供读服务），等快照迁移校验完成后再就绪
        self.is_new_node = bool(is_new_node)
        self.ready = (not self.is_new_node) or (self.snap_index > 0)
        self.role = "FOLLOWER" if self.ready else "SYNCING"
        self.leader_id: Optional[str] = None
        self.next_index: Dict[str, int] = {}
        self.match_index: Dict[str, int] = {}
        self._applied_results: Dict[int, Dict[str, Any]] = {}
        self.election_deadline = self._reset_deadline()

        # 实验对比开关与统计计数
        self.unsafe_skip_read_confirm: bool = False  # 演示：跳过线性读多数派确认会读到旧值
        self.read_coalesce_enabled: bool = True      # 热点读并发合并多数派确认（线性一致且降 RPC）
        self.crash_at_migration_chunk: Optional[int] = None
        self.stats: Dict[str, int] = {
            "read_confirm_rpcs": 0,
            "reads_served": 0,
            "stale_rpc_rejected": 0,
            "dup_log_ignored": 0,
            "elections": 0,
        }

        # 线性读批次合并状态（确保新到达的读一定等“自己到达之后发起的新一轮心跳”完成，严格线性一致）
        self._read_batch_lock = threading.Lock()
        self._read_waiting: List[Tuple[threading.Event, List[Any]]] = []
        self._read_flushing = False

        self._record("NODE_BOOT", detail={
            "role": self.role,
            "term": self.term,
            "wal_entries": len(self.log),
            "cleaned_incomplete_staging": self.store.cleaned_incomplete_staging,
        })

    # ---------- 基础时钟与因果记录 ----------

    def wall_time(self) -> float:
        return time.time() + self.wall_offset

    def _reset_deadline(self) -> float:
        # 必须使用单调时钟 time.monotonic()，系统时间倒退 60 秒也不会影响选主超时！
        return time.monotonic() + random.uniform(1.0, 1.8)

    def _tick(self, remote_ts: Optional[int] = None) -> int:
        with self._lock:
            if remote_ts is not None and int(remote_ts) > self.lamport:
                self.lamport = int(remote_ts)
            self.lamport += 1
            return self.lamport

    def _record(
        self,
        action: str,
        *,
        req_id: Optional[str] = None,
        caused_by: Optional[str] = None,
        remote_ts: Optional[int] = None,
        outcome: str = "OK",
        index: Optional[int] = None,
        detail: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        ts = self._tick(remote_ts)
        evt = {
            "event_id": f"{self.node_id}-L{ts}-{uuid.uuid4().hex[:4]}",
            "node": self.node_id,
            "lamport": ts,
            "wall_ts": round(self.wall_time(), 3),
            "term": self.term,
            "index": self.commit_index if index is None else index,
            "action": action,
            "caused_by": caused_by,
            "request_id": req_id,
            "outcome": outcome,
            "detail": detail or {},
        }
        self.trace.append(evt)
        return evt

    # ---------- 日志索引辅助方法（在 self._lock 内调用） ----------

    def _last_index(self) -> int:
        return self.snap_index + len(self.log)

    def _last_term(self) -> int:
        return int(self.log[-1]["term"]) if self.log else self.snap_term

    def _term_at(self, idx: int) -> int:
        if idx == 0:
            return 0
        if idx == self.snap_index:
            return self.snap_term
        if idx < self.snap_index or idx > self._last_index():
            return -1
        return int(self.log[idx - self.snap_index - 1]["term"])

    def _entry_at(self, idx: int) -> Optional[Dict[str, Any]]:
        if idx <= self.snap_index or idx > self._last_index():
            return None
        return self.log[idx - self.snap_index - 1]

    def _step_down(self, new_term: int, leader_id: Optional[str] = None) -> None:
        term_up = new_term > self.term
        if term_up:
            self.term = new_term
            self.voted_for = None
            self.store.save_meta(self.term, self.voted_for)
        if self.ready:
            self.role = "FOLLOWER"
        if leader_id is not None:
            self.leader_id = leader_id
        elif term_up:
            self.leader_id = None
        self.election_deadline = self._reset_deadline()

    def _apply_committed(self) -> None:
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self._entry_at(self.last_applied)
            if entry is None:
                continue
            res = self.ledger.apply(int(entry["index"]), int(entry["lamport"]), entry["op"])
            self._applied_results[int(entry["index"])] = res

    # ---------- RPC 网络发送（走 net-sim 模拟器或直连） ----------

    def _send_rpc(self, peer: str, path: str, payload: Dict[str, Any], timeout: float = 0.8) -> Tuple[bool, Dict[str, Any]]:
        if self.net_sim_url:
            url = f"{self.net_sim_url}/proxy/{self.node_id}/{peer}{path}"
        else:
            url = f"{self.peers[peer]}{path}"
        parsed = urllib.parse.urlparse(url)
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        conn = None
        try:
            conn = http.client.HTTPConnection(parsed.hostname, parsed.port or 80, timeout=timeout)
            conn.request(
                "POST",
                parsed.path,
                body=body,
                headers={"Content-Type": "application/json", "Content-Length": str(len(body))},
            )
            resp = conn.getresponse()
            raw = resp.read()
            data = json.loads(raw.decode("utf-8")) if raw else {}
            return (200 <= resp.status < 300), data
        except Exception as exc:
            return False, {"error": str(exc)}
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass

    # ---------- 后台心跳与选主循环 ----------

    def start(self) -> None:
        threading.Thread(target=self._loop, name=f"loop-{self.node_id}", daemon=True).start()

    def stop(self) -> None:
        self._stop.set()
        self._pool.shutdown(wait=False, cancel_futures=True)

    def _loop(self) -> None:
        while not self._stop.is_set():
            time.sleep(0.05)
            with self._lock:
                role = self.role
                expired = (role in ("FOLLOWER", "CANDIDATE")) and (not self.is_new_node) and (time.monotonic() >= self.election_deadline)
            if role == "LEADER":
                self._sync_all_followers()
                time.sleep(0.25)
            elif expired:
                self._start_election()

    # ---------- 选主流程（RequestVote） ----------

    def _start_election(self) -> None:
        with self._lock:
            if self.is_new_node or self.role == "LEADER":
                return
            self.role = "CANDIDATE"
            self.term += 1
            self.voted_for = self.node_id
            self.leader_id = None
            self.store.save_meta(self.term, self.voted_for)
            self.election_deadline = self._reset_deadline()
            self.stats["elections"] += 1

            my_term = self.term
            last_idx = self._last_index()
            last_term = self._last_term()
            others = [p for p in self.voters if p != self.node_id and p in self.peers]
            evt = self._record("ELECTION_START", index=last_idx)

        votes = 1  # 先投自己一票
        payload = {
            "term": my_term,
            "candidate_id": self.node_id,
            "last_index": last_idx,
            "last_term": last_term,
            "lamport": evt["lamport"],
        }

        if votes >= self.quorum:
            self._become_leader(my_term)
            return

        futs = {self._pool.submit(self._send_rpc, p, "/raft/vote", payload, 0.7): p for p in others}
        for fut in as_completed(futs):
            ok, resp = fut.result()
            if not ok:
                continue
            with self._lock:
                if resp.get("lamport"):
                    self._tick(resp["lamport"])
                if int(resp.get("term", 0)) > self.term:
                    self._step_down(int(resp["term"]))
                    return
                if self.role != "CANDIDATE" or self.term != my_term:
                    return
                if resp.get("granted"):
                    votes += 1
                    if votes >= self.quorum:
                        self._become_leader_locked(my_term)
                        break

    def _become_leader(self, my_term: int) -> None:
        with self._lock:
            self._become_leader_locked(my_term)

    def _become_leader_locked(self, my_term: int) -> None:
        if self.role == "LEADER" or self.term != my_term:
            return
        self.role = "LEADER"
        self.leader_id = self.node_id
        nxt = self._last_index() + 1
        for p in self.peers:
            if p != self.node_id:
                self.next_index[p] = nxt
                self.match_index[p] = 0
        # 当选后立刻追加一条本任期 NOOP 日志，用于尽快推进旧任期已落盘日志的 commit_index
        noop = {"index": nxt, "term": self.term, "lamport": self._tick(), "op": {"type": "NOOP"}}
        self.log.append(noop)
        self.store.append_wal([noop])
        self._record("BECAME_LEADER", index=nxt, detail={"quorum": self.quorum})
        if self.quorum <= 1:
            self.commit_index = nxt
            self._apply_committed()

    def handle_vote(self, req: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            self._tick(req.get("lamport"))
            cand_term = int(req["term"])
            cand_id = str(req["candidate_id"])
            if self.is_new_node:
                return {"term": self.term, "granted": False, "lamport": self._tick()}
            if cand_term < self.term:
                self.stats["stale_rpc_rejected"] += 1
                return {"term": self.term, "granted": False, "lamport": self._tick()}
            if cand_term > self.term:
                self._step_down(cand_term)

            # 日志最新性检查：只给日志至少和自己一样新的候选人投票，保证已提交数据绝不丢失
            my_last_term, my_last_idx = self._last_term(), self._last_index()
            cand_up_to_date = (int(req["last_term"]) > my_last_term) or (
                int(req["last_term"]) == my_last_term and int(req["last_index"]) >= my_last_idx
            )
            granted = False
            if (self.voted_for is None or self.voted_for == cand_id) and cand_up_to_date:
                self.voted_for = cand_id
                self.store.save_meta(self.term, self.voted_for)
                self.election_deadline = self._reset_deadline()
                granted = True
            return {"term": self.term, "granted": granted, "lamport": self._tick()}

    # ==================== 【核心源码 3：主从日志同步】 ====================
    def _sync_one_follower(self, peer: str, expected_term: int) -> Tuple[bool, int]:
        """向单个从节点发送 AppendEntries（带 prev_index / prev_term 连续性校验）。"""
        with self._lock:
            if self.role != "LEADER" or self.term != expected_term:
                return False, 0
            nxt = self.next_index.get(peer, self._last_index() + 1)
            if nxt <= self.snap_index:
                # 落后于已压缩快照时直接补发完整快照
                state = self.ledger.export_state()
                payload = {
                    "term": self.term,
                    "leader_id": self.node_id,
                    "last_index": self.snap_index,
                    "last_term": self.snap_term,
                    "state": state,
                    "checksum": state_checksum(state),
                    "lamport": self._tick(),
                }
                path = "/raft/install_snapshot"
                is_snap = True
            else:
                prev_idx = nxt - 1
                prev_term = self._term_at(prev_idx)
                entries = self.log[max(0, nxt - self.snap_index - 1):]
                payload = {
                    "term": self.term,
                    "leader_id": self.node_id,
                    "prev_index": prev_idx,
                    "prev_term": prev_term,
                    "entries": entries,
                    "leader_commit": self.commit_index,
                    "lamport": self._tick(),
                }
                path = "/raft/append"
                is_snap = False

        ok, resp = self._send_rpc(peer, path, payload, timeout=0.8)
        if not ok:
            return False, 0

        with self._lock:
            if resp.get("lamport"):
                self._tick(resp["lamport"])
            if int(resp.get("term", 0)) > self.term:
                self._step_down(int(resp["term"]))
                return False, 0
            if self.role != "LEADER" or self.term != expected_term:
                return False, 0

            if is_snap:
                if resp.get("success"):
                    self.match_index[peer] = self.snap_index
                    self.next_index[peer] = self.snap_index + 1
                    return True, self.snap_index
                return False, 0

            if resp.get("success"):
                matched = int(resp.get("match_index", 0))
                if matched > self.match_index.get(peer, 0):
                    self.match_index[peer] = matched
                self.next_index[peer] = max(self.next_index.get(peer, 1), matched + 1)
                self._try_advance_commit_locked()
                return True, matched
            else:
                # 日志不连续，回退 next_index 让下一轮补齐缺失日志
                self.next_index[peer] = max(1, int(resp.get("conflict_index", self.next_index.get(peer, 2) - 1)))
                return False, 0

    def _sync_all_followers(self, stop_on_quorum: bool = False) -> Tuple[List[str], Dict[str, int]]:
        """并行向从节点同步日志/心跳，返回 (确认成功的投票节点列表, 各节点 match_index)。"""
        with self._lock:
            if self.role != "LEADER":
                return [], {}
            my_term = self.term
            quorum_need = self.quorum
            voters_set = set(self.voters)
            peers = [p for p in self.peers if p != self.node_id]

        acked_voters = [self.node_id]
        matches: Dict[str, int] = {self.node_id: self._last_index()}
        futs = {self._pool.submit(self._sync_one_follower, p, my_term): p for p in peers}
        for fut in as_completed(futs):
            p = futs[fut]
            ok, matched = fut.result()
            if ok:
                matches[p] = matched
                if p in voters_set:
                    acked_voters.append(p)
                    if stop_on_quorum and len(acked_voters) >= quorum_need:
                        break
        return acked_voters, matches

    def _try_advance_commit_locked(self) -> None:
        """只有当前任期的日志被 >= quorum 个投票节点落盘确认后，才推进 commit_index。"""
        if self.role != "LEADER":
            return
        for n in range(self._last_index(), self.commit_index, -1):
            if self._term_at(n) != self.term:
                continue
            acked = [self.node_id] + [
                p for p in self.voters if p != self.node_id and self.match_index.get(p, 0) >= n
            ]
            if len(acked) >= self.quorum:
                self.commit_index = n
                self._apply_committed()
                break

    def handle_append(self, req: Dict[str, Any]) -> Dict[str, Any]:
        """从节点收到主节点的同步请求：校验任期 -> 校验前序日志 -> 幂等落盘 WAL -> 推进 commit。"""
        with self._lock:
            self._tick(req.get("lamport"))
            leader_term = int(req["term"])
            leader_id = str(req["leader_id"])

            # 1. 拒绝过时任期的延迟 RPC（Topic 3 防御）
            if leader_term < self.term:
                self.stats["stale_rpc_rejected"] += 1
                return {"term": self.term, "success": False, "lamport": self._tick()}

            # 未完成首次全量迁移的新节点先不接收增量日志
            if not self.ready:
                self.leader_id = leader_id
                return {"term": self.term, "success": False, "conflict_index": 1, "lamport": self._tick()}

            if (leader_term > self.term or self.role == "CANDIDATE"
                    or (leader_term == self.term and self.role == "LEADER"
                        and (int(req.get("leader_commit", 0)), leader_id) > (self.commit_index, self.node_id))):
                self._step_down(leader_term, leader_id=leader_id)
            else:
                self.leader_id = leader_id
                self.election_deadline = self._reset_deadline()

            # 2. 校验 prev_index / prev_term 是否和本地日志吻合
            prev_idx = int(req["prev_index"])
            prev_term = int(req["prev_term"])
            if prev_idx < self.snap_index:
                return {"term": self.term, "success": True, "match_index": self._last_index(), "lamport": self._tick()}
            if prev_idx > self._last_index():
                return {"term": self.term, "success": False, "conflict_index": self._last_index() + 1, "lamport": self._tick()}
            if prev_idx > 0 and self._term_at(prev_idx) != prev_term:
                return {"term": self.term, "success": False, "conflict_index": prev_idx, "lamport": self._tick()}

            # 3. 幂等追加新日志（重复发 3 次相同 AppendEntries 直接忽略，绝不重复写盘！）
            incoming = req.get("entries", [])
            to_append: List[Dict[str, Any]] = []
            truncated = False
            for e in incoming:
                idx = int(e["index"])
                if idx <= self.snap_index:
                    self.stats["dup_log_ignored"] += 1
                    continue
                existing = self._entry_at(idx)
                if existing is not None:
                    if int(existing["term"]) == int(e["term"]):
                        self.stats["dup_log_ignored"] += 1
                        continue
                    # 同一位置任期不同：截断旧主留下的未提交冲突后缀
                    self.log = self.log[: idx - self.snap_index - 1]
                    truncated = True
                self.log.append(e)
                to_append.append(e)

            if truncated:
                self.store.rewrite_wal(self.log)
                self._rebuild_ledger_after_truncate_locked(to_append)
            elif to_append:
                self.store.append_wal(to_append)
            # 4. 推进本地 commit_index（只增不减，防止乱序心跳回退进度）
            leader_commit = int(req["leader_commit"])
            verified_idx = int(incoming[-1]["index"]) if incoming else prev_idx
            if leader_commit > self.commit_index:
                self.commit_index = max(self.commit_index, min(leader_commit, verified_idx))
            if self.last_applied < self.commit_index:
                self._apply_committed()
            return {"term": self.term, "success": True, "match_index": self._last_index(), "lamport": self._tick()}

    def handle_install_snapshot(self, req: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            if int(req["term"]) < self.term:
                return {"term": self.term, "success": False}
            if int(req["term"]) > self.term:
                self._step_down(int(req["term"]), leader_id=req.get("leader_id"))
            if state_checksum(req["state"]) != req["checksum"]:
                return {"term": self.term, "success": False, "error": "CHECKSUM_MISMATCH"}
            snap = {
                "last_index": int(req["last_index"]),
                "last_term": int(req["last_term"]),
                "state": req["state"],
                "checksum": req["checksum"],
            }
            self._install_snapshot_locked(snap)
            return {"term": self.term, "success": True, "lamport": self._tick()}

    def _install_snapshot_locked(self, snap: Dict[str, Any]) -> None:
        self.store.save_snapshot(snap)
        self.snap_index = int(snap["last_index"])
        self.snap_term = int(snap["last_term"])
        self.log = [e for e in self.log if int(e["index"]) > self.snap_index]
        self.store.rewrite_wal(self.log)
        self.ledger.restore_state(snap["state"])
        self.commit_index = max(self.commit_index, self.snap_index)
        self.last_applied = self.snap_index
        self.ready = True
        self.role = "FOLLOWER"

    # ==================== 【核心源码 4：客户端写入与 Quorum 判定】 ====================
    def propose(self, op: Dict[str, Any], remote_ts: Optional[int] = None, caused_by: Optional[str] = None) -> Tuple[int, Dict[str, Any]]:
        """客户端写请求入口：写本地 WAL -> 并行发给从节点 -> 凑够 quorum 票后提交并执行账本。"""
        req_id = op.get("request_id")
        with self._write_lock:
            with self._lock:
                if self.role != "LEADER":
                    evt = self._record("WRITE_REDIRECT", req_id=req_id, remote_ts=remote_ts, caused_by=caused_by, outcome="NOT_LEADER")
                    return 421, {
                        "ok": False, "error": "NOT_LEADER", "node": self.node_id,
                        "role": self.role, "leader_id": self.leader_id, "term": self.term,
                        "lamport": evt["lamport"], "event_id": evt["event_id"],
                    }

                op = dict(op)
                op.setdefault("wall_ts", self.wall_time())
                my_term = self.term
                idx = self._last_index() + 1
                recv_evt = self._record("WRITE_RECV", req_id=req_id, remote_ts=remote_ts, caused_by=caused_by, index=idx, detail={"op": op["type"]})
                entry = {"index": idx, "term": my_term, "lamport": recv_evt["lamport"], "op": op}

                # 第 1 步：主节点先写本地 WAL 并 os.fsync 刷盘
                self.log.append(entry)
                self.store.append_wal([entry])

            # 第 2 步：并行复制到其他从节点（绝不持锁发网络请求）
            acked = [self.node_id]
            if self.quorum > 1:
                # 最多重试 2 轮（兼顾落后从节点回退追平）
                for _ in range(3):
                    _, matches = self._sync_all_followers(stop_on_quorum=True)
                    acked = [self.node_id] + [
                        p for p in self.voters if p != self.node_id and matches.get(p, 0) >= idx
                    ]
                    if len(acked) >= self.quorum:
                        break
                    with self._lock:
                        if self.role != "LEADER" or self.term != my_term:
                            break
                    time.sleep(0.15)

            # 第 3 步：【关键 Quorum 判定】没凑够多数派 -> 拒绝提交返回 503（CP 原则）
            with self._lock:
                if self.role != "LEADER" or self.term != my_term:
                    fail = self._record("WRITE_STEPPED_DOWN", req_id=req_id, caused_by=recv_evt["event_id"], index=idx, outcome="STEPPED_DOWN")
                    return 421, {"ok": False, "error": "STEPPED_DOWN", "leader_id": self.leader_id, "lamport": fail["lamport"]}

                if len(acked) < self.quorum:
                    fail = self._record(
                        "WRITE_NO_QUORUM", req_id=req_id, caused_by=recv_evt["event_id"],
                        index=idx, outcome="503_NO_QUORUM",
                        detail={"acked": acked, "quorum_needed": self.quorum},
                    )
                    return 503, {
                        "ok": False, "error": "NO_QUORUM", "node": self.node_id,
                        "term": my_term, "log_index": idx, "acked_nodes": acked, "quorum": self.quorum,
                        "lamport": fail["lamport"], "event_id": fail["event_id"],
                    }

                # 凑够多数派！推进 commit_index 并应用到银行账本状态机
                self.commit_index = max(self.commit_index, idx)
                self._apply_committed()
                res = dict(self._applied_results.pop(idx, None) or {"ok": True, "code": 200})
                done = self._record(
                    "WRITE_COMMIT", req_id=req_id, caused_by=recv_evt["event_id"],
                    index=idx, outcome="OK" if res.get("ok") else str(res.get("error")),
                    detail={"acked_nodes": acked, "replayed": res.get("replayed", False)},
                )
                res.update({
                    "node": self.node_id, "term": my_term, "log_index": idx,
                    "acked_nodes": acked, "quorum": self.quorum,
                    "lamport": done["lamport"], "event_id": done["event_id"],
                })
                return int(res.get("code", 200)), res

    # ==================== 【核心源码 5：线性一致读（多数派心跳确认 + 并发合并）】 ====================
    def _confirm_leader_quorum(self) -> Tuple[bool, List[str], int]:
        """确认自己仍是多数派认可的合法 Leader（支持热点并发读合并同一轮确认）。"""
        if not self.read_coalesce_enabled:
            return self._do_confirm_once()

        # 把同一时刻到达的多个读请求合入一个等待批次，统一等待“本批到达之后才发起”的新一轮多数派确认
        ev = threading.Event()
        box: List[Any] = []
        should_flush = False
        with self._read_batch_lock:
            self._read_waiting.append((ev, box))
            if not self._read_flushing:
                self._read_flushing = True
                should_flush = True

        if should_flush:
            # 极短聚合窗 8ms，把同时涌入的热点读合并成 1 次多数派确认
            time.sleep(0.008)
            while True:
                with self._read_batch_lock:
                    batch = list(self._read_waiting)
                    self._read_waiting.clear()
                    if not batch:
                        self._read_flushing = False
                        break
                result = self._do_confirm_once()
                for item_ev, item_box in batch:
                    item_box.append(result)
                    item_ev.set()

        ev.wait(timeout=3.0)
        return box[0] if box else (False, [self.node_id], self.term)

    def _do_confirm_once(self) -> Tuple[bool, List[str], int]:
        with self._lock:
            if self.role != "LEADER":
                return False, [], self.term
            my_term = self.term
            self.stats["read_confirm_rpcs"] += 1
        acked, _ = self._sync_all_followers(stop_on_quorum=True)
        with self._lock:
            ok = (self.role == "LEADER") and (self.term == my_term) and (len(acked) >= self.quorum)
            return ok, acked, my_term

    def read_account(self, account_id: str, mode: str = "linearizable", remote_ts: Optional[int] = None) -> Tuple[int, Dict[str, Any]]:
        """查余额：默认 linearizable（经多数派心跳确认）；mode=local 仅用于演示滞后从节点旧读。"""
        self.stats["reads_served"] += 1
        if mode == "local":
            with self._lock:
                if not self.ready:
                    return 503, {"ok": False, "error": "NODE_SYNCING", "node": self.node_id}
                acct = self.ledger.get_account(account_id)
                evt = self._record("READ_LOCAL", remote_ts=remote_ts, detail={"account_id": account_id})
            if not acct:
                return 404, {"ok": False, "error": "账户不存在"}
            return 200, {
                "ok": True, "mode": "local", "node": self.node_id, "role": self.role,
                "term": self.term, "account": acct, "lamport": evt["lamport"],
            }

        with self._lock:
            if self.role != "LEADER":
                return 421, {"ok": False, "error": "NOT_LEADER", "leader_id": self.leader_id, "node": self.node_id}
            skip = self.unsafe_skip_read_confirm

        confirmed = [self.node_id]
        if not skip and self.quorum > 1:
            ok, confirmed, _ = self._confirm_leader_quorum()
            if not ok:
                evt = self._record("READ_NO_QUORUM", remote_ts=remote_ts, outcome="503_NO_QUORUM", detail={"confirmed": confirmed})
                return 503, {
                    "ok": False, "error": "READ_NO_QUORUM", "node": self.node_id,
                    "confirmed_nodes": confirmed, "quorum": self.quorum, "lamport": evt["lamport"],
                }

        with self._lock:
            acct = self.ledger.get_account(account_id)
            evt = self._record("READ_LINEARIZABLE", remote_ts=remote_ts, detail={"account_id": account_id, "confirmed": confirmed})
        if not acct:
            return 404, {"ok": False, "error": "账户不存在"}
        return 200, {
            "ok": True,
            "mode": "linearizable" if not skip else "unsafe_no_confirm",
            "node": self.node_id, "role": self.role, "term": self.term,
            "confirmed_nodes": confirmed, "account": acct, "lamport": evt["lamport"],
        }

    # ==================== 【核心源码 6：新节点分片迁移（Topic 5）】 ====================
    def migrate_to_new_node(self, target: str, chunk_delay_ms: int = 80) -> Tuple[int, Dict[str, Any]]:
        """把当前完整账本切分为 4 个分片流式发给新节点 node4，校验 SHA-256 后原子切换。"""
        with self._lock:
            if self.role != "LEADER":
                return 421, {"ok": False, "error": "NOT_LEADER", "leader_id": self.leader_id}
            state = self.ledger.export_state()
            snap_idx = self.last_applied
            snap_term = self._term_at(snap_idx)
            my_term = self.term
            chk = state_checksum(state)

        mig_id = f"mig-{uuid.uuid4().hex[:6]}"
        items = list(state["accounts"].items())
        # 均分为 4 个 chunk，便于清晰观察“迁到一半（第 2 个分片）宕机”
        chunks: List[Tuple[Dict[str, Any], Dict[str, Any]]] = [({}, {}) for _ in range(4)]
        for i, (k, v) in enumerate(items):
            chunks[i % 4][0][k] = v
        chunks[3] = (chunks[3][0], state["idempotency"])

        ok, resp = self._send_rpc(target, "/raft/migrate/start", {"migration_id": mig_id, "total_chunks": 4}, timeout=2.0)
        if not ok:
            return 502, {"ok": False, "error": "MIGRATE_START_FAILED", "detail": resp}

        for idx, (accts, idems) in enumerate(chunks):
            ok, resp = self._send_rpc(
                target,
                "/raft/migrate/chunk",
                {"migration_id": mig_id, "chunk_index": idx, "accounts": accts, "idempotency": idems},
                timeout=2.0,
            )
            if not ok:
                return 502, {
                    "ok": False, "error": "NEW_NODE_CRASHED_MID_MIGRATION",
                    "migration_id": mig_id, "failed_at_chunk": idx, "total_chunks": 4, "detail": resp,
                }
            if chunk_delay_ms > 0:
                time.sleep(chunk_delay_ms / 1000.0)

        ok, resp = self._send_rpc(
            target,
            "/raft/migrate/commit",
            {"migration_id": mig_id, "last_index": snap_idx, "last_term": snap_term, "checksum": chk},
            timeout=3.0,
        )
        if not ok or not resp.get("ok"):
            return 502, {"ok": False, "error": "MIGRATE_COMMIT_FAILED", "detail": resp}

        with self._lock:
            self.match_index[target] = snap_idx
            self.next_index[target] = snap_idx + 1
        # 补发迁移期间主集群新增的尾部日志
        self._sync_one_follower(target, my_term)
        return 200, {"ok": True, "migration_id": mig_id, "target": target, "last_index": snap_idx, "checksum": chk}

    def handle_migrate_start(self, req: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            self.store.start_staging(str(req["migration_id"]), int(req["total_chunks"]))
            return {"ok": True}

    def handle_migrate_chunk(self, req: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            idx = int(req["chunk_index"])
            self.store.write_staging_chunk(
                str(req["migration_id"]), idx, req.get("accounts", {}), req.get("idempotency", {})
            )
            should_crash = (self.crash_at_migration_chunk is not None and idx == self.crash_at_migration_chunk)
        if should_crash:
            # 模拟新节点迁移到一半突然断电（直接强制结束进程）
            os._exit(137)
        return {"ok": True, "chunk_index": idx}

    def handle_migrate_commit(self, req: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            ok, msg, snap = self.store.commit_staging(
                str(req["migration_id"]), int(req["last_index"]), int(req["last_term"]), str(req["checksum"])
            )
            if not ok or snap is None:
                return {"ok": False, "error": msg}
            self.snap_index = int(snap["last_index"])
            self.snap_term = int(snap["last_term"])
            self.log = []
            self.store.rewrite_wal([])
            self.ledger.restore_state(snap["state"])
            self.commit_index = self.snap_index
            self.last_applied = self.snap_index
            self.ready = True
            self.role = "FOLLOWER"
            return {"ok": True, "message": msg, "snap_index": self.snap_index}

    def _rebuild_ledger_after_truncate_locked(self, to_append: List[Dict[str, Any]]) -> None:
        """若曾因反面开关 Quorum=1 导致已应用日志发生分叉冲突，则按快照+合法 WAL 重建内存账本。"""
        min_replaced = min((int(e["index"]) for e in to_append), default=self._last_index() + 1)
        if self.last_applied < min_replaced and self.last_applied <= self._last_index():
            return
        snap = self.store.load_snapshot()
        if snap is not None:
            self.ledger.restore_state(snap["state"])
            self.last_applied = int(snap["last_index"])
        else:
            self.ledger.restore_state({"accounts": {}, "idempotency": {}})
            self.last_applied = 0
        self.commit_index = min(self.commit_index, self._last_index())

    def status(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "node": self.node_id,
                "role": self.role,
                "ready": self.ready,
                "is_new_node": self.is_new_node,
                "leader_id": self.leader_id,
                "term": self.term,
                "voted_for": self.voted_for,
                "quorum": self.quorum,
                "voters": list(self.voters),
                "last_index": self._last_index(),
                "commit_index": self.commit_index,
                "last_applied": self.last_applied,
                "lamport": self.lamport,
                "wall_time": round(self.wall_time(), 3),
                "wall_offset": self.wall_offset,
                "total_balance": self.ledger.total_balance(),
                "accounts": self.ledger.export_state()["accounts"],
                "cleaned_incomplete_staging": self.store.cleaned_incomplete_staging,
                "has_staging_file": self.store.staging_file.exists(),
                "hotspot": self.hotspot.summary(),
                "stats": dict(self.stats),
            }


# ---------- HTTP 服务器 ----------

def make_handler(node: BankNode):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args: Any) -> None:
            return

        def _body(self) -> Dict[str, Any]:
            n = int(self.headers.get("Content-Length", "0"))
            return json.loads(self.rfile.read(n).decode("utf-8")) if n > 0 else {}

        def _reply(self, code: int, data: Dict[str, Any]) -> None:
            raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _causal_headers(self) -> Tuple[Optional[int], Optional[str]]:
            ts = self.headers.get("X-Lamport-Ts")
            return (int(ts) if ts and ts.isdigit() else None), self.headers.get("X-Event-Id")

        def do_GET(self) -> None:
            p = urllib.parse.urlparse(self.path)
            path = p.path.rstrip("/") or "/"
            qs = urllib.parse.parse_qs(p.query)
            remote_ts, _ = self._causal_headers()

            if path == "/health":
                self._reply(200, {"ok": True, "node": node.node_id, "role": node.role})
            elif path == "/status":
                self._reply(200, node.status())
            elif path == "/admin/export-snapshot":
                with node._lock:
                    state = node.ledger.export_state()
                    idx = node.last_applied
                    t = node._term_at(idx)
                self._reply(200, {
                    "ok": True,
                    "node": node.node_id,
                    "role": node.role,
                    "last_index": idx,
                    "last_term": t,
                    "state": state,
                    "checksum": state_checksum(state),
                })
            elif path == "/trace":
                req_id = qs.get("request_id", [None])[0]
                limit = int(qs.get("limit", ["30"])[0])
                items = list(node.trace)
                if req_id:
                    items = [e for e in items if e.get("request_id") == req_id]
                self._reply(200, {"ok": True, "node": node.node_id, "events": items[-limit:]})
            elif path.startswith("/accounts/"):
                aid = urllib.parse.unquote(path[len("/accounts/"):])
                mode = qs.get("mode", ["linearizable"])[0]
                allowed, _ = node.hotspot.check_and_record(aid)
                if not allowed:
                    self._reply(429, {"ok": False, "error": "HOT_KEY_RATE_LIMITED", "account_id": aid})
                    return
                code, data = node.read_account(aid, mode=mode, remote_ts=remote_ts)
                self._reply(code, data)
            else:
                self._reply(404, {"ok": False, "error": f"NOT_FOUND:{path}"})

        def do_POST(self) -> None:
            path = urllib.parse.urlparse(self.path).path.rstrip("/") or "/"
            remote_ts, caused_by = self._causal_headers()
            body = self._body()

            # 节点间同步 RPC
            if path == "/raft/vote":
                self._reply(200, node.handle_vote(body))
            elif path == "/raft/append":
                self._reply(200, node.handle_append(body))
            elif path == "/raft/install_snapshot":
                self._reply(200, node.handle_install_snapshot(body))
            elif path == "/raft/migrate/start":
                self._reply(200, node.handle_migrate_start(body))
            elif path == "/raft/migrate/chunk":
                self._reply(200, node.handle_migrate_chunk(body))
            elif path == "/raft/migrate/commit":
                self._reply(200, node.handle_migrate_commit(body))
            # 客户端业务接口
            elif path == "/accounts":
                op = {"type": "CREATE", "account_id": body["account_id"], "balance": int(body["balance"]), "request_id": body.get("request_id")}
                code, data = node.propose(op, remote_ts=remote_ts, caused_by=caused_by)
                self._reply(code, data)
            elif path == "/transfer":
                dst = str(body["to"])
                allowed, _ = node.hotspot.check_and_record(dst)
                if not allowed:
                    self._reply(429, {"ok": False, "error": "HOT_KEY_RATE_LIMITED", "account_id": dst})
                    return
                op = {"type": "TRANSFER", "from": str(body["from"]), "to": dst, "amount": int(body["amount"]), "request_id": body.get("request_id")}
                code, data = node.propose(op, remote_ts=remote_ts, caused_by=caused_by)
                self._reply(code, data)
            elif path == "/cas":
                aid = str(body["account_id"])
                allowed, _ = node.hotspot.check_and_record(aid)
                if not allowed:
                    self._reply(429, {"ok": False, "error": "HOT_KEY_RATE_LIMITED", "account_id": aid})
                    return
                op = {
                    "type": "CAS", "account_id": aid, "expected_version": int(body["expected_version"]),
                    "delta": body.get("delta"), "new_balance": body.get("new_balance"), "request_id": body.get("request_id"),
                }
                code, data = node.propose(op, remote_ts=remote_ts, caused_by=caused_by)
                self._reply(code, data)
            # 实验与故障控制接口
            elif path == "/admin/clock-skew":
                node.wall_offset = float(body.get("offset", 0.0))
                self._reply(200, {"ok": True, "node": node.node_id, "wall_offset": node.wall_offset, "wall_time": round(node.wall_time(), 3)})
            elif path == "/admin/migrate":
                code, data = node.migrate_to_new_node(str(body["target"]), int(body.get("chunk_delay_ms", 80)))
                self._reply(code, data)
            elif path == "/admin/config":
                with node._lock:
                    if "quorum" in body:
                        node.quorum = int(body["quorum"])
                    if "hotspot_enabled" in body:
                        node.hotspot.enabled = bool(body["hotspot_enabled"])
                    if "hot_limit_rps" in body:
                        node.hotspot.hot_limit_rps = float(body["hot_limit_rps"])
                    if body.get("reset_hotspot"):
                        node.hotspot.reset()
                    if "read_coalesce_enabled" in body:
                        node.read_coalesce_enabled = bool(body["read_coalesce_enabled"])
                    if "unsafe_skip_version_check" in body:
                        node.ledger.unsafe_skip_version_check = bool(body["unsafe_skip_version_check"])
                    if "unsafe_disable_idempotency" in body:
                        node.ledger.unsafe_disable_idempotency = bool(body["unsafe_disable_idempotency"])
                    if "unsafe_use_wall_clock_lww" in body:
                        node.ledger.unsafe_use_wall_clock_lww = bool(body["unsafe_use_wall_clock_lww"])
                    if "unsafe_skip_read_confirm" in body:
                        node.unsafe_skip_read_confirm = bool(body["unsafe_skip_read_confirm"])
                    if "crash_at_migration_chunk" in body:
                        v = body["crash_at_migration_chunk"]
                        node.crash_at_migration_chunk = None if v is None else int(v)
                self._reply(200, {"ok": True, "status": node.status()})
            else:
                self._reply(404, {"ok": False, "error": f"NOT_FOUND:{path}"})

    return Handler


def main() -> None:
    node_id = os.environ["NODE_ID"]
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8000"))
    peers = parse_map(os.environ["PEERS"])
    voters = [v.strip() for v in os.environ["VOTERS"].split(",") if v.strip()]
    data_dir = os.environ.get("DATA_DIR", f"/data/{node_id}")
    net_sim_url = os.environ.get("NET_SIM_URL") or None
    is_new_node = os.environ.get("IS_NEW_NODE", "0").lower() in ("1", "true", "yes")
    quorum = int(os.environ["QUORUM"]) if os.environ.get("QUORUM") else None

    node = BankNode(node_id, peers, voters, data_dir, net_sim_url=net_sim_url, is_new_node=is_new_node, quorum=quorum)
    node.start()
    srv = ThreadingHTTPServer((host, port), make_handler(node))
    srv.daemon_threads = True

    def _quit(_sig, _frm):
        node.stop()
        sys.exit(0)

    signal.signal(signal.SIGTERM, _quit)
    signal.signal(signal.SIGINT, _quit)
    log.info("BankNode %s 启动成功 (%s:%d, role=%s, quorum=%d)", node_id, host, port, node.role, node.quorum)
    try:
        srv.serve_forever()
    finally:
        node.stop()
        srv.server_close()


if __name__ == "__main__":
    main()
