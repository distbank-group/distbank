"""银行账本状态机 + 热点 Key 检测保护（可直接放上 PPT 讲解源码的核心文件）。

本文件刻意保持极简、无多余抽象，直接呈现 4 个最核心的银行资金一致性机制：
1. 资金守恒与整型“分”存储：所有转账前检查余额非负，总金额严格不变。
2. 持久化幂等表（idempotency）：按 request_id 去重，防重试/3次重发/写后丢响应导致重复扣款。
3. CAS 版本号比较（version）：每次修改 version += 1，并发或 10s 延迟乱序请求版本号不符直接拒绝（409）。
4. 热点 Key 检测与保护（Topic 6）：统计最近窗口请求占比，超过 30% 自动识别为热点账户，
   通过按 Key 限流隔离保护普通冷账户不被挤爆。
"""

from __future__ import annotations

import copy
import hashlib
import json
import threading
import time
from collections import Counter, deque
from typing import Any, Deque, Dict, Optional, Tuple


def compute_op_digest(op: Dict[str, Any]) -> str:
    """只对业务核心参数做 SHA-256 摘要（排除 wall_ts），用于检测同 request_id 篡改参数。"""
    semantic = {
        k: op.get(k)
        for k in ("type", "account_id", "balance", "from", "to", "amount", "expected_version", "delta", "new_balance")
        if k in op and op.get(k) is not None
    }
    raw = json.dumps(semantic, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


class BankLedger:
    """确定性银行账本：只要各副本按相同 log_index 依次执行 apply()，最终余额必然完全一致。"""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        # 账户表：account_id -> {"balance": int(分), "version": int, "last_index": int, "last_lamport": int, "last_wall_ts": float}
        self.accounts: Dict[str, Dict[str, Any]] = {}
        # 幂等表：request_id -> 该请求第一次执行时的返回结果（随 WAL/快照持久保存）
        self.idempotency: Dict[str, Dict[str, Any]] = {}

        # 仅供课堂反面对比实验使用的开关（生产/默认全部为 False）
        self.unsafe_skip_version_check: bool = False   # 演示：删掉版本比较代码会怎样
        self.unsafe_disable_idempotency: bool = False  # 演示：关闭幂等表会导致重复扣款
        self.unsafe_use_wall_clock_lww: bool = False   # 演示：用物理时钟判新旧在 -60s 回拨后会怎样

    def apply(self, log_index: int, lamport_ts: int, op: Dict[str, Any]) -> Dict[str, Any]:
        """按共识日志顺序执行一条已提交操作。"""
        with self._lock:
            req_id = op.get("request_id")

            # ==================== 【核心源码 1：幂等去重 + 摘要防篡改】 ====================
            # 1. 同 request_id 且内容摘要一致 -> 直接返回上次缓存回执(replayed=True)，绝不二次扣款；
            # 2. 同 request_id 却改了金额/收款人 -> 返回 409 REQUEST_ID_CONFLICT 拒绝篡改！
            op_digest = compute_op_digest(op) if req_id else ""
            if req_id and not self.unsafe_disable_idempotency:
                if req_id in self.idempotency:
                    rec = self.idempotency[req_id]
                    saved_digest = rec.get("digest", "")
                    if saved_digest and saved_digest != op_digest:
                        return {
                            "ok": False,
                            "code": 409,
                            "error": "REQUEST_ID_CONFLICT",
                            "message": "同一 request_id 不允许修改请求参数重试",
                            "request_id": req_id,
                            "expected_digest": saved_digest,
                            "actual_digest": op_digest,
                            "log_index": log_index,
                            "lamport_ts": lamport_ts,
                            "replayed": False,
                        }
                    cached = copy.deepcopy(rec["response"] if "response" in rec else rec)
                    cached["replayed"] = True
                    cached["op_digest"] = saved_digest or op_digest
                    return cached

            kind = op.get("type")
            if kind == "CREATE":
                res = self._do_create(log_index, lamport_ts, op)
            elif kind == "TRANSFER":
                res = self._do_transfer(log_index, lamport_ts, op)
            elif kind == "CAS":
                res = self._do_cas(log_index, lamport_ts, op)
            elif kind == "NOOP":
                res = {"ok": True, "code": 200, "type": "NOOP"}
            else:
                res = {"ok": False, "code": 400, "error": f"未知操作:{kind}"}

            res["log_index"] = log_index
            res["lamport_ts"] = lamport_ts
            res["replayed"] = False
            if op_digest:
                res["op_digest"] = op_digest

            if req_id and not self.unsafe_disable_idempotency:
                self.idempotency[req_id] = {"digest": op_digest, "response": copy.deepcopy(res)}
            return res

    def _do_create(self, log_index: int, lamport_ts: int, op: Dict[str, Any]) -> Dict[str, Any]:
        aid = str(op["account_id"])
        balance = int(op["balance"])
        if balance < 0:
            return {"ok": False, "code": 400, "error": "初始余额不能为负"}
        if aid in self.accounts:
            return {"ok": False, "code": 409, "error": "账户已存在", "account": copy.deepcopy(self.accounts[aid])}
        self.accounts[aid] = {
            "account_id": aid,
            "balance": balance,
            "version": 1,
            "last_index": log_index,
            "last_lamport": lamport_ts,
            "last_wall_ts": float(op.get("wall_ts", 0.0)),
        }
        return {"ok": True, "code": 200, "account": copy.deepcopy(self.accounts[aid])}

    def _do_transfer(self, log_index: int, lamport_ts: int, op: Dict[str, Any]) -> Dict[str, Any]:
        src_id = str(op["from"])
        dst_id = str(op["to"])
        amount = int(op["amount"])
        wall_ts = float(op.get("wall_ts", 0.0))

        if amount <= 0 or src_id == dst_id:
            return {"ok": False, "code": 400, "error": "非法转账参数"}
        if src_id not in self.accounts or dst_id not in self.accounts:
            return {"ok": False, "code": 404, "error": "账户不存在"}

        src = self.accounts[src_id]
        dst = self.accounts[dst_id]

        # 反面对比开关：如果错误地拿物理时钟当版本号（LWW），时钟倒退 60 秒后所有新转账都会被当成“旧请求”拒绝！
        if self.unsafe_use_wall_clock_lww and wall_ts < src["last_wall_ts"]:
            return {
                "ok": False,
                "code": 409,
                "error": "WALL_CLOCK_STALE_REJECTED",
                "req_wall_ts": wall_ts,
                "last_wall_ts": src["last_wall_ts"],
            }

        if src["balance"] < amount:
            return {"ok": False, "code": 400, "error": "INSUFFICIENT_FUNDS", "balance": src["balance"]}

        src["balance"] -= amount
        src["version"] += 1
        src["last_index"] = log_index
        src["last_lamport"] = lamport_ts
        src["last_wall_ts"] = wall_ts

        dst["balance"] += amount
        dst["version"] += 1
        dst["last_index"] = log_index
        dst["last_lamport"] = lamport_ts
        dst["last_wall_ts"] = wall_ts

        return {
            "ok": True,
            "code": 200,
            "from": src_id,
            "to": dst_id,
            "amount": amount,
            "from_balance": src["balance"],
            "from_version": src["version"],
            "to_balance": dst["balance"],
            "to_version": dst["version"],
        }

    def _do_cas(self, log_index: int, lamport_ts: int, op: Dict[str, Any]) -> Dict[str, Any]:
        aid = str(op["account_id"])
        expected_version = int(op["expected_version"])
        wall_ts = float(op.get("wall_ts", 0.0))

        if aid not in self.accounts:
            return {"ok": False, "code": 404, "error": "账户不存在"}
        acct = self.accounts[aid]

        if self.unsafe_use_wall_clock_lww and wall_ts < acct["last_wall_ts"]:
            return {"ok": False, "code": 409, "error": "WALL_CLOCK_STALE_REJECTED"}

        # ==================== 【核心源码 2：CAS 版本比较】 ====================
        # 核心防线：若删掉此版本比较，并发 CAS 与延迟旧写将引发双扣/旧值覆盖
        # 删掉后，两个同时读到 version=1 的客户端都能执行成功（双扣/丢失更新），
        # 而且延迟 10 秒乱序到达的旧请求也会把新余额覆盖回旧余额！
        if not self.unsafe_skip_version_check:
            if acct["version"] != expected_version:
                return {
                    "ok": False,
                    "code": 409,
                    "error": "VERSION_CONFLICT",
                    "account_id": aid,
                    "expected_version": expected_version,
                    "actual_version": acct["version"],
                    "actual_balance": acct["balance"],
                }

        if op.get("new_balance") is not None:
            new_balance = int(op["new_balance"])
        else:
            new_balance = acct["balance"] + int(op["delta"])

        if new_balance < 0:
            return {"ok": False, "code": 400, "error": "INSUFFICIENT_FUNDS", "actual_balance": acct["balance"]}

        old_balance = acct["balance"]
        acct["balance"] = new_balance
        acct["version"] += 1
        acct["last_index"] = log_index
        acct["last_lamport"] = lamport_ts
        acct["last_wall_ts"] = wall_ts

        return {
            "ok": True,
            "code": 200,
            "account_id": aid,
            "old_balance": old_balance,
            "new_balance": acct["balance"],
            "version": acct["version"],
        }

    # ---------- 查询与快照导出/恢复 ----------

    def get_account(self, account_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            acct = self.accounts.get(account_id)
            return copy.deepcopy(acct) if acct else None

    def total_balance(self) -> int:
        with self._lock:
            return sum(a["balance"] for a in self.accounts.values())

    def export_state(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "accounts": copy.deepcopy(self.accounts),
                "idempotency": copy.deepcopy(self.idempotency),
            }

    def restore_state(self, state: Dict[str, Any]) -> None:
        with self._lock:
            self.accounts = copy.deepcopy(state.get("accounts", {}))
            self.idempotency = copy.deepcopy(state.get("idempotency", {}))


class HotspotGuard:
    """极简热点 Key 检测与隔离限流器（Topic 6：某 key 占 50% 请求）。

    原理一眼看懂：
    1. 滑动窗口统计最近 window_size 条请求中每个账户占比；
    2. 某账户占比 >= 30% 时自动标为热点账户；
    3. 开启保护后，只对热点账户施加单 Key 限流，返回 429 让热点调用方退避，
       确保另外 50% 的普通冷账户始终有处理资源、不被热点堵死！
    """

    def __init__(
        self,
        window_size: int = 100,
        hot_threshold: float = 0.30,
        hot_limit_rps: float = 25.0,
        enabled: bool = True,
    ) -> None:
        self.window_size = window_size
        self.hot_threshold = hot_threshold
        self.hot_limit_rps = hot_limit_rps
        self.enabled = enabled

        self._lock = threading.Lock()
        self._recent: Deque[str] = deque()
        self._counts: Counter[str] = Counter()
        self._hot_keys = set()
        self._tokens: Dict[str, float] = {}
        self._last_refill: Dict[str, float] = {}
        self.throttled_count = 0

    def check_and_record(self, key: str) -> Tuple[bool, bool]:
        """返回 (是否放行, 是否为热点 Key)。"""
        now = time.monotonic()
        with self._lock:
            self._recent.append(key)
            self._counts[key] += 1
            if len(self._recent) > self.window_size:
                old = self._recent.popleft()
                self._counts[old] -= 1
                if self._counts[old] <= 0:
                    del self._counts[old]

            total = len(self._recent)
            share = self._counts[key] / total if total else 0.0
            is_hot = total >= 20 and share >= self.hot_threshold
            if is_hot:
                self._hot_keys.add(key)
            elif total >= 20 and share < self.hot_threshold * 0.5:
                self._hot_keys.discard(key)

            if not self.enabled or key not in self._hot_keys:
                return True, is_hot

            # 简单令牌桶：限制单个热点 Key 的吞吐，避免拖垮其他普通账户
            cap = max(5.0, self.hot_limit_rps * 0.25)
            tokens = self._tokens.get(key, cap)
            last = self._last_refill.get(key, now)
            tokens = min(cap, tokens + (now - last) * self.hot_limit_rps)
            self._last_refill[key] = now
            if tokens >= 1.0:
                self._tokens[key] = tokens - 1.0
                return True, True
            self._tokens[key] = tokens
            self.throttled_count += 1
            return False, True

    def reset(self) -> None:
        with self._lock:
            self._recent.clear()
            self._counts.clear()
            self._hot_keys.clear()
            self._tokens.clear()
            self._last_refill.clear()
            self.throttled_count = 0

    def summary(self) -> Dict[str, Any]:
        with self._lock:
            total = len(self._recent)
            top = [
                {"key": k, "count": c, "share": round(c / total, 3) if total else 0.0}
                for k, c in self._counts.most_common(5)
            ]
            return {
                "enabled": self.enabled,
                "window_samples": total,
                "hot_keys": sorted(self._hot_keys),
                "throttled_count": self.throttled_count,
                "top_keys": top,
            }
