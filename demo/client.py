"""银行客户端封装（明确区分 Client-A 和 Client-B，便于课堂演示与录屏）。"""

from __future__ import annotations

import http.client
import json
import time
import urllib.parse
import uuid
from typing import Any, Dict, List, Optional, Tuple

NODE_URLS = {
    "node1": "http://127.0.0.1:8001",
    "node2": "http://127.0.0.1:8002",
    "node3": "http://127.0.0.1:8003",
    "node4": "http://127.0.0.1:8004",
}
NET_SIM_URL = "http://127.0.0.1:9000"
CORE_VOTERS = ["node1", "node2", "node3"]


def http_json(
    method: str,
    url: str,
    body: Optional[Dict[str, Any]] = None,
    timeout: float = 6.0,
    headers: Optional[Dict[str, str]] = None,
) -> Tuple[int, Dict[str, Any]]:
    p = urllib.parse.urlparse(url)
    raw = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else b""
    hdrs = {"Content-Type": "application/json", "Content-Length": str(len(raw))}
    if headers:
        hdrs.update(headers)
    conn = http.client.HTTPConnection(p.hostname, p.port or 80, timeout=timeout)
    try:
        path = p.path + (f"?{p.query}" if p.query else "")
        conn.request(method, path, body=raw if raw else None, headers=hdrs)
        resp = conn.getresponse()
        data = resp.read()
        return resp.status, (json.loads(data.decode("utf-8")) if data else {})
    finally:
        conn.close()


class NetSimClient:
    """控制外部网络故障模拟器（net-sim:9000）。"""

    def reset(self) -> Dict[str, Any]:
        return http_json("POST", f"{NET_SIM_URL}/sim/reset", {})[1]

    def status(self) -> Dict[str, Any]:
        return http_json("GET", f"{NET_SIM_URL}/sim/status")[1]

    def partition(self, group_a: List[str], group_b: List[str]) -> Dict[str, Any]:
        return http_json("POST", f"{NET_SIM_URL}/sim/partition", {"group_a": group_a, "group_b": group_b})[1]

    def duplicate(self, **rule: Any) -> Dict[str, Any]:
        return http_json("POST", f"{NET_SIM_URL}/sim/duplicate", rule)[1]

    def delay(self, **rule: Any) -> Dict[str, Any]:
        return http_json("POST", f"{NET_SIM_URL}/sim/delay", rule)[1]

    def drop_response(self, **rule: Any) -> Dict[str, Any]:
        return http_json("POST", f"{NET_SIM_URL}/sim/drop-response", rule)[1]


class BankClient:
    """具名银行客户端（例如 Client-A、Client-B），自带 Lamport 逻辑时钟与自动找主。"""

    def __init__(self, name: str = "Client-A") -> None:
        self.name = name
        self.lamport = 0

    def _tick(self, remote: Optional[int] = None) -> int:
        if remote is not None and int(remote) > self.lamport:
            self.lamport = int(remote)
        self.lamport += 1
        return self.lamport

    def url_for(self, node: str, path: str, via_sim: bool = False) -> str:
        return f"{NET_SIM_URL}/client/{node}{path}" if via_sim else f"{NODE_URLS[node]}{path}"

    def status(self, node: str) -> Optional[Dict[str, Any]]:
        try:
            code, data = http_json("GET", self.url_for(node, "/status"), timeout=1.5)
            return data if code == 200 else None
        except Exception:
            return None

    def find_leader(self, candidates: Optional[List[str]] = None, timeout: float = 10.0) -> Tuple[str, Dict[str, Any]]:
        targets = candidates or CORE_VOTERS
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            found = []
            for n in targets:
                st = self.status(n)
                if st and st.get("role") == "LEADER":
                    found.append((n, st))
            if found:
                found.sort(key=lambda x: x[1]["term"], reverse=True)
                return found[0]
            time.sleep(0.2)
        raise RuntimeError(f"在 {targets} 中等待 {timeout}s 未选出主节点")

    def call_node(
        self,
        node: str,
        method: str,
        path: str,
        body: Optional[Dict[str, Any]] = None,
        *,
        via_sim: bool = False,
        fault_tag: Optional[str] = None,
        timeout: float = 6.0,
    ) -> Tuple[int, Dict[str, Any]]:
        ts = self._tick()
        hdrs = {"X-Lamport-Ts": str(ts), "X-Event-Id": f"{self.name}-L{ts}-{uuid.uuid4().hex[:4]}"}
        if fault_tag:
            hdrs["X-Fault-Tag"] = fault_tag
        code, data = http_json(method, self.url_for(node, path, via_sim=via_sim), body, timeout=timeout, headers=hdrs)
        if isinstance(data, dict) and data.get("lamport"):
            self._tick(data["lamport"])
        return code, data

    def call_leader(
        self,
        method: str,
        path: str,
        body: Optional[Dict[str, Any]] = None,
        *,
        candidates: Optional[List[str]] = None,
        via_sim: bool = False,
        fault_tag: Optional[str] = None,
        timeout: float = 6.0,
    ) -> Tuple[int, Dict[str, Any], str]:
        for _ in range(4):
            leader, _ = self.find_leader(candidates=candidates)
            code, data = self.call_node(leader, method, path, body, via_sim=via_sim, fault_tag=fault_tag, timeout=timeout)
            if code != 421:
                return code, data, leader
            time.sleep(0.2)
        return 0, {"error": "LEADER_CHANGED"}, ""

    def create_account(self, account_id: str, balance: int, request_id: Optional[str] = None) -> Tuple[int, Dict[str, Any]]:
        code, data, _ = self.call_leader(
            "POST", "/accounts", {"account_id": account_id, "balance": balance, "request_id": request_id or f"cr-{account_id}"}
        )
        return code, data

    def get_account(self, account_id: str, *, node: Optional[str] = None, mode: str = "linearizable", candidates: Optional[List[str]] = None) -> Tuple[int, Dict[str, Any]]:
        path = f"/accounts/{urllib.parse.quote(account_id)}?mode={mode}"
        if node:
            return self.call_node(node, "GET", path)
        code, data, _ = self.call_leader("GET", path, candidates=candidates)
        return code, data

    def transfer(
        self,
        src: str,
        dst: str,
        amount: int,
        *,
        request_id: Optional[str] = None,
        node: Optional[str] = None,
        via_sim: bool = False,
        fault_tag: Optional[str] = None,
        candidates: Optional[List[str]] = None,
        timeout: float = 6.0,
    ) -> Tuple[int, Dict[str, Any]]:
        payload = {"from": src, "to": dst, "amount": amount, "request_id": request_id or f"tx-{uuid.uuid4().hex[:8]}"}
        if node:
            return self.call_node(node, "POST", "/transfer", payload, via_sim=via_sim, fault_tag=fault_tag, timeout=timeout)
        code, data, _ = self.call_leader("POST", "/transfer", payload, candidates=candidates, via_sim=via_sim, fault_tag=fault_tag, timeout=timeout)
        return code, data

    def cas(
        self,
        account_id: str,
        expected_version: int,
        *,
        delta: Optional[int] = None,
        new_balance: Optional[int] = None,
        request_id: Optional[str] = None,
        node: Optional[str] = None,
        via_sim: bool = False,
        fault_tag: Optional[str] = None,
        timeout: float = 15.0,
    ) -> Tuple[int, Dict[str, Any]]:
        payload: Dict[str, Any] = {
            "account_id": account_id,
            "expected_version": expected_version,
            "request_id": request_id or f"cas-{uuid.uuid4().hex[:8]}",
        }
        if delta is not None:
            payload["delta"] = delta
        if new_balance is not None:
            payload["new_balance"] = new_balance
        if node:
            return self.call_node(node, "POST", "/cas", payload, via_sim=via_sim, fault_tag=fault_tag, timeout=timeout)
        code, data, _ = self.call_leader("POST", "/cas", payload, via_sim=via_sim, fault_tag=fault_tag, timeout=timeout)
        return code, data

    def config(self, node: str, cfg: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        return self.call_node(node, "POST", "/admin/config", cfg)

    def config_all(self, cfg: Dict[str, Any]) -> None:
        for n in NODE_URLS:
            try:
                self.config(n, cfg)
            except Exception:
                pass

    def clock_skew(self, node: str, offset: float) -> Tuple[int, Dict[str, Any]]:
        return self.call_node(node, "POST", "/admin/clock-skew", {"offset": offset})

    def trace(self, node: str, request_id: Optional[str] = None, limit: int = 20) -> List[Dict[str, Any]]:
        qs = f"limit={limit}" + (f"&request_id={urllib.parse.quote(request_id)}" if request_id else "")
        code, data = self.call_node(node, "GET", f"/trace?{qs}")
        return data.get("events", []) if code == 200 else []

    def wait_synced(self, nodes: List[str], target_index: int, timeout: float = 8.0) -> None:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if all((st := self.status(n)) and st.get("last_applied", 0) >= target_index for n in nodes):
                return
            time.sleep(0.2)

    def cluster_table(self, nodes: Optional[List[str]] = None) -> Dict[str, Any]:
        out = {}
        for n in nodes or CORE_VOTERS:
            st = self.status(n)
            if st:
                out[n] = {
                    "role": st["role"],
                    "term": st["term"],
                    "commit": st["commit_index"],
                    "applied": st["last_applied"],
                    "total_balance": st["total_balance"],
                }
            else:
                out[n] = {"role": "DOWN"}
        return out
