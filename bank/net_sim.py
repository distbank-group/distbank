"""外部网络故障模拟器（仅用于实验与录屏，不属于银行系统架构组件）。

为什么需要它？
真实生产里副本之间直接 TCP 通信；但在课堂实验里，为了在不改宿主机防火墙的前提下，
精准复现以下 4 种网络故障并记录逐包“消息怎么走”投递证据（供 Web 界面与答辩查证）：
1. 双向网络分区（POST /sim/partition）        -> Topic 2
2. 消息被重复发送 3 次（POST /sim/duplicate）  -> Topic 2（逐份记录 第 1/3、2/3、3/3 份送达证据）
3. 消息延迟 10 秒后乱序到达（POST /sim/delay）  -> Topic 3（记录发出/送达时间戳与精确延迟毫秒）
4. 磁盘写成功但响应途中丢失（POST /sim/drop-response）-> Topic 9（记录服务端已提交 200 回执）
"""

from __future__ import annotations

import datetime
import http.client
import json
import logging
import os
import signal
import sys
import threading
import time
import urllib.parse
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Deque, Dict, List, Optional, Set, Tuple

logging.basicConfig(level="INFO", format="%(asctime)s [NET-SIM] %(message)s")
log = logging.getLogger("net_sim")


def parse_map(raw: str) -> Dict[str, str]:
    out: Dict[str, str] = {}
    for item in raw.split(","):
        item = item.strip()
        if item:
            k, v = item.split("=", 1)
            out[k.strip()] = v.strip().rstrip("/")
    return out


def fmt_time(ts: float) -> str:
    return datetime.datetime.fromtimestamp(ts).strftime("%H:%M:%S.%f")[:-3]


def summarize_packet(rel_path: str, body: bytes) -> Tuple[str, str, bool]:
    """解析请求简要信息，并判断是否为常规空心跳（避免空心跳刷屏淹没关键消息）。"""
    path_only = rel_path.split("?", 1)[0]
    try:
        data = json.loads(body.decode("utf-8")) if body else {}
    except Exception:
        data = {}

    if path_only == "/raft/append":
        entries = data.get("entries", [])
        if not entries:
            return "HEARTBEAT", f"空心跳 term={data.get('term')} commit={data.get('leader_commit')}", True
        idxs = [e.get("index") for e in entries]
        ops = [e.get("op", {}).get("type", "?") for e in entries]
        return "RAFT_SYNC", f"同步日志 index={idxs} ops={ops} term={data.get('term')}", False
    if path_only == "/raft/vote":
        return "RAFT_VOTE", f"拉票 term={data.get('term')} cand={data.get('candidate_id')}", False
    if path_only.startswith("/raft/migrate/"):
        step = path_only.rsplit("/", 1)[-1]
        extra = f" chunk={data.get('chunk_index')}" if "chunk_index" in data else ""
        return "MIGRATE", f"分片迁移 {step}{extra}", False
    if path_only == "/raft/install_snapshot":
        return "SNAPSHOT", f"安装快照 last_index={data.get('last_index')}", False
    if path_only == "/transfer":
        return "TRANSFER", f"{data.get('from')}→{data.get('to')} ¥{data.get('amount')} (ID:{data.get('request_id')})", False
    if path_only == "/cas":
        delta_str = f"设={data.get('new_balance')}" if data.get("new_balance") is not None else f"变={data.get('delta')}"
        return "CAS", f"CAS {data.get('account_id')} exp_v={data.get('expected_version')} {delta_str} (ID:{data.get('request_id')})", False
    if path_only == "/accounts":
        return "CREATE", f"建户 {data.get('account_id')}=¥{data.get('balance')}", False
    if path_only.startswith("/accounts/"):
        return "READ", f"查询 {rel_path}", False
    return "HTTP", path_only, False


def describe_outcome(status: int, resp_body: bytes, fault: str) -> str:
    if fault == "RESP_DROPPED":
        return f"服务端已落盘 HTTP {status} · 响应在途中被掐断"
    if fault == "PARTITION_DROP":
        return "双向分区阻断 · 丢弃 (504)"
    try:
        d = json.loads(resp_body.decode("utf-8")) if resp_body else {}
    except Exception:
        d = {}
    if isinstance(d, dict):
        if d.get("replayed") is True:
            return f"已送达 · 幂等去重回放 (HTTP {status})"
        if d.get("error"):
            return f"已送达 · 拒绝 {d.get('error')} (HTTP {status})"
        if "success" in d:
            return f"已送达 · {'确认 match=' + str(d.get('match_index')) if d.get('success') else '拒绝/退回'} (term={d.get('term')})"
        if "granted" in d:
            return f"已送达 · {'同意投票' if d.get('granted') else '拒绝投票'} (term={d.get('term')})"
        if d.get("ok") is True:
            acked = d.get("acked_nodes")
            return f"已送达 · 提交成功 acked={acked} (HTTP {status})" if acked else f"已送达 · 成功 (HTTP {status})"
    return f"已送达 · HTTP {status}"


class NetSimulator:
    def __init__(self, node_map: Dict[str, str]) -> None:
        self.node_map = dict(node_map)
        self._lock = threading.Lock()
        self.partitions: List[Tuple[Set[str], Set[str]]] = []
        self.dup_rules: List[Dict[str, Any]] = []
        self.delay_rules: List[Dict[str, Any]] = []
        self.drop_resp_rules: List[Dict[str, Any]] = []
        self.dropped_receipts: List[Dict[str, Any]] = []
        self.messages: Deque[Dict[str, Any]] = deque(maxlen=250)
        self._seq: int = 0
        self._last_part_log: Dict[Tuple[str, str], float] = {}
        self.counters: Dict[str, int] = {"forwarded": 0, "partition_drops": 0, "dups": 0, "delays": 0, "resp_drops": 0}

    def reset(self) -> None:
        with self._lock:
            self.partitions.clear()
            self.dup_rules.clear()
            self.delay_rules.clear()
            self.drop_resp_rules.clear()
            self.dropped_receipts.clear()
            self.messages.clear()
            self._last_part_log.clear()
            for k in self.counters:
                self.counters[k] = 0

    def clear_messages(self) -> None:
        with self._lock:
            self.messages.clear()

    def log_message(
        self,
        *,
        src: str,
        dst: str,
        path: str,
        kind: str,
        summary: str,
        fault: str,
        sent_ts: float,
        delivered_ts: float,
        status: int,
        outcome: str,
        copy_label: Optional[str] = None,
    ) -> Dict[str, Any]:
        with self._lock:
            self._seq += 1
            rec = {
                "seq": self._seq,
                "src": src,
                "dst": dst,
                "path": path,
                "kind": kind,
                "summary": summary,
                "copy_label": copy_label,
                "fault": fault,
                "sent_at": fmt_time(sent_ts),
                "delivered_at": fmt_time(delivered_ts),
                "delay_ms": int(round((delivered_ts - sent_ts) * 1000)),
                "status": status,
                "outcome": outcome,
            }
            self.messages.append(rec)
            return rec

    def is_blocked(self, src: str, dst: str) -> bool:
        with self._lock:
            for a, b in self.partitions:
                if (src in a and dst in b) or (src in b and dst in a):
                    self.counters["partition_drops"] += 1
                    return True
            return False

    def should_log_partition_drop(self, src: str, dst: str, is_hb: bool) -> bool:
        if not is_hb:
            return True
        now = time.monotonic()
        with self._lock:
            last = self._last_part_log.get((src, dst), 0.0)
            if now - last >= 1.5:
                self._last_part_log[(src, dst)] = now
                return True
            return False

    @staticmethod
    def _match(rule: Dict[str, Any], src: str, dst: str, path: str, tag: Optional[str]) -> bool:
        if rule.get("once", True) and rule.get("hits", 0) >= 1:
            return False
        if rule.get("src") and rule["src"] != src:
            return False
        if rule.get("dst") and rule["dst"] != dst:
            return False
        if rule.get("path_contains") and rule["path_contains"] not in path:
            return False
        if rule.get("tag") and rule["tag"] != tag:
            return False
        return True

    def pick_faults(self, src: str, dst: str, path: str, tag: Optional[str]) -> Tuple[float, int, bool]:
        delay_s, dup_times, drop_resp = 0.0, 1, False
        with self._lock:
            self.counters["forwarded"] += 1
            for r in self.delay_rules:
                if self._match(r, src, dst, path, tag):
                    r["hits"] = r.get("hits", 0) + 1
                    delay_s = float(r.get("seconds", 10.0))
                    self.counters["delays"] += 1
                    break
            for r in self.dup_rules:
                if self._match(r, src, dst, path, tag):
                    r["hits"] = r.get("hits", 0) + 1
                    dup_times = int(r.get("times", 3))
                    self.counters["dups"] += 1
                    break
            for r in self.drop_resp_rules:
                if self._match(r, src, dst, path, tag):
                    r["hits"] = r.get("hits", 0) + 1
                    drop_resp = True
                    break
        return delay_s, dup_times, drop_resp

    def status(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "ok": True,
                "partitions": [{"group_a": sorted(a), "group_b": sorted(b)} for a, b in self.partitions],
                "armed_rules": {
                    "duplicate": [r for r in self.dup_rules if not (r.get("once", True) and r.get("hits", 0) >= 1)],
                    "delay": [r for r in self.delay_rules if not (r.get("once", True) and r.get("hits", 0) >= 1)],
                    "drop_response": [r for r in self.drop_resp_rules if not (r.get("once", True) and r.get("hits", 0) >= 1)],
                },
                "counters": dict(self.counters),
                "dropped_receipts": list(self.dropped_receipts),
                "recent_messages": list(self.messages)[-40:],
            }


def forward_http(base: str, method: str, path: str, headers: Dict[str, str], body: bytes) -> Tuple[int, bytes]:
    parsed = urllib.parse.urlparse(base)
    conn = http.client.HTTPConnection(parsed.hostname, parsed.port or 80, timeout=15.0)
    try:
        h = {k: v for k, v in headers.items() if k.lower() not in ("host", "connection", "transfer-encoding", "keep-alive")}
        h["Content-Length"] = str(len(body))
        conn.request(method, path, body=body if body else None, headers=h)
        resp = conn.getresponse()
        return resp.status, resp.read()
    finally:
        conn.close()


def make_handler(sim: NetSimulator):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args: Any) -> None:
            return

        def _read_bytes(self) -> bytes:
            n = int(self.headers.get("Content-Length", "0"))
            return self.rfile.read(n) if n > 0 else b""

        def _reply_json(self, code: int, data: Dict[str, Any]) -> None:
            raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _forward(self, method: str) -> None:
            p = urllib.parse.urlparse(self.path)
            parts = p.path.split("/")
            if len(parts) >= 4 and parts[1] == "proxy":
                src, dst, rel = parts[2], parts[3], "/" + "/".join(parts[4:])
            elif len(parts) >= 3 and parts[1] == "client":
                src, dst, rel = "client", parts[2], "/" + "/".join(parts[3:])
            else:
                self._reply_json(404, {"ok": False, "error": "INVALID_PATH"})
                return
            if p.query:
                rel += f"?{p.query}"
            if dst not in sim.node_map:
                self._reply_json(404, {"ok": False, "error": f"UNKNOWN_NODE:{dst}"})
                return

            body = self._read_bytes()
            tag = self.headers.get("X-Fault-Tag")
            sent_ts = time.time()
            kind, summary, is_hb = summarize_packet(rel, body)

            if sim.is_blocked(src, dst):
                if sim.should_log_partition_drop(src, dst, is_hb):
                    sim.log_message(
                        src=src, dst=dst, path=rel, kind=kind, summary=summary,
                        fault="PARTITION_DROP", sent_ts=sent_ts, delivered_ts=time.time(),
                        status=504, outcome=describe_outcome(504, b"", "PARTITION_DROP"),
                    )
                self._reply_json(504, {"ok": False, "error": "NETWORK_PARTITION", "src": src, "dst": dst})
                return

            delay_s, dup_times, drop_resp = sim.pick_faults(src, dst, rel, tag)
            if delay_s > 0:
                time.sleep(delay_s)
                if sim.is_blocked(src, dst):
                    sim.log_message(
                        src=src, dst=dst, path=rel, kind=kind, summary=summary,
                        fault="PARTITION_DROP", sent_ts=sent_ts, delivered_ts=time.time(),
                        status=504, outcome="延迟结束后仍处于分区 · 丢弃 (504)",
                    )
                    self._reply_json(504, {"ok": False, "error": "NETWORK_PARTITION"})
                    return

            base = sim.node_map[dst]
            hdrs = dict(self.headers.items())
            try:
                if dup_times > 1:
                    # 逐份送达并全部记入投递日志，作为“确实到达 3 次但仅生效 1 次”的实机证据
                    results: List[Tuple[int, bytes]] = []
                    for copy_idx in range(1, dup_times + 1):
                        st_i, rb_i = forward_http(base, method, rel, hdrs, body)
                        results.append((st_i, rb_i))
                        sim.log_message(
                            src=src, dst=dst, path=rel, kind=kind, summary=summary,
                            fault="DUPLICATED", sent_ts=sent_ts, delivered_ts=time.time(),
                            status=st_i, outcome=describe_outcome(st_i, rb_i, "DUPLICATED"),
                            copy_label=f"第 {copy_idx}/{dup_times} 份",
                        )
                    status, resp_body = results[0]
                else:
                    status, resp_body = forward_http(base, method, rel, hdrs, body)
                    fault_name = "RESP_DROPPED" if drop_resp else ("DELAYED" if delay_s > 0 else "NORMAL")
                    # 过滤常规空心跳，以及新节点 node4 处于 SYNCING 未就绪前的周期性重试拒收（避免刷屏遮挡关键故障包）
                    skip_syncing_retry = (
                        dst == "node4" and kind == "RAFT_SYNC" and fault_name == "NORMAL"
                        and b'"success": false' in resp_body.lower()
                    )
                    if ((not is_hb) and (not skip_syncing_retry)) or fault_name != "NORMAL":
                        sim.log_message(
                            src=src, dst=dst, path=rel, kind=kind, summary=summary,
                            fault=fault_name, sent_ts=sent_ts, delivered_ts=time.time(),
                            status=status, outcome=describe_outcome(status, resp_body, fault_name),
                        )
            except Exception as exc:
                if not is_hb:
                    sim.log_message(
                        src=src, dst=dst, path=rel, kind=kind, summary=summary,
                        fault="UPSTREAM_ERR", sent_ts=sent_ts, delivered_ts=time.time(),
                        status=502, outcome=f"目标节点不可达 ({type(exc).__name__})",
                    )
                self._reply_json(502, {"ok": False, "error": str(exc)})
                return

            if drop_resp:
                with sim._lock:
                    sim.counters["resp_drops"] += 1
                    try:
                        parsed_body = json.loads(resp_body.decode("utf-8"))
                    except Exception:
                        parsed_body = resp_body.decode("utf-8", errors="replace")
                    sim.dropped_receipts.append({"dst": dst, "path": rel, "status": status, "body": parsed_body})
                self.close_connection = True
                try:
                    self.connection.close()
                except Exception:
                    pass
                return

            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(resp_body)))
            self.end_headers()
            self.wfile.write(resp_body)

        def do_GET(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            if parsed.path == "/sim/health":
                self._reply_json(200, {"ok": True})
            elif parsed.path == "/sim/status":
                self._reply_json(200, sim.status())
            elif parsed.path == "/sim/messages":
                qs = urllib.parse.parse_qs(parsed.query)
                limit = int(qs.get("limit", ["80"])[0])
                with sim._lock:
                    items = list(sim.messages)[-limit:]
                self._reply_json(200, {"ok": True, "messages": items})
            else:
                self._forward("GET")

        def do_POST(self) -> None:
            if self.path.startswith("/sim/"):
                raw = self._read_bytes()
                body = json.loads(raw.decode("utf-8")) if raw else {}
                if self.path == "/sim/reset":
                    sim.reset()
                elif self.path == "/sim/clear-messages":
                    sim.clear_messages()
                elif self.path == "/sim/partition":
                    with sim._lock:
                        sim.partitions.append((set(body["group_a"]), set(body["group_b"])))
                elif self.path == "/sim/duplicate":
                    with sim._lock:
                        sim.dup_rules.append(body)
                elif self.path == "/sim/delay":
                    with sim._lock:
                        sim.delay_rules.append(body)
                elif self.path == "/sim/drop-response":
                    with sim._lock:
                        sim.drop_resp_rules.append(body)
                else:
                    self._reply_json(404, {"ok": False, "error": "UNKNOWN_SIM_API"})
                    return
                self._reply_json(200, sim.status())
                return
            self._forward("POST")

    return Handler


def main() -> None:
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "9000"))
    sim = NetSimulator(parse_map(os.environ["NODE_MAP"]))
    srv = ThreadingHTTPServer((host, port), make_handler(sim))
    srv.daemon_threads = True

    def _quit(_sig, _frm):
        sys.exit(0)

    signal.signal(signal.SIGTERM, _quit)
    signal.signal(signal.SIGINT, _quit)
    log.info("网络故障模拟器已启动 %s:%d -> %s", host, port, sim.node_map)
    try:
        srv.serve_forever()
    finally:
        srv.server_close()


if __name__ == "__main__":
    main()
