"""DistBank 单页 Web 可视化实验台后端（纯 Python 标准库，零外部依赖）。

说明（答辩时可直接给老师交代清楚）：
- 本文件仅是实验与录屏用的浏览器控制台外壳（端口 8760），不属于银行系统架构依赖；
- 所有共识、WAL 落盘、幂等和 CAS 校验仍独立运行在 node1/node2/node3（以及 node4）进程/容器中；
- 同时兼容两种运行方式：
    python web_ui.py --mode local     # 本地自动拉起 5 个独立进程并打开实验台
    python web_ui.py --mode docker    # 驱动 Docker Compose 的 5 个真实容器
"""

from __future__ import annotations

import argparse
import datetime
import json
import signal
import statistics
import sys
import threading
import time
import urllib.parse
import uuid
import webbrowser
from concurrent.futures import ThreadPoolExecutor, as_completed
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from demo.client import BankClient, CORE_VOTERS, NET_SIM_URL, NODE_URLS, NetSimClient, http_json
from demo.cluster import ClusterManager

ROOT = Path(__file__).resolve().parent
WEB_INDEX = ROOT / "web" / "index.html"


class WebLabController:
    """连接前端浏览器与 3+1 副本集群 + net-sim 网络模拟器。"""

    def __init__(self, mode: str = "local") -> None:
        self.mode = mode
        self.cm = ClusterManager(mode=mode)
        self.sim = NetSimClient()
        self.clients: Dict[str, BankClient] = {
            "Client-A": BankClient("Client-A"),
            "Client-B": BankClient("Client-B"),
        }
        self._lock = threading.Lock()
        # 分步迁移状态（Topic 5 交互式控制）
        self.mig_state: Dict[str, Any] = {
            "status": "IDLE",
            "migration_id": None,
            "source": None,
            "target": "node4",
            "total_chunks": 4,
            "sent_chunks": 0,
            "chunks": [],
            "last_index": 0,
            "last_term": 0,
            "checksum": "",
            "last_message": "尚未开始迁移",
        }
        # 当前已激活的反面开关镜像（便于前端展示状态）
        self.unsafe_state: Dict[str, Any] = {
            "unsafe_skip_version_check": False,
            "unsafe_skip_read_confirm": False,
            "unsafe_use_wall_clock_lww": False,
            "quorum_override": 2,
        }

    def boot_and_seed(self, clean: bool = True) -> None:
        if clean or self.mode == "local":
            self.cm.reset()
        else:
            # docker 模式下先确认容器在线；若未启动则自动拉起
            try:
                self.cm.wait_up("net-sim", timeout=2.0)
                self.clients["Client-A"].find_leader(timeout=3.0)
            except Exception:
                self.cm.reset()
        self._ensure_default_accounts()

    def _ensure_default_accounts(self) -> None:
        cli = self.clients["Client-A"]
        leader, st = cli.find_leader(timeout=12.0)
        accts = st.get("accounts", {})
        last_idx = st.get("commit_index", 0)
        for name in ("alice", "bob", "charlie"):
            if name not in accts:
                c, r = cli.create_account(name, 1000, request_id=f"seed-{name}")
                if c == 200:
                    last_idx = max(last_idx, int(r.get("log_index", 0)))
        if last_idx > 0:
            cli.wait_synced(CORE_VOTERS, last_idx, timeout=6.0)

    def reset_all(self) -> Dict[str, Any]:
        self.cm.reset()
        self._ensure_default_accounts()
        with self._lock:
            self.unsafe_state = {
                "unsafe_skip_version_check": False,
                "unsafe_skip_read_confirm": False,
                "unsafe_use_wall_clock_lww": False,
                "quorum_override": 2,
            }
            self.mig_state.update({
                "status": "IDLE",
                "migration_id": None,
                "sent_chunks": 0,
                "chunks": [],
                "last_message": "集群已复位（alice=1000, bob=1000, charlie=1000）",
            })
        return {"ok": True}

    def overview(self) -> Dict[str, Any]:
        cli = self.clients["Client-A"]
        nodes_info: Dict[str, Any] = {}
        leaders: List[str] = []
        ready_totals: Dict[str, int] = {}

        def _fetch(nid: str) -> Tuple[str, Optional[Dict[str, Any]]]:
            return nid, cli.status(nid)

        with ThreadPoolExecutor(max_workers=4) as pool:
            for nid, st in pool.map(_fetch, ["node1", "node2", "node3", "node4"]):
                if st is None:
                    nodes_info[nid] = {
                        "node": nid,
                        "alive": False,
                        "role": "DOWN",
                        "port": NODE_URLS[nid].rsplit(":", 1)[1],
                    }
                else:
                    wt = float(st.get("wall_time", time.time()))
                    st["alive"] = True
                    st["port"] = NODE_URLS[nid].rsplit(":", 1)[1]
                    st["wall_clock_str"] = datetime.datetime.fromtimestamp(wt).strftime("%H:%M:%S")
                    nodes_info[nid] = st
                    if st.get("role") == "LEADER":
                        leaders.append(nid)
                    if st.get("ready") and nid in CORE_VOTERS:
                        ready_totals[nid] = int(st.get("total_balance", 0))

        try:
            sim_st = self.sim.status()
        except Exception:
            sim_st = {"ok": False, "partitions": [], "counters": {}, "recent_messages": [], "dropped_receipts": [], "armed_rules": {}}

        unique_totals = set(ready_totals.values())
        # 区分真正的脑裂分叉（双主且账本分叉 / Quorum=1 双主）、正常追平、与 Quorum=2 安全分区保护
        acct_sigs = set()
        max_commit = max((int(nodes_info.get(n, {}).get("commit_index", 0)) for n in CORE_VOTERS if nodes_info.get(n, {}).get("alive")), default=0)
        catching_up = False
        for nid in CORE_VOTERS:
            ni = nodes_info.get(nid, {})
            if ni.get("alive") and ni.get("ready"):
                sig = tuple(sorted((k, v.get("balance")) for k, v in (ni.get("accounts") or {}).items()))
                acct_sigs.add(sig)
                if int(ni.get("commit_index", 0)) < max_commit:
                    catching_up = True
        with self._lock:
            cur_q = int(self.unsafe_state.get("quorum_override", 2))
        split_brain = (len(leaders) > 1 and (len(acct_sigs) > 1 or cur_q == 1))
        safe_partition = (len(leaders) > 1 and not split_brain)
        conserved = (len(unique_totals) <= 1) and (not split_brain) and (len(acct_sigs) <= 1)
        primary_total = max(unique_totals) if unique_totals else 0

        with self._lock:
            mig_public = {k: v for k, v in self.mig_state.items() if k != "chunks"}
            unsafe_pub = dict(self.unsafe_state)

        return {
            "ok": True,
            "mode": self.mode,
            "leaders": leaders,
            "nodes": nodes_info,
            "conservation": {
                "ok": conserved,
                "split_brain": split_brain,
                "safe_partition": safe_partition,
                "catching_up": catching_up and not split_brain,
                "leader_count": len(leaders),
                "total_balance": primary_total,
                "per_node": ready_totals,
            },
            "sim": sim_st,
            "migration": mig_public,
            "unsafe": unsafe_pub,
        }

    # ---------- 客户端操作（Client-A / Client-B） ----------

    def _resolve_target(self, target: str) -> str:
        if target and target != "auto":
            return target
        leader, _ = self.clients["Client-A"].find_leader(timeout=5.0)
        return leader

    def client_read(self, body: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        cname = str(body.get("client", "Client-A"))
        cli = self.clients.get(cname, self.clients["Client-A"])
        acct = str(body.get("account_id", "alice"))
        target = str(body.get("target", "auto"))
        mode = str(body.get("mode", "linearizable"))
        try:
            nid = self._resolve_target(target)
            code, data = cli.get_account(acct, node=nid, mode=mode)
            data["client"] = cname
            data["target_node"] = nid
            return code, data
        except Exception as exc:
            return 503, {"ok": False, "error": str(exc), "client": cname}

    def client_transfer(self, body: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        cname = str(body.get("client", "Client-A"))
        cli = self.clients.get(cname, self.clients["Client-A"])
        target = str(body.get("target", "auto"))
        via_sim = bool(body.get("via_sim", True))
        req_id = str(body.get("request_id") or f"tx-{uuid.uuid4().hex[:6]}")
        fault_tag = body.get("fault_tag")
        try:
            nid = self._resolve_target(target)
            code, data = cli.transfer(
                str(body["from"]),
                str(body["to"]),
                int(body["amount"]),
                request_id=req_id,
                node=nid,
                via_sim=via_sim,
                fault_tag=fault_tag,
                timeout=16.0,
            )
            data["client"] = cname
            data["request_id"] = req_id
            data["target_node"] = nid
            return code, data
        except Exception as exc:
            return 504, {
                "ok": False,
                "error": "RESPONSE_LOST_OR_TIMEOUT",
                "detail": f"{type(exc).__name__}: {exc}",
                "client": cname,
                "request_id": req_id,
                "hint": "服务端可能已经落盘提交！请点击「重发原请求(同ID)」验证幂等去重。",
            }

    def client_cas(self, body: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        cname = str(body.get("client", "Client-A"))
        cli = self.clients.get(cname, self.clients["Client-A"])
        target = str(body.get("target", "auto"))
        via_sim = bool(body.get("via_sim", True))
        req_id = str(body.get("request_id") or f"cas-{uuid.uuid4().hex[:6]}")
        fault_tag = body.get("fault_tag")
        try:
            nid = self._resolve_target(target)
            code, data = cli.cas(
                str(body["account_id"]),
                int(body["expected_version"]),
                delta=int(body["delta"]) if body.get("delta") is not None and body.get("delta") != "" else None,
                new_balance=int(body["new_balance"]) if body.get("new_balance") is not None and body.get("new_balance") != "" else None,
                request_id=req_id,
                node=nid,
                via_sim=via_sim,
                fault_tag=fault_tag,
                timeout=16.0,
            )
            data["client"] = cname
            data["request_id"] = req_id
            data["target_node"] = nid
            return code, data
        except Exception as exc:
            return 504, {"ok": False, "error": str(exc), "client": cname, "request_id": req_id}

    # ---------- 故障与实验动作 ----------

    def restart_all_voters(self) -> Dict[str, Any]:
        """Topic 4：硬杀全部 3 个投票副本清空内存后重启恢复。"""
        for n in CORE_VOTERS:
            self.cm.kill_node(n)
        for n in CORE_VOTERS:
            self.cm.start_node(n)
        leader, st = self.clients["Client-A"].find_leader(timeout=12.0)
        time.sleep(0.5)
        return {"ok": True, "new_leader": leader, "term": st["term"], "message": "3 个核心副本已全部强杀并从 WAL 磁盘恢复！"}

    def run_delay_10s_demo(self) -> Dict[str, Any]:
        """Topic 3 一键演示：Client-A(v1->900) 延迟 10s，Client-B(v1->600) 先到提交。"""
        cli_a, cli_b = self.clients["Client-A"], self.clients["Client-B"]
        leader, _ = cli_a.find_leader(timeout=6.0)
        _, a_now = cli_a.get_account("alice", node=leader)
        cur_v = int(a_now["account"]["version"])
        cur_bal = int(a_now["account"]["balance"])
        target_old = max(100, cur_bal - 100)
        target_new = max(50, cur_bal - 400)

        tag = f"ui-delay-{uuid.uuid4().hex[:4]}"
        self.sim.delay(src="client", dst=leader, path_contains="/cas", tag=tag, seconds=10.0, once=True)

        old_box: Dict[str, Any] = {}

        def _send_delayed():
            t0 = time.perf_counter()
            c, d = cli_a.cas("alice", cur_v, new_balance=target_old, request_id=f"delay-old-{tag}", node=leader, via_sim=True, fault_tag=tag, timeout=16.0)
            old_box.update({"code": c, "data": d, "elapsed_s": round(time.perf_counter() - t0, 2)})

        th = threading.Thread(target=_send_delayed)
        th.start()
        time.sleep(0.4)
        c_fast, d_fast = cli_b.cas("alice", cur_v, new_balance=target_new, request_id=f"delay-fast-{tag}", node=leader, via_sim=True)
        th.join(timeout=18.0)

        _, final_a = cli_a.get_account("alice", node=leader)
        return {
            "ok": True,
            "start_version": cur_v,
            "fast_client_b": {"code": c_fast, "new_balance": d_fast.get("new_balance"), "version": d_fast.get("version")},
            "delayed_client_a": {"code": old_box.get("code"), "elapsed_s": old_box.get("elapsed_s"), "error": old_box.get("data", {}).get("error")},
            "final_alice": final_a.get("account"),
        }

    def run_concurrent_cas_demo(self, delta: int = -600) -> Dict[str, Any]:
        """Topic 7 一键并发 CAS：Client-A 和 Client-B 同微秒竞争当前版本。"""
        cli_a, cli_b = self.clients["Client-A"], self.clients["Client-B"]
        leader, _ = cli_a.find_leader(timeout=6.0)
        _, a_now = cli_a.get_account("alice", node=leader)
        cur_v = int(a_now["account"]["version"])
        cur_bal = int(a_now["account"]["balance"])
        bar = threading.Barrier(2)
        run_tag = uuid.uuid4().hex[:4]

        def _go(cli: BankClient):
            bar.wait()
            c, d = cli.cas("alice", cur_v, delta=delta, request_id=f"cas-{cli.name}-{run_tag}", node=leader, via_sim=True)
            return {"client": cli.name, "code": c, "data": d}

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(_go, [cli_a, cli_b]))

        trace = cli_a.trace(leader, limit=12)
        return {
            "ok": True,
            "leader": leader,
            "before": {"balance": cur_bal, "version": cur_v},
            "delta": delta,
            "results": results,
            "trace": trace[-6:],
        }

    # ---------- Topic 5 分步迁移交互控制 ----------

    def migrate_prepare(self) -> Dict[str, Any]:
        cli = self.clients["Client-A"]
        leader, _ = cli.find_leader(timeout=6.0)
        code, snap = cli.call_node(leader, "GET", "/admin/export-snapshot")
        if code != 200:
            return {"ok": False, "error": "导出主节点快照失败"}
        state = snap["state"]
        items = list(state["accounts"].items())
        chunks: List[Tuple[Dict[str, Any], Dict[str, Any]]] = [({}, {}) for _ in range(4)]
        for i, (k, v) in enumerate(items):
            chunks[i % 4][0][k] = v
        chunks[3] = (chunks[3][0], state["idempotency"])
        mig_id = f"mig-{uuid.uuid4().hex[:6]}"

        # 通知 node4 建立 snapshot.staging 临时区
        c_st, r_st = http_json("POST", f"{NET_SIM_URL}/proxy/{leader}/node4/raft/migrate/start", {"migration_id": mig_id, "total_chunks": 4})
        if c_st != 200:
            return {"ok": False, "error": f"node4 未就绪或已停机: {r_st}"}

        with self._lock:
            self.mig_state = {
                "status": "STAGING",
                "migration_id": mig_id,
                "source": leader,
                "target": "node4",
                "total_chunks": 4,
                "sent_chunks": 0,
                "chunks": chunks,
                "last_index": snap["last_index"],
                "last_term": snap["last_term"],
                "checksum": snap["checksum"],
                "last_message": f"已在 node4 创建临时区 {mig_id}（共 4 片，SHA-256={snap['checksum'][:12]}...）",
            }
        return {"ok": True, "migration": {k: v for k, v in self.mig_state.items() if k != "chunks"}}

    def migrate_send_next_chunk(self) -> Dict[str, Any]:
        with self._lock:
            if self.mig_state["status"] != "STAGING":
                return {"ok": False, "error": "请先点击「1. 准备主节点快照」"}
            idx = int(self.mig_state["sent_chunks"])
            if idx >= int(self.mig_state["total_chunks"]):
                return {"ok": False, "error": "4 个分片已全部发完，请点击「校验并原子提交」"}
            mig_id = self.mig_state["migration_id"]
            src = self.mig_state["source"]
            accts, idems = self.mig_state["chunks"][idx]

        code, resp = http_json(
            "POST",
            f"{NET_SIM_URL}/proxy/{src}/node4/raft/migrate/chunk",
            {"migration_id": mig_id, "chunk_index": idx, "accounts": accts, "idempotency": idems},
            timeout=3.0,
        )
        with self._lock:
            if code != 200 or not resp.get("ok"):
                self.mig_state["status"] = "INTERRUPTED"
                self.mig_state["last_message"] = f"发送第 {idx + 1}/4 片失败（node4 已宕机或断网），正式账本不受影响"
                return {"ok": False, "error": self.mig_state["last_message"]}
            self.mig_state["sent_chunks"] = idx + 1
            self.mig_state["last_message"] = f"已写入 node4 临时区：第 {idx + 1}/4 片（此时 node4 仍拒绝外部读 503）"
            pub = {k: v for k, v in self.mig_state.items() if k != "chunks"}
        return {"ok": True, "migration": pub}

    def migrate_commit(self) -> Dict[str, Any]:
        with self._lock:
            if self.mig_state["status"] != "STAGING":
                return {"ok": False, "error": "当前无正在进行的分片迁移"}
            mig_id = self.mig_state["migration_id"]
            src = self.mig_state["source"]
            last_idx = self.mig_state["last_index"]
            last_term = self.mig_state["last_term"]
            chk = self.mig_state["checksum"]

        code, resp = http_json(
            "POST",
            f"{NET_SIM_URL}/proxy/{src}/node4/raft/migrate/commit",
            {"migration_id": mig_id, "last_index": last_idx, "last_term": last_term, "checksum": chk},
            timeout=4.0,
        )
        with self._lock:
            if code == 200 and resp.get("ok"):
                self.mig_state["status"] = "COMPLETED"
                self.mig_state["last_message"] = f"SHA-256 校验通过！已原子替换为 snapshot.json，node4 正式上线为 FOLLOWER。"
                return {"ok": True, "migration": {k: v for k, v in self.mig_state.items() if k != "chunks"}}
            self.mig_state["status"] = "FAILED"
            self.mig_state["last_message"] = f"提交失败：{resp}"
            return {"ok": False, "error": self.mig_state["last_message"]}

    def migrate_auto_full(self) -> Dict[str, Any]:
        cli = self.clients["Client-A"]
        leader, _ = cli.find_leader(timeout=6.0)
        code, resp = cli.call_node(leader, "POST", "/admin/migrate", {"target": "node4", "chunk_delay_ms": 60}, timeout=12.0)
        with self._lock:
            if code == 200 and resp.get("ok"):
                self.mig_state.update({
                    "status": "COMPLETED",
                    "migration_id": resp.get("migration_id"),
                    "sent_chunks": 4,
                    "total_chunks": 4,
                    "checksum": resp.get("checksum", ""),
                    "last_message": "完整 4 分片重传 + SHA-256 校验通过，node4 已原子上线并追平尾部日志！",
                })
                return {"ok": True, "migration": {k: v for k, v in self.mig_state.items() if k != "chunks"}}
            return {"ok": False, "error": str(resp)}

    # ---------- Topic 6 热点压测 ----------

    def run_hotspot_bench(self) -> Dict[str, Any]:
        cli = self.clients["Client-A"]
        leader, st0 = cli.find_leader(timeout=6.0)
        accts = st0.get("accounts", {})
        if "hot_merchant" not in accts:
            cli.create_account("hot_merchant", 100_000, request_id="ui-init-hot")
        cold_users = [f"u{i}" for i in range(6)]
        for u in cold_users:
            if u not in accts:
                cli.create_account(u, 100_000, request_id=f"ui-init-{u}")
        total_before = (cli.status(leader) or {})["total_balance"]

        def _read_pass(coalesce: bool) -> Dict[str, Any]:
            cli.config_all({"hotspot_enabled": False, "read_coalesce_enabled": coalesce})
            b_rpc = (cli.status(leader) or {})["stats"]["read_confirm_rpcs"]
            keys = ["hot_merchant"] * 40 + [cold_users[i % 6] for i in range(40)]
            lats = []
            t0 = time.perf_counter()
            with ThreadPoolExecutor(max_workers=12) as pool:
                futs = [pool.submit(lambda k=k: (time.perf_counter(), cli.get_account(k, node=leader)[0])) for k in keys]
                for f in as_completed(futs):
                    ts, _ = f.result()
                    lats.append((time.perf_counter() - ts) * 1000)
            dur = max(0.001, time.perf_counter() - t0)
            a_rpc = (cli.status(leader) or {})["stats"]["read_confirm_rpcs"]
            return {"reads": len(keys), "confirm_rpcs": a_rpc - b_rpc, "rps": round(len(keys) / dur, 1), "avg_ms": round(statistics.mean(lats), 1)}

        r_off = _read_pass(False)
        r_on = _read_pass(True)

        # 50% 写热点保护测试
        cli.config_all({"hotspot_enabled": True, "hot_limit_rps": 15.0, "reset_hotspot": True})
        h_ok = h_429 = c_ok = c_429 = 0
        run_id = uuid.uuid4().hex[:5]
        for i in range(40):
            ch, _ = cli.transfer(cold_users[i % 6], "hot_merchant", 10, request_id=f"hs-h-{run_id}-{i}", node=leader)
            if ch == 200:
                h_ok += 1
            elif ch == 429:
                h_429 += 1
            cc, _ = cli.transfer(cold_users[i % 6], cold_users[(i + 1) % 6], 10, request_id=f"hs-c-{run_id}-{i}", node=leader)
            if cc == 200:
                c_ok += 1
            elif cc == 429:
                c_429 += 1

        st_end = cli.status(leader) or {}
        # 压测完恢复宽松限流避免影响日常手工操作
        cli.config_all({"hotspot_enabled": True, "hot_limit_rps": 50.0})
        return {
            "ok": True,
            "read_no_coalesce": r_off,
            "read_with_coalesce": r_on,
            "rpc_saved_pct": round((1 - r_on["confirm_rpcs"] / max(1, r_off["confirm_rpcs"])) * 100, 1),
            "write_test": {
                "detected_hot": st_end.get("hotspot", {}).get("hot_keys", []),
                "hot_ok": h_ok, "hot_429": h_429, "cold_ok": c_ok, "cold_429": c_429,
            },
            "conserved": st_end.get("total_balance") == total_before,
            "total_balance": st_end.get("total_balance"),
        }

    # ---------- 消融反面对比开关 ----------

    def apply_unsafe(self, body: Dict[str, Any]) -> Dict[str, Any]:
        cli = self.clients["Client-A"]
        target = body.get("target", "all")
        cfg: Dict[str, Any] = {}
        with self._lock:
            for k in ("unsafe_skip_version_check", "unsafe_skip_read_confirm", "unsafe_use_wall_clock_lww"):
                if k in body:
                    self.unsafe_state[k] = bool(body[k])
                    cfg[k] = bool(body[k])
            if "quorum" in body:
                q = int(body["quorum"])
                self.unsafe_state["quorum_override"] = q
                cfg["quorum"] = q
        if target == "all":
            cli.config_all(cfg)
        else:
            cli.config(str(target), cfg)
        return {"ok": True, "unsafe": dict(self.unsafe_state)}


def make_handler(ctrl: WebLabController):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args: Any) -> None:
            return

        def _read_json(self) -> Dict[str, Any]:
            n = int(self.headers.get("Content-Length", "0"))
            return json.loads(self.rfile.read(n).decode("utf-8")) if n > 0 else {}

        def _send_json(self, code: int, data: Dict[str, Any]) -> None:
            raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _send_html(self, html_bytes: bytes) -> None:
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(html_bytes)))
            self.end_headers()
            self.wfile.write(html_bytes)

        def do_GET(self) -> None:
            p = urllib.parse.urlparse(self.path)
            if p.path in ("/", "/index.html"):
                self._send_html(WEB_INDEX.read_bytes())
                return
            if p.path == "/api/overview":
                self._send_json(200, ctrl.overview())
                return
            if p.path == "/api/trace":
                qs = urllib.parse.parse_qs(p.query)
                nid = qs.get("node", [None])[0]
                if not nid:
                    try:
                        nid, _ = ctrl.clients["Client-A"].find_leader(timeout=2.0)
                    except Exception:
                        nid = "node1"
                events = ctrl.clients["Client-A"].trace(nid, limit=25)
                self._send_json(200, {"ok": True, "node": nid, "events": events})
                return
            self._send_json(404, {"ok": False, "error": "NOT_FOUND"})

        def do_POST(self) -> None:
            path = urllib.parse.urlparse(self.path).path
            body = self._read_json()
            try:
                if path == "/api/cluster/reset":
                    self._send_json(200, ctrl.reset_all())
                elif path == "/api/cluster/stop":
                    ctrl.cm.kill_node(str(body["node"]))
                    self._send_json(200, {"ok": True})
                elif path == "/api/cluster/start":
                    ctrl.cm.start_node(str(body["node"]))
                    self._send_json(200, {"ok": True})
                elif path == "/api/cluster/restart-all":
                    self._send_json(200, ctrl.restart_all_voters())
                elif path == "/api/client/read":
                    c, d = ctrl.client_read(body)
                    self._send_json(c, d)
                elif path == "/api/client/transfer":
                    c, d = ctrl.client_transfer(body)
                    self._send_json(c, d)
                elif path == "/api/client/cas":
                    c, d = ctrl.client_cas(body)
                    self._send_json(c, d)
                elif path == "/api/fault/isolate":
                    nid = str(body["node"])
                    others = [n for n in ["node1", "node2", "node3", "node4"] if n != nid]
                    self._send_json(200, ctrl.sim.partition([nid], others))
                elif path == "/api/fault/reset":
                    self._send_json(200, ctrl.sim.reset())
                elif path == "/api/fault/clear-messages":
                    _, d = http_json("POST", f"{NET_SIM_URL}/sim/clear-messages", {})
                    self._send_json(200, d)
                elif path == "/api/fault/clock":
                    offset = float(body.get("offset", 0.0))
                    target = str(body.get("node", "all"))
                    targets = CORE_VOTERS if target == "all" else [target]
                    for n in targets:
                        ctrl.clients["Client-A"].clock_skew(n, offset)
                    self._send_json(200, {"ok": True, "targets": targets, "offset": offset})
                elif path == "/api/fault/arm":
                    kind = body["kind"]
                    if kind == "dup3":
                        r = ctrl.sim.duplicate(src="client", path_contains="/transfer", times=3, once=True)
                    elif kind == "drop_response":
                        r = ctrl.sim.drop_response(src="client", path_contains="/transfer", once=True)
                    elif kind == "delay10":
                        r = ctrl.sim.delay(src="client", path_contains="/cas", seconds=10.0, once=True)
                    else:
                        self._send_json(400, {"ok": False, "error": f"UNKNOWN_FAULT:{kind}"})
                        return
                    self._send_json(200, r)
                elif path == "/api/experiment/delay10":
                    self._send_json(200, ctrl.run_delay_10s_demo())
                elif path == "/api/experiment/concurrent-cas":
                    self._send_json(200, ctrl.run_concurrent_cas_demo(int(body.get("delta", -600))))
                elif path == "/api/experiment/hotspot":
                    self._send_json(200, ctrl.run_hotspot_bench())
                elif path == "/api/migrate/prepare":
                    self._send_json(200, ctrl.migrate_prepare())
                elif path == "/api/migrate/chunk":
                    self._send_json(200, ctrl.migrate_send_next_chunk())
                elif path == "/api/migrate/commit":
                    self._send_json(200, ctrl.migrate_commit())
                elif path == "/api/migrate/auto":
                    self._send_json(200, ctrl.migrate_auto_full())
                elif path == "/api/config/unsafe":
                    self._send_json(200, ctrl.apply_unsafe(body))
                else:
                    self._send_json(404, {"ok": False, "error": f"UNKNOWN:{path}"})
            except Exception as exc:
                self._send_json(500, {"ok": False, "error": str(exc)})

    return Handler


def main() -> None:
    ap = argparse.ArgumentParser(description="DistBank Web 可视化实验台")
    ap.add_argument("--mode", choices=["local", "docker"], default="local")
    ap.add_argument("--port", type=int, default=8760)
    ap.add_argument("--no-browser", action="store_true")
    ap.add_argument("--no-clean", action="store_true", help="Docker 模式下直接复用已启动容器")
    args = ap.parse_args()

    ctrl = WebLabController(mode=args.mode)
    print(f"[DistBank Web] 正在初始化集群（模式：{args.mode}）...")
    ctrl.boot_and_seed(clean=not args.no_clean)

    srv = ThreadingHTTPServer(("127.0.0.1", args.port), make_handler(ctrl))
    srv.daemon_threads = True
    url = f"http://127.0.0.1:{args.port}"
    print(f"[DistBank Web] 可视化实验台已就绪：{url}")
    print("[DistBank Web] 按 Ctrl+C 停止实验台。")
    if not args.no_browser:
        threading.Timer(0.6, lambda: webbrowser.open(url)).start()

    def _quit(_sig, _frm):
        print("\n[DistBank Web] 正在关闭...")
        if args.mode == "local":
            ctrl.cm.teardown(clean=False)
        sys.exit(0)

    signal.signal(signal.SIGINT, _quit)
    signal.signal(signal.SIGTERM, _quit)
    try:
        srv.serve_forever()
    finally:
        if args.mode == "local":
            ctrl.cm.teardown(clean=False)
        srv.server_close()


if __name__ == "__main__":
    main()
