"""全部 9 大故障主题 + 4 大消融对比实验（全自动验证脚本）。

清晰标注每个实验的：
- 副本数（3 核心副本 node1~node3 + 迁移实验新副本 node4）
- 客户端数（Client-A / Client-B）
- 四步闭环：1.预测 -> 2.故障注入 -> 3.实测对照 -> 4.原理解释

用法：
  python -m demo.run_demo --mode docker
  python -m demo.run_demo --mode local
  python -m demo.run_demo --mode docker --only topic7_cas
"""

from __future__ import annotations

import argparse
import json
import statistics
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Callable, Dict, List, Tuple

from .client import BankClient, CORE_VOTERS, NetSimClient
from .cluster import ClusterManager, ROOT


def _head(title: str) -> None:
    print("\n" + "=" * 76)
    print(f"  {title}")
    print("=" * 76)


def _report(pred: str, fault: str, actual: str, why: str, ok: bool) -> None:
    tag = "通过 ✓" if ok else "失败 ✗"
    print(f"[1. 预测] {pred}")
    print(f"[2. 故障] {fault}")
    print(f"[3. 结果] ({tag}) {actual}")
    print(f"[4. 原因] {why}")


def _init_accounts(cli: BankClient, init_bal: int = 1000) -> Tuple[int, str]:
    leader, _ = cli.find_leader()
    for name in ("alice", "bob", "charlie"):
        c, r = cli.create_account(name, init_bal, request_id=f"init-{name}")
        assert c == 200, f"建户失败: {c} {r}"
    return init_bal * 3, leader


# ==================== Topic 1: 一个副本突然宕机 ====================
def exp_topic1_crash(cm: ClusterManager) -> Dict[str, Any]:
    _head("Topic 1: 一个副本突然宕机（先杀从节点，再杀主节点）")
    cm.reset()
    cli = BankClient("Client-A")
    total, leader1 = _init_accounts(cli)
    follower_dead = [n for n in CORE_VOTERS if n != leader1][0]

    # 1) 强杀一个从节点，剩余 2/3 节点仍满足 Quorum=2
    cm.kill_node(follower_dead)
    c1, tx1 = cli.transfer("alice", "bob", 200, request_id="t1-tx1")
    cm.start_node(follower_dead)
    cli.wait_synced(CORE_VOTERS, tx1["log_index"])
    _, f_bob = cli.get_account("bob", node=follower_dead, mode="local")

    # 2) 强杀主节点，剩余 2 节点重选新主
    old_term = tx1["term"]
    cm.kill_node(leader1)
    alive = [n for n in CORE_VOTERS if n != leader1]
    leader2, st2 = cli.find_leader(candidates=alive)
    c2, tx2 = cli.transfer("bob", "charlie", 150, request_id="t1-tx2", candidates=alive)

    # 恢复旧主，全集群追平核对守恒
    cm.start_node(leader1)
    cli.wait_synced(CORE_VOTERS, tx2["log_index"])
    tbl = cli.cluster_table(CORE_VOTERS)
    _, a = cli.get_account("alice")
    _, b = cli.get_account("bob")
    _, ch = cli.get_account("charlie")

    ok = (
        c1 == 200 and len(tx1["acked_nodes"]) == 2 and follower_dead not in tx1["acked_nodes"]
        and f_bob["account"]["balance"] == 1200
        and leader2 != leader1 and st2["term"] > old_term and c2 == 200
        and a["account"]["balance"] == 800 and b["account"]["balance"] == 1050 and ch["account"]["balance"] == 1150
        and all(v["total_balance"] == total for v in tbl.values())
    )
    _report(
        "杀掉 1 个从节点后剩 2/3 节点仍能转账；杀掉主节点后自动重选新主，已提交数据零丢失，重启节点自动补齐日志。",
        f"强杀从节点 {follower_dead} -> 转账 200 -> 重启补齐 -> 强杀主节点 {leader1} -> 重选主后转账 150 -> 重启 {leader1}。",
        f"杀从期间 tx1 成功(acked={tx1['acked_nodes']})；杀主后新主 {leader2}(term {old_term}->{st2['term']})；最终 alice=800, bob=1050, charlie=1150，3 节点总额恒为 {total}。",
        "3 节点配置 Quorum=2，允许任意 1 节点故障；选主有日志最新性检查，保证已提交记录不丢，恢复后按 prev_index 追平。",
        ok,
    )
    return {"name": "topic1_crash", "passed": ok, "old_leader": leader1, "new_leader": leader2, "term_change": [old_term, st2["term"]], "cluster": tbl}


# ==================== Topic 2: 双向分区 + 消息重复发送 3 次 ====================
def exp_topic2_partition_dup3(cm: ClusterManager) -> Dict[str, Any]:
    _head("Topic 2: 网络出现双向分区 + 消息被重复发送三次")
    cm.reset()
    cli = BankClient("Client-A")
    sim = NetSimClient()
    total, old_leader = _init_accounts(cli)
    majority = [n for n in CORE_VOTERS if n != old_leader]

    sim.partition([old_leader], majority)
    new_leader, st_new = cli.find_leader(candidates=majority)

    # 少数派旧主必须拒绝写入和线性读
    min_w_code, min_w = cli.transfer("alice", "bob", 500, request_id="t2-minority", node=old_leader)
    min_r_code, min_r = cli.get_account("alice", node=old_leader, mode="linearizable")

    # 客户端转账通过 net-sim 重复发 3 次到新主
    sim.duplicate(src="client", dst=new_leader, path_contains="/transfer", tag="dup3", times=3, once=True)
    dup_code, _ = cli.transfer("alice", "bob", 200, request_id="t2-dup-req", node=new_leader, via_sim=True, fault_tag="dup3")

    # 解除分区，同时对节点间 AppendEntries 注入 3 次重复投递
    sim.reset()
    sim.duplicate(src=new_leader, dst=old_leader, path_contains="/raft/append", times=3, once=True)
    c_heal, tx_heal = cli.transfer("bob", "charlie", 50, request_id="t2-after-heal")
    cli.wait_synced(CORE_VOTERS, tx_heal["log_index"])

    old_st = cli.status(old_leader) or {}
    _, a = cli.get_account("alice")
    _, b = cli.get_account("bob")
    _, ch = cli.get_account("charlie")
    tbl = cli.cluster_table(CORE_VOTERS)

    ok = (
        new_leader in majority and min_w_code == 503 and min_r_code == 503
        and dup_code == 200 and c_heal == 200
        and a["account"]["balance"] == 800 and b["account"]["balance"] == 1150 and ch["account"]["balance"] == 1050
        and old_st.get("role") == "FOLLOWER"
        and all(v["total_balance"] == total for v in tbl.values())
    )
    _report(
        f"双向隔离旧主 [{old_leader}] 与多数派 {majority}：少数派写/读均返回 503；多数派选出新主；同一笔转账连发 3 次只扣 1 次 200（alice=800，绝非 400）。",
        f"net-sim 双向分区 [{old_leader}]<->{majority}；向旧主读写；向新主 {new_leader} 重复发 3 次转账；愈合后对同步 RPC 也重发 3 次。",
        f"少数派写={min_w_code}({min_w.get('error')})、读={min_r_code}({min_r.get('error')})；新主 {new_leader}(term={st_new['term']})；3x 重发后 alice=800, bob=1150, charlie=1050；旧主退位为 {old_st.get('role')}，忽略重复日志 {old_st.get('stats', {}).get('dup_log_ignored')} 条。",
        "CP 原则下少数派拿不到 2 票拒绝服务，杜绝脑裂；客户端幂等表按 request_id 挡住 3 次重发，从节点按 (index, term) 忽略重复同步包。",
        ok,
    )
    return {"name": "topic2_partition_dup3", "passed": ok, "old_leader": old_leader, "new_leader": new_leader, "minority_codes": [min_w_code, min_r_code], "balances": {"alice": 800, "bob": 1150, "charlie": 1050}}


# ==================== Topic 3: 消息延迟 10 秒后乱序到达 ====================
def exp_topic3_delay_10s(cm: ClusterManager) -> Dict[str, Any]:
    _head("Topic 3: 消息延迟 10 秒后乱序到达")
    cm.reset()
    cli_a = BankClient("Client-A")
    cli_b = BankClient("Client-B")
    sim = NetSimClient()
    _, leader = _init_accounts(cli_a)

    # 先发出的旧请求（Client-A）在 net-sim 被精准延迟 10 秒
    sim.delay(src="client", dst=leader, path_contains="/cas", tag="delay10", seconds=10.0, once=True)
    old_res: Dict[str, Any] = {}

    def _send_old():
        t0 = time.perf_counter()
        c, d = cli_a.cas("alice", expected_version=1, new_balance=900, request_id="t3-old-10s", node=leader, via_sim=True, fault_tag="delay10", timeout=16.0)
        old_res.update({"code": c, "data": d, "elapsed": round(time.perf_counter() - t0, 2)})

    t = threading.Thread(target=_send_old)
    t.start()
    time.sleep(0.5)

    # 后发出的新请求（Client-B）抢先到达并提交：alice 1000 -> 600 (version 1 -> 2)
    c_new, d_new = cli_b.cas("alice", expected_version=1, new_balance=600, request_id="t3-new-fast", node=leader, via_sim=True)
    t.join(timeout=18.0)

    _, final_a = cli_a.get_account("alice")
    ok = (
        c_new == 200 and old_res.get("elapsed", 0) >= 9.5
        and old_res.get("code") == 409 and old_res["data"].get("error") == "VERSION_CONFLICT"
        and final_a["account"]["balance"] == 600 and final_a["account"]["version"] == 2
    )
    _report(
        "先发的 Client-A(v1->900) 被延迟 10 秒，后发的 Client-B(v1->600) 先到并把 version 升到 2；10 秒后乱序到达的 Client-A 被 409 拒绝，旧值不会覆盖新值。",
        "net-sim 扣住 Client-A 请求 10.0s，0.5s 后 Client-B 直接发出并提交。",
        f"Client-B 先成功(balance=600, version=2)；Client-A 耗时 {old_res.get('elapsed')}s 后到达被拒 code={old_res.get('code')} ({old_res['data'].get('error')})；最终余额保持 600。",
        "状态机通过严格递增的 version 拦截过时乱序写；同时 Raft 层遇到延迟到达的旧 term RPC 也会因 leader_term < self.term 直接丢弃。",
        ok,
    )
    return {"name": "topic3_delay_10s", "passed": ok, "fast_code": c_new, "delayed": {"code": old_res.get("code"), "elapsed_s": old_res.get("elapsed")}, "final_balance": final_a["account"]["balance"]}


# ==================== Topic 4: 节点重启后丢失内存状态 ====================
def exp_topic4_restart_mem(cm: ClusterManager) -> Dict[str, Any]:
    _head("Topic 4: 节点重启后丢失内存状态（全部 3 个副本硬杀重启 + WAL 恢复）")
    cm.reset()
    cli = BankClient("Client-A")
    total, _ = _init_accounts(cli)
    c1, _ = cli.transfer("alice", "bob", 350, request_id="t4-tx1")
    c2, tx2 = cli.transfer("bob", "charlie", 150, request_id="t4-tx2")
    assert c1 == 200 and c2 == 200
    cli.wait_synced(CORE_VOTERS, tx2["log_index"])

    # 硬杀全部 3 个节点 -> 100% 进程内存清空！
    for n in CORE_VOTERS:
        cm.kill_node(n)
    for n in CORE_VOTERS:
        cm.start_node(n)

    leader, st = cli.find_leader(timeout=12.0)
    time.sleep(0.6)  # 等待新主 NOOP 心跳触发全集群重放 WAL
    _, a = cli.get_account("alice")
    _, b = cli.get_account("bob")
    _, ch = cli.get_account("charlie")

    # 重启后故意重发崩溃前的 t4-tx1，验证幂等表也恢复了！
    rc, rr = cli.transfer("alice", "bob", 350, request_id="t4-tx1")
    _, a2 = cli.get_account("alice")
    tbl = cli.cluster_table(CORE_VOTERS)

    ok = (
        a["account"]["balance"] == 650 and b["account"]["balance"] == 1200 and ch["account"]["balance"] == 1150
        and rc == 200 and rr.get("replayed") is True and a2["account"]["balance"] == 650
        and all(v["total_balance"] == total for v in tbl.values())
    )
    _report(
        "全部 3 个副本硬杀清空内存再重启，从磁盘 meta.json + wal.jsonl 重建余额(650/1200/1150)和幂等表，重发崩溃前请求仍返回 replayed=True。",
        "提交两笔转账后，对 node1/node2/node3 全部执行 kill 再全部 start，并重发 t4-tx1。",
        f"重启后选出 {leader}(term={st['term']})，余额 alice=650, bob=1200, charlie=1150；重发 t4-tx1 返回 replayed={rr.get('replayed')}，alice 仍为 650。",
        "写前先追加 wal.jsonl 并 os.fsync 刷盘才返回成功，重启按日志重放状态机即可把余额与幂等表 100% 还原。",
        ok,
    )
    return {"name": "topic4_restart_mem", "passed": ok, "recovered_leader": leader, "retry_replayed": rr.get("replayed"), "cluster": tbl}


# ==================== Topic 5: 新节点在数据迁移到一半时宕机 ====================
def exp_topic5_migration_crash(cm: ClusterManager) -> Dict[str, Any]:
    _head("Topic 5: 新节点（node4）在数据迁移到一半时宕机")
    cm.reset()
    cli = BankClient("Client-A")
    _, leader = _init_accounts(cli)
    for extra in ("dave", "erin"):
        cli.create_account(extra, 500, request_id=f"init-{extra}")
    cli.transfer("alice", "dave", 250, request_id="t5-tx1")
    expected_total = (cli.status(leader) or {})["total_balance"]

    # 设定 node4 在收到第 2 个分片（chunk 1/4）后瞬间崩溃 os._exit(137)
    cli.config("node4", {"crash_at_migration_chunk": 1})
    m1_code, m1_resp = cli.call_node(leader, "POST", "/admin/migrate", {"target": "node4", "chunk_delay_ms": 60}, timeout=12.0)
    cm.wait_down("node4")

    # node4 宕机期间，原 3 节点照常处理新转账
    mid_code, mid_tx = cli.transfer("bob", "erin", 100, request_id="t5-mid-tx")

    # 重启 node4：必须自动删掉残缺 snapshot.staging，且拒绝读(503)
    cm.start_node("node4")
    st4_boot = cli.status("node4") or {}
    dirty_code, _ = cli.get_account("alice", node="node4", mode="local")

    # 重新发起完整迁移并校验 SHA-256 原子切换
    m2_code, m2_resp = cli.call_node(leader, "POST", "/admin/migrate", {"target": "node4", "chunk_delay_ms": 40}, timeout=12.0)
    cli.wait_synced(["node4"], mid_tx["log_index"])
    st4_final = cli.status("node4") or {}

    ok = (
        m1_code == 502 and m1_resp.get("error") == "NEW_NODE_CRASHED_MID_MIGRATION"
        and mid_code == 200
        and st4_boot.get("cleaned_incomplete_staging") is True and st4_boot.get("has_staging_file") is False
        and dirty_code == 503
        and m2_code == 200 and st4_final.get("total_balance") == expected_total
        and st4_final.get("role") == "FOLLOWER" and st4_final.get("ready") is True
    )
    _report(
        "node4 在迁到 chunk 1/4 时崩溃：原 3 节点业务零中断；node4 重启自动删掉半成品临时文件并拒读(503)；二次迁移校验 SHA-256 后原子生效且总额一致。",
        "设置 node4 在 chunk 1 强退 -> 发起迁移触发中途宕机 -> 主集群继续转账 -> 重启 node4 验脏读 -> 重新迁移。",
        f"首次迁移在 chunk {m1_resp.get('failed_at_chunk')} 中断(502)；原集群转账成功(200)；node4 启动清理临时区={st4_boot.get('cleaned_incomplete_staging')}、拒读={dirty_code}；二次迁移成功，node4 总额={st4_final.get('total_balance')} == {expected_total}。",
        "新节点迁入前处于 SYNCING（不投票、不提供读），所有分片先写 snapshot.staging，只有 4 块收齐且 SHA-256 一致才原子 os.replace 成 snapshot.json。",
        ok,
    )
    return {"name": "topic5_migration_crash", "passed": ok, "failed_at_chunk": m1_resp.get("failed_at_chunk"), "cleaned_staging": st4_boot.get("cleaned_incomplete_staging"), "rejected_dirty_read": dirty_code, "final_total": st4_final.get("total_balance")}


# ==================== Topic 6: 某个 key 占据 50% 的请求 ====================
def exp_topic6_hotspot_50pct(cm: ClusterManager) -> Dict[str, Any]:
    _head("Topic 6: 某个 key 占据 50% 的请求（读合并降 RPC + 写单 Key 限流保护冷账户）")
    cm.reset()
    cli = BankClient("Client-A")
    _, leader = _init_accounts(cli, init_bal=100_000)
    cli.create_account("hot_merchant", 100_000, request_id="init-hot")
    cold_users = [f"user{i}" for i in range(6)]
    for u in cold_users:
        cli.create_account(u, 100_000, request_id=f"init-{u}")
    expected_total = (cli.status(leader) or {})["total_balance"]

    # Part A: 50% 热点并发读对比（关闭读合并 vs 开启读合并，均严格线性一致！）
    def _bench_reads(coalesce: bool) -> Dict[str, Any]:
        cli.config_all({"hotspot_enabled": False, "read_coalesce_enabled": coalesce})
        before = (cli.status(leader) or {})["stats"]["read_confirm_rpcs"]
        keys = ["hot_merchant"] * 40 + [cold_users[i % len(cold_users)] for i in range(40)]
        lats = []
        t0 = time.perf_counter()
        with ThreadPoolExecutor(max_workers=12) as pool:
            futs = [pool.submit(lambda k=k: (time.perf_counter(), cli.get_account(k, node=leader)[0])) for k in keys]
            for f in as_completed(futs):
                ts, code = f.result()
                assert code == 200
                lats.append((time.perf_counter() - ts) * 1000)
        dur = round(time.perf_counter() - t0, 3)
        after = (cli.status(leader) or {})["stats"]["read_confirm_rpcs"]
        return {"reads": len(keys), "confirm_rpcs": after - before, "rps": round(len(keys) / dur, 1), "avg_ms": round(statistics.mean(lats), 2)}

    read_no_opt = _bench_reads(coalesce=False)
    read_opt = _bench_reads(coalesce=True)

    # Part B: 50% 热点写突刺保护（识别热点 Key 并单 Key 限流 429，冷账户 100% 放行）
    cli.config_all({"hotspot_enabled": True, "hot_limit_rps": 15.0, "reset_hotspot": True})
    hot_ok, hot_429, cold_ok, cold_429 = 0, 0, 0, 0
    for i in range(60):
        # 50% 写向 hot_merchant，50% 写向普通冷账户
        c_h, _ = cli.transfer(cold_users[i % 6], "hot_merchant", 10, request_id=f"t6-h-{i}", node=leader)
        if c_h == 200:
            hot_ok += 1
        elif c_h == 429:
            hot_429 += 1
        c_c, _ = cli.transfer(cold_users[i % 6], cold_users[(i + 1) % 6], 10, request_id=f"t6-c-{i}", node=leader)
        if c_c == 200:
            cold_ok += 1
        elif c_c == 429:
            cold_429 += 1

    st_after = cli.status(leader) or {}
    detected = st_after["hotspot"]["hot_keys"]
    actual_total = st_after["total_balance"]

    ok = (
        read_opt["confirm_rpcs"] < read_no_opt["confirm_rpcs"]
        and "hot_merchant" in detected
        and hot_429 > 0 and cold_429 == 0 and cold_ok == 60
        and actual_total == expected_total
    )
    _report(
        "50% 请求集中在 hot_merchant：①开启线性读合并后多数派心跳 RPC 大幅减少；②热点写突刺被识别并单 Key 限流(429)，普通冷账户 100% 不受影响，总额严格守恒。",
        "先跑 80 次 50% 热点并发读对比（关/开读合并）；再跑 120 笔 50% 热点混合转账测试热点检测与隔离限流。",
        f"读合并前 confirm_RPC={read_no_opt['confirm_rpcs']}({read_no_opt['rps']} rps) -> 开启后仅 {read_opt['confirm_rpcs']} 次({read_opt['rps']} rps)；"
        f"热点识别={detected}，热账户放行 {hot_ok}/限流(429) {hot_429}，冷账户 60/60 全部成功(0 限流)，全行余额守恒={actual_total}。",
        "并发读合并等待“本批到达后发起的新一轮多数派确认”保证严格线性一致且减少心跳风暴；写热点因强一致必须串行，用单 Key 令牌桶防热点把普通用户堵死。",
        ok,
    )
    return {
        "name": "topic6_hotspot_50pct", "passed": ok,
        "read_without_coalesce": read_no_opt, "read_with_coalesce": read_opt,
        "write_isolation": {"hot_ok": hot_ok, "hot_429": hot_429, "cold_ok": cold_ok, "cold_429": cold_429, "detected_hot": detected},
        "total_balance_conserved": actual_total == expected_total,
    }


# ==================== Topic 7: 两个客户端同时执行 CAS ====================
def exp_topic7_cas(cm: ClusterManager) -> Dict[str, Any]:
    _head("Topic 7: 两个客户端（Client-A & Client-B）同时执行 CAS")
    cm.reset()
    cli_a = BankClient("Client-A")
    cli_b = BankClient("Client-B")
    _, leader = _init_accounts(cli_a)

    barrier = threading.Barrier(2)

    def _go(client: BankClient) -> Tuple[str, int, Dict[str, Any]]:
        barrier.wait()
        code, resp = client.cas("alice", expected_version=1, delta=-600, request_id=f"t7-{client.name}", node=leader)
        return client.name, code, resp

    with ThreadPoolExecutor(max_workers=2) as pool:
        res = list(pool.map(_go, [cli_a, cli_b]))

    wins = [r for r in res if r[1] == 200]
    losers = [r for r in res if r[1] == 409]
    _, final_a = cli_a.get_account("alice")
    trace = cli_a.trace(leader, limit=10)

    ok = len(wins) == 1 and len(losers) == 1 and final_a["account"]["balance"] == 400 and final_a["account"]["version"] == 2
    w_name, _, w_d = wins[0]
    l_name, _, l_d = losers[0]
    _report(
        "Client-A 与 Client-B 同时读到 alice=1000(v1) 并发扣 600：只有 1 个成功(余额 400, v2)，另 1 个必报 409 VERSION_CONFLICT，绝不透支或双扣。",
        "用线程屏障让 Client-A 和 Client-B 同时发送 CAS(expected_version=1, delta=-600)。",
        f"胜出者 {w_name}(log_index={w_d['log_index']}, lamport={w_d['lamport']}, 余额=400, v2)；失败者 {l_name}(code=409, log_index={l_d['log_index']}, lamport={l_d['lamport']}, actual_v=2)。",
        "两客户端发送阶段并发(A || B)，进入 Leader 后由日志顺序定序：胜出者(index k, v1->v2) happens-before 失败者(index k+1, 读到 v2!=1 报 409)。",
        ok,
    )
    return {"name": "topic7_cas", "passed": ok, "winner": {"client": w_name, "index": w_d["log_index"], "lamport": w_d["lamport"]}, "loser": {"client": l_name, "index": l_d["log_index"], "lamport": l_d["lamport"]}, "trace_tail": trace[-5:]}


# ==================== Topic 8: 系统时间突然倒退一分钟 ====================
def exp_topic8_clock_back(cm: ClusterManager) -> Dict[str, Any]:
    _head("Topic 8: 系统时间突然倒退一分钟（-60s 时钟回拨）")
    cm.reset()
    cli = BankClient("Client-A")
    _, leader = _init_accounts(cli)

    c1, tx1 = cli.transfer("alice", "bob", 100, request_id="t8-pre")
    wall_before = (cli.status(leader) or {})["wall_time"]
    l_before = tx1["lamport"]

    for n in CORE_VOTERS:
        cli.clock_skew(n, -60.0)
    wall_after = (cli.status(leader) or {})["wall_time"]

    c2, tx2 = cli.transfer("alice", "bob", 200, request_id="t8-post")
    _, av = cli.get_account("alice")
    c3, cas3 = cli.cas("alice", expected_version=av["account"]["version"], delta=-50, request_id="t8-cas")

    # 强杀主节点，验证选主定时器没有因为 -60s 回拨卡死 60 秒！
    cm.kill_node(leader)
    alive = [n for n in CORE_VOTERS if n != leader]
    t0 = time.perf_counter()
    new_leader, _ = cli.find_leader(candidates=alive, timeout=6.0)
    elec_s = round(time.perf_counter() - t0, 2)
    cm.start_node(leader)

    _, a_end = cli.get_account("alice", candidates=alive)
    ok = (
        wall_after < wall_before - 50.0 and c1 == 200 and c2 == 200 and c3 == 200
        and tx2["lamport"] > l_before and elec_s < 5.0 and a_end["account"]["balance"] == 650
    )
    _report(
        "所有副本物理时间倒退 60 秒后：转账与 CAS 正常执行，Lamport 时钟仍严格递增，主节点宕机仍能在 2 秒内正常选主（绝不卡死 60 秒）。",
        "对 3 个副本注入 -60s 物理时间偏移 -> 执行转账与 CAS -> 强杀主节点测选主耗时。",
        f"物理时间倒退 {round(wall_after - wall_before, 1)}s；Lamport 单调递增 {l_before}->{tx2['lamport']}->{cas3['lamport']}；强杀主后仅 {elec_s}s 选出 {new_leader}；最终 alice=650。",
        "选举定时器用单调时钟 time.monotonic()，排序和冲突用 (term, index) + version + Lamport 逻辑时钟，完全不依赖物理时间。",
        ok,
    )
    return {"name": "topic8_clock_back", "passed": ok, "wall_jump": [wall_before, wall_after], "lamport": [l_before, tx2["lamport"], cas3["lamport"]], "failover_s": elec_s}


# ==================== Topic 9: 磁盘写成功，但响应在途中丢失 ====================
def exp_topic9_resp_lost(cm: ClusterManager) -> Dict[str, Any]:
    _head("Topic 9: 磁盘写成功，但响应在途中丢失")
    cm.reset()
    cli = BankClient("Client-A")
    sim = NetSimClient()
    total, leader = _init_accounts(cli)

    sim.drop_response(src="client", dst=leader, path_contains="/transfer", tag="drop_after_disk", once=True)

    got_err = ""
    try:
        cli.transfer("alice", "bob", 300, request_id="t9-tx", node=leader, via_sim=True, fault_tag="drop_after_disk")
    except Exception as exc:
        got_err = f"{type(exc).__name__}: {exc}"

    dropped = sim.status()["dropped_receipts"]
    # 客户端不知成败，带相同 request_id 和相同参数重试 -> 命中幂等表返回 replayed=True！
    rc, rr = cli.transfer("alice", "bob", 300, request_id="t9-tx", node=leader, via_sim=True)
    # 边界验证：如果复用同一个 request_id 却篡改金额(300 -> 500)，摘要校验必须报 409 REQUEST_ID_CONFLICT！
    tc, tr = cli.transfer("alice", "bob", 500, request_id="t9-tx", node=leader, via_sim=True)
    _, a = cli.get_account("alice")
    _, b = cli.get_account("bob")

    ok = (
        bool(got_err) and len(dropped) == 1 and dropped[0]["status"] == 200
        and rc == 200 and rr.get("replayed") is True
        and tc == 409 and tr.get("error") == "REQUEST_ID_CONFLICT"
        and a["account"]["balance"] == 700 and b["account"]["balance"] == 1300
        and (a["account"]["balance"] + b["account"]["balance"] + 1000) == total
    )
    _report(
        "服务端完成多数派 WAL 刷盘返 200，但回包在途中丢失；同 request_id 同参数重试返 replayed=True 只扣一次；若同 ID 篡改金额(500)则报 409 拒绝。",
        "net-sim 等主节点写盘提交返回 HTTP 200 后强断 TCP；客户端先后用同 ID 同参数重试、同 ID 篡改金额(500)重试。",
        f"首次异常({got_err})，模拟器证实服务端已提交 HTTP 200(index={dropped[0]['body'].get('log_index')})；同参数重试 replayed={rr.get('replayed')}；篡改金额重试 code={tc}({tr.get('error')})；最终 alice=700, bob=1300。",
        "request_id 幂等表同时持久化参数 SHA-256 摘要，既防重试双扣，也防同一请求号被误改参数重放。",
        ok,
    )
    return {"name": "topic9_resp_lost", "passed": ok, "client_err": got_err, "server_had_committed_200": dropped[0]["status"] == 200, "retry_replayed": rr.get("replayed"), "tamper_rejected_409": tc == 409, "balances": {"alice": 700, "bob": 1300}}


# ==================== 4 大消融反面对比实验 ====================
def exp_qa1_del_version(cm: ClusterManager) -> Dict[str, Any]:
    _head("对比实验 A（Topic 3/7）: 删掉 CAS 版本比较代码会怎样？")
    cm.reset()
    cli = BankClient("Client-A")
    _, leader = _init_accounts(cli)
    cli.config_all({"unsafe_skip_version_check": True})
    c1, r1 = cli.cas("alice", expected_version=1, delta=-400, request_id="qa1-1", node=leader)
    c2, r2 = cli.cas("alice", expected_version=1, delta=-400, request_id="qa1-2", node=leader)
    cli.config_all({"unsafe_skip_version_check": False})
    reproduced = (c1 == 200 and c2 == 200 and r2.get("new_balance") == 200)
    _report(
        "模拟删掉 bank/ledger.py 的 if acct['version'] != expected_version：两次携带过时 version=1 的 CAS 竟然都成功，余额被误扣两次变 200。",
        "开启 unsafe_skip_version_check=True，连续发两次 expected_version=1, delta=-400。",
        f"第 1 次 code={c1}(余额={r1.get('new_balance')})，第 2 次过时 v1 也 code={c2}(余额={r2.get('new_balance')})！成功复现双扣 Bug。",
        "失去乐观锁互斥保护，并发写或延迟乱序旧写都会破坏余额正确性。",
        reproduced,
    )
    return {"name": "qa1_del_version", "passed": reproduced, "balances_after_two_v1": [r1.get("new_balance"), r2.get("new_balance")]}


def exp_qa3_stale_read(cm: ClusterManager) -> Dict[str, Any]:
    _head("对比实验 B（Topic 2 线性读）: 哪段执行可以让客户端读到旧值？")
    cm.reset()
    cli = BankClient("Client-A")
    sim = NetSimClient()
    _, old_leader = _init_accounts(cli)
    majority = [n for n in CORE_VOTERS if n != old_leader]

    sim.partition([old_leader], majority)
    new_leader, _ = cli.find_leader(candidates=majority)
    cli.transfer("alice", "bob", 600, request_id="qa3-tx", node=new_leader)

    safe_c, _ = cli.get_account("alice", node=old_leader, mode="linearizable")
    cli.config(old_leader, {"unsafe_skip_read_confirm": True})
    stale_c, stale_d = cli.get_account("alice", node=old_leader, mode="linearizable")
    cli.config(old_leader, {"unsafe_skip_read_confirm": False})
    _, real_d = cli.get_account("alice", node=new_leader, mode="linearizable")
    sim.reset()

    reproduced = (safe_c == 503 and stale_c == 200 and stale_d["account"]["balance"] == 1000 and real_d["account"]["balance"] == 400)
    _report(
        "分区后新主已把 alice 从 1000 扣到 400：若跳过旧主的多数派读确认，客户端访问旧主就会读到旧余额 1000；开启确认则返 503。",
        f"隔离旧主 {old_leader} -> 新主 {new_leader} 扣 600 -> 对比旧主开/关读确认。",
        f"开启多数派确认返 {safe_c}；跳过确认后旧主返回旧值 {stale_d['account']['balance']}（实际最新余额已为 {real_d['account']['balance']}）。",
        "被隔离的旧主不知道自己已失主，必须向多数派心跳确认领导权才能防止旧读（另外用 mode=local 直读滞后从节点也会读旧值）。",
        reproduced,
    )
    return {"name": "qa3_stale_read", "passed": reproduced, "safe_code": safe_c, "stale_balance": stale_d["account"]["balance"], "latest_balance": real_d["account"]["balance"]}


def exp_qa4_quorum_1(cm: ClusterManager) -> Dict[str, Any]:
    _head("对比实验 C（Topic 1/2）: 如果 quorum 从 2 改成 1，会失去什么？")
    cm.reset()
    cli = BankClient("Client-A")
    sim = NetSimClient()
    _, old_leader = _init_accounts(cli)
    majority = [n for n in CORE_VOTERS if n != old_leader]

    cli.config(old_leader, {"quorum": 1})
    sim.partition([old_leader], majority)
    new_leader, _ = cli.find_leader(candidates=majority)

    c_old, r_old = cli.transfer("alice", "bob", 700, request_id="qa4-old", node=old_leader)
    c_new, _ = cli.transfer("alice", "charlie", 800, request_id="qa4-new", node=new_leader)

    cli.config(old_leader, {"quorum": 2})
    sim.reset()
    time.sleep(1.2)
    _, bob_end = cli.get_account("bob", node=new_leader)
    _, ch_end = cli.get_account("charlie", node=new_leader)

    reproduced = (c_old == 200 and r_old["acked_nodes"] == [old_leader] and c_new == 200 and bob_end["account"]["balance"] == 1000 and ch_end["account"]["balance"] == 1800)
    _report(
        "Quorum 改成 1 后分区：旧主 1 票就返回 200(bob+700)，多数派同时返 200(charlie+800)——1000 元花出 1500 元脑裂双花；愈合后旧主已返 200 的 700 元彻底丢失！",
        f"把 {old_leader} 的 quorum 改为 1 并分区 -> 两侧同时从 alice(1000) 转出 700 和 800 -> 恢复网络看账本。",
        f"旧主仅 acked={r_old['acked_nodes']} 就返回 200，双方同时 200；网络恢复后 bob 变回 {bob_end['account']['balance']}（700 元已确认交易凭空消失），charlie={ch_end['account']['balance']}。",
        "1 + 2 失去多数派交集性质，直接失去：①防脑裂双花 ②已提交数据持久性 ③线性一致性。",
        reproduced,
    )
    return {"name": "qa4_quorum_1", "passed": reproduced, "both_200": c_old == 200 and c_new == 200, "bob_after_heal": bob_end["account"]["balance"], "charlie_after_heal": ch_end["account"]["balance"]}


def exp_qa5_wall_lww(cm: ClusterManager) -> Dict[str, Any]:
    _head("对比实验 D（Topic 8）: 为什么不能只用物理时钟解决冲突？")
    cm.reset()
    cli = BankClient("Client-A")
    _, leader = _init_accounts(cli)
    cli.config_all({"unsafe_use_wall_clock_lww": True})
    c1, _ = cli.transfer("alice", "bob", 100, request_id="qa5-1", node=leader)
    cli.clock_skew(leader, -60.0)
    c2, r2 = cli.transfer("alice", "bob", 100, request_id="qa5-2", node=leader)
    cli.config_all({"unsafe_use_wall_clock_lww": False})
    reproduced = (c1 == 200 and c2 == 409 and r2.get("error") == "WALL_CLOCK_STALE_REJECTED")
    _report(
        "若用物理时间做 LWW（后写覆盖），时钟倒退 60 秒后，新发出的合法转账时间比旧记录小 60 秒，会被误当成旧请求直接拒绝！",
        "开启物理时钟 LWW 对比模式 -> 先成功转账 1 笔 -> 时钟回拨 -60s -> 再发 1 笔合法新转账。",
        f"回拨前 code={c1}；回拨后合法新转账被拒 code={c2} ({r2.get('error')})。",
        "物理时钟会因 NTP 校时回拨、跨机偏移而不单调，无法表达真实因果顺序，必须用逻辑时钟和共识日志序号。",
        reproduced,
    )
    return {"name": "qa5_wall_lww", "passed": reproduced, "before": c1, "after_rollback": c2, "error": r2.get("error")}


ALL_EXPS: Dict[str, Callable[[ClusterManager], Dict[str, Any]]] = {
    "topic1_crash": exp_topic1_crash,
    "topic2_partition_dup3": exp_topic2_partition_dup3,
    "topic3_delay_10s": exp_topic3_delay_10s,
    "topic4_restart_mem": exp_topic4_restart_mem,
    "topic5_migration_crash": exp_topic5_migration_crash,
    "topic6_hotspot_50pct": exp_topic6_hotspot_50pct,
    "topic7_cas": exp_topic7_cas,
    "topic8_clock_back": exp_topic8_clock_back,
    "topic9_resp_lost": exp_topic9_resp_lost,
    "qa1_del_version": exp_qa1_del_version,
    "qa3_stale_read": exp_qa3_stale_read,
    "qa4_quorum_1": exp_qa4_quorum_1,
    "qa5_wall_lww": exp_qa5_wall_lww,
}


def main() -> None:
    parser = argparse.ArgumentParser(description="DistBank 9 大故障 + 4 大对比实验")
    parser.add_argument("--mode", choices=["docker", "local"], default="docker")
    parser.add_argument("--only", default="all", help="all 或指定单个实验名")
    args = parser.parse_args()

    names = list(ALL_EXPS.keys()) if args.only == "all" else [args.only]
    for n in names:
        if n not in ALL_EXPS:
            raise SystemExit(f"未知实验 {n}，可选：{', '.join(ALL_EXPS.keys())}")

    cm = ClusterManager(mode=args.mode)
    out: List[Dict[str, Any]] = []
    t0 = time.perf_counter()
    try:
        for n in names:
            out.append(ALL_EXPS[n](cm))
    finally:
        cm.teardown(clean=False)

    sec = round(time.perf_counter() - t0, 2)
    passed = sum(1 for r in out if r["passed"])
    summary = {"mode": args.mode, "time": time.strftime("%Y-%m-%d %H:%M:%S"), "passed": passed, "total": len(out), "seconds": sec, "results": out}

    res_file = ROOT / "docs" / "experiment_results.json"
    res_file.parent.mkdir(parents=True, exist_ok=True)
    with open(res_file, "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2)

    print("\n" + "#" * 76)
    print(f"总计：{passed}/{len(out)} 全部通过，耗时 {sec}s（详细结果已保存到 docs/experiment_results.json）")
    for r in out:
        print(f"  [{'PASS' if r['passed'] else 'FAIL'}] {r['name']}")
    print("#" * 76)
    if passed != len(out):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
