"""录屏专用分步演示脚本（专为课堂视频录制设计，清晰展示“怎么同步”+“故障怎么处理”）。

特点：
- 默认每完成一步停顿，按回车进入下一步（方便边录屏边口播，也可加 --auto 自动播放）；
- 每步清晰打印：当前 3 个副本的角色/任期/提交进度/余额，以及客户端发出的精确 JSON 数据包；
- 串联 5 个最适合放进 3 分钟演示视频的核心环节：
  1. 正常主从同步（3 副本 + 1 笔转账，直观看到 acked_nodes=[主, 从] 与全集群同步）
  2. 单副本宕机与主节点故障切换（杀从 -> 照常服务 -> 杀主 -> 重选新主 -> 追平）
  3. 并发 CAS 冲突（Client-A 和 Client-B 同微秒扣款，一成一败 409）
  4. 磁盘写成功但响应途中丢失（断连后同 request_id 重试，replayed=True 绝不双扣）
  5. 反面破坏演示：把 Quorum 从 2 改成 1，演示脑裂双花与已提交交易丢失！

用法：
  python -m demo.record_video_demo --mode docker
  python -m demo.record_video_demo --mode local --auto
"""

from __future__ import annotations

import argparse
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from .client import BankClient, CORE_VOTERS, NetSimClient
from .cluster import ClusterManager


def pause(msg: str, auto: bool) -> None:
    if auto:
        time.sleep(0.5)
    else:
        input(f"\n>>> {msg}（按回车继续...）")


def show_cluster(cli: BankClient, title: str) -> None:
    print(f"\n--- {title} ---")
    print(f"{'副本':<8} {'角色':<10} {'任期':<6} {'已提交':<8} {'alice':<8} {'bob':<8} {'总余额':<8}")
    for n in CORE_VOTERS:
        st = cli.status(n)
        if not st:
            print(f"{n:<8} {'DOWN(宕机)':<10} {'-':<6} {'-':<8} {'-':<8} {'-':<8} {'-':<8}")
        else:
            ac = st["accounts"]
            a = ac.get("alice", {}).get("balance", "-")
            b = ac.get("bob", {}).get("balance", "-")
            print(f"{n:<8} {st['role']:<10} {st['term']:<6} {st['commit_index']:<8} {str(a):<8} {str(b):<8} {st['total_balance']:<8}")


def main() -> None:
    ap = argparse.ArgumentParser(description="DistBank 录屏分步演示脚本")
    ap.add_argument("--mode", choices=["docker", "local"], default="docker")
    ap.add_argument("--auto", action="store_true", help="无需按回车自动跑完")
    args = ap.parse_args()

    cm = ClusterManager(mode=args.mode)
    cli_a = BankClient("Client-A")
    cli_b = BankClient("Client-B")
    sim = NetSimClient()

    try:
        print("=" * 72)
        print("  DistBank 分布式银行余额服务 — 录屏演示")
        print("  配置：3 个核心副本 (node1/node2/node3, Quorum=2) + 2 个客户端 (Client-A/B)")
        print("=" * 72)
        cm.reset()
        cli_a.create_account("alice", 1000, request_id="demo-init-a")
        _, r_b = cli_a.create_account("bob", 1000, request_id="demo-init-b")
        cli_a.wait_synced(CORE_VOTERS, r_b["log_index"])
        leader, _ = cli_a.find_leader()
        show_cluster(cli_a, "初始状态（3 副本已选出主节点并建户：alice=1000, bob=1000）")

        # 环节 1：正常主从同步
        pause("第 1 步：演示【正常主从同步】Client-A 转账 alice -> bob 200 元", args.auto)
        req = {"from": "alice", "to": "bob", "amount": 200, "request_id": "demo-tx-1"}
        print("Client-A 发送请求：", json.dumps(req, ensure_ascii=False))
        code, resp = cli_a.transfer("alice", "bob", 200, request_id="demo-tx-1")
        print(f"主节点返回 HTTP {code}：acked_nodes={resp['acked_nodes']}, log_index={resp['log_index']}, term={resp['term']}")
        cli_a.wait_synced(CORE_VOTERS, resp["log_index"])
        show_cluster(cli_a, "同步完成后的 3 副本账本（全部一致，总余额恒为 2000）")

        # 环节 2：主节点突然宕机 + 重选主
        pause(f"第 2 步：演示【主节点宕机】强杀当前主节点 {leader}", args.auto)
        cm.kill_node(leader)
        show_cluster(cli_a, f"强杀 {leader} 后（剩余 2 副本开始超时重选主）")
        alive = [n for n in CORE_VOTERS if n != leader]
        new_leader, st_new = cli_a.find_leader(candidates=alive)
        print(f"新主节点选出：{new_leader}（term 升为 {st_new['term']}）")
        code2, resp2 = cli_a.transfer("bob", "alice", 100, request_id="demo-tx-2", candidates=alive)
        print(f"故障期间转账 bob->alice 100：HTTP {code2}, acked={resp2['acked_nodes']}")
        cm.start_node(leader)
        cli_a.wait_synced(CORE_VOTERS, resp2["log_index"])
        show_cluster(cli_a, f"重启旧主 {leader} 并自动追平日志后（alice=900, bob=1100）")

        # 环节 3：2 个客户端并发 CAS
        pause("第 3 步：演示【2 个客户端并发 CAS】Client-A 和 Client-B 同时对 alice 扣 600", args.auto)
        _, a_now = cli_a.get_account("alice")
        v = a_now["account"]["version"]
        print(f"两客户端同时读到 alice：balance={a_now['account']['balance']}, version={v}")
        bar = threading.Barrier(2)

        def _cas(c: BankClient):
            bar.wait()
            return c.name, c.cas("alice", expected_version=v, delta=-600, request_id=f"demo-cas-{c.name}", node=new_leader)

        with ThreadPoolExecutor(max_workers=2) as pool:
            for name, (c, d) in pool.map(_cas, [cli_a, cli_b]):
                print(f"  -> {name} 返回 HTTP {c}：{d.get('error') or '成功, 新余额=' + str(d.get('new_balance')) + ', 新版本=' + str(d.get('version'))}")
        show_cluster(cli_a, "并发 CAS 结束后（仅扣一次 600，绝不透支）")

        # 环节 4：写盘成功但响应丢失 + 重试幂等
        pause("第 4 步：演示【磁盘写成功但响应丢失】+ Client-A 同 request_id 重试", args.auto)
        sim.drop_response(src="client", dst=new_leader, path_contains="/transfer", tag="video_drop", once=True)
        try:
            cli_a.transfer("bob", "alice", 200, request_id="demo-tx-drop", node=new_leader, via_sim=True, fault_tag="video_drop")
        except Exception as exc:
            print(f"Client-A 第 1 次发送遇到断连异常：{type(exc).__name__}")
        dropped = sim.status()["dropped_receipts"]
        print(f"查看模拟器审计日志：服务端其实已经落盘返回了 HTTP {dropped[0]['status']}！")
        rc, rr = cli_a.transfer("bob", "alice", 200, request_id="demo-tx-drop", node=new_leader, via_sim=True)
        print(f"Client-A 带相同 request_id='demo-tx-drop' 重试：HTTP {rc}, replayed={rr['replayed']}（命中幂等表，不重复扣款！）")
        cli_a.wait_synced(CORE_VOTERS, rr["log_index"])
        show_cluster(cli_a, "重试幂等验证后（alice=500, bob=900，仅扣 1 次 200）")

        # 环节 5：反面对比 — Quorum 从 2 改为 1
        pause("第 5 步：演示【反面实验】把 Quorum 从 2 改成 1 后发生网络分区会怎样", args.auto)
        cur_leader, _ = cli_a.find_leader()
        others = [n for n in CORE_VOTERS if n != cur_leader]
        cli_a.config(cur_leader, {"quorum": 1})
        sim.partition([cur_leader], others)
        maj_leader, _ = cli_a.find_leader(candidates=others)
        print(f"已隔离旧主 [{cur_leader}](quorum=1) 与多数派 {others}(新主 {maj_leader})")
        c_old, r_old = cli_a.transfer("alice", "bob", 400, request_id="demo-q1-old", node=cur_leader)
        c_new, _ = cli_a.transfer("alice", "bob", 400, request_id="demo-q1-new", node=maj_leader)
        print(f"  旧主侧返 HTTP {c_old} (acked={r_old['acked_nodes']}) | 多数派侧返 HTTP {c_new} -> alice 只有 500 却两头各转出 400！")
        cli_a.config(cur_leader, {"quorum": 2})
        sim.reset()
        time.sleep(1.2)
        show_cluster(cli_a, "网络恢复后：旧主已返 200 的那笔 400 被截断丢失！（这就是 Quorum 不能改 1 的原因）")
        print("\n录屏演示全部完成！")
    finally:
        cm.teardown(clean=False)


if __name__ == "__main__":
    main()
