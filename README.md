# DistBank — 分布式银行余额服务

> 华南师范大学《分布式系统》课程项目 · 场景 2（银行余额服务）  
> **纯 Python 标准库（零第三方依赖） · Docker Compose 多容器集群 · 极简可读源码**

---

## 1. 系统规模与角色（一眼看清）

- **核心投票副本：3 个**（`node1:8001`、`node2:8002`、`node3:8003`），1 主（Leader）+ 2 从（Follower），多数派 `Quorum = 2`。
- **扩容迁移新副本：1 个**（`node4:8004`），仅用于“新节点数据迁移到一半宕机”实验；迁入前为 `SYNCING` 状态（不投票、不对外提供读），校验通过后原子切换上线。
- **客户端：2 个**（`Client-A`、`Client-B`），分别用于日常转账/超时重试与并发 CAS / 10 秒延迟乱序冲突演示。
- **外部实验台工具（非银行系统架构组件）**：`net-sim:9000`（网络故障模拟器，含逐包投递证据队列 `/sim/messages`）与 `web_ui.py:8760`（零依赖单页浏览器可视化实验台），仅在测试与录屏阶段使用；不配置 `NET_SIM_URL` 时 3 个副本直接点对点通信。

### 业务底线（CAP 选择 CP）
1. **总金额守恒**：金额统一按整型“分”存储，转账前后全行余额总和严格相等；
2. **禁止重复扣款与参数篡改**：每笔写请求带唯一 `request_id` 与参数 SHA-256 摘要，同 ID 同内容返回 `replayed=true`，同 ID 篡改金额/收款人返回 `409 REQUEST_ID_CONFLICT`；
3. **禁止并发超扣与旧覆盖新**：每账户维护单调递增 `version`，CAS 严格校验版本；
4. **分区时宁可拒写也不脑裂**：少数派凑不够 2 票直接返回 `503`（写请求和线性读均拒绝）。

---

## 2. 项目目录（极简结构，关键源码可直接贴 PPT）

```text
.
├── Dockerfile                          # python:3.12-slim（零 pip 依赖）
├── docker-compose.yml                  # node1~3(核心副本) + node4(迁移新副本) + net-sim(测试模拟器)
├── bank/                               # 核心源码（仅 4 个文件，逻辑直白易读）
│   ├── storage.py                      # 磁盘持久化：meta.json、wal.jsonl(os.fsync)、迁移 snapshot.staging 原子替换
│   ├── ledger.py                       # 银行账本：幂等去重、CAS 版本比较、余额守恒、热点检测与单 Key 限流
│   ├── node.py                         # 副本核心：主从同步、选主、Quorum 提交、线性读多数派确认、分片迁移
│   └── net_sim.py                      # 外部网络故障模拟器（仅实验用）
├── web_ui.py                           # 单页 Web 可视化实验台后端（:8760，兼容 docker / local 双模式）
├── web/index.html                      # 零依赖原生 HTML/JS 可视化实验台（双客户端+3+1副本卡+消息队列+故障面板）
├── demo/
│   ├── client.py                       # Client-A / Client-B 客户端与守恒检查
│   ├── cluster.py                      # Docker Compose / 本地多进程双模式控制器
│   ├── run_demo.py                     # 一键验证全部 9 大故障 + 4 大消融对比实验
│   └── record_video_demo.py            # 录屏专用分步暂停演示脚本（打印 3 副本表格 + 数据包 + 故障前后对比）
├── tests/
│   └── test_core.py                    # 核心模块单元测试（6 项）
├── docs/
│   ├── 01_同步与故障技术细节.md          # 每一步传的 JSON 字段 + 7 种半途宕机边界推演
│   ├── figures/                        # 架构拓扑、同步链路、热点压测与实机截图
│   └── experiment_results.json         # 全量 13 项实验实跑保存的真实数据
├── DistBank_汇报PPT_含视频版.pptx       # 16 页课程汇报 PPT（已内嵌 2 分 20 秒 Docker 实操视频）
└── DistBank_实操演示视频.mp4            # 真实 Docker 5 容器 6 镜头演示视频（含中文解说与字幕）
```

---

## 3. 快速运行

### 方式 A：Docker Compose 多容器集群（正式演示与录屏推荐）

```powershell
# 1. 启动 Web 可视化实验台（自动驱动 Docker 5 容器并打开浏览器 http://127.0.0.1:8760）
python web_ui.py --mode docker

# 2. 或用命令行一键跑完 9 大故障 + 4 大消融对比实验
python -m demo.run_demo --mode docker

# 3. 备选：命令行分步录屏脚本
python -m demo.record_video_demo --mode docker

# 4. 单独演练某一个实验（例如并发 CAS 或 Quorum 2->1 对比）
python -m demo.run_demo --mode docker --only topic7_cas
python -m demo.run_demo --mode docker --only qa4_quorum_1

# 5. 清理容器和磁盘卷
docker compose down -v
```

### 方式 B：本地多进程模式（不开 Docker 也能秒跑实验台与验证）

```powershell
python web_ui.py --mode local
python -m unittest discover -s tests -v
python -m demo.run_demo --mode local
```

---

## 4. 全量实测结果汇总（13/13 全部通过）

实跑输出记录于 [docs/experiment_results.json](docs/experiment_results.json)（自动化套件总耗时 **68.43s**，同时已完成 Docker 5 容器 Web 实机压测与逐包证据抓拍）：

| 实验 | 场景 | 实测结果 | 状态 |
| :--- | :--- | :--- | :---: |
| **Topic 1** | 一个副本突然宕机 | 杀从节点期间 2/3 照常转账；杀主后 `term 1→2` 自动选出新主；旧节点重启追平，总额 `3000` 守恒 | **PASS** |
| **Topic 2** | 双向分区 + 消息重复发 3 次 | 少数派读写全返 `503`；多数派选新主；转账重发 3 遍仅扣 1 次（`alice=800`）；逐包队列留证第 1/3~3/3 份送达 | **PASS** |
| **Topic 3** | 消息延迟 10 秒乱序到达 | `Client-B(v1→600)` 先成功升至 `v2`；`Client-A(v1→900)` 实测延迟 **`10.05s`** 后被 `409` 拦截 | **PASS** |
| **Topic 4** | 节点重启丢失内存状态 | 3 副本全 `kill` 清空内存重启，从 `meta.json`+`wal.jsonl` 完整恢复，重发旧请求返 `replayed=true` | **PASS** |
| **Topic 5** | 新节点迁移到一半宕机 | `node4` 在 chunk 1/4 崩溃，原集群照常服务；重启自动清理 `snapshot.staging` 并拒读 `503`；二次迁移总额 `4000` 一致 | **PASS** |
| **Topic 6** | 某 Key 占 50% 请求 | Docker 5 容器实测：并发读心跳 **`80 → 19`（降 76.2%）**、吞吐 **`78.9 → 857.9 rps`**、均耗 **`49.4 → 12.9 ms`**；写热点单 Key 限流 `429`，冷账户 100% 零限流 | **PASS** |
| **Topic 7** | 两客户端同时执行 CAS | `Client-A` 在 `index=5 (L=55)` 成功（`v2`），`Client-B` 在 `index=6 (L=65)` 返 `409`，保留完整因果链 | **PASS** |
| **Topic 8** | 系统时间倒退 1 分钟 | 物理时间回拨 `-60s` 后 Lamport 仍单调递增（`52→68→85`），杀主仅 **`1.16s`** 选出新主（不卡死 60s） | **PASS** |
| **Topic 9** | 磁盘写成功但响应丢失 | 服务端落盘返 `200` 后代理断连；同 ID 原参重试返 `replayed=true` 仅扣 1 次；同 ID 改金额返 **`409 REQUEST_ID_CONFLICT`** | **PASS** |
| **Contrast A** | 删掉 CAS 版本比较代码 | `ledger.py:186` 跳过后，两次携带过时 `v1` 均返 `200`，复现双扣 `1000 → 600 → 200` | **PASS** |
| **Contrast B** | 跳过线性读多数派确认 | `node.py:723` 跳过后，分区旧主返回旧余额 `1000`（真实最新已为 `400`）；开启确认返 `503` | **PASS** |
| **Contrast C** | Quorum 从 2 改成 1 | `node.py:628` 改 1 后，分区两侧各返 `200`（1000 元花出 1500），恢复后旧主已返 `200` 的 700 元被截断丢失 | **PASS** |
| **Contrast D** | 误用物理时钟 LWW | `ledger.py:133` 开启后，回拨 `-60s` 后新转账报 `409 WALL_CLOCK_STALE_REJECTED` 被误杀 | **PASS** |

---

## 5. 技术文档与演示资料

- 同步协议与半途宕机边界推演：[docs/01_同步与故障技术细节.md](docs/01_同步与故障技术细节.md)
- 自动化 13 项实验原始实测数据：[docs/experiment_results.json](docs/experiment_results.json)
- 课程汇报 PPT（含内嵌实机视频）：[DistBank_汇报PPT_含视频版.pptx](DistBank_汇报PPT_含视频版.pptx)
- 真实 Docker 5 容器实操演示视频：[DistBank_实操演示视频.mp4](DistBank_实操演示视频.mp4)
