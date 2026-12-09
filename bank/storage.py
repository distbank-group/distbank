"""磁盘持久化模块（预写日志 WAL + 元数据 + 迁移临时区原子切换）。

核心文件（存放在每个副本的 /data 目录）：
1. meta.json           : 保存 current_term（当前任期）和 voted_for（本任期投给了谁），防止重启后二次投票。
2. wal.jsonl           : 预写日志，每行一条 JSON 日志，每次写入后必须调用 os.fsync() 刷盘才返回确认。
3. snapshot.json       : 已校验通过的全量快照（包含所有账户余额、版本号和幂等表）。
4. snapshot.staging    : 新节点数据迁移中途的临时文件；若中途宕机，重启时直接删除，绝不暴露半成品数据。
"""

from __future__ import annotations

import hashlib
import json
import os
import threading
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple


def fsync_file(f) -> None:
    """把 Python 缓冲区和操作系统页缓存强制刷到物理磁盘。"""
    f.flush()
    os.fsync(f.fileno())


def atomic_write_json(path: Path, data: Dict[str, Any]) -> None:
    """原子写文件：先写 .tmp 并 fsync，再用 os.replace 原子替换，防止写一半断电损坏文件。"""
    tmp = path.with_suffix(path.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, sort_keys=True)
        fsync_file(f)
    os.replace(tmp, path)


def state_checksum(state: Dict[str, Any]) -> str:
    """计算账本状态的 SHA-256 校验和，保证新节点迁移的数据一字节不差。"""
    raw = json.dumps(state, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


class DiskStore:
    """管理单个副本的所有磁盘文件。"""

    def __init__(self, data_dir: str) -> None:
        self.dir = Path(data_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.meta_file = self.dir / "meta.json"
        self.wal_file = self.dir / "wal.jsonl"
        self.snap_file = self.dir / "snapshot.json"
        self.staging_file = self.dir / "snapshot.staging"
        self._lock = threading.Lock()

        # Topic 5 关键保护：如果上次迁移到一半宕机，磁盘会残留 snapshot.staging，启动时立刻清理！
        self.cleaned_incomplete_staging = False
        if self.staging_file.exists():
            self.cleaned_incomplete_staging = True
            self.staging_file.unlink(missing_ok=True)

    # ---------- 1. 元数据持久化（任期号 + 投票记录） ----------

    def load_meta(self) -> Dict[str, Any]:
        with self._lock:
            if not self.meta_file.exists():
                return {"term": 0, "voted_for": None}
            with open(self.meta_file, "r", encoding="utf-8") as f:
                return json.load(f)

    def save_meta(self, term: int, voted_for: Optional[str]) -> None:
        with self._lock:
            atomic_write_json(self.meta_file, {"term": int(term), "voted_for": voted_for})

    # ---------- 2. 预写日志 WAL（Topic 4 重启恢复的核心） ----------

    def load_wal(self) -> List[Dict[str, Any]]:
        """重启时从磁盘逐行读取 WAL；若最后一行因断电只写了一半导致 JSON 残缺，安全丢弃该残缺尾行。"""
        with self._lock:
            if not self.wal_file.exists():
                return []
            entries: List[Dict[str, Any]] = []
            with open(self.wal_file, "r", encoding="utf-8") as f:
                for line in f:
                    text = line.strip()
                    if not text:
                        continue
                    try:
                        entries.append(json.loads(text))
                    except json.JSONDecodeError:
                        # 没来得及 fsync 的半截尾行从未向客户端确认过，安全截断
                        break
            return entries

    def append_wal(self, entries: List[Dict[str, Any]]) -> None:
        """追加日志并强制 fsync 落盘。"""
        if not entries:
            return
        with self._lock:
            with open(self.wal_file, "a", encoding="utf-8") as f:
                for item in entries:
                    f.write(json.dumps(item, ensure_ascii=False) + "\n")
                fsync_file(f)

    def rewrite_wal(self, entries: List[Dict[str, Any]]) -> None:
        """发生冲突日志截断或快照安装后，原子重写整个 WAL 文件。"""
        with self._lock:
            tmp = self.wal_file.with_suffix(".jsonl.tmp")
            with open(tmp, "w", encoding="utf-8") as f:
                for item in entries:
                    f.write(json.dumps(item, ensure_ascii=False) + "\n")
                fsync_file(f)
            os.replace(tmp, self.wal_file)

    # ---------- 3. 正式快照与迁移临时区（Topic 5 核心） ----------

    def load_snapshot(self) -> Optional[Dict[str, Any]]:
        with self._lock:
            if not self.snap_file.exists():
                return None
            with open(self.snap_file, "r", encoding="utf-8") as f:
                snap = json.load(f)
            if state_checksum(snap["state"]) != snap["checksum"]:
                raise ValueError("快照文件损坏：SHA-256 校验不一致")
            return snap

    def save_snapshot(self, snap: Dict[str, Any]) -> None:
        with self._lock:
            atomic_write_json(self.snap_file, snap)

    def start_staging(self, migration_id: str, total_chunks: int) -> None:
        with self._lock:
            with open(self.staging_file, "w", encoding="utf-8") as f:
                header = {"kind": "HEADER", "migration_id": migration_id, "total_chunks": total_chunks}
                f.write(json.dumps(header, ensure_ascii=False) + "\n")
                fsync_file(f)

    def write_staging_chunk(
        self,
        migration_id: str,
        chunk_index: int,
        accounts: Dict[str, Any],
        idempotency: Dict[str, Any],
    ) -> None:
        with self._lock:
            with open(self.staging_file, "a", encoding="utf-8") as f:
                rec = {
                    "kind": "CHUNK",
                    "migration_id": migration_id,
                    "chunk_index": chunk_index,
                    "accounts": accounts,
                    "idempotency": idempotency,
                }
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
                fsync_file(f)

    def commit_staging(
        self,
        migration_id: str,
        last_index: int,
        last_term: int,
        expected_checksum: str,
    ) -> Tuple[bool, str, Optional[Dict[str, Any]]]:
        """校验分片数量与 SHA-256 一致后，原子替换为正式快照 snapshot.json。"""
        with self._lock:
            if not self.staging_file.exists():
                return False, "临时文件不存在", None

            total_chunks = None
            seen_chunks = set()
            accounts: Dict[str, Any] = {}
            idempotency: Dict[str, Any] = {}

            with open(self.staging_file, "r", encoding="utf-8") as f:
                for line in f:
                    rec = json.loads(line)
                    if rec.get("migration_id") != migration_id:
                        return False, "迁移编号不匹配", None
                    if rec["kind"] == "HEADER":
                        total_chunks = int(rec["total_chunks"])
                    elif rec["kind"] == "CHUNK":
                        seen_chunks.add(int(rec["chunk_index"]))
                        accounts.update(rec.get("accounts", {}))
                        idempotency.update(rec.get("idempotency", {}))

            if total_chunks is None or len(seen_chunks) != total_chunks:
                self.staging_file.unlink(missing_ok=True)
                return False, f"分片缺失：仅收到 {len(seen_chunks)}/{total_chunks}", None

            state = {"accounts": accounts, "idempotency": idempotency}
            actual_checksum = state_checksum(state)
            if actual_checksum != expected_checksum:
                self.staging_file.unlink(missing_ok=True)
                return False, "SHA-256 校验失败，已丢弃临时文件", None

            snap = {
                "last_index": int(last_index),
                "last_term": int(last_term),
                "state": state,
                "checksum": actual_checksum,
            }
            atomic_write_json(self.snap_file, snap)
            self.staging_file.unlink(missing_ok=True)
            return True, "快照校验通过并已原子生效", snap
