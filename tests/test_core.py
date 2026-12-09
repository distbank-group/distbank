"""核心模块单元测试（WAL 恢复、迁移临时区清理、幂等、CAS 版本比较、热点限流）。"""

from __future__ import annotations

import tempfile
import unittest

from bank.ledger import BankLedger, HotspotGuard
from bank.storage import DiskStore, state_checksum


class TestCoreBank(unittest.TestCase):
    def test_wal_and_meta_recovery(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            s1 = DiskStore(tmp)
            s1.save_meta(term=2, voted_for="node2")
            s1.append_wal([
                {"index": 1, "term": 1, "lamport": 1, "op": {"type": "NOOP"}},
                {"index": 2, "term": 2, "lamport": 3, "op": {"type": "CREATE", "account_id": "alice", "balance": 1000}},
            ])
            # 模拟重启后从磁盘重新打开
            s2 = DiskStore(tmp)
            self.assertEqual(s2.load_meta(), {"term": 2, "voted_for": "node2"})
            wal = s2.load_wal()
            self.assertEqual(len(wal), 2)
            self.assertEqual(wal[1]["op"]["account_id"], "alice")

    def test_incomplete_staging_cleaned_on_reboot(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            s1 = DiskStore(tmp)
            s1.start_staging("mig-1", total_chunks=4)
            s1.write_staging_chunk("mig-1", 0, {"alice": {"account_id": "alice", "balance": 500}}, {})
            self.assertTrue(s1.staging_file.exists())

            s2 = DiskStore(tmp)
            self.assertTrue(s2.cleaned_incomplete_staging)
            self.assertFalse(s2.staging_file.exists())
            self.assertIsNone(s2.load_snapshot())

    def test_staging_commit_checksum_ok(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            s = DiskStore(tmp)
            state = {
                "accounts": {
                    "alice": {"account_id": "alice", "balance": 800, "version": 2},
                    "bob": {"account_id": "bob", "balance": 1200, "version": 2},
                },
                "idempotency": {"tx1": {"ok": True}},
            }
            chk = state_checksum(state)
            s.start_staging("mig-2", total_chunks=2)
            s.write_staging_chunk("mig-2", 0, {"alice": state["accounts"]["alice"]}, {})
            s.write_staging_chunk("mig-2", 1, {"bob": state["accounts"]["bob"]}, {"tx1": {"ok": True}})
            ok, _msg, snap = s.commit_staging("mig-2", last_index=3, last_term=1, expected_checksum=chk)
            self.assertTrue(ok)
            self.assertEqual(snap["checksum"], chk)

    def test_transfer_idempotency_and_conservation(self) -> None:
        lg = BankLedger()
        lg.apply(1, 1, {"type": "CREATE", "account_id": "alice", "balance": 1000, "request_id": "c1"})
        lg.apply(2, 2, {"type": "CREATE", "account_id": "bob", "balance": 1000, "request_id": "c2"})
        r1 = lg.apply(3, 3, {"type": "TRANSFER", "from": "alice", "to": "bob", "amount": 300, "request_id": "tx-1"})
        r2 = lg.apply(4, 4, {"type": "TRANSFER", "from": "alice", "to": "bob", "amount": 300, "request_id": "tx-1"})
        # 复用同一个 request_id 却篡改金额 -> 必须返回 409 REQUEST_ID_CONFLICT！
        r3 = lg.apply(5, 5, {"type": "TRANSFER", "from": "alice", "to": "bob", "amount": 500, "request_id": "tx-1"})
        self.assertTrue(r1["ok"] and not r1["replayed"])
        self.assertTrue(r2["ok"] and r2["replayed"])
        self.assertFalse(r3["ok"])
        self.assertEqual(r3["code"], 409)
        self.assertEqual(r3["error"], "REQUEST_ID_CONFLICT")
        self.assertEqual(lg.accounts["alice"]["balance"], 700)
        self.assertEqual(lg.accounts["bob"]["balance"], 1300)
        self.assertEqual(lg.total_balance(), 2000)

    def test_cas_version_check_and_delete_bug(self) -> None:
        lg = BankLedger()
        lg.apply(1, 1, {"type": "CREATE", "account_id": "alice", "balance": 1000, "request_id": "c1"})
        ok1 = lg.apply(2, 2, {"type": "CAS", "account_id": "alice", "expected_version": 1, "delta": -600, "request_id": "cas1"})
        fail2 = lg.apply(3, 3, {"type": "CAS", "account_id": "alice", "expected_version": 1, "delta": -600, "request_id": "cas2"})
        self.assertEqual(ok1["code"], 200)
        self.assertEqual(fail2["code"], 409)
        self.assertEqual(lg.accounts["alice"]["balance"], 400)

        # 删掉版本比较后的反面后果：过时版本 v1 再次扣款成功
        lg.unsafe_skip_version_check = True
        bad3 = lg.apply(4, 4, {"type": "CAS", "account_id": "alice", "expected_version": 1, "delta": -200, "request_id": "cas3"})
        self.assertEqual(bad3["code"], 200)
        self.assertEqual(lg.accounts["alice"]["balance"], 200)

    def test_hotspot_guard_detects_50pct_key(self) -> None:
        hg = HotspotGuard(window_size=60, hot_threshold=0.30, hot_limit_rps=5.0, enabled=True)
        for i in range(25):
            hg.check_and_record("hot_merchant")
            hg.check_and_record(f"user_{i % 10}")
        info = hg.summary()
        self.assertIn("hot_merchant", info["hot_keys"])
        self.assertGreater(info["throttled_count"], 0)


if __name__ == "__main__":
    unittest.main()
