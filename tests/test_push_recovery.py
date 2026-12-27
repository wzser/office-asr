"""用子进程在精确写入边界直接退出，只操作合成临时台账。"""
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

from office_asr import push
from office_asr.config import Settings

FIXTURE = json.loads((Path(__file__).parent / "fixtures/synthetic_segments.json").read_text("utf-8"))
POINT = FIXTURE["endpoint_a"]


def ledger_path(root):
    return root / "2026-12-15" / "transcripts.jsonl"


def record_for(name, root):
    record = FIXTURE["valid_short_answer"].copy()
    record["segment_id"] = name
    return push.stamp_record(record, datetime.fromisoformat(record["start_time"]),
                             datetime.fromisoformat(record["end_time"]),
                             Settings(archive_root=str(root), push_endpoint_id=POINT))


def crash_writer(directory, phase):
    root = Path(directory)
    queue = push.PushQueue(root, POINT)
    append = push.append_ledger
    enqueue = queue._upsert_item_in_tx

    if phase == "ack":
        queue.archive(ledger_path(root), record_for("crashed", root))
        original_db = queue._db

        @contextmanager
        def before_commit(write=False):
            with original_db(write) as db:
                yield db
                os._exit(77)

        with patch.object(queue, "_db", before_commit):
            queue.ack("crashed")

    def interrupt_write(path, record, *, offset):
        if phase == "before":
            os._exit(77)
        if phase == "partial":
            data = json.dumps(record, ensure_ascii=False).encode("utf-8")
            # 截在一个汉字的中间，避免把不完整 UTF-8 作为另一条 JSON 读取。
            with path.open("ab") as file:
                file.write(data[:data.index("好".encode()) + 1])
                file.flush()
                os.fsync(file.fileno())
            os._exit(77)
        append(path, record, offset=offset)
        if phase == "after":
            os._exit(77)

    def interrupt_transaction(*args, **kwargs):
        enqueue(*args, **kwargs)
        os._exit(77)

    with patch.object(push, "append_ledger", interrupt_write), \
         patch.object(queue, "_upsert_item_in_tx", interrupt_transaction):
        queue.archive(ledger_path(root), record_for("crashed", root))


class PushRecoveryTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def crash(self, root, phase):
        ledger = ledger_path(root)
        ledger.parent.mkdir(parents=True)
        ledger.write_bytes(b'{"history":true}\n')
        program = "import sys; from tests.test_push_recovery import crash_writer; crash_writer(*sys.argv[1:])"
        result = subprocess.run([sys.executable, "-B", "-c", program, str(root), phase],
                                cwd=Path(__file__).resolve().parents[1], timeout=10, check=False)
        self.assertEqual(result.returncode, 77)
        return ledger

    def test_interrupted_append_and_enqueue_resume_exactly_once(self):
        for phase in ("before", "partial", "after", "uncommitted"):
            with self.subTest(phase=phase):
                root = self.root / phase
                ledger = self.crash(root, phase)
                if phase in ("after", "uncommitted"):
                    self.assertEqual(len(ledger.read_bytes().splitlines()), 2)
                else:
                    self.assertEqual(ledger.read_bytes().count(b"\n"), 1)
                # 模拟重启，随后立即归档下一条。两次加载都不能再写入前一条。
                queue = push.PushQueue(root, POINT)
                queue.archive(ledger, record_for("later", root))
                again = push.PushQueue(root, POINT)
                rows = [json.loads(line) for line in ledger.read_bytes().splitlines()]
                self.assertEqual(rows, [{"history": True}, record_for("crashed", root),
                                        record_for("later", root)])
                self.assertEqual([item["payload"] for item in again.pending_in_order()],
                                 [push.build_payload(row) for row in rows[1:]])
                self.assertEqual(again.cursor_seq, 0)
                again.ack("crashed")
                self.assertEqual(push.PushQueue(root, POINT).next_sendable()["external_uid"], "later")
                again.ack("later")
                self.assertEqual(push.PushQueue(root, POINT).cursor_seq, 2)

    def test_mismatched_tail_is_never_overwritten_or_sent(self):
        ledger = self.crash(self.root, "before")
        with ledger.open("ab") as file:
            file.write(b'{"different":true}\n')
        before = ledger.read_bytes()
        with self.assertRaises(OSError):
            push.PushQueue(self.root, POINT)
        self.assertEqual(ledger.read_bytes(), before)
        with closing(sqlite3.connect(self.root / "push_state/queue.sqlite3")) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM items").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM writing").fetchone()[0], 1)

    def test_ack_interrupted_before_commit_resends_original_payload(self):
        ledger = self.crash(self.root, "ack")
        queue = push.PushQueue(self.root, POINT)
        row = record_for("crashed", self.root)
        self.assertEqual(queue.cursor_seq, 0)
        self.assertEqual(queue.next_sendable()["payload"], push.build_payload(row))
        self.assertFalse(queue.archive(ledger, row))
        self.assertEqual(len(ledger.read_bytes().splitlines()), 2)
        self.assertTrue(queue.ack("crashed"))
        self.assertEqual(push.PushQueue(self.root, POINT).cursor_seq, 1)

    def test_corruption_never_resets_identity_or_discards_the_queue(self):
        broken = self.root / "push_state/queue.sqlite3"
        broken.parent.mkdir()
        broken.write_bytes(b"synthetic invalid sqlite file")
        before = broken.read_bytes()
        with self.assertRaises(sqlite3.DatabaseError):
            push.PushQueue(self.root, POINT)
        self.assertEqual(broken.read_bytes(), before)

    def test_concurrent_ack_and_archive_cannot_clobber_or_duplicate(self):
        ledger = ledger_path(self.root)
        ledger.parent.mkdir()
        a, b = (push.PushQueue(self.root, POINT) for _ in range(2))
        a.archive(ledger, record_for("first", self.root))

        def archive(index):
            queue = (a, b)[index % 2]
            record = record_for(str(index), self.root)
            queue.archive(ledger, record)
            queue.enqueue(push.build_payload(record))

        with ThreadPoolExecutor(max_workers=3) as pool:
            futures = [pool.submit(archive, i) for i in range(12)]
            self.assertTrue(b.ack("first"))
            for future in futures:
                future.result(timeout=10)
        rows = [json.loads(line) for line in ledger.read_bytes().splitlines()]
        self.assertEqual(len(rows), 13)
        self.assertEqual(a.cursor_seq, 1)
        self.assertEqual([r["external_uid"] for r in a.pending_in_order()],
                         [r["segment_id"] for r in rows[1:]])
        self.assertTrue(a.enqueue(push.build_payload(rows[0])))
        self.assertEqual(len(b.pending_in_order()), 12)
        self.assertIsNone(b.item("first")["payload"])
