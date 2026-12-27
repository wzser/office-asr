"""UM-REQ-073：单一权威 schema_version=2 历史补推、纯人声代表样片与 R4 全量回归单测。"""
import base64
import contextlib
import hashlib
import io
import json
import os
import shutil
import sqlite3
import struct
import tempfile
import threading
import time
import types
import unittest
from contextlib import closing, redirect_stdout
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from pathlib import Path
from unittest.mock import Mock, patch

from office_asr import cli
from office_asr import push as push_mod
from office_asr.config import Settings
from office_asr.push import (
    ORIGIN_BACKFILL,
    ORIGIN_REALTIME,
    PRIORITY_BACKFILL,
    PRIORITY_REALTIME,
    PushQueue,
    Pusher,
    _MAX_HARD_WIRE_BYTES,
    _MAX_WIRE_BYTES,
    _partition_samples_by_wire_budget,
    _payload_fingerprint,
    build_payload,
    compute_legacy_segment_id,
    normalize_legacy_record,
    parse_retry_after,
    push_target_key,
    read_push_diagnostics,
    read_queue_status,
    receipt_matches,
    redact_uid,
    stamp_record,
)
from office_asr.samples import (
    MAX_SAMPLE_BYTES,
    OGG_MAGIC,
    SAMPLE_VALIDATOR_VERSION,
    _quote_for_clip_window,
    compute_intervals_sha256,
    extract_speaker_samples_ex,
    normalize_audio_key,
    pick_speaker_span,
    probe_ogg_opus_duration_ms,
    resolve_safe_audio_path,
)
from tests.test_push import FIXTURE, IsolatedReceiver

EP_A = FIXTURE["endpoint_a"]
EP_B = FIXTURE["endpoint_b"]
TOKEN = FIXTURE["token"]


def _build_ogg_page(body, granule, serial, seq, header_type=0):
    segs = []
    remaining = len(body)
    while remaining >= 255:
        segs.append(255)
        remaining -= 255
    segs.append(remaining)
    header = struct.pack(
        "<4sBBQIIIB",
        OGG_MAGIC, 0, header_type, granule, serial, seq, 0, len(segs),
    )
    return header + bytes(segs) + body


def _make_valid_ogg_opus(duration_ms=4000, size=2048, seed=b"a", pre_skip=312, serial=12345):
    opus_head = struct.pack("<8sBBHIhB", b"OpusHead", 1, 1, pre_skip, 48000, 0, 0)
    opus_tags = struct.pack("<8sI", b"OpusTags", 0) + struct.pack("<I", 0)
    p0 = _build_ogg_page(opus_head, 0, serial, 0, header_type=0x02)
    p1 = _build_ogg_page(opus_tags, 0, serial, 1, header_type=0x00)
    target_body = max(64, size - len(p0) - len(p1) - 64)
    chunk_size = 32768
    pages = [p0, p1]
    remaining = target_body
    seq = 2
    total_granules = int(round(duration_ms * 48.0))
    while remaining > 0:
        sz = min(chunk_size, remaining)
        remaining -= sz
        is_last = remaining == 0
        pkt = (seed * ((sz // len(seed)) + 1))[:sz]
        granule = pre_skip + total_granules if is_last else pre_skip + max(1, total_granules // 2)
        pages.append(_build_ogg_page(pkt, granule, serial, seq, header_type=(0x04 if is_last else 0x00)))
        seq += 1
    return b"".join(pages)


def _make_header_only_ogg_opus(serial=99):
    opus_head = struct.pack("<8sBBHIhB", b"OpusHead", 1, 1, 312, 48000, 0, 0)
    opus_tags = struct.pack("<8sI", b"OpusTags", 0) + struct.pack("<I", 0)
    return (
        _build_ogg_page(opus_head, 0, serial, 0, header_type=0x02)
        + _build_ogg_page(opus_tags, 0, serial, 1, header_type=0x04)
    )


def _legacy_sample_row(
    start_time="2026-12-15T10:00:00.000",
    end_time="2026-12-15T10:00:04.000",
    duration_sec=4.0,
    audio_file="",
    full_text="你好，测试历史补推",
    utterances=None,
    room_id="office",
):
    if utterances is None:
        utterances = [{"speaker": "spk_0", "start_ms": 100, "end_ms": 3800, "text": full_text}]
    return {
        "room_id": room_id,
        "start_time": start_time,
        "end_time": end_time,
        "duration_sec": duration_sec,
        "audio_file": audio_file,
        "full_text": full_text,
        "utterances": utterances,
    }


def _create_e9ea1ab_baseline_db(root: Path, ep=EP_A):
    """构造与 origin/main (e9ea1ab) 逐列一致的 7 列旧 items 基线库。"""
    db_path = root / "push_state" / "queue.sqlite3"
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(db_path)) as db:
        db.executescript("""
            CREATE TABLE points (
                endpoint_id TEXT PRIMARY KEY, replay_namespace TEXT NOT NULL, targets TEXT DEFAULT '[]',
                send_after_ms INTEGER, halted INTEGER DEFAULT 0);
            CREATE TABLE items (
                endpoint_id TEXT NOT NULL, seq INTEGER NOT NULL, external_uid TEXT NOT NULL, payload TEXT,
                fingerprint TEXT NOT NULL, status TEXT NOT NULL, reason TEXT DEFAULT '',
                PRIMARY KEY(endpoint_id, seq), UNIQUE(endpoint_id, external_uid));
            CREATE INDEX pending ON items(endpoint_id, status, seq);
            CREATE INDEX gaps ON items(endpoint_id, seq) WHERE status != 'acked';
            CREATE TABLE writing (
                slot INTEGER PRIMARY KEY CHECK(slot=1), ledger TEXT, pos INTEGER, record TEXT);
        """)
        pl1 = json.dumps({
            "external_uid": "legacy_u1", "endpoint_id": ep,
            "start_time": "2026-12-15T09:00:00.000+08:00", "end_time": "2026-12-15T09:00:04.000+08:00",
            "start_ms": 1797296400000, "end_ms": 1797296404000, "duration_sec": 4.0,
            "full_text": "基线已确认", "utterances": [], "room_id": "office",
        }, ensure_ascii=False, sort_keys=True)
        pl2 = json.dumps({
            "external_uid": "legacy_u2", "endpoint_id": ep,
            "start_time": "2026-12-15T09:01:00.000+08:00", "end_time": "2026-12-15T09:01:04.000+08:00",
            "start_ms": 1797296460000, "end_ms": 1797296464000, "duration_sec": 4.0,
            "full_text": "基线待发", "utterances": [], "room_id": "office",
        }, ensure_ascii=False, sort_keys=True)
        db.execute("INSERT INTO points VALUES (?, '11111111111141118111111111111111', '[]', NULL, 0)", (ep,))
        db.execute("INSERT INTO items VALUES (?, 1, 'legacy_u1', NULL, ?, 'acked', '')",
                   (ep, hashlib.sha256(pl1.encode("utf-8")).hexdigest()))
        db.execute("INSERT INTO items VALUES (?, 2, 'legacy_u2', ?, ?, 'pending', '')",
                   (ep, pl2, hashlib.sha256(pl2.encode("utf-8")).hexdigest()))
        db.commit()
    return db_path


class CoreBackfillAndSamplesTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.audio_dir = self.root / "2026-12-15" / "audio"
        self.audio_dir.mkdir(parents=True, exist_ok=True)
        self.receiver = IsolatedReceiver(TOKEN)
        self.addCleanup(self.receiver.close)
        self.push_url = self.receiver.url.replace("/push", "/um11/local-audio-archive/push/" + EP_A)
        self.settings = Settings(
            archive_root=str(self.root),
            push_url=self.push_url,
            push_token=TOKEN,
            push_endpoint_id=EP_A,
            push_timeout_sec=2.0,
            push_retry_sec=2.0,
            backfill_interval_sec=0.0,
        )

    def tearDown(self):
        self.tmp.cleanup()

    def test_legacy_normalization_timezone_dst_and_raw_speaker_fidelity(self):
        # 无时区偏移的 naive ISO 附加 Asia/Shanghai (+08:00)，绝不误当 UTC
        row = _legacy_sample_row(
            start_time="2026-12-15T17:57:26.225377",
            end_time="2026-12-15T17:57:40.624703",
            duration_sec=12.45,
            full_text="你好世界",
        )
        n1, _ = normalize_legacy_record(row, EP_A, tz_name="Asia/Shanghai")
        n2, _ = normalize_legacy_record(row, EP_A, tz_name="Asia/Shanghai")
        self.assertEqual(n1["segment_id"], n2["segment_id"])
        self.assertEqual(len(n1["segment_id"]), 32)
        self.assertTrue(n1["start_time"].endswith("+08:00"))
        self.assertEqual(n1["timezone"], "Asia/Shanghai")

        # 已带显式时区偏移的时间戳保留原偏移不随 TZ 改写
        aware = _legacy_sample_row(
            start_time="2026-12-15T09:57:26.000+00:00",
            end_time="2026-12-15T09:57:30.000+00:00",
        )
        na, _ = normalize_legacy_record(aware, EP_A, tz_name="Asia/Shanghai")
        self.assertTrue(na["start_time"].endswith("+00:00"))

        # 缺 end_ms 但有有效 end_time 时独立解析 end_time（不误用 duration_sec 覆盖）
        only_start_ms = {
            "room_id": "office", "start_time": "2026-12-15T10:00:00.000+08:00",
            "end_time": "2026-12-15T10:00:09.000+08:00", "start_ms": 1797300000000,
            "duration_sec": 3.0, "full_text": "独立结束时间", "utterances": [],
        }
        ne, _ = normalize_legacy_record(only_start_ms, EP_A)
        self.assertEqual(ne["end_ms"] - ne["start_ms"], 9000)

        # 夏令时回拨模糊 naive 时间：唯一解可消歧，双解仍模糊则返回 None（绝不猜测）
        ambig_still = _legacy_sample_row(
            start_time="2026-11-01T01:30:00.000",
            end_time="2026-11-01T01:30:10.000",
            duration_sec=10.0,
        )
        self.assertIsNone(normalize_legacy_record(ambig_still, EP_A, tz_name="America/New_York")[0])
        ambig_unique = _legacy_sample_row(
            start_time="2026-11-01T01:59:55.000",
            end_time="2026-11-01T01:00:05.000",
            duration_sec=10.0,
        )
        nd, _ = normalize_legacy_record(ambig_unique, EP_A, tz_name="America/New_York")
        self.assertIsNotNone(nd)
        self.assertEqual(nd["end_ms"] - nd["start_ms"], 10000)

        # L6：已盖戳原稿保留原始说话人标识（" A "），并拒绝浮点句子时间戳 0.5
        stamped = {
            "segment_id": "a" * 32, "endpoint_id": EP_A, "room_id": " office ",
            "start_time": "2026-12-15T10:00:00.000+08:00",
            "end_time": "2026-12-15T10:00:05.123+08:00",
            "start_ms": 1797300000000, "end_ms": 1797300005123,
            "duration_sec": 5.123, "full_text": "你好",
            "utterances": [{"speaker": " A ", "start_ms": 0, "end_ms": 5123, "text": " 你好 "}],
        }
        ns, _ = normalize_legacy_record(stamped, EP_A)
        self.assertEqual(ns["utterances"][0]["speaker"], " A ")
        self.assertEqual(ns["utterances"][0]["text"], " 你好 ")
        self.assertEqual(ns["room_id"], " office ")
        bad_float_ms = dict(stamped, utterances=[{"speaker": " A ", "start_ms": 0.5, "end_ms": 4800.5, "text": "x"}])
        nb, _ = normalize_legacy_record(bad_float_ms, EP_A)
        self.assertIsNone(nb)

    def test_streaming_single_pass_ctime_ns_half_line_and_bad_lines(self):
        ledger = self.root / "2026-12-15" / "transcripts.jsonl"
        rows = [
            _legacy_sample_row(
                start_time="2026-12-15T10:%02d:%02d.000" % (i // 60, i % 60),
                end_time="2026-12-15T10:%02d:%02d.000" % ((i + 1) // 60, (i + 1) % 60),
                full_text="流式第%d条" % i,
            )
            for i in range(120)
        ]
        # 夹杂空行、损坏行、1400 层嵌套 JSON、孤立代理码位路径、末尾未换行半行
        nested = "[" * 1400 + "1" + "]" * 1400 + "\n"
        bad_path_row = json.dumps(_legacy_sample_row(
            start_time="2026-12-15T10:50:00.000", end_time="2026-12-15T10:50:04.000",
            audio_file="/data/\ud800bad.opus", full_text="坏路径保留正文",
        ), ensure_ascii=True) + "\n"
        half_line = json.dumps(_legacy_sample_row(
            start_time="2026-12-15T10:55:00.000", end_time="2026-12-15T10:55:04.000",
            full_text="半行补齐后入队",
        ), ensure_ascii=False)

        content = (
            "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows)
            + "\n{broken\n"
            + nested
            + bad_path_row
            + half_line
        )
        ledger.write_text(content, encoding="utf-8")

        p = Pusher(self.settings)
        self.assertFalse(hasattr(push_mod, "_compute_prefix_sig"))
        open_calls = []
        orig_open = Path.open

        def count_open(self_path, *args, **kwargs):
            if Path(self_path).resolve() == ledger.resolve():
                open_calls.append(1)
            return orig_open(self_path, *args, **kwargs)

        with patch.object(Path, "open", count_open):
            self.assertEqual(p.scan_backfill_once(), 121)
        self.assertEqual(len(open_calls), 1)

        # 未改再扫：0 字节重读
        self.assertEqual(p.scan_backfill_once(), 0)

        # 补齐半行换行符 -> 只新增这 1 条
        with ledger.open("a", encoding="utf-8") as f:
            f.write("\n")
        self.assertEqual(p.scan_backfill_once(), 1)

        # L1：模拟同 inode、同 size、同 mtime_ns 但 ctime_ns 变化 -> 不走快跳，重扫发现等长改写！
        raw = bytearray(ledger.read_bytes())
        old_b = "流式第1条".encode("utf-8")
        new_b = "流式第X条".encode("utf-8")
        idx = raw.find(old_b)
        self.assertGreater(idx, 0)
        self.assertEqual(len(old_b), len(new_b))
        raw[idx:idx + len(old_b)] = new_b
        st_before = ledger.stat()
        ledger.write_bytes(bytes(raw))
        os.utime(ledger, ns=(st_before.st_atime_ns, st_before.st_mtime_ns))
        # 若文件系统 ctime_ns 未推进则显式在 progress 中模拟不同 ctime_ns 验证判定
        url_key = push_target_key(self.push_url)
        with p.queue._db(write=True) as db:
            db.execute(
                "UPDATE backfill_progress SET file_ctime_ns=file_ctime_ns-1 WHERE push_url_key=? AND endpoint_id=?",
                (url_key, EP_A),
            )
        self.assertEqual(p.scan_backfill_once(), 1)

    def test_ogg_opus_probe_crosstalk_subtraction_and_quote_intersection(self):
        # 拒 4 字节假头、空头、标称 4s 实为 20s、链式流与截断流
        fake = self.audio_dir / "fake.opus"
        fake.write_bytes(b"OggS")
        self.assertIsNone(probe_ogg_opus_duration_ms(fake, require_complete_single_stream=True))
        hdr_only = self.audio_dir / "hdr.opus"
        hdr_only.write_bytes(_make_header_only_ogg_opus())
        self.assertIsNone(probe_ogg_opus_duration_ms(hdr_only, require_complete_single_stream=True))
        real20 = self.audio_dir / "real20.opus"
        real20.write_bytes(_make_valid_ogg_opus(20000, size=3000))
        self.assertAlmostEqual(probe_ogg_opus_duration_ms(real20, require_complete_single_stream=True), 20000, delta=10)
        chained = _make_valid_ogg_opus(3000, serial=1) + _make_valid_ogg_opus(3000, serial=2)
        self.assertIsNone(probe_ogg_opus_duration_ms(chained, require_complete_single_stream=True))
        valid = _make_valid_ogg_opus(4000, size=3000)
        self.assertIsNone(probe_ogg_opus_duration_ms(valid[:-20], require_complete_single_stream=True))

        # 路径遍历拒绝
        self.assertIsNone(resolve_safe_audio_path("../escape.opus", self.root))
        self.assertIsNone(resolve_safe_audio_path("/data/../escape.opus", self.root))

        # 重叠发言扣除异人时间并集，150ms 缓冲不跨界
        utts = [
            {"speaker": "spk_0", "start_ms": 0, "end_ms": 4000, "text": "整段"},
            {"speaker": "spk_1", "start_ms": 2000, "end_ms": 5000, "text": ""},
        ]
        span = pick_speaker_span(utts, "spk_0", seg_duration_ms=5000)
        self.assertIsNotNone(span)
        self.assertLessEqual(span["end_ms"], 2000)

        # J7：quote_text 严格按最终裁剪窗口与 utterances 时间交集选取
        pl_q = {
            "utterances": [
                {"speaker": " A ", "start_ms": 0, "end_ms": 500, "text": "first"},
                {"speaker": " A ", "start_ms": 2000, "end_ms": 5000, "text": "second"},
            ]
        }
        self.assertEqual(_quote_for_clip_window(pl_q, " A ", 1900, 5100), "second")
        self.assertEqual(_quote_for_clip_window(pl_q, " A ", 6000, 7000), "")

    def test_retry_after_huge_digits_and_wire_4mib_downgrade(self):
        self.assertEqual(parse_retry_after("9" * 1000), 120.0)
        future = datetime.now(timezone.utc) + timedelta(seconds=15)
        self.assertGreater(parse_retry_after(format_datetime(future, usegmt=True)), 5.0)

        # 精确 4,194,303 B 纯文字合法发送；降级 400 持久化并受节流控制
        p = Pusher(Settings(**{**vars(self.settings), "backfill_interval_sec": 0.3}))
        opus = self.audio_dir / "wire.opus"
        opus.write_bytes(_make_valid_ogg_opus(4000, size=3000))
        row = _legacy_sample_row(duration_sec=4.0, audio_file=str(opus), full_text="带片降级")
        norm, af = normalize_legacy_record(row, EP_A)
        p.queue.enqueue_backfill_batch(
            push_target_key(self.push_url),
            [(build_payload(norm), _payload_fingerprint(build_payload(norm)), af,
              json.dumps(row["utterances"], ensure_ascii=False))],
        )
        with patch("requests.Session.post", return_value=Mock(status_code=400, headers={})):
            self.assertTrue(p.pump_once())
        self.assertGreater(p._next_backfill_at, time.monotonic() + 0.1)
        p._next_backfill_at = 0.0
        self.receiver.status_code = 503
        self.assertFalse(p.pump_once())
        self.assertNotIn("speaker_samples", self.receiver.attempts[-1])
        p._endpoint_backoff_until = 0.0
        p._next_backfill_at = 0.0
        self.receiver.status_code = 200
        self.assertTrue(p.pump_once())
        self.assertNotIn("speaker_samples", self.receiver.attempts[-1])

        # 4,194,303 B 纯文字直接发出
        rt = dict(FIXTURE["valid_short_answer"])
        stamp_record(rt, datetime.fromisoformat(rt["start_time"]),
                     datetime.fromisoformat(rt["end_time"]), self.settings, endpoint_id=EP_A)
        pl = build_payload(rt)
        base_len = len(json.dumps(pl, ensure_ascii=False).encode("utf-8"))
        pl["full_text"] += "a" * (4194303 - base_len)
        p.queue.enqueue(pl)
        sent_lens = []

        def ok_big(url, data, headers, timeout, allow_redirects, **kwargs):
            sent_lens.append(len(data))
            r = Mock(status_code=200, headers={})
            r.json.return_value = {"endpoint_id": EP_A, "external_uid": pl["external_uid"], "inserted": 1}
            return r

        with patch("requests.Session.post", side_effect=ok_big):
            self.assertTrue(p.pump_once())
        self.assertEqual(sent_lens, [4194303])


class R4ArchitectureAndRegressionTest(unittest.TestCase):
    """覆盖 R4 Codex 终审全部 K1–K13 与 L1–L6 的真实闭环回归单测。"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.audio_dir = self.root / "2026-12-15" / "audio"
        self.audio_dir.mkdir(parents=True, exist_ok=True)
        self.receiver = IsolatedReceiver(TOKEN)
        self.addCleanup(self.receiver.close)
        self.push_url = self.receiver.url.replace("/push", "/um11/local-audio-archive/push/" + EP_A)
        self.settings = Settings(
            archive_root=str(self.root),
            push_url=self.push_url,
            push_token=TOKEN,
            push_endpoint_id=EP_A,
            push_timeout_sec=2.0,
            push_retry_sec=2.0,
            backfill_interval_sec=0.0,
        )

    def tearDown(self):
        self.tmp.cleanup()

    def test_k13_e9ea1ab_baseline_upgrade_30_concurrent_dual_threads(self):
        base = self.root / "e9ea1ab_base"
        _create_e9ea1ab_baseline_db(base, EP_A)
        for trial in range(30):
            copy_root = self.root / ("race_%d" % trial)
            shutil.copytree(base, copy_root)
            s = Settings(**{**vars(self.settings), "archive_root": str(copy_root)})
            barrier = threading.Barrier(2)
            errors = []
            results = []

            def worker():
                try:
                    barrier.wait()
                    p = Pusher(s)
                    results.append(p.queue.pending_count())
                except BaseException as e:
                    errors.append(e)

            t1 = threading.Thread(target=worker)
            t2 = threading.Thread(target=worker)
            t1.start()
            t2.start()
            t1.join(timeout=5.0)
            t2.join(timeout=5.0)
            self.assertEqual(errors, [], "trial %d failed: %r" % (trial, errors))
            self.assertEqual(results, [1, 1])
            q = PushQueue(copy_root, EP_A, push_url=self.push_url)
            self.assertEqual(q.item("legacy_u1")["status"], "acked")
            self.assertEqual(q.item("legacy_u2")["status"], "pending")
            self.assertEqual(q.item("legacy_u2")["push_url_key"], push_target_key(self.push_url))

    def test_k3_k6_l5_strict_cross_url_isolation_and_unified_dedup(self):
        rec_b = IsolatedReceiver(TOKEN)
        self.addCleanup(rec_b.close)
        url_a = self.push_url
        url_b = rec_b.url.replace("/push", "/um11/local-audio-archive/push/" + EP_A)
        p_a = Pusher(self.settings)
        p_b = Pusher(Settings(**{**vars(self.settings), "push_url": url_b}))

        # URL A 实时归档 1 条 -> URL B 诊断 pending=0、pump_once()=None，绝不误消费 A 的任务！
        ledger = self.root / "2026-12-15" / "transcripts.jsonl"
        ledger.parent.mkdir(parents=True, exist_ok=True)
        rt = dict(FIXTURE["valid_short_answer"], full_text="A专属实时稿")
        self.assertTrue(p_a.archive_record(
            ledger, rt, datetime.fromisoformat(rt["start_time"]), datetime.fromisoformat(rt["end_time"])
        ))
        self.assertEqual(read_queue_status(self.root, EP_A, push_url=url_a)["pending"], 1)
        self.assertEqual(read_queue_status(self.root, EP_A, push_url=url_b)["pending"], 0)
        self.assertIsNone(p_b.pump_once())
        self.assertEqual(rec_b.records, [])

        # URL B 独立扫描并推送该台账 -> A/B 各自拥有独立记录互不吞掉
        self.assertEqual(p_b.scan_backfill_once(), 1)
        self.assertTrue(p_b.pump_once())
        self.assertTrue(p_a.pump_once())
        self.assertEqual([r["full_text"] for r in rec_b.records], ["A专属实时稿"])
        self.assertEqual([r["full_text"] for r in self.receiver.records], ["A专属实时稿"])

        # K6：先历史入队再 archive_record 同号同稿 -> 原位升优为 priority=0，零双行！
        row = _legacy_sample_row(
            start_time="2026-12-15T12:00:00.000", end_time="2026-12-15T12:00:04.000",
            full_text="先历史后实时",
        )
        norm, _ = normalize_legacy_record(row, EP_A)
        ledger2 = self.root / "2026-12-16" / "transcripts.jsonl"
        ledger2.parent.mkdir(parents=True, exist_ok=True)
        ledger2.write_text(json.dumps(row, ensure_ascii=False) + "\n", encoding="utf-8")
        self.assertEqual(p_a.scan_backfill_once(), 1)
        self.assertEqual(p_a.queue.item(norm["segment_id"])["priority"], PRIORITY_BACKFILL)
        p_a.queue.enqueue(build_payload(norm), priority=PRIORITY_REALTIME)
        self.assertEqual(p_a.queue.pending_count(), 1)
        self.assertEqual(p_a.queue.item(norm["segment_id"])["priority"], PRIORITY_REALTIME)

        # 同号异稿冲突拒绝覆盖
        conflict = dict(build_payload(norm), full_text="篡改后的正文")
        self.assertFalse(p_a.queue.enqueue(conflict, priority=PRIORITY_REALTIME))
        self.assertEqual(p_a.queue.item(norm["segment_id"])["payload"]["full_text"], "先历史后实时")

    def test_k4_k5_exclusive_lease_blocks_duplicate_post_and_stale_writes(self):
        url_key = push_target_key(self.push_url)
        opus = self.audio_dir / "lease.opus"
        opus.write_bytes(_make_valid_ogg_opus(4000, size=3000))
        row = _legacy_sample_row(duration_sec=4.0, audio_file=str(opus), full_text="排他租约")
        norm, af = normalize_legacy_record(row, EP_A)
        pl = build_payload(norm)
        uid = pl["external_uid"]
        raw_spk = json.dumps(row["utterances"], ensure_ascii=False)

        p1 = Pusher(self.settings)
        p2 = Pusher(self.settings)
        p1.queue.enqueue(pl, audio_file=af, raw_speakers_json=raw_spk)

        # p1 领取排他租约后，在 TTL 到期内 p2 绝不可重复领取！
        c1 = p1.queue.claim_next_sendable(url_key=url_key, lease_ttl=30.0)
        self.assertIsNotNone(c1)
        self.assertIsNone(p2.queue.claim_next_sendable(url_key=url_key, lease_ttl=30.0))

        # 模拟 p1 租约过期，p2 接管并完成 ACK
        with p1.queue._db(write=True) as db:
            db.execute("UPDATE items SET lease_until=? WHERE external_uid=?", (time.time() - 1.0, uid))
        c2 = p2.queue.claim_next_sendable(url_key=url_key, lease_ttl=30.0)
        self.assertIsNotNone(c2)
        self.assertGreater(c2["lease_version"], c1["lease_version"])
        self.assertFalse(p1.queue.verify_item_lease(url_key, uid, c1["lease_version"]))
        self.assertIsNone(p1.queue.stage_and_get_sample(
            url_key, uid, "spk_0", "direct", opus.read_bytes(), 4000, "q", pl["start_time"],
            source="items", lease_version=c1["lease_version"], require_owner=True,
        ))
        # p1 迟到畸形回执与 ACK 全部零写入
        self.assertEqual(p1.queue.record_item_receipt_failure_atomic(url_key, uid, c1["lease_version"]), (0, False, 0.0))
        acked2, _ = p2.queue.commit_ack_atomic(
            url_key, uid, lease_version=c2["lease_version"], require_owner=True
        )
        self.assertTrue(acked2)
        with p1.queue._db() as db:
            rf = db.execute("SELECT COUNT(*) FROM receipt_failures").fetchone()[0]
        self.assertEqual(rf, 0)

        # sample_backfill 同样执行排他租约与零写入保护
        p1.queue.enqueue_sample_backfill(
            url_key, pl, af, ["spk_0"], fingerprint=_payload_fingerprint(pl), raw_speakers_json=raw_spk
        )
        s1 = p1.queue.claim_next_sample_backfill(url_key, lease_ttl=30.0)
        self.assertIsNotNone(s1)
        self.assertIsNone(p2.queue.claim_next_sample_backfill(url_key, lease_ttl=30.0))
        with p1.queue._db(write=True) as db:
            db.execute("UPDATE sample_backfill SET lease_until=? WHERE external_uid=?", (time.time() - 1.0, uid))
        s2 = p2.queue.claim_next_sample_backfill(url_key, lease_ttl=30.0)
        self.assertIsNotNone(s2)
        self.assertFalse(p1.queue.commit_zero_samples_atomic(
            url_key, uid, ["spk_0"], s1["lease_version"], unavailable_speakers={"spk_0"}
        ))
        ok2, _ = p2.queue.commit_sample_backfill_atomic(
            url_key, uid, ["spk_0"],
            [{"speaker": "spk_0", "segment_id": uid, "sample_sha256": "a" * 64, "duration_ms": 4000}],
            {"spk_0": 1}, {"spk_0"}, 1, lease_version=s2["lease_version"], require_owner=True,
        )
        self.assertTrue(ok2)

    def test_k7_realtime_missing_raw_speakers_refuses_audio(self):
        opus = self.audio_dir / "k7.opus"
        opus.write_bytes(_make_valid_ogg_opus(4000, size=3000))
        row = _legacy_sample_row(duration_sec=4.0, audio_file=str(opus), full_text="缺少原始区间证据")
        norm, af = normalize_legacy_record(row, EP_A)
        p = Pusher(self.settings)
        # 实时任务且无 raw_speakers、无台账 -> 必须禁用音频仅发纯文字！
        p.queue.enqueue(build_payload(norm), priority=PRIORITY_REALTIME, audio_file=af, raw_speakers_json="")
        self.assertTrue(p.pump_once())
        self.assertNotIn("speaker_samples", self.receiver.attempts[-1])

    def test_k8_single_sample_over_4mib_terminated_immediately(self):
        pl = {
            "external_uid": "k8_uid", "endpoint_id": EP_A,
            "start_time": "2026-12-15T10:00:00.000+08:00",
            "end_time": "2026-12-15T10:00:04.000+08:00",
            "start_ms": 1797300000000, "end_ms": 1797300004000, "duration_sec": 4.0,
            "full_text": "", "utterances": [{"speaker": "spk_0", "start_ms": 0, "end_ms": 4000, "text": "x"}],
            "room_id": "office",
        }
        base_len = len(json.dumps(pl, ensure_ascii=False).encode("utf-8"))
        pl["full_text"] = "a" * (4194303 - base_len)
        big_sample = {
            "speaker": "spk_0", "segment_id": "k8_uid", "sample_sha256": "c" * 64,
            "duration_ms": 4000, "mime_type": "audio/ogg",
            "audio_base64": base64.b64encode(_make_valid_ogg_opus(4000, size=2000)).decode("ascii"),
            "quote_text": "x", "occurred_at": pl["start_time"],
        }
        kept, _, too_large, deferred = _partition_samples_by_wire_budget(pl, [big_sample], _MAX_HARD_WIRE_BYTES)
        self.assertEqual(kept, [])
        self.assertEqual(len(too_large), 1)
        self.assertEqual(deferred, [])

        # 端到端验证：sample_backfill 遇永久超限单条样片立刻终结 unavailable 并清理暂存
        opus = self.audio_dir / "k8.opus"
        raw = _make_valid_ogg_opus(4000, size=2000)
        opus.write_bytes(raw)
        url_key = push_target_key(self.push_url)
        p = Pusher(self.settings)
        p.queue.enqueue(pl, raw_speakers_json=json.dumps(pl["utterances"]))
        p.queue.ack("k8_uid")
        p.queue.enqueue_sample_backfill(
            url_key, pl, str(opus), ["spk_0"], fingerprint=_payload_fingerprint(pl),
            raw_speakers_json=json.dumps(pl["utterances"]),
        )
        p.queue.stage_sample(url_key, "k8_uid", "spk_0", "direct", raw, 4000, "x", pl["start_time"])
        self.assertTrue(p.pump_once())
        self.assertEqual(p.queue.load_staged_samples(url_key, "k8_uid"), {})
        with p.queue._db() as db:
            st = db.execute("SELECT status FROM sample_backfill_speakers WHERE external_uid='k8_uid'").fetchone()[0]
        self.assertEqual(st, "unavailable")

    def test_k9_missing_ffmpeg_releases_queued_slots_and_zero_sample_counts_attempts(self):
        url_key = push_target_key(self.push_url)
        p = Pusher(self.settings)
        ledger = self.root / "2026-12-15" / "transcripts.jsonl"
        rows = []
        for i in range(3):
            lf = self.audio_dir / ("long_%d.opus" % i)
            lf.write_bytes(_make_valid_ogg_opus(20000, size=3000))
            r = _legacy_sample_row(
                start_time="2026-12-15T13:0%d:00.000" % i, end_time="2026-12-15T13:0%d:20.000" % i,
                duration_sec=20.0, audio_file=str(lf), full_text="长%d" % i,
                utterances=[{"speaker": "spk_k9", "start_ms": 0, "end_ms": 20000, "text": "长"}],
            )
            rows.append(r)
        sf = self.audio_dir / "short_k9.opus"
        sf.write_bytes(_make_valid_ogg_opus(6000, size=3000))
        short_r = _legacy_sample_row(
            start_time="2026-12-15T13:10:00.000", end_time="2026-12-15T13:10:06.000",
            duration_sec=6.0, audio_file=str(sf), full_text="短可直读",
            utterances=[{"speaker": "spk_k9", "start_ms": 0, "end_ms": 6000, "text": "短"}],
        )
        rows.append(short_r)
        ledger.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")
        # 全部标记 acked，并先在“有 ffmpeg”时将 3 个长文件排入活跃队列
        for r in rows:
            n, _ = normalize_legacy_record(r, EP_A)
            p.queue.enqueue(build_payload(n))
            p.queue.ack(n["segment_id"])
        with patch("office_asr.push.resolve_ffmpeg", return_value="/usr/bin/ffmpeg"):
            self.assertEqual(p.scan_sample_backfill_once(), 3)
        # 现在 ffmpeg 突然缺失：3 个 needs_ffmpeg=1 旧候选自动释放名额，第 4 个短单人片立即扫描并发送！
        with patch("office_asr.push.resolve_ffmpeg", return_value=None):
            self.assertEqual(p.scan_sample_backfill_once(), 1)
            self.assertTrue(p.pump_once())
        self.assertEqual(self.receiver.attempts[-1]["full_text"], "短可直读")

        # 零样片准备持续临时失败同样递增 attempts 并在超限后转 no_progress 释放队列
        with patch("office_asr.push.resolve_ffmpeg", return_value="/usr/bin/ffmpeg"), \
             patch("office_asr.samples.resolve_ffmpeg", return_value=None):
            for _ in range(5):
                with p.queue._db(write=True) as db:
                    db.execute("UPDATE sample_backfill_speakers SET next_retry_at=0 WHERE status='pending'")
                p.pump_once()
        with p.queue._db() as db:
            st = db.execute(
                "SELECT status, attempts FROM sample_backfill_speakers WHERE external_uid=?",
                (normalize_legacy_record(rows[0], EP_A)[0]["segment_id"],),
            ).fetchone()
        self.assertEqual(st[0], "no_progress")
        self.assertEqual(st[1], 5)

    def test_k10_strict_samples_stored_attribution_counterexamples(self):
        url_key = push_target_key(self.push_url)
        q = PushQueue(self.root, EP_A, push_url=self.push_url)

        def _prep(uid, spks, init_counts):
            pl = {
                "external_uid": uid, "endpoint_id": EP_A,
                "start_time": "2026-12-15T10:00:00.000+08:00",
                "end_time": "2026-12-15T10:00:03.000+08:00",
                "start_ms": 1797300000000, "end_ms": 1797300003000,
                "duration_sec": 3.0, "full_text": uid, "utterances": [], "room_id": "office",
            }
            q.enqueue(pl)
            samples = [{"speaker": s, "segment_id": uid, "sample_sha256": hashlib.sha256((uid + s).encode()).hexdigest(), "duration_ms": 3000} for s in spks]
            with q._db(write=True) as db:
                for s, c in init_counts.items():
                    db.execute(
                        "INSERT OR REPLACE INTO speaker_sample_state VALUES (?,?,?,?,?,?,0,?)",
                        (url_key, EP_A, s, c, 0, c, int(time.time())),
                    )
            return samples

        # 反例 1 & 2：samples_stored=0 -> 绝不登记任何新哈希，库存仍校准
        s1 = _prep("k10_1", ["c1"], {"c1": 2})
        q.commit_ack_atomic(url_key, "k10_1", s1, {"c1": 1}, {"c1"}, 0)
        s2 = _prep("k10_2", ["c2"], {"c2": 0})
        q.commit_ack_atomic(url_key, "k10_2", s2, {"c2": 1}, {"c2"}, 0)
        # 反例 3：A/B 基线 0，回 A=1, B=1, samples_stored=1 -> 无法唯一归因，零新哈希
        s3 = _prep("k10_3", ["a3", "b3"], {"a3": 0, "b3": 0})
        q.commit_ack_atomic(url_key, "k10_3", s3, {"a3": 1, "b3": 1}, {"a3", "b3"}, 1)
        # 反例 4：部分字段 {a4:0} 缺 samples_stored -> b4 不冒认旧服务端成功
        s4 = _prep("k10_4", ["a4", "b4"], {"a4": 0, "b4": 0})
        q.commit_ack_atomic(url_key, "k10_4", s4, {"a4": 0}, {"a4", "b4"}, None)
        # 正例：a5 基线 0、b5 基线 1，回 a5=1, b5=1, samples_stored=1 -> 仅登记 a5
        s5 = _prep("k10_5", ["a5", "b5"], {"a5": 0, "b5": 1})
        q.commit_ack_atomic(url_key, "k10_5", s5, {"a5": 1, "b5": 1}, {"a5", "b5"}, 1)
        # 纯旧服务端：两个统计字段都缺失 -> 正常本地累加
        s6 = _prep("k10_6", ["old6"], {})
        q.commit_ack_atomic(url_key, "k10_6", s6, None, {"old6"}, None)

        with q._db() as db:
            up = {r[0] for r in db.execute("SELECT speaker_id FROM speaker_sample_uploads").fetchall()}
        self.assertEqual(up, {"a5", "old6"})
        self.assertEqual(q.speaker_sample_counts(url_key, ["c1", "c2"]), {"c1": 1, "c2": 1})

    def test_l3_realtime_malformed_receipt_isolated_in_real_loop(self):
        p = Pusher(self.settings)
        bad = dict(FIXTURE["valid_short_answer"], segment_id="bad_rt", full_text="实时畸形")
        stamp_record(bad, datetime.fromisoformat(bad["start_time"]),
                     datetime.fromisoformat(bad["end_time"]), self.settings, endpoint_id=EP_A)
        p.enqueue_record(bad)
        self.receiver.response_body = {
            "endpoint_id": EP_A, "external_uid": "bad_rt", "inserted": 1,
            "samples_stored": 0, "speaker_sample_counts": {"spk_0": 4},
        }
        t = threading.Thread(target=p._loop, daemon=True)
        t.start()
        try:
            deadline = time.monotonic() + 2.0
            while not self.receiver.attempts and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertEqual(p._endpoint_backoff_until, 0.0)
            time.sleep(0.05)
            self.receiver.response_body = None
            good = dict(FIXTURE["valid_dialogue"], segment_id="good_rt", full_text="正常实时秒发")
            stamp_record(good, datetime.fromisoformat(good["start_time"]),
                         datetime.fromisoformat(good["end_time"]), self.settings, endpoint_id=EP_A)
            t0 = time.monotonic()
            p.enqueue_record(good)
            deadline = time.monotonic() + 0.8
            while not self.receiver.records and time.monotonic() < deadline:
                time.sleep(0.01)
            elapsed = time.monotonic() - t0
            self.assertEqual([r["full_text"] for r in self.receiver.records], ["正常实时秒发"])
            self.assertLess(elapsed, 0.5)
        finally:
            p.stop_event.set()
            p.wake.set()
            t.join(timeout=2.0)

        # 重启后 bad_rt 的 next_retry_at 仍然持久化生效
        p2 = Pusher(self.settings)
        self.assertGreater(p2.queue.item("bad_rt")["next_retry_at"], time.time())

    def test_l4_doctor_invalid_port_and_l6_raw_speaker_roundtrip_and_indexes(self):
        # L4：非法端口不崩溃 doctor，且继续输出只读队列诊断
        s = Settings(
            archive_root=str(self.root),
            endpoint="http://127.0.0.1:bogus/transcribe?k=TOPSECRET",
            push_url="", push_token="",
        )
        buf = io.StringIO()
        with patch("office_asr.cli._settings", return_value=(s, None)), \
             patch("office_asr.transcribe.pick_compute_device", return_value="cpu"), \
             redirect_stdout(buf):
            rc = cli.cmd_doctor(types.SimpleNamespace(probe_push=False))
        out = buf.getvalue()
        self.assertEqual(rc, 1)
        self.assertIn("无效端点配置", out)
        self.assertIn("文字稿推送", out)
        self.assertNotIn("TOPSECRET", out)

        # L6：说话人标识 " A " 在 utterances、speaker_samples 与回执计数中保持原样一致
        opus = self.audio_dir / "l6.opus"
        opus.write_bytes(_make_valid_ogg_opus(4000, size=3000))
        utts = [{"speaker": " A ", "start_ms": 100, "end_ms": 3800, "text": "原键"}]
        pl = {
            "external_uid": "l6_uid", "endpoint_id": EP_A,
            "start_time": "2026-12-15T10:00:00.000+08:00",
            "end_time": "2026-12-15T10:00:04.000+08:00",
            "start_ms": 1797300000000, "end_ms": 1797300004000, "duration_sec": 4.0,
            "full_text": "原键", "utterances": utts, "room_id": "office",
        }
        p = Pusher(self.settings)
        url_key = push_target_key(self.push_url)
        p.queue.enqueue(pl, audio_file=str(opus), raw_speakers_json=json.dumps(utts))
        self.receiver.response_body = {
            "endpoint_id": EP_A, "external_uid": "l6_uid", "inserted": 1,
            "samples_stored": 1, "speaker_sample_counts": {" A ": 1},
        }
        self.assertTrue(p.pump_once())
        self.assertEqual(self.receiver.attempts[-1]["speaker_samples"][0]["speaker"], " A ")
        self.assertEqual(p.queue.speaker_sample_counts(url_key, [" A "]), {" A ": 1})

        # 覆盖索引断言
        with p.queue._db() as db:
            plan1 = " ".join(r[3] for r in db.execute(
                "EXPLAIN QUERY PLAN SELECT speaker_id, external_uid FROM speaker_sample_uploads "
                "WHERE push_url_key=? AND endpoint_id=? AND external_uid IN ('a','b')",
                (url_key, EP_A),
            ).fetchall())
            plan2 = " ".join(r[3] for r in db.execute(
                "EXPLAIN QUERY PLAN SELECT speaker_id, external_uid FROM sample_backfill_speakers "
                "WHERE push_url_key=? AND endpoint_id=? AND external_uid IN ('u1','u2')",
                (url_key, EP_A),
            ).fetchall())
        self.assertIn("idx_sample_uploads_lookup", plan1)
        self.assertIn("idx_sbs_uid_cover", plan2)

    def test_h15_deeply_nested_json_skipped_safely(self):
        nested = "[" * 1400 + "1" + "]" * 1400 + "\n"
        good = json.dumps(_legacy_sample_row(full_text="嵌套后好行"), ensure_ascii=False) + "\n"
        ledger = self.root / "2026-12-15" / "transcripts.jsonl"
        ledger.write_text(nested + good, encoding="utf-8")
        p = Pusher(self.settings)
        self.assertEqual(p.scan_backfill_once(), 1)


class R5BoundaryRegressionTest(unittest.TestCase):
    """覆盖 R5 Codex 复审全部 M1–M11 与 N1–N13 的精准边界回归单测。"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.audio_dir = self.root / "2026-12-15" / "audio"
        self.audio_dir.mkdir(parents=True, exist_ok=True)
        self.receiver = IsolatedReceiver(TOKEN)
        self.addCleanup(self.receiver.close)
        self.push_url = self.receiver.url.replace("/push", "/um11/local-audio-archive/push/" + EP_A)
        self.settings = Settings(
            archive_root=str(self.root),
            push_url=self.push_url,
            push_token=TOKEN,
            push_endpoint_id=EP_A,
            push_timeout_sec=2.0,
            push_retry_sec=2.0,
            backfill_interval_sec=0.0,
        )

    def tearDown(self):
        self.tmp.cleanup()

    def test_m1_m5_multi_endpoint_upgrade_and_seq_collision_bind(self):
        # 真实 e9ea1ab 双接入点库：先开 EP_A 绝不能把 EP_B 的存量绑给 EP_A 的 URL！
        db_path = _create_e9ea1ab_baseline_db(self.root, EP_A)
        with closing(sqlite3.connect(db_path)) as db:
            db.execute("INSERT INTO points VALUES (?, '22222222222242228222222222222222', '[]', NULL, 0)", (EP_B,))
            db.execute("INSERT INTO items VALUES (?, 1, 'b_pending', '{}', 'fpb1', 'pending', '')", (EP_B,))
            db.execute("INSERT INTO items VALUES (?, 2, 'b_acked', NULL, 'fpb2', 'acked', '')", (EP_B,))
            db.execute("INSERT INTO items VALUES (?, 3, 'b_review', '{}', 'fpb3', 'pending_review', '待核')", (EP_B,))
            db.commit()

        url_a = self.push_url
        url_b = self.receiver.url.replace("/push", "/um11/local-audio-archive/push/" + EP_B)
        qa = PushQueue(self.root, EP_A, push_url=url_a)
        self.assertEqual(qa.pending_count(), 1)
        # EP_B 存量仍未绑定（push_url_key=''），绝未误绑给 url_a！
        with qa._db() as db:
            b_keys = {r[0] for r in db.execute("SELECT push_url_key FROM items WHERE endpoint_id=?", (EP_B,)).fetchall()}
        self.assertEqual(b_keys, {""})

        # M5：EP_B 已绑定目标先占 seq=1，再打开绑定 EP_B 存量时为不同 UID 重新分配 seq，零孤儿空键行！
        qb = PushQueue(self.root, EP_B, push_url=url_b)
        self.assertEqual(qb.item("b_pending")["status"], "pending")
        self.assertEqual(qb.item("b_acked")["status"], "acked")
        self.assertEqual(qb.item("b_review")["status"], "pending_review")
        with qb._db() as db:
            left = db.execute("SELECT COUNT(*) FROM items WHERE push_url_key=''").fetchone()[0]
        self.assertEqual(left, 0)

        # 再测纯 seq=1 碰撞
        qa.enqueue({
            "external_uid": "bound_1", "endpoint_id": EP_A,
            "start_time": "2026-12-15T10:00:00.000+08:00", "end_time": "2026-12-15T10:00:04.000+08:00",
            "start_ms": 1797300000000, "end_ms": 1797300004000, "duration_sec": 4.0,
            "full_text": "已绑定", "utterances": [], "room_id": "office",
        })
        with qa._db(write=True) as db:
            db.execute(
                "INSERT INTO items(push_url_key, endpoint_id, seq, external_uid, payload, fingerprint, status) "
                "VALUES ('', ?, 1, 'unbound_collision', '{}', 'fpc', 'pending')",
                (EP_A,),
            )
        qa2 = PushQueue(self.root, EP_A, push_url=url_a)
        with qa2._db() as db:
            left_a = db.execute("SELECT COUNT(*) FROM items WHERE push_url_key='' AND endpoint_id=?", (EP_A,)).fetchone()[0]
        self.assertEqual(left_a, 0)
        self.assertEqual(qa2.item("unbound_collision")["status"], "pending")
        self.assertEqual(read_queue_status(self.root, EP_A, push_url=url_a)["pending"],
                         read_push_diagnostics(self.root, EP_A, push_url=url_a)["pending"])

    def test_m2_cross_endpoint_writing_recovery_preserves_original_record(self):
        ledger = self.root / "2026-12-15" / "transcripts.jsonl"
        rec = dict(FIXTURE["valid_short_answer"], segment_id="m2_orig", full_text="原点断点")
        stamp_record(rec, datetime.fromisoformat(rec["start_time"]),
                     datetime.fromisoformat(rec["end_time"]), self.settings, endpoint_id=EP_A)
        qa = PushQueue(self.root, EP_A, push_url=self.push_url)
        with qa._db(write=True) as db:
            rec_w = dict(rec, _push_url_key=push_target_key(self.push_url))
            db.execute("INSERT INTO writing VALUES (1, ?, 0, ?)",
                       ("2026-12-15/transcripts.jsonl", json.dumps(rec_w, ensure_ascii=False)))
        # 先由异点 EP_B 打开恢复 -> 必须按原点 EP_A 与原 URL 键入队，绝不丢记录！
        PushQueue(self.root, EP_B, push_url=self.receiver.url.replace("/push", "/um11/local-audio-archive/push/" + EP_B))
        self.assertIsNotNone(qa.item("m2_orig"))
        self.assertEqual(qa.item("m2_orig")["priority"], PRIORITY_REALTIME)
        with qa._db() as db:
            self.assertIsNone(db.execute("SELECT 1 FROM writing").fetchone())

    def test_m3_n4_foreign_endpoint_skipped_and_stamped_uid_preserved_verbatim(self):
        ledger = self.root / "2026-12-15" / "transcripts.jsonl"
        foreign = _legacy_sample_row(full_text="异点记录")
        foreign["endpoint_id"] = EP_B
        padded = {
            "segment_id": " seq_pad ", "endpoint_id": EP_A, "room_id": "office",
            "start_time": "2026-12-15T10:00:00.000+08:00", "end_time": "2026-12-15T10:00:04.000+08:00",
            "start_ms": 1797300000000, "end_ms": 1797300004000, "duration_sec": 4.0,
            "full_text": "保留空格段号", "utterances": [],
        }
        ledger.write_text(json.dumps(foreign, ensure_ascii=False) + "\n" + json.dumps(padded, ensure_ascii=False) + "\n", encoding="utf-8")
        p = Pusher(self.settings)
        self.assertEqual(p.scan_backfill_once(), 1)
        self.assertIsNotNone(p.queue.item(" seq_pad "))
        self.assertIsNone(p.queue.item("seq_pad"))

    def test_m4_no_url_multi_target_rejected_and_active_lease_blocks_unleased_ack(self):
        rec_b = IsolatedReceiver(TOKEN)
        self.addCleanup(rec_b.close)
        url_a = self.push_url
        url_b = rec_b.url.replace("/push", "/um11/local-audio-archive/push/" + EP_A)
        qa = PushQueue(self.root, EP_A, push_url=url_a)
        qb = PushQueue(self.root, EP_A, push_url=url_b)
        pl = {
            "external_uid": "m4_uid", "endpoint_id": EP_A,
            "start_time": "2026-12-15T10:00:00.000+08:00", "end_time": "2026-12-15T10:00:04.000+08:00",
            "start_ms": 1797300000000, "end_ms": 1797300004000, "duration_sec": 4.0,
            "full_text": "多目标", "utterances": [], "room_id": "office",
        }
        qa.enqueue(pl)
        qb.enqueue(pl)
        q_none = PushQueue(self.root, EP_A)
        with self.assertRaises(ValueError):
            q_none.next_sendable()
        with self.assertRaises(ValueError):
            q_none.ack("m4_uid")
        # 活跃租约不可被无版本兼容 ack/mark_pending_review 覆盖
        c = qa.claim_next_sendable(lease_ttl=30.0)
        self.assertIsNotNone(c)
        self.assertFalse(qa.ack("m4_uid"))
        self.assertFalse(qa.mark_pending_review("m4_uid", "越权"))

    def test_m6_m7_n8_target_isolated_halt_backoff_dynamic_ttl_and_expired_zero_writes(self):
        rec_b = IsolatedReceiver(TOKEN)
        self.addCleanup(rec_b.close)
        url_a = self.push_url
        url_b = rec_b.url.replace("/push", "/um11/local-audio-archive/push/" + EP_A)
        s_a = Settings(**{**vars(self.settings), "push_timeout_sec": 120.0})
        s_b = Settings(**{**vars(self.settings), "push_url": url_b})
        pa = Pusher(s_a)
        pb = Pusher(s_b)
        # M7：动态租期必须覆盖 push_timeout_sec=120
        self.assertGreater(pa._lease_ttl(is_backfill=False), 120.0)
        self.assertGreater(pa._lease_ttl(is_backfill=True), 120.0)

        row_a = _legacy_sample_row(full_text="A鉴权失败")
        row_b = _legacy_sample_row(start_time="2026-12-15T10:05:00.000", end_time="2026-12-15T10:05:04.000", full_text="B正常发送")
        pa.queue.enqueue(build_payload(normalize_legacy_record(row_a, EP_A)[0]))
        pb.queue.enqueue(build_payload(normalize_legacy_record(row_b, EP_A)[0]))
        # M6：A 返回 401 -> A 暂停，B 绝不被暂停且正常发出！
        self.receiver.status_code = 401
        self.assertFalse(pa.pump_once())
        self.assertTrue(pa.queue.halted)
        self.assertFalse(pb.queue.halted)
        self.assertTrue(pb.pump_once())
        self.assertEqual([r["full_text"] for r in rec_b.records], ["B正常发送"])

        # N8：A 恢复后返回 429 Retry-After=80 -> 同库新实例也被冷却抑制，B 不受影响
        pa.queue.set_halted(False)
        self.receiver.status_code = 429
        self.receiver.response_headers = {"Retry-After": "80"}
        self.assertFalse(pa.pump_once())
        pa_new = Pusher(s_a)
        self.assertIsNone(pa_new.pump_once())

        # M7：已过期但尚未被他人接管的租约严禁写入 staging / ACK / halted！
        pa_new.queue.set_halted(False)
        with pa_new.queue._db(write=True) as db:
            db.execute("UPDATE target_state SET backoff_until=0")
        c = pa_new.queue.claim_next_sendable(lease_ttl=30.0)
        uid = c["external_uid"]
        uk = push_target_key(url_a)
        with pa_new.queue._db(write=True) as db:
            db.execute("UPDATE items SET lease_until=? WHERE external_uid=?", (time.time() - 1.0, uid))
        self.assertFalse(pa_new.queue.set_target_halted_atomic(uk, uid, c["lease_version"]))
        self.assertFalse(pa_new.queue.halted)
        self.assertIsNone(pa_new.queue.stage_and_get_sample(
            uk, uid, "spk_0", "direct", _make_valid_ogg_opus(3000), 3000, "q", c["payload"]["start_time"],
            source="items", lease_version=c["lease_version"], require_owner=True,
        ))
        acked, _ = pa_new.queue.commit_ack_atomic(
            uk, uid, lease_version=c["lease_version"], require_owner=True
        )
        self.assertFalse(acked)

    def test_m8_n1_untrusted_filtered_empty_or_mismatched_raw_speakers_blocked(self):
        opus = self.audio_dir / "m8.opus"
        opus.write_bytes(_make_valid_ogg_opus(6000, size=3000))
        row = _legacy_sample_row(
            duration_sec=6.0, audio_file=str(opus), full_text="有空文本异人",
            utterances=[
                {"speaker": "spk_0", "start_ms": 0, "end_ms": 3000, "text": "有空文本异人"},
                {"speaker": "spk_1", "start_ms": 2000, "end_ms": 5000, "text": ""},
            ],
        )
        # ① normalize_legacy_record 过滤后产物重入 enqueue_record 不得被当作可信原始证据！
        norm, af = normalize_legacy_record(row, EP_A)
        norm["audio_file"] = af
        p = Pusher(self.settings)
        self.assertTrue(p.enqueue_record(norm))
        self.assertTrue(p.pump_once())
        self.assertNotIn("speaker_samples", self.receiver.attempts[-1])

        # ② raw_speakers=[] 与缺时间戳单人句必须拒直读拒裁剪
        pl = build_payload(norm)
        for bad_raw in ([], [{"speaker": "spk_0", "start_ms": None, "end_ms": None}]):
            samples, _, _, unavail = extract_speaker_samples_ex(pl, str(opus), self.root, ["spk_0"], raw_speakers=bad_raw)
            self.assertEqual(samples, [])
            self.assertIn("spk_0", unavail)

        # ③ N1：6s 单人直读若 utterances 全在 [7000, 8000]（与 [0, 6000) 无交集），放弃样片！
        pl_out = {
            "external_uid": "n1_uid", "start_time": "2026-12-15T10:00:00+08:00",
            "full_text": "out", "utterances": [{"speaker": "spk_0", "start_ms": 7000, "end_ms": 8000, "text": "out"}],
        }
        samples_n1, _, _, unavail_n1 = extract_speaker_samples_ex(
            pl_out, str(opus), self.root, ["spk_0"], raw_speakers=pl_out["utterances"]
        )
        self.assertEqual(samples_n1, [])
        self.assertIn("spk_0", unavail_n1)

    def test_m9_attach_exception_counts_attempts_and_terminates(self):
        opus = self.audio_dir / "m9.opus"
        opus.write_bytes(_make_valid_ogg_opus(4000, size=3000))
        row = _legacy_sample_row(duration_sec=4.0, audio_file=str(opus), full_text="准备异常")
        norm, af = normalize_legacy_record(row, EP_A)
        pl = build_payload(norm)
        url_key = push_target_key(self.push_url)
        p = Pusher(self.settings)
        p.queue.enqueue(pl)
        p.queue.ack(pl["external_uid"])
        p.queue.enqueue_sample_backfill(
            url_key, pl, af, ["spk_0"], raw_speakers_json=json.dumps(row["utterances"]), needs_ffmpeg=False
        )
        with patch.object(p.queue, "load_staged_samples", side_effect=sqlite3.OperationalError("boom")):
            for _ in range(5):
                with p.queue._db(write=True) as db:
                    db.execute("UPDATE sample_backfill_speakers SET next_retry_at=0 WHERE status='pending'")
                p.pump_once()
        with p.queue._db() as db:
            st, att = db.execute(
                "SELECT status, attempts FROM sample_backfill_speakers WHERE external_uid=?",
                (pl["external_uid"],),
            ).fetchone()
        self.assertEqual((st, att), ("no_progress", 5))

    def test_m10_n6_leased_realtime_never_spins_backfill_and_bad_item_skips_to_good(self):
        url_key = push_target_key(self.push_url)
        pa = Pusher(self.settings)
        pb = Pusher(self.settings)
        rt = dict(FIXTURE["valid_short_answer"], segment_id="m10_rt", full_text="A占租中")
        stamp_record(rt, datetime.fromisoformat(rt["start_time"]),
                     datetime.fromisoformat(rt["end_time"]), self.settings, endpoint_id=EP_A)
        bf_row = _legacy_sample_row(full_text="历史不被空转")
        nb, _ = normalize_legacy_record(bf_row, EP_A)
        pa.queue.enqueue(build_payload(rt), priority=PRIORITY_REALTIME)
        pa.queue.enqueue(build_payload(nb), priority=PRIORITY_BACKFILL)
        # M10：A 占用实时租约，B 的 has_realtime_pending 必须为 False，历史稿正常发送不空转！
        self.assertIsNotNone(pa.queue.claim_next_sendable(max_priority=PRIORITY_REALTIME, lease_ttl=30.0))
        self.assertFalse(pb.queue.has_realtime_pending(url_key=url_key))
        self.assertTrue(pb.pump_once())
        self.assertEqual([r["full_text"] for r in self.receiver.records], ["历史不被空转"])

        # N6：队列预先排好 bad 与 good，真实 _loop 遇 bad 畸形回执后不等 2s 立即发 good！
        self.receiver.records.clear()
        pa2 = Pusher(Settings(**{**vars(self.settings), "archive_root": str(self.root / "n6")}))
        bad = dict(FIXTURE["valid_short_answer"], segment_id="n6_bad", full_text="坏回执")
        good = dict(FIXTURE["valid_dialogue"], segment_id="n6_good", full_text="好稿秒发")
        stamp_record(bad, datetime.fromisoformat(bad["start_time"]),
                     datetime.fromisoformat(bad["end_time"]), self.settings, endpoint_id=EP_A)
        stamp_record(good, datetime.fromisoformat(good["start_time"]),
                     datetime.fromisoformat(good["end_time"]), self.settings, endpoint_id=EP_A)
        pa2.enqueue_record(bad)
        pa2.enqueue_record(good)

        def dyn_post(url, data, headers, timeout, allow_redirects, **kwargs):
            parsed = json.loads(data.decode("utf-8"))
            r = Mock(status_code=200, headers={})
            if parsed["external_uid"] == "n6_bad":
                r.json.return_value = {"endpoint_id": EP_A, "external_uid": "n6_bad", "inserted": 1, "speaker_sample_counts": {"spk_0": 4}}
            else:
                r.json.return_value = {"endpoint_id": EP_A, "external_uid": "n6_good", "inserted": 1}
                self.receiver.records.append(parsed)
            return r

        t = threading.Thread(target=pa2._loop, daemon=True)
        t0 = time.monotonic()
        with patch("requests.Session.post", side_effect=dyn_post):
            t.start()
            deadline = time.monotonic() + 0.8
            while not self.receiver.records and time.monotonic() < deadline:
                time.sleep(0.01)
            elapsed = time.monotonic() - t0
            pa2.stop_event.set()
            pa2.wake.set()
            t.join(timeout=2.0)
        self.assertEqual([r["full_text"] for r in self.receiver.records], ["好稿秒发"])
        self.assertLess(elapsed, 0.5)

    def test_m11_n2_n3_n10_n11_n12_whitelist_bounds_db_err_ipv6_and_3way_fp(self):
        # M11：set_targets 白名单过滤 token 等未知字段
        q = PushQueue(self.root, EP_A, push_url=self.push_url)
        q.set_targets([{"name": "direct", "url": "http://127.0.0.1:9/d", "token": "SECRET"}])
        self.assertEqual(q.targets, [{"name": "direct", "url": "http://127.0.0.1:9/d"}])

        # N2：纯正文回 samples_stored=1、双片回 samples_stored=42 均被拒收
        self.assertFalse(receipt_matches(
            {"endpoint_id": EP_A, "external_uid": "u1", "inserted": 1, "samples_stored": 1},
            EP_A, "u1", sent_sample_count=0,
        ))
        self.assertFalse(receipt_matches(
            {"endpoint_id": EP_A, "external_uid": "u1", "inserted": 1, "samples_stored": 42},
            EP_A, "u1", sent_sample_count=2,
        ))

        # N3：SQLite 写错误中止扫描，不推进失败行之后的检查点
        ledger = self.root / "2026-12-15" / "transcripts.jsonl"
        rows = [_legacy_sample_row(
            start_time="2026-12-15T10:0%d:00.000" % i, end_time="2026-12-15T10:0%d:04.000" % i,
            full_text="n3_%d" % i,
        ) for i in range(3)]
        ledger.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")
        p = Pusher(self.settings)
        with patch.object(p.queue, "enqueue_backfill_batch", side_effect=sqlite3.OperationalError("disk full")):
            p.scan_backfill_once()
        self.assertIsNone(p.queue.get_backfill_progress(push_target_key(self.push_url), "2026-12-15/transcripts.jsonl"))
        # 恢复后完整补回全部 3 条
        self.assertEqual(p.scan_backfill_once(), 3)

        # N10：非法 IPv6 URL http://[::1 不崩 doctor 且继续输出推送诊断，ImportError 不泄露本机路径
        s_bad = Settings(archive_root=str(self.root), endpoint="http://[::1", push_url="", push_token="")
        buf = io.StringIO()
        with patch("office_asr.cli._settings", return_value=(s_bad, None)), \
             patch("office_asr.transcribe.pick_compute_device", return_value="cpu"), \
             patch("importlib.import_module", side_effect=ImportError("no module at /private/secret/path")), \
             redirect_stdout(buf):
            rc = cli.cmd_doctor(types.SimpleNamespace(probe_push=False))
        out = buf.getvalue()
        self.assertEqual(rc, 1)
        self.assertIn("无效端点配置", out)
        self.assertIn("文字稿推送", out)
        self.assertNotIn("/private/secret/path", out)

        # N11 & N12：已 confirmed 子项再次入队不会重开父表；伪造 fingerprint 参数被实际 payload 指纹覆盖
        opus = self.audio_dir / "n11.opus"
        opus.write_bytes(_make_valid_ogg_opus(4000, size=3000))
        pl = build_payload(normalize_legacy_record(rows[0], EP_A)[0])
        uk = push_target_key(self.push_url)
        q.enqueue(pl)
        q.ack(pl["external_uid"])
        changed = dict(pl, full_text="被篡改的正文")
        q.enqueue_sample_backfill(
            uk, changed, str(opus), ["spk_0"], fingerprint=_payload_fingerprint(pl),
            raw_speakers_json=json.dumps(rows[0]["utterances"]),
        )
        # N12：实算指纹与 acked 指纹不符，领取时立刻隔离待核！
        self.assertIsNone(q.claim_next_sample_backfill(uk))
        # N11：无新增 pending 子项时父表保持 done 且 payload 为 NULL
        self.assertFalse(q.enqueue_sample_backfill(
            uk, changed, str(opus), ["spk_0"], raw_speakers_json=json.dumps(rows[0]["utterances"])
        ))
        with q._db() as db:
            st, pl_col = db.execute(
                "SELECT status, payload FROM sample_backfill WHERE external_uid=?",
                (pl["external_uid"],),
            ).fetchone()
        self.assertEqual((st, pl_col), ("done", None))


class R6SignoffRegressionTest(unittest.TestCase):
    """覆盖 R6 Codex 签发核验全部 Q1–Q8 与 R1–R5 的精准回归单测。"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.audio_dir = self.root / "2026-12-15" / "audio"
        self.audio_dir.mkdir(parents=True, exist_ok=True)
        self.receiver = IsolatedReceiver(TOKEN)
        self.addCleanup(self.receiver.close)
        self.push_url = self.receiver.url.replace("/push", "/um11/local-audio-archive/push/" + EP_A)
        self.settings = Settings(
            archive_root=str(self.root),
            push_url=self.push_url,
            push_token=TOKEN,
            push_endpoint_id=EP_A,
            push_timeout_sec=2.0,
            push_retry_sec=2.0,
            backfill_interval_sec=0.0,
        )

    def tearDown(self):
        self.tmp.cleanup()

    def test_q1_downgrade_plain_renews_lease_and_aborts_if_lease_lost(self):
        opus = self.audio_dir / "q1.opus"
        opus.write_bytes(_make_valid_ogg_opus(4000, size=3000))
        row = _legacy_sample_row(duration_sec=4.0, audio_file=str(opus), full_text="降级续租")
        norm, af = normalize_legacy_record(row, EP_A)
        pl = build_payload(norm)
        p = Pusher(Settings(**{**vars(self.settings), "push_timeout_sec": 40.0}))
        p.queue.enqueue(pl, audio_file=af, raw_speakers_json=json.dumps(row["utterances"]))

        # 第一次带片返回 413，期间续租成功并延长 lease_until
        seen_until = []
        calls = [0]

        def post_413_then_ok(url, data, headers, timeout, allow_redirects, **kwargs):
            calls[0] += 1
            if calls[0] == 1:
                # 将租期压近过期，验证降级前续租确实重新延长至 now + timeout + 30
                with p.queue._db(write=True) as db:
                    db.execute("UPDATE items SET lease_until=?", (time.time() + 5.0,))
                return Mock(status_code=413, headers={})
            seen_until.append(p.queue.item(pl["external_uid"])["lease_until"])
            r = Mock(status_code=200, headers={})
            r.json.return_value = {"endpoint_id": EP_A, "external_uid": pl["external_uid"], "inserted": 1}
            return r

        with patch("requests.Session.post", side_effect=post_413_then_ok):
            self.assertTrue(p.pump_once())
        self.assertEqual(calls[0], 2)
        self.assertGreater(seen_until[0], time.time() + 50.0)

        # 若降级前租约已失，严禁发出第二次纯文字 POST
        row2 = _legacy_sample_row(start_time="2026-12-15T10:10:00.000", end_time="2026-12-15T10:10:04.000",
                                  duration_sec=4.0, audio_file=str(opus), full_text="失租中止")
        n2, af2 = normalize_legacy_record(row2, EP_A)
        p.queue.enqueue(build_payload(n2), audio_file=af2, raw_speakers_json=json.dumps(row2["utterances"]))
        calls2 = [0]

        def post_413_after_expire(url, data, headers, timeout, allow_redirects, **kwargs):
            calls2[0] += 1
            with p.queue._db(write=True) as db:
                db.execute("UPDATE items SET lease_until=? WHERE external_uid=?", (time.time() - 1.0, n2["segment_id"]))
            return Mock(status_code=413, headers={})

        with patch("requests.Session.post", side_effect=post_413_after_expire):
            self.assertFalse(p.pump_once())
        self.assertEqual(calls2[0], 1)

    def test_q2_now_sampled_after_write_lock_rejects_expired_mutations(self):
        uk = push_target_key(self.push_url)
        q = PushQueue(self.root, EP_A, push_url=self.push_url)
        pl = {
            "external_uid": "q2_uid", "endpoint_id": EP_A,
            "start_time": "2026-12-15T10:00:00.000+08:00", "end_time": "2026-12-15T10:00:04.000+08:00",
            "start_ms": 1797300000000, "end_ms": 1797300004000, "duration_sec": 4.0,
            "full_text": "等锁跨期", "utterances": [], "room_id": "office",
        }
        q.enqueue(pl)
        c = q.claim_next_sendable(lease_ttl=1.0)
        self.assertIsNotNone(c)

        def run_while_locked(fn, hold_sec=1.2):
            lock_acquired = threading.Event()
            holder_err = []

            def hold_lock():
                holder = None
                try:
                    holder = sqlite3.connect(q.path, isolation_level=None)
                    holder.execute("BEGIN IMMEDIATE")
                    lock_acquired.set()
                    time.sleep(hold_sec)
                    holder.execute("COMMIT")
                except BaseException as exc:
                    holder_err.append(exc)
                    lock_acquired.set()
                finally:
                    if holder is not None:
                        holder.close()

            t = threading.Thread(target=hold_lock, daemon=True)
            t.start()
            self.assertTrue(lock_acquired.wait(timeout=2.0))
            self.assertEqual(holder_err, [])
            try:
                return fn()
            finally:
                t.join(timeout=3.0)
                self.assertFalse(t.is_alive())
                self.assertEqual(holder_err, [])

        # 第二连接持写锁 1.2s，主线程在到期前发起 commit_ack / halt / backoff / stage
        acked, _ = run_while_locked(lambda: q.commit_ack_atomic(uk, "q2_uid", lease_version=c["lease_version"]))
        self.assertFalse(acked)
        self.assertEqual(q.item("q2_uid")["status"], "pending")

        c2 = q.claim_next_sendable(lease_ttl=1.0)
        self.assertIsNotNone(c2)
        self.assertFalse(run_while_locked(lambda: q.set_target_halted_atomic(uk, "q2_uid", c2["lease_version"])))
        self.assertFalse(q.halted)

        c3 = q.claim_next_sendable(lease_ttl=1.0)
        self.assertIsNotNone(c3)
        self.assertFalse(run_while_locked(lambda: q.set_target_backoff_atomic(uk, "q2_uid", c3["lease_version"], 30.0)))
        with q._db() as db:
            bo_row = db.execute(
                "SELECT backoff_until FROM target_state WHERE push_url_key=? AND endpoint_id=?",
                (uk, EP_A),
            ).fetchone()
        self.assertTrue(bo_row is None or bo_row[0] == 0.0)

        c4 = q.claim_next_sendable(lease_ttl=1.0)
        self.assertIsNotNone(c4)
        staged = run_while_locked(
            lambda: q.stage_and_get_sample(
                uk, "q2_uid", "spk_0", "direct", _make_valid_ogg_opus(3000), 3000, "q", pl["start_time"],
                source="items", lease_version=c4["lease_version"],
            )
        )
        self.assertIsNone(staged)
        self.assertEqual(q.load_staged_samples(uk, "q2_uid"), {})

    def test_q3_versioned_calls_always_require_owner_and_stage_blocks_terminal(self):
        uk = push_target_key(self.push_url)
        qa = PushQueue(self.root, EP_A, push_url=self.push_url)
        qb = PushQueue(self.root, EP_A, push_url=self.push_url)
        pl = {
            "external_uid": "q3_uid", "endpoint_id": EP_A,
            "start_time": "2026-12-15T10:00:00.000+08:00", "end_time": "2026-12-15T10:00:04.000+08:00",
            "start_ms": 1797300000000, "end_ms": 1797300004000, "duration_sec": 4.0,
            "full_text": "强校验", "utterances": [], "room_id": "office",
        }
        qa.enqueue(pl)
        c = qa.claim_next_sendable(lease_ttl=30.0)
        # B 即使传入正确 lease_version 也无法 ACK / 待核 / 失败 / 释放 / 暂存
        acked_b, _ = qb.commit_ack_atomic(uk, "q3_uid", lease_version=c["lease_version"], require_owner=False)
        self.assertFalse(acked_b)
        self.assertFalse(qb.mark_pending_review("q3_uid", "x", url_key=uk, lease_version=c["lease_version"], require_owner=False))
        self.assertFalse(qb.release_item_lease(uk, "q3_uid", c["lease_version"], delay_sec=180))
        self.assertEqual(qa.item("q3_uid")["next_retry_at"], 0)
        # A 过期后即使原持有人也无法释放/延期/确认
        with qa._db(write=True) as db:
            db.execute("UPDATE items SET lease_until=?", (time.time() - 1.0,))
        self.assertFalse(qa.release_item_lease(uk, "q3_uid", c["lease_version"], delay_sec=180))
        self.assertFalse(qa.commit_ack_atomic(uk, "q3_uid", lease_version=c["lease_version"])[0])
        # 终态任务禁止 stage_sample 插入 BLOB
        self.assertTrue(qa.ack("q3_uid"))
        self.assertIsNone(qa.stage_sample(uk, "q3_uid", "spk_0", "direct", _make_valid_ogg_opus(3000), 3000, "q", pl["start_time"]))

    def test_q4_r1_r3_no_url_claim_consistency_unbound_doctor_and_bulk_bind(self):
        rec_b = IsolatedReceiver(TOKEN)
        self.addCleanup(rec_b.close)
        url_a = self.push_url
        url_b = rec_b.url.replace("/push", "/um11/local-audio-archive/push/" + EP_A)
        qa = PushQueue(self.root, EP_A, push_url=url_a)
        pl = {
            "external_uid": "q4_only_a", "endpoint_id": EP_A,
            "start_time": "2026-12-15T10:00:00.000+08:00", "end_time": "2026-12-15T10:00:04.000+08:00",
            "start_ms": 1797300000000, "end_ms": 1797300004000, "duration_sec": 4.0,
            "full_text": "仅A", "utterances": [], "room_id": "office",
        }
        qa.enqueue(pl)
        # 仅有 A 时无 URL next_sendable 与 claim_next_sendable 结果一致
        q_none = PushQueue(self.root, EP_A)
        self.assertEqual(q_none.next_sendable()["external_uid"], "q4_only_a")
        self.assertEqual(q_none.claim_next_sendable()["external_uid"], "q4_only_a")

        # 多目标 + 空键同时存在：无 URL claim_next_sendable 必须拒绝歧义！
        qb = PushQueue(self.root, EP_A, push_url=url_b)
        qb.enqueue(dict(pl, external_uid="q4_b"))
        with qa._db(write=True) as db:
            db.execute(
                "INSERT INTO items(push_url_key, endpoint_id, seq, external_uid, payload, fingerprint, status) "
                "VALUES ('', ?, 1, 'q4_unbound', '{}', 'fp_ub', 'pending')",
                (EP_A,),
            )
        with self.assertRaises(ValueError):
            q_none.claim_next_sendable()
        # R1：read_push_diagnostics 返回 unbound_pending，doctor 展示
        diag = read_push_diagnostics(self.root, EP_A, url_a)
        self.assertEqual(diag.get("unbound_pending"), 1)
        s = Settings(**{**vars(self.settings), "push_url": url_a})
        buf = io.StringIO()
        with patch("office_asr.cli._settings", return_value=(s, None)), \
             patch("office_asr.transcribe.pick_compute_device", return_value="cpu"), \
             redirect_stdout(buf):
            cli.cmd_doctor(types.SimpleNamespace(probe_push=False))
        self.assertIn("unbound_pending=1", buf.getvalue())

        # Q4：活跃租约的空键行绝不被搬动；同 UID 空键 acked 不得覆盖已绑定 pending 目标
        uk_a = push_target_key(url_a)
        with qa._db(write=True) as db:
            db.execute("UPDATE items SET lease_until=? WHERE external_uid='q4_unbound'", (time.time() + 30.0,))
        PushQueue(self.root, EP_A, push_url=url_a)
        with qa._db() as db:
            still_ub = db.execute("SELECT push_url_key FROM items WHERE external_uid='q4_unbound'").fetchone()[0]
        self.assertEqual(still_ub, "")
        with qa._db(write=True) as db:
            db.execute("DELETE FROM items WHERE external_uid='q4_unbound'")
            db.execute("UPDATE items SET lease_until=0, status='pending' WHERE external_uid='q4_only_a'")
            fp_a = db.execute("SELECT fingerprint FROM items WHERE external_uid='q4_only_a'").fetchone()[0]
            db.execute(
                "INSERT INTO items(push_url_key, endpoint_id, seq, external_uid, payload, fingerprint, status) "
                "VALUES ('', ?, 99, 'q4_only_a', NULL, ?, 'acked')",
                (EP_A, fp_a),
            )
        PushQueue(self.root, EP_A, push_url=url_a)
        self.assertEqual(qa.item("q4_only_a")["status"], "pending")

    def test_q5_legacy_halted_migrates_to_first_target_only_and_isolated_resume(self):
        rec_b = IsolatedReceiver(TOKEN)
        self.addCleanup(rec_b.close)
        url_a = self.push_url
        url_b = rec_b.url.replace("/push", "/um11/local-audio-archive/push/" + EP_A)
        db_path = _create_e9ea1ab_baseline_db(self.root, EP_A)
        with closing(sqlite3.connect(db_path)) as db:
            db.execute(
                "UPDATE points SET halted=1, targets=? WHERE endpoint_id=?",
                (json.dumps([{"name": "a", "url": url_a}]), EP_A),
            )
            db.commit()
        pa = Pusher(self.settings)
        pb = Pusher(Settings(**{**vars(self.settings), "push_url": url_b}))
        self.assertTrue(pa.queue.halted)
        self.assertFalse(pb.queue.halted)
        # 恢复 B 不得解锁 A
        pb.queue.set_halted(False)
        self.assertTrue(pa.queue.halted)

    def test_q6_explicit_untrusted_flag_and_conflicting_ledger_rows_block_audio(self):
        opus = self.audio_dir / "q6.opus"
        opus.write_bytes(_make_valid_ogg_opus(6000, size=3000))
        row = _legacy_sample_row(
            duration_sec=6.0, audio_file=str(opus), full_text="过滤后经归档",
            utterances=[
                {"speaker": "spk_0", "start_ms": 0, "end_ms": 3000, "text": "过滤后经归档"},
                {"speaker": "spk_1", "start_ms": 2000, "end_ms": 5000, "text": ""},
            ],
        )
        norm, af = normalize_legacy_record(row, EP_A)
        norm["audio_file"] = af
        self.assertIs(norm.get("_raw_speakers_trusted"), False)
        ledger = self.root / "2026-12-15" / "transcripts.jsonl"
        p = Pusher(self.settings)
        self.assertTrue(p.archive_record(
            ledger, norm, datetime.fromisoformat(norm["start_time"]), datetime.fromisoformat(norm["end_time"])
        ))
        self.assertTrue(p.pump_once())
        self.assertNotIn("speaker_samples", self.receiver.attempts[-1])

        # 同 UID 同音频：前一行仅 A、后一行含空文本 B -> 冲突判不可信，补片扫描跳过！
        row_only_a = _legacy_sample_row(
            start_time="2026-12-15T11:00:00.000", end_time="2026-12-15T11:00:06.000",
            duration_sec=6.0, audio_file=str(opus), full_text="矛盾行",
            utterances=[{"speaker": "spk_0", "start_ms": 0, "end_ms": 3000, "text": "矛盾行"}],
        )
        row_ab = _legacy_sample_row(
            start_time="2026-12-15T11:00:00.000", end_time="2026-12-15T11:00:06.000",
            duration_sec=6.0, audio_file=str(opus), full_text="矛盾行",
            utterances=[
                {"speaker": "spk_0", "start_ms": 0, "end_ms": 3000, "text": "矛盾行"},
                {"speaker": "spk_1", "start_ms": 2000, "end_ms": 5000, "text": ""},
            ],
        )
        ledger2 = self.root / "2026-12-16" / "transcripts.jsonl"
        ledger2.parent.mkdir(parents=True, exist_ok=True)
        ledger2.write_text(json.dumps(row_only_a, ensure_ascii=False) + "\n" + json.dumps(row_ab, ensure_ascii=False) + "\n", encoding="utf-8")
        na, _ = normalize_legacy_record(row_only_a, EP_A)
        p.queue.enqueue(build_payload(na))
        p.queue.ack(na["segment_id"])
        self.assertEqual(p.scan_sample_backfill_once(), 0)

    def test_q7_r2_saturated_cleared_on_server_reset_and_rescan_reuploads(self):
        opus = self.audio_dir / "q7.opus"
        opus.write_bytes(_make_valid_ogg_opus(4000, size=3000))
        row = _legacy_sample_row(duration_sec=4.0, audio_file=str(opus), full_text="清库自愈")
        norm, af = normalize_legacy_record(row, EP_A)
        pl = build_payload(norm)
        ledger = self.root / "2026-12-15" / "transcripts.jsonl"
        ledger.write_text(json.dumps(row, ensure_ascii=False) + "\n", encoding="utf-8")
        uk = push_target_key(self.push_url)
        p = Pusher(self.settings)
        p.queue.enqueue(pl, audio_file=af, raw_speakers_json=json.dumps(row["utterances"]))
        p.queue.ack(pl["external_uid"])
        self.assertEqual(p.scan_sample_backfill_once(), 1)
        # 服务端回 samples_stored=0, spk_0=3 -> 子项写 saturated（非 confirmed）
        self.receiver.response_body = {
            "endpoint_id": EP_A, "external_uid": pl["external_uid"], "inserted": 0,
            "samples_stored": 0, "speaker_sample_counts": {"spk_0": 3},
        }
        self.assertTrue(p.pump_once())
        with p.queue._db() as db:
            st = db.execute("SELECT status FROM sample_backfill_speakers WHERE external_uid=?", (pl["external_uid"],)).fetchone()[0]
        self.assertEqual(st, "saturated")
        # 权威计数归零 -> saturated 被清理，重启后重扫立即补传！
        p.queue.enqueue(dict(pl, external_uid="q7_reset", full_text="触发归零"))
        p.queue.commit_ack_atomic(uk, "q7_reset", server_counts={"spk_0": 0}, expected_speakers={"spk_0"})
        p2 = Pusher(self.settings)
        self.assertEqual(p2.scan_sample_backfill_once(), 1)

    def test_q8_r4_external_ack_missing_audio_retry_and_no_audio_ack_keeps_cache(self):
        opus = self.audio_dir / "q8.opus"
        row = _legacy_sample_row(duration_sec=4.0, audio_file=str(opus), full_text="音频暂缺后补")
        norm, af = normalize_legacy_record(row, EP_A)
        pl = build_payload(norm)
        ledger = self.root / "2026-12-15" / "transcripts.jsonl"
        ledger.write_text(json.dumps(row, ensure_ascii=False) + "\n", encoding="utf-8")
        p1 = Pusher(self.settings)
        p2 = Pusher(self.settings)
        p1.scan_backfill_once()
        # 外部实例 p2 ACK 之前，p1 扫描新增 0；p2 ACK 之后同一实例 p1 立即感知（Q8）
        self.assertEqual(p1.scan_sample_backfill_once(), 0)
        p2.queue.ack(pl["external_uid"])
        # 此时音频仍暂缺 -> 新增 0 且标记 missing_audio=True
        self.assertEqual(p1.scan_sample_backfill_once(), 0)
        # 放回有效 .opus 后同一实例 p1 立即新增 1（Q8）
        opus.write_bytes(_make_valid_ogg_opus(4000, size=3000))
        self.assertEqual(p1.scan_sample_backfill_once(), 1)

        # R4：无音频静态历史文件在另一条无音频实时 ACK 后继续 0 B 跳过不重读！
        ledger_noa = self.root / "2026-12-16" / "transcripts.jsonl"
        ledger_noa.parent.mkdir(parents=True, exist_ok=True)
        ledger_noa.write_text(json.dumps(_legacy_sample_row(
            start_time="2026-12-16T10:00:00.000", end_time="2026-12-16T10:00:04.000", full_text="无音频静态"
        ), ensure_ascii=False) + "\n", encoding="utf-8")
        p1.scan_sample_backfill_once()
        p1.queue.enqueue(dict(pl, external_uid="noa_rt", full_text="无音频实时"))
        p1.queue.ack("noa_rt")
        opens = []
        orig_open = Path.open

        def count_open(self_p, *a, **kw):
            if Path(self_p).resolve() == ledger_noa.resolve():
                opens.append(1)
            return orig_open(self_p, *a, **kw)

        with patch.object(Path, "open", count_open):
            p1.scan_sample_backfill_once()
        self.assertEqual(opens, [])

    def test_r5_stale_429_does_not_backoff_local_instance(self):
        p = Pusher(self.settings)
        row = _legacy_sample_row(full_text="迟到429")
        norm, _ = normalize_legacy_record(row, EP_A)
        p.queue.enqueue(build_payload(norm))

        def expire_and_429(url, data, headers, timeout, allow_redirects, **kwargs):
            with p.queue._db(write=True) as db:
                db.execute("UPDATE items SET lease_until=?", (time.time() - 1.0,))
            return Mock(status_code=429, headers={"Retry-After": "100"})

        with patch("requests.Session.post", side_effect=expire_and_429):
            self.assertFalse(p.pump_once())
        # 条件写事务未命中 -> 本实例本地退避不得被污染！
        self.assertEqual(p._endpoint_backoff_until, 0.0)


class R7SignoffRegressionTest(unittest.TestCase):
    """覆盖 R7 Codex 终审全部 S1–S11（P1）与 T1–T7（P2）的等价复现回归单测。"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.audio_dir = self.root / "2026-12-15" / "audio"
        self.audio_dir.mkdir(parents=True, exist_ok=True)
        self.receiver = IsolatedReceiver(TOKEN)
        self.push_url = self.receiver.url.replace("/push", "/um11/local-audio-archive/push/" + EP_A)
        self.settings = Settings(
            archive_root=self.root,
            push_url=self.push_url,
            push_token=TOKEN,
            push_timeout_sec=5.0,
            push_retry_sec=0.1,
            backfill_interval_sec=0.0,
            push_timezone="Asia/Shanghai",
            room_id="office",
        )

    def tearDown(self):
        self.receiver.close()
        self.tmp.cleanup()

    def test_s1_slow_drip_http_response_aborts_at_total_wall_clock_deadline(self):
        import http.server
        import socketserver

        class SlowDripHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                length = int(self.headers.get("Content-Length") or 0)
                if length:
                    self.rfile.read(length)
                body_tail = b'{"endpoint_id":"' + EP_A.encode() + b'","external_uid":"s1","inserted":1}'
                total = 10 + len(body_tail)
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(total))
                self.end_headers()
                try:
                    for _ in range(10):
                        time.sleep(0.35)
                        self.wfile.write(b" ")
                        self.wfile.flush()
                    self.wfile.write(body_tail)
                    self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass

        class ThreadedServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
            daemon_threads = True

        srv = ThreadedServer(("127.0.0.1", 0), SlowDripHandler)
        port = srv.server_address[1]
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            url = f"http://127.0.0.1:{port}/um11/local-audio-archive/push/{EP_A}"
            s = Settings(**{**vars(self.settings), "push_url": url, "push_timeout_sec": 1.0})
            p = Pusher(s)
            row = _legacy_sample_row(full_text="慢响应")
            norm, _ = normalize_legacy_record(row, EP_A)
            p.queue.enqueue(build_payload(norm))
            t0 = time.monotonic()
            ok = p.pump_once()
            elapsed = time.monotonic() - t0
            self.assertFalse(ok)
            # 10 * 0.35s = 3.5s 慢滴答必须在 push_timeout_sec=1.0s 附近强终止，绝不拖到 3.5s
            self.assertLess(elapsed, 2.2)
            # 租约已释放，无并发双发残留
            it = p.queue.item(norm["segment_id"])
            self.assertEqual(it["status"], "pending")
            self.assertEqual(it["lease_owner"], "")
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2.0)

    def test_s2_verify_leases_sample_now_after_write_lock_and_renew_in_delete_mode(self):
        uk = push_target_key(self.push_url)
        q = PushQueue(self.root, EP_A, push_url=self.push_url)
        with closing(sqlite3.connect(q.path)) as db:
            mode = db.execute("PRAGMA journal_mode").fetchone()[0]
        self.assertEqual(mode.lower(), "delete")

        pl = {
            "external_uid": "s2_it", "endpoint_id": EP_A,
            "start_time": "2026-12-15T10:00:00.000+08:00", "end_time": "2026-12-15T10:00:04.000+08:00",
            "start_ms": 1797300000000, "end_ms": 1797300004000, "duration_sec": 4.0,
            "full_text": "验租等锁", "utterances": [], "room_id": "office",
        }
        q.enqueue(pl)
        opus = self.audio_dir / "s2.opus"
        opus.write_bytes(_make_valid_ogg_opus(4000, size=3000))
        pl_sb = dict(pl, external_uid="s2_sb")
        q.enqueue(pl_sb)
        q.ack("s2_sb")
        q.enqueue_sample_backfill(
            uk, pl_sb, str(opus), ["spk_0"],
            raw_speakers_json=json.dumps([{"speaker": "spk_0", "start_ms": 0, "end_ms": 3000}]),
        )

        # 未过期验租同步续租
        ci = q.claim_next_sendable(lease_ttl=5.0)
        old_until = ci["lease_until"]
        self.assertTrue(q.verify_item_lease(uk, "s2_it", ci["lease_version"], lease_ttl=60.0))
        self.assertGreater(q.item("s2_it")["lease_until"], old_until + 40.0)
        q.release_item_lease(uk, "s2_it", ci["lease_version"])

        def run_exclusive(fn, hold_sec=1.25):
            ev = threading.Event()
            errs = []

            def hold():
                conn = None
                try:
                    conn = sqlite3.connect(q.path, isolation_level=None)
                    conn.execute("BEGIN EXCLUSIVE")
                    ev.set()
                    time.sleep(hold_sec)
                    conn.execute("COMMIT")
                except BaseException as exc:
                    errs.append(exc)
                    ev.set()
                finally:
                    if conn is not None:
                        conn.close()

            th = threading.Thread(target=hold, daemon=True)
            th.start()
            self.assertTrue(ev.wait(timeout=2.0))
            self.assertEqual(errs, [])
            try:
                return fn()
            finally:
                th.join(timeout=3.0)
                self.assertEqual(errs, [])

        # 正文：领 1.0s 租约，等锁 1.25s 后 verify 必须返回 False
        ci2 = q.claim_next_sendable(lease_ttl=1.0)
        self.assertFalse(run_exclusive(lambda: q.verify_item_lease(uk, "s2_it", ci2["lease_version"], lease_ttl=60.0)))

        # 补片：领 1.0s 租约，等锁 1.25s 后 verify 必须返回 False
        with q._db(write=True) as db:
            db.execute("UPDATE items SET status='acked' WHERE external_uid='s2_it'")
        cs = q.claim_next_sample_backfill(uk, lease_ttl=1.0)
        self.assertIsNotNone(cs)
        self.assertFalse(run_exclusive(lambda: q.verify_sample_backfill_lease(uk, "s2_sb", cs["lease_version"], lease_ttl=60.0)))

    def test_s3_no_url_unified_resolver_binds_unique_and_refuses_multi(self):
        rec_b = IsolatedReceiver(TOKEN)
        self.addCleanup(rec_b.close)
        url_a = self.push_url
        url_b = rec_b.url.replace("/push", "/um11/local-audio-archive/push/" + EP_A)
        uk_a = push_target_key(url_a)
        qa = PushQueue(self.root, EP_A, push_url=url_a)
        base_pl = {
            "external_uid": "s3_a", "endpoint_id": EP_A,
            "start_time": "2026-12-15T10:00:00.000+08:00", "end_time": "2026-12-15T10:00:03.000+08:00",
            "start_ms": 1797300000000, "end_ms": 1797300003000, "duration_sec": 3.0,
            "full_text": "A", "utterances": [], "room_id": "office",
        }
        qa.enqueue(base_pl)
        q_none = PushQueue(self.root, EP_A)
        # 仅存在唯一已绑定目标 A -> 无 URL 写入直接绑定 A，绝不落空键！
        self.assertTrue(q_none.enqueue(dict(base_pl, external_uid="s3_u", full_text="U")))
        with qa._db() as db:
            keys = [r[0] for r in db.execute("SELECT DISTINCT push_url_key FROM items WHERE external_uid='s3_u'").fetchall()]
        self.assertEqual(keys, [uk_a])

        # 引入第二个目标 B -> 所有无 URL 读写/领取入口一律抛 ValueError 拒绝歧义！
        qb = PushQueue(self.root, EP_A, push_url=url_b)
        qb.enqueue(dict(base_pl, external_uid="s3_b", full_text="B"))
        with self.assertRaises(ValueError):
            q_none.enqueue(dict(base_pl, external_uid="s3_x", full_text="X"))
        with self.assertRaises(ValueError):
            q_none.item("s3_a")
        with self.assertRaises(ValueError):
            q_none.pending_in_order()
        with self.assertRaises(ValueError):
            q_none.pending_count()
        with self.assertRaises(ValueError):
            q_none.next_sendable()
        with self.assertRaises(ValueError):
            q_none.claim_next_sendable()
        ledger = self.root / "2026-12-15" / "transcripts.jsonl"
        rec = dict(FIXTURE["valid_short_answer"], segment_id="s3_arch")
        stamp_record(rec, datetime.fromisoformat(rec["start_time"]),
                     datetime.fromisoformat(rec["end_time"]), self.settings, endpoint_id=EP_A)
        with self.assertRaises(ValueError):
            q_none.archive(ledger, rec)

    def test_s4_active_unbound_defers_backfill_rescan(self):
        ledger = self.root / "2026-12-15" / "transcripts.jsonl"
        q_none = PushQueue(self.root, EP_A)
        rec = dict(FIXTURE["valid_short_answer"], segment_id="s4_uid")
        stamp_record(rec, datetime.fromisoformat(rec["start_time"]),
                     datetime.fromisoformat(rec["end_time"]), self.settings, endpoint_id=EP_A)
        self.assertTrue(q_none.archive(ledger, rec))
        c = q_none.claim_next_sendable(lease_ttl=30.0)
        self.assertEqual(c["external_uid"], "s4_uid")

        pa = Pusher(self.settings)
        # 活跃空键租约存在时，扫描延后跳过不建重复 A 行
        self.assertEqual(pa.scan_backfill_once(), 0)
        self.assertEqual(pa.queue.pending_count(url_key=push_target_key(self.push_url)), 0)
        # 过期释放后下次扫描必须能重新捡起（检查点未被错误推进到已完成）
        with q_none._db(write=True) as db:
            db.execute("UPDATE items SET lease_owner='', lease_until=0 WHERE push_url_key='' AND external_uid='s4_uid'")
        self.assertEqual(pa.scan_backfill_once(), 1)
        self.assertEqual(pa.queue.pending_count(url_key=push_target_key(self.push_url)), 1)

    def test_s5_e9ea1ab_unique_target_binds_b_first_and_ambiguous_stays_halted(self):
        rec_b = IsolatedReceiver(TOKEN)
        self.addCleanup(rec_b.close)
        url_a = self.push_url
        url_b = rec_b.url.replace("/push", "/um11/local-audio-archive/push/" + EP_A)
        # 情况 1：points.targets 唯一指向 A -> 即使先开 B，旧稿与 401 暂停仍严格归 A！
        db1 = _create_e9ea1ab_baseline_db(self.root, EP_A)
        with closing(sqlite3.connect(db1)) as db:
            db.execute(
                "UPDATE points SET halted=1, targets=? WHERE endpoint_id=?",
                (json.dumps([{"name": "a", "url": url_a}]), EP_A),
            )
            db.commit()
        pb = Pusher(Settings(**{**vars(self.settings), "push_url": url_b}))
        pa = Pusher(self.settings)
        self.assertFalse(pb.queue.halted)
        self.assertEqual(pb.queue.pending_count(url_key=push_target_key(url_b)), 0)
        self.assertTrue(pa.queue.halted)
        self.assertGreater(pa.queue.pending_count(url_key=push_target_key(url_a)), 0)
        pb.queue.set_halted(False)
        self.assertTrue(pa.queue.halted)

        # 情况 2：points.targets 为空 -> 未决 legacy_halted 参与所有未绑定/目标查询与领取门禁
        root2 = self.root / "ambig"
        root2.mkdir()
        db2 = _create_e9ea1ab_baseline_db(root2, EP_A)
        with closing(sqlite3.connect(db2)) as db:
            db.execute("UPDATE points SET halted=1, targets='[]' WHERE endpoint_id=?", (EP_A,))
            db.commit()
        q_none = PushQueue(root2, EP_A)
        self.assertTrue(q_none.halted)
        self.assertIsNone(q_none.claim_next_sendable())
        qb2 = PushQueue(root2, EP_A, push_url=url_b)
        self.assertTrue(qb2.halted)
        self.assertIsNone(qb2.claim_next_sendable())
        # 显式 --resume-push（clear_point=True）后解除
        qb2.set_halted(False, clear_point=True)
        self.assertFalse(qb2.halted)
        self.assertFalse(q_none.halted)

    def test_s6_s7_t7_persistent_audio_evidence_blocks_all_conflict_patterns(self):
        opus = self.audio_dir / "s6.opus"
        opus.write_bytes(_make_valid_ogg_opus(6000, size=3000))
        utts_a = [{"speaker": "spk_0", "start_ms": 0, "end_ms": 3000, "text": "矛盾"}]
        utts_ab = [
            {"speaker": "spk_0", "start_ms": 0, "end_ms": 3000, "text": "矛盾"},
            {"speaker": "spk_1", "start_ms": 2000, "end_ms": 5000, "text": "   "},
        ]

        # 1) 重复 archive_record 先仅 A 再 A+B -> 永久冲突，发送纯文字无 speaker_samples
        p = Pusher(self.settings)
        ledger = self.root / "2026-12-15" / "transcripts.jsonl"
        r1 = _legacy_sample_row(
            start_time="2026-12-15T10:00:00.000", end_time="2026-12-15T10:00:06.000",
            duration_sec=6.0, audio_file=str(opus), full_text="矛盾", utterances=utts_a,
        )
        n1, af = normalize_legacy_record(r1, EP_A)
        n1["audio_file"] = af
        n1["utterances"] = utts_a
        self.assertTrue(p.archive_record(ledger, n1, datetime.fromisoformat(n1["start_time"]), datetime.fromisoformat(n1["end_time"])))
        n2 = dict(n1, utterances=utts_ab)
        self.assertFalse(p.archive_record(ledger, n2, datetime.fromisoformat(n2["start_time"]), datetime.fromisoformat(n2["end_time"])))
        self.assertTrue(p.pump_once())
        self.assertNotIn("speaker_samples", self.receiver.attempts[-1])
        # T7：audio_evidence 行内不含 text，状态已永久 conflict
        with p.queue._db() as db:
            ev = db.execute("SELECT state, intervals_sha256, raw_speakers_json FROM audio_evidence WHERE external_uid=?", (n1["segment_id"],)).fetchone()
        self.assertEqual(ev["state"], "conflict")
        self.assertEqual(ev["raw_speakers_json"], "")

        # 2) 三行 A / A+B / A + 绝对/相对路径混合 -> 同样永久 conflict
        rel_opus = "2026-12-15/audio/s6.opus"
        self.assertEqual(normalize_audio_key(str(opus), self.root), normalize_audio_key(rel_opus, self.root))
        row_a = _legacy_sample_row(
            start_time="2026-12-15T11:00:00.000", end_time="2026-12-15T11:00:06.000",
            duration_sec=6.0, audio_file=str(opus), full_text="三行", utterances=utts_a,
        )
        row_ab = dict(row_a, audio_file=rel_opus, utterances=utts_ab)
        row_a2 = dict(row_a, audio_file=str(opus), utterances=utts_a)
        ledger2 = self.root / "2026-12-16" / "transcripts.jsonl"
        ledger2.parent.mkdir(parents=True, exist_ok=True)
        # S7：第 1 行仅 A，第 2–101 行填满首批，第 102 行 A+B，第 103 行仅 A
        filler = [
            json.dumps(_legacy_sample_row(
                start_time=f"2026-12-15T12:{i // 60:02d}:{i % 60:02d}.000",
                end_time=f"2026-12-15T12:{i // 60:02d}:{i % 60:02d}.500",
                duration_sec=0.5, audio_file=str(opus), full_text=f"f{i}", utterances=utts_a,
            ), ensure_ascii=False)
            for i in range(100)
        ]
        ledger2.write_text(
            "\n".join([json.dumps(row_a, ensure_ascii=False)] + filler + [
                json.dumps(row_ab, ensure_ascii=False),
                json.dumps(row_a2, ensure_ascii=False),
            ]) + "\n",
            encoding="utf-8",
        )
        na, _ = normalize_legacy_record(row_a, EP_A)
        p.queue.enqueue(build_payload(na))
        p.queue.ack(na["segment_id"])
        p.scan_sample_backfill_once()
        with p.queue._db() as db:
            sb_cnt = db.execute("SELECT COUNT(*) FROM sample_backfill_speakers WHERE external_uid=?", (na["segment_id"],)).fetchone()[0]
            ev2 = db.execute("SELECT state FROM audio_evidence WHERE external_uid=?", (na["segment_id"],)).fetchone()
        self.assertEqual(sb_cnt, 0)
        self.assertEqual(ev2[0], "conflict")

        # 3) 跨文件撤销已入队候选
        row_c = _legacy_sample_row(
            start_time="2026-12-15T13:00:00.000", end_time="2026-12-15T13:00:06.000",
            duration_sec=6.0, audio_file=str(opus), full_text="跨文件", utterances=utts_a,
        )
        nc, _ = normalize_legacy_record(row_c, EP_A)
        l_d1 = self.root / "2026-12-17" / "transcripts.jsonl"
        l_d1.parent.mkdir(parents=True, exist_ok=True)
        l_d1.write_text(json.dumps(row_c, ensure_ascii=False) + "\n", encoding="utf-8")
        p.queue.enqueue(build_payload(nc))
        p.queue.ack(nc["segment_id"])
        self.assertEqual(p.scan_sample_backfill_once(), 1)
        l_d2 = self.root / "2026-12-18" / "transcripts.jsonl"
        l_d2.parent.mkdir(parents=True, exist_ok=True)
        l_d2.write_text(json.dumps(dict(row_c, audio_file=rel_opus, utterances=utts_ab), ensure_ascii=False) + "\n", encoding="utf-8")
        p.scan_sample_backfill_once()
        self.assertIsNone(p.queue.claim_next_sample_backfill(push_target_key(self.push_url)))

    def test_s8_staging_rejects_and_replaces_stale_direct_bytes_on_evidence_change(self):
        opus = self.audio_dir / "s8.opus"
        old_direct = _make_valid_ogg_opus(6000, size=3200)
        new_clip = _make_valid_ogg_opus(2000, size=1800)
        opus.write_bytes(old_direct)
        uk = push_target_key(self.push_url)
        q = PushQueue(self.root, EP_A, push_url=self.push_url)
        raw_a = [{"speaker": "spk_0", "start_ms": 0, "end_ms": 3000}]
        raw_ab = [
            {"speaker": "spk_0", "start_ms": 0, "end_ms": 3000},
            {"speaker": "spk_1", "start_ms": 2000, "end_ms": 5000},
        ]
        pl = {
            "external_uid": "s8_uid", "endpoint_id": EP_A,
            "start_time": "2026-12-15T10:00:00.000+08:00", "end_time": "2026-12-15T10:00:06.000+08:00",
            "start_ms": 1797300000000, "end_ms": 1797300006000, "duration_sec": 6.0,
            "full_text": "替换旧直读", "utterances": [{"speaker": "spk_0", "start_ms": 0, "end_ms": 3000, "text": "替换旧直读"}],
            "room_id": "office",
        }
        q.enqueue(pl)
        c = q.claim_next_sendable(lease_ttl=30.0)
        # 预置旧 direct BLOB（绑定 A-only 区间摘要）
        w1 = q.stage_and_get_sample(
            uk, "s8_uid", "spk_0", "direct", old_direct, 6000, "替换旧直读", pl["start_time"],
            validator_version=SAMPLE_VALIDATOR_VERSION,
            intervals_sha256=compute_intervals_sha256(raw_a),
            source="items", lease_version=c["lease_version"],
        )
        self.assertEqual(w1["audio_bytes"], old_direct)
        # 相同证据下再次暂存仍复用原字节（丢回执确定性）
        w_same = q.stage_and_get_sample(
            uk, "s8_uid", "spk_0", "direct", new_clip, 2000, "替换旧直读", pl["start_time"],
            validator_version=SAMPLE_VALIDATOR_VERSION,
            intervals_sha256=compute_intervals_sha256(raw_a),
            source="items", lease_version=c["lease_version"],
        )
        self.assertEqual(w_same["audio_bytes"], old_direct)

        # 证据变为 A+B 后 extract_speaker_samples_ex 必须拒绝旧 direct BLOB 并替换为新裁剪字节！
        staged = q.load_staged_samples(uk, "s8_uid")
        with patch("office_asr.samples._clip_with_ffmpeg", return_value=(new_clip, 2000)), \
             patch("office_asr.samples.resolve_ffmpeg", return_value="ffmpeg"):
            samples, _, _, _ = extract_speaker_samples_ex(
                pl, str(opus), self.root, {"spk_0"},
                staged_samples=staged,
                on_stage=lambda spk, win, data, ms, qt, occ, ver, ish="": q.stage_and_get_sample(
                    uk, "s8_uid", spk, win, data, ms, qt, occ,
                    validator_version=ver, intervals_sha256=ish,
                    source="items", lease_version=c["lease_version"],
                ),
                raw_speakers=raw_ab,
                intervals_sha256=compute_intervals_sha256(raw_ab),
            )
        self.assertEqual(len(samples), 1)
        self.assertEqual(base64.b64decode(samples[0]["audio_base64"]), new_clip)
        self.assertNotEqual(q.load_staged_samples(uk, "s8_uid")["spk_0"]["clip_window"], "direct")

    def test_s9_reset_epoch_invalidates_cache_even_when_snapshot_matches_prior(self):
        opus = self.audio_dir / "s9.opus"
        opus.write_bytes(_make_valid_ogg_opus(4000, size=3000))
        row = _legacy_sample_row(duration_sec=4.0, audio_file=str(opus), full_text="重置代数")
        norm, af = normalize_legacy_record(row, EP_A)
        pl = build_payload(norm)
        ledger = self.root / "2026-12-15" / "transcripts.jsonl"
        ledger.write_text(json.dumps(row, ensure_ascii=False) + "\n", encoding="utf-8")
        uk = push_target_key(self.push_url)
        p = Pusher(self.settings)
        p.queue.enqueue(pl, audio_file=af, raw_speakers_json=json.dumps(row["utterances"]))
        p.queue.ack(pl["external_uid"])
        ep0 = p.queue.sample_reset_epoch(uk)
        self.assertEqual(p.scan_sample_backfill_once(), 1)
        # 补片回 spk_0=3 -> saturated
        self.receiver.response_body = {
            "endpoint_id": EP_A, "external_uid": pl["external_uid"], "inserted": 0,
            "samples_stored": 0, "speaker_sample_counts": {"spk_0": 3},
        }
        self.assertTrue(p.pump_once())
        # 纯文回 spk_0=0（计数、活跃数、ACK 摘要全部回到首扫前状态！）
        p.queue.enqueue(dict(pl, external_uid="s9_zero", full_text="归零"))
        p.queue.commit_ack_atomic(uk, "s9_zero", server_counts={"spk_0": 0}, expected_speakers={"spk_0"})
        self.assertGreater(p.queue.sample_reset_epoch(uk), ep0)
        # 同一进程缓存立即失效并新增 1！
        self.assertEqual(p.scan_sample_backfill_once(), 1)

    def test_s10_concurrent_reset_blocks_stale_saturated_write(self):
        opus = self.audio_dir / "s10.opus"
        opus.write_bytes(_make_valid_ogg_opus(4000, size=3000))
        row = _legacy_sample_row(duration_sec=4.0, audio_file=str(opus), full_text="并发满额")
        norm, af = normalize_legacy_record(row, EP_A)
        pl = build_payload(norm)
        uk = push_target_key(self.push_url)
        p1 = Pusher(self.settings)
        p2 = Pusher(self.settings)
        p1.queue.enqueue(pl, audio_file=af, raw_speakers_json=json.dumps(row["utterances"]))
        p1.queue.ack(pl["external_uid"])
        p1.queue.enqueue_sample_backfill(
            uk, pl, af, ["spk_0"], raw_speakers_json=json.dumps(row["utterances"])
        )
        # 初始满额 3
        p1.queue.enqueue(dict(pl, external_uid="s10_full", full_text="满"))
        p1.queue.commit_ack_atomic(uk, "s10_full", server_counts={"spk_0": 3}, expected_speakers={"spk_0"})
        cs = p1.queue.claim_next_sample_backfill(uk, lease_ttl=30.0)
        p1.queue.stage_and_get_sample(
            uk, pl["external_uid"], "spk_0", "direct", opus.read_bytes(), 4000, "并发满额", pl["start_time"],
            source="sample_backfill", lease_version=cs["lease_version"],
        )
        # 实例二在实例一落 saturated 之前将 spk_0 清零！
        p2.queue.enqueue(dict(pl, external_uid="s10_reset", full_text="零"))
        p2.queue.commit_ack_atomic(uk, "s10_reset", server_counts={"spk_0": 0}, expected_speakers={"spk_0"})
        # 实例一调用 commit_zero_samples_atomic(already_full=["spk_0"]) -> 严禁落 saturated！
        self.assertTrue(p1.queue.commit_zero_samples_atomic(
            uk, pl["external_uid"], ["spk_0"], cs["lease_version"], already_full_speakers=["spk_0"],
        ))
        with p1.queue._db() as db:
            st, att = db.execute(
                "SELECT status, attempts FROM sample_backfill_speakers WHERE external_uid=?",
                (pl["external_uid"],),
            ).fetchone()
        self.assertEqual(st, "pending")
        self.assertEqual(att, 0)
        self.assertIn("spk_0", p1.queue.load_staged_samples(uk, pl["external_uid"]))

    def test_s11_audio_missing_reopens_automatically_when_file_restored(self):
        opus = self.audio_dir / "s11.opus"
        opus_bytes = _make_valid_ogg_opus(4000, size=3000)
        opus.write_bytes(opus_bytes)
        backup = self.root / "s11.opus.bak"
        row = _legacy_sample_row(duration_sec=4.0, audio_file=str(opus), full_text="缺后放回")
        norm, af = normalize_legacy_record(row, EP_A)
        pl = build_payload(norm)
        ledger = self.root / "2026-12-15" / "transcripts.jsonl"
        ledger.write_text(json.dumps(row, ensure_ascii=False) + "\n", encoding="utf-8")
        uk = push_target_key(self.push_url)
        p = Pusher(self.settings)
        p.queue.enqueue(pl, audio_file=af, raw_speakers_json=json.dumps(row["utterances"]))
        p.queue.ack(pl["external_uid"])
        self.assertEqual(p.scan_sample_backfill_once(), 1)
        # 移走文件再发送 -> 标 audio_missing 且保留父表 payload、释放活跃名额
        shutil.move(str(opus), str(backup))
        self.assertTrue(p.pump_once())
        with p.queue._db() as db:
            st = db.execute("SELECT status FROM sample_backfill_speakers WHERE external_uid=?", (pl["external_uid"],)).fetchone()[0]
            sb_row = db.execute("SELECT status, payload IS NOT NULL FROM sample_backfill WHERE external_uid=?", (pl["external_uid"],)).fetchone()
        self.assertEqual(st, "audio_missing")
        self.assertEqual(sb_row[0], "audio_missing")
        self.assertEqual(sb_row[1], 1)
        self.assertEqual(p.queue.active_sample_candidate_counts(uk).get("spk_0", 0), 0)
        # 原位放回 -> 扫描自动原子重开并成功补传！
        shutil.move(str(backup), str(opus))
        self.assertEqual(p.scan_sample_backfill_once(), 1)
        self.receiver.response_body = {
            "endpoint_id": EP_A, "external_uid": pl["external_uid"], "inserted": 0,
            "samples_stored": 1, "speaker_sample_counts": {"spk_0": 1},
        }
        self.assertTrue(p.pump_once())
        self.assertEqual(len(self.receiver.attempts[-1].get("speaker_samples", [])), 1)

    def test_t1_t2_t3_t4_cleanup_rebind_keyset_order_and_doctor_no_double_count(self):
        # T1：无守卫公开清理 API 已物理删除
        self.assertFalse(hasattr(PushQueue, "clear_staged_samples"))

        # T2：空键改绑同步迁移 sample_staging 与 receipt_failures，零孤儿行
        q_none = PushQueue(self.root, EP_A)
        pl0 = {
            "external_uid": "t2_uid", "endpoint_id": EP_A,
            "start_time": "2026-12-15T10:00:00.000+08:00", "end_time": "2026-12-15T10:00:03.000+08:00",
            "start_ms": 1797300000000, "end_ms": 1797300003000, "duration_sec": 3.0,
            "full_text": "附表迁移", "utterances": [], "room_id": "office",
        }
        q_none.enqueue(pl0)
        c = q_none.claim_next_sendable(lease_ttl=30.0)
        q_none.stage_and_get_sample(
            "", "t2_uid", "spk_0", "direct", b"1234567", 3000, "q", pl0["start_time"],
            source="items", lease_version=c["lease_version"],
        )
        q_none.record_item_receipt_failure_atomic("", "t2_uid", c["lease_version"])
        uk_a = push_target_key(self.push_url)
        qa = PushQueue(self.root, EP_A, push_url=self.push_url)
        self.assertIn("spk_0", qa.load_staged_samples(uk_a, "t2_uid"))
        with qa._db() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM sample_staging WHERE push_url_key=''").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM receipt_failures WHERE push_url_key=''").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT attempts FROM receipt_failures WHERE push_url_key=? AND external_uid='t2_uid'", (uk_a,)).fetchone()[0], 1)

        # T3：100 条同号异稿冲突 + 第 101 条独立 UID 碰撞 seq，以及顺序保序 [A, x, y]
        root3 = self.root / "t3"
        root3.mkdir()
        qa3 = PushQueue(root3, EP_A, push_url=self.push_url)
        with qa3._db(write=True) as db:
            for i in range(1, 101):
                db.execute(
                    "INSERT INTO items(push_url_key, endpoint_id, seq, external_uid, payload, fingerprint, status) "
                    "VALUES (?,?,?,?,?,?,'pending')",
                    (uk_a, EP_A, i, f"c_{i}", "{}", f"fp_a_{i}"),
                )
                db.execute(
                    "INSERT INTO items(push_url_key, endpoint_id, seq, external_uid, payload, fingerprint, status) "
                    "VALUES ('',?,?,?,?,?,'pending')",
                    (EP_A, i, f"c_{i}", "{}", f"fp_u_{i}"),
                )
            db.execute(
                "INSERT INTO items(push_url_key, endpoint_id, seq, external_uid, payload, fingerprint, status) "
                "VALUES ('',?,101,'u_101','{}','fp_101','pending')",
                (EP_A,),
            )
            # 绑定目标已有 seq=101 占位 -> 验证第 101 条跳过 100 冲突并重分配
            db.execute(
                "INSERT INTO items(push_url_key, endpoint_id, seq, external_uid, payload, fingerprint, status) "
                "VALUES (?,?,101,'a_101','{}','fp_a101','pending')",
                (uk_a, EP_A),
            )
        qa3 = PushQueue(root3, EP_A, push_url=self.push_url)
        with qa3._db() as db:
            k101 = db.execute("SELECT push_url_key FROM items WHERE external_uid='u_101'").fetchone()[0]
        self.assertEqual(k101, uk_a)

        # 保序：A 已有 seq=1，空键 x=1, y=2 -> 改绑后顺序为 [a1, x, y]
        root3b = self.root / "t3b"
        root3b.mkdir()
        qb3 = PushQueue(root3b, EP_A, push_url=self.push_url)
        with qb3._db(write=True) as db:
            db.execute("INSERT INTO items(push_url_key, endpoint_id, seq, external_uid, payload, fingerprint, status) VALUES (?,?,1,'a1','{}','fa','pending')", (uk_a, EP_A))
            db.execute("INSERT INTO items(push_url_key, endpoint_id, seq, external_uid, payload, fingerprint, status) VALUES ('',?,1,'x','{}','fx','pending')", (EP_A,))
            db.execute("INSERT INTO items(push_url_key, endpoint_id, seq, external_uid, payload, fingerprint, status) VALUES ('',?,2,'y','{}','fy','pending')", (EP_A,))
        qb3 = PushQueue(root3b, EP_A, push_url=self.push_url)
        with qb3._db() as db:
            order = [r[0] for r in db.execute("SELECT external_uid FROM items WHERE push_url_key=? ORDER BY seq ASC", (uk_a,)).fetchall()]
        self.assertEqual(order, ["a1", "x", "y"])

        # T4：v2 库 A 已 ACK + 空键 pending -> read_queue_status / read_push_diagnostics / doctor 均为 pending=0, unbound_pending=1
        with qb3._db(write=True) as db:
            db.execute("UPDATE items SET status='acked' WHERE push_url_key=?", (uk_a,))
            db.execute("INSERT INTO items(push_url_key, endpoint_id, seq, external_uid, payload, fingerprint, status) VALUES ('',?,9,'ub_only','{}','fu','pending')", (EP_A,))
        self.assertEqual(read_queue_status(root3b, EP_A, self.push_url)["pending"], 0)
        self.assertEqual(read_queue_status(root3b, EP_A, self.push_url)["unbound_pending"], 1)
        diag = read_push_diagnostics(root3b, EP_A, self.push_url)
        self.assertEqual(diag["pending"], 0)
        self.assertEqual(diag["unbound_pending"], 1)

    def test_t5_no_audio_ledger_never_reread_and_t6_plain_ack_triggers_audio_ledger(self):
        # T5：纯无音频台账在任意 ACK / 计数变化后始终 0 B 读取
        l_noa = self.root / "2026-12-15" / "transcripts.jsonl"
        lines = [
            json.dumps(_legacy_sample_row(
                start_time=f"2026-12-15T09:{i // 60:02d}:{i % 60:02d}.000",
                end_time=f"2026-12-15T09:{i // 60:02d}:{i % 60:02d}.500",
                duration_sec=0.5, audio_file="", full_text=f"纯文{i}", utterances=[],
            ), ensure_ascii=False)
            for i in range(120)
        ]
        l_noa.write_text("\n".join(lines) + "\n", encoding="utf-8")
        uk = push_target_key(self.push_url)
        p = Pusher(self.settings)
        p.scan_sample_backfill_once()
        opens = []
        orig_open = Path.open

        def count_open(self_p, *a, **kw):
            if Path(self_p).resolve() == l_noa.resolve():
                opens.append(1)
            return orig_open(self_p, *a, **kw)

        pl0 = {
            "external_uid": "t5_u0", "endpoint_id": EP_A,
            "start_time": "2026-12-15T10:00:00.000+08:00", "end_time": "2026-12-15T10:00:03.000+08:00",
            "start_ms": 1797300000000, "end_ms": 1797300003000, "duration_sec": 3.0,
            "full_text": "新计数", "utterances": [], "room_id": "office",
        }
        p.queue.enqueue(pl0)
        p.queue.commit_ack_atomic(uk, "t5_u0", server_counts={"spk_0": 0}, expected_speakers={"spk_0"})
        with patch.object(Path, "open", count_open):
            p.scan_sample_backfill_once()
        self.assertEqual(opens, [])
        p.queue.enqueue(dict(pl0, external_uid="t5_u1"))
        p.queue.commit_ack_atomic(uk, "t5_u1", server_counts={"spk_0": 1}, expected_speakers={"spk_0"})
        with patch.object(Path, "open", count_open):
            p.scan_sample_backfill_once()
        self.assertEqual(opens, [])

        # T6：队列中无 audio_file 的条目被外部实例纯文 ACK，同台账有音频路径时仍精准触发补样片！
        opus = self.audio_dir / "t6.opus"
        opus.write_bytes(_make_valid_ogg_opus(4000, size=3000))
        row_a = _legacy_sample_row(
            start_time="2026-12-15T14:00:00.000", end_time="2026-12-15T14:00:04.000",
            duration_sec=4.0, audio_file=str(opus), full_text="外部纯文确认",
        )
        na, _ = normalize_legacy_record(row_a, EP_A)
        l_t6 = self.root / "2026-12-16" / "transcripts.jsonl"
        l_t6.parent.mkdir(parents=True, exist_ok=True)
        l_t6.write_text(json.dumps(row_a, ensure_ascii=False) + "\n", encoding="utf-8")
        p.queue.enqueue(build_payload(na))  # 无 audio_file
        self.assertEqual(p.scan_sample_backfill_once(), 0)
        # 外部实例完成旧版纯文 ACK（仍无 audio_file）
        p_ext = Pusher(self.settings)
        p_ext.queue.ack(na["segment_id"])
        self.assertEqual(p.scan_sample_backfill_once(), 1)


class R8GateRegressionTest(unittest.TestCase):
    """覆盖 R8 放行前最后收口项：U2, V1, U11, U10, U8, U9, U12, V2, U4, U6。"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.audio_dir = self.root / "2026-12-15" / "audio"
        self.audio_dir.mkdir(parents=True, exist_ok=True)
        self.receiver = IsolatedReceiver(TOKEN)
        self.push_url = self.receiver.url.replace("/push", "/um11/local-audio-archive/push/" + EP_A)
        self.settings = Settings(
            archive_root=self.root,
            push_url=self.push_url,
            push_token=TOKEN,
            push_timeout_sec=5.0,
            push_retry_sec=0.1,
            backfill_interval_sec=0.0,
            push_timezone="Asia/Shanghai",
            room_id="office",
        )

    def tearDown(self):
        self.receiver.close()
        self.tmp.cleanup()

    @staticmethod
    def _start_raw_server(responder):
        import http.server
        import socketserver

        class H(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                n = int(self.headers.get("Content-Length") or 0)
                if n:
                    self.rfile.read(n)
                responder(self)

        class S(socketserver.ThreadingMixIn, http.server.HTTPServer):
            daemon_threads = True

        srv = S(("127.0.0.1", 0), H)
        th = threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        return srv, th

    def test_u2_non_200_large_or_short_body_preserves_401_halt_and_429_cooldown(self):
        cases = [
            ("401_big", 401, {}, b"x" * (256 * 1024 + 1), False),
            ("429_big", 429, {"Retry-After": "100"}, b"y" * (256 * 1024 + 1), False),
            ("429_short", 429, {"Retry-After": "100"}, b"short", True),
        ]
        for label, status_code, extra_hdrs, body, lie_short in cases:
            with self.subTest(case=label):
                def respond(h, sc=status_code, eh=extra_hdrs, b=body, ls=lie_short):
                    h.send_response(sc)
                    for k, v in eh.items():
                        h.send_header(k, v)
                    h.send_header("Content-Length", str(len(b) + (5 if ls else 0)))
                    h.end_headers()
                    try:
                        h.wfile.write(b)
                        h.wfile.flush()
                    except OSError:
                        pass

                srv, th = self._start_raw_server(respond)
                try:
                    sub = self.root / label
                    sub.mkdir(parents=True, exist_ok=True)
                    url = f"http://127.0.0.1:{srv.server_address[1]}/um11/local-audio-archive/push/{EP_A}"
                    s = Settings(**{**vars(self.settings), "archive_root": sub, "push_url": url})
                    p = Pusher(s)
                    row = _legacy_sample_row(full_text=label)
                    norm, _ = normalize_legacy_record(row, EP_A)
                    p.queue.enqueue(build_payload(norm))
                    self.assertFalse(p.pump_once())
                    uk = push_target_key(url)
                    if status_code == 401:
                        self.assertTrue(p.queue.halted)
                    else:
                        with p.queue._db() as db:
                            bo = db.execute(
                                "SELECT backoff_until FROM target_state WHERE push_url_key=? AND endpoint_id=?",
                                (uk, EP_A),
                            ).fetchone()
                        self.assertIsNotNone(bo)
                        self.assertGreater(bo[0] - time.time(), 80.0)
                finally:
                    srv.shutdown()
                    srv.server_close()
                    th.join(timeout=2.0)

    def test_v1_200_truncated_short_body_returns_false_and_releases_lease(self):
        def respond(h):
            body = b'{"endpoint_id":"' + EP_A.encode() + b'","external_uid":"v1","inserted":1}'
            h.send_response(200)
            h.send_header("Content-Type", "application/json")
            h.send_header("Content-Length", str(len(body) + 5))
            h.end_headers()
            h.wfile.write(body)
            h.wfile.flush()

        srv, th = self._start_raw_server(respond)
        try:
            url = f"http://127.0.0.1:{srv.server_address[1]}/um11/local-audio-archive/push/{EP_A}"
            s = Settings(**{**vars(self.settings), "push_url": url})
            p = Pusher(s)
            row = _legacy_sample_row(full_text="短包200")
            norm, _ = normalize_legacy_record(row, EP_A)
            p.queue.enqueue(build_payload(norm))
            # 绝不向外抛 urllib3 ProtocolError，必须释放租约！
            self.assertFalse(p.pump_once())
            it = p.queue.item(norm["segment_id"])
            self.assertEqual(it["status"], "pending")
            self.assertEqual(it["lease_owner"], "")
            self.assertEqual(it["lease_until"], 0.0)
        finally:
            srv.shutdown()
            srv.server_close()
            th.join(timeout=2.0)

    def test_u11_concurrent_ack_during_sample_scan_skips_stale_cache(self):
        opus = self.audio_dir / "u11.opus"
        opus.write_bytes(_make_valid_ogg_opus(4000, size=3000))
        row = _legacy_sample_row(duration_sec=4.0, audio_file=str(opus), full_text="并发ACK")
        norm, af = normalize_legacy_record(row, EP_A)
        pl = build_payload(norm)
        ledger = self.root / "2026-12-15" / "transcripts.jsonl"
        ledger.write_text(json.dumps(row, ensure_ascii=False) + "\n", encoding="utf-8")
        p = Pusher(self.settings)
        p.queue.enqueue(pl, audio_file=af, raw_speakers_json=json.dumps(row["utterances"]))
        orig_deliv = p.queue.delivered_fingerprints_for_uids
        injected = []

        def ack_after_empty(url_key, uids):
            res = orig_deliv(url_key, uids)
            if not injected:
                injected.append(1)
                Pusher(self.settings).queue.ack(pl["external_uid"])
            return res

        with patch.object(p.queue, "delivered_fingerprints_for_uids", side_effect=ack_after_empty):
            self.assertEqual(p.scan_sample_backfill_once(), 0)
        # 因为 ACK 水位变化，未写入脏缓存，下一轮立即补出 1 项！
        self.assertEqual(p.scan_sample_backfill_once(), 1)

    def test_u10_in_archive_symlink_shares_canonical_audio_key_and_blocks_conflict(self):
        real_opus = self.audio_dir / "real.opus"
        real_opus.write_bytes(_make_valid_ogg_opus(6000, size=3000))
        link_opus = self.audio_dir / "link.opus"
        link_opus.symlink_to(real_opus)
        self.assertEqual(
            normalize_audio_key(str(real_opus), self.root),
            normalize_audio_key("2026-12-15/audio/link.opus", self.root),
        )
        utts_a = [{"speaker": "spk_0", "start_ms": 0, "end_ms": 3000, "text": "符号链接"}]
        utts_ab = [
            {"speaker": "spk_0", "start_ms": 0, "end_ms": 3000, "text": "符号链接"},
            {"speaker": "spk_1", "start_ms": 2000, "end_ms": 5000, "text": "   "},
        ]
        r1 = _legacy_sample_row(
            start_time="2026-12-15T10:00:00.000", end_time="2026-12-15T10:00:06.000",
            duration_sec=6.0, audio_file=str(real_opus), full_text="符号链接", utterances=utts_a,
        )
        r2 = dict(r1, audio_file="2026-12-15/audio/link.opus", utterances=utts_ab)
        ledger = self.root / "2026-12-15" / "transcripts.jsonl"
        ledger.write_text(
            json.dumps(r1, ensure_ascii=False) + "\n" + json.dumps(r2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        n1, _ = normalize_legacy_record(r1, EP_A)
        p = Pusher(self.settings)
        p.queue.enqueue(build_payload(n1))
        p.queue.ack(n1["segment_id"])
        self.assertEqual(p.scan_sample_backfill_once(), 0)
        with p.queue._db() as db:
            rows = db.execute("SELECT audio_key, state FROM audio_evidence WHERE external_uid=?", (n1["segment_id"],)).fetchall()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["state"], "conflict")

    def test_u8_u9_u12_v2_evidence_gate_reopen_order_two_pass_and_window_check(self):
        opus = self.audio_dir / "u8.opus"
        opus.write_bytes(_make_valid_ogg_opus(6000, size=3000))
        utts_a = [{"speaker": "spk_0", "start_ms": 0, "end_ms": 3000, "text": "冲突证据"}]
        utts_ab = [
            {"speaker": "spk_0", "start_ms": 0, "end_ms": 3000, "text": "冲突证据"},
            {"speaker": "spk_1", "start_ms": 2000, "end_ms": 5000, "text": " "},
        ]
        # U8-1：单文件首行 A、中间 100 条填充、末行 A+B -> 扫描完才 wake，最终 conflict 仅发纯文字
        p = Pusher(self.settings)
        r_a = _legacy_sample_row(
            start_time="2026-12-15T10:00:00.000", end_time="2026-12-15T10:00:06.000",
            duration_sec=6.0, audio_file=str(opus), full_text="冲突证据", utterances=utts_a,
        )
        filler = [
            json.dumps(_legacy_sample_row(
                start_time=f"2026-12-15T11:{i // 60:02d}:{i % 60:02d}.000",
                end_time=f"2026-12-15T11:{i // 60:02d}:{i % 60:02d}.500",
                duration_sec=0.5, audio_file="", full_text=f"f{i}", utterances=[],
            ), ensure_ascii=False)
            for i in range(100)
        ]
        ledger = self.root / "2026-12-15" / "transcripts.jsonl"
        ledger.write_text(
            "\n".join([json.dumps(r_a, ensure_ascii=False)] + filler + [
                json.dumps(dict(r_a, utterances=utts_ab), ensure_ascii=False)
            ]) + "\n",
            encoding="utf-8",
        )
        wakes = []
        orig_set = p.wake.set

        def track_wake():
            with p.queue._db() as db:
                ev = db.execute("SELECT state FROM audio_evidence").fetchall()
            wakes.append([r[0] for r in ev])
            orig_set()

        with patch.object(p.wake, "set", side_effect=track_wake):
            p.scan_backfill_once()
        self.assertTrue(wakes)
        self.assertEqual(wakes[0], ["conflict"])

        # U8-2：audio_missing 放回文件 + 台账追加冲突行 -> 必须先汇总证据撤销候选，绝不先重开！
        r_m = _legacy_sample_row(
            start_time="2026-12-15T12:00:00.000", end_time="2026-12-15T12:00:06.000",
            duration_sec=6.0, audio_file=str(opus), full_text="重开顺序", utterances=utts_a,
        )
        nm, afm = normalize_legacy_record(r_m, EP_A)
        plm = build_payload(nm)
        l_m = self.root / "2026-12-16" / "transcripts.jsonl"
        l_m.parent.mkdir(parents=True, exist_ok=True)
        l_m.write_text(json.dumps(r_m, ensure_ascii=False) + "\n", encoding="utf-8")
        p.queue.enqueue(plm, audio_file=afm, raw_speakers_json=json.dumps(utts_a))
        p.queue.ack(plm["external_uid"])
        self.assertEqual(p.scan_sample_backfill_once(), 1)
        bak = self.root / "u8.bak"
        shutil.move(str(opus), str(bak))
        self.assertTrue(p.pump_once())
        shutil.move(str(bak), str(opus))
        with l_m.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(dict(r_m, utterances=utts_ab), ensure_ascii=False) + "\n")
        self.assertEqual(p.scan_sample_backfill_once(), 0)
        self.assertIsNone(p.queue.claim_next_sample_backfill(push_target_key(self.push_url)))

        # U9：verify_item_lease 绑定 audio_evidence（冲突或摘要变即返回 False）
        uk = push_target_key(self.push_url)
        pl_u9 = dict(plm, external_uid="u9_uid", full_text="验租证据")
        ak_u9 = normalize_audio_key(str(opus), self.root)
        ish_a = compute_intervals_sha256(utts_a)
        p.queue.enqueue(pl_u9, audio_file=str(opus), raw_speakers_json=json.dumps(utts_a), raw_speakers_trusted=True)
        c9 = p.queue.claim_next_sendable(lease_ttl=30.0)
        self.assertTrue(p.queue.verify_item_lease(
            uk, "u9_uid", c9["lease_version"], expected_audio_key=ak_u9, expected_intervals_sha256=ish_a,
        ))
        p.queue.record_audio_evidence_batch([(ak_u9, "u9_uid", json.dumps(utts_ab), True)])
        self.assertFalse(p.queue.verify_item_lease(
            uk, "u9_uid", c9["lease_version"], expected_audio_key=ak_u9, expected_intervals_sha256=ish_a,
        ))

        # U12：补片扫描两遍之间改写为 A+B -> 第二遍检出摘要不符，标 conflict 并阻断入队！
        r_12 = _legacy_sample_row(
            start_time="2026-12-15T13:00:00.000", end_time="2026-12-15T13:00:06.000",
            duration_sec=6.0, audio_file=str(opus), full_text="两遍改写", utterances=utts_a,
        )
        n12, _ = normalize_legacy_record(r_12, EP_A)
        l_12 = self.root / "2026-12-17" / "transcripts.jsonl"
        l_12.parent.mkdir(parents=True, exist_ok=True)
        l_12.write_text(json.dumps(r_12, ensure_ascii=False) + "\n", encoding="utf-8")
        p.queue.enqueue(build_payload(n12))
        p.queue.ack(n12["segment_id"])
        orig_reopen = p.queue.reopen_audio_missing_candidates

        def rewrite_between_passes(url_key, arch_root):
            res = orig_reopen(url_key, arch_root)
            l_12.write_text(json.dumps(dict(r_12, utterances=utts_ab), ensure_ascii=False) + "\n", encoding="utf-8")
            return res

        with patch.object(p.queue, "reopen_audio_missing_candidates", side_effect=rewrite_between_passes):
            self.assertEqual(p.scan_sample_backfill_once(), 0)
        self.assertEqual(p.queue.check_audio_evidence(str(opus), n12["segment_id"])[0], "conflict")

        # V2：非直读暂存带正确 A+B 摘要但错窗（3000-5000）必须被拒并按正确窗口重裁！
        wrong_clip = _make_valid_ogg_opus(2000, size=1900)
        right_clip = _make_valid_ogg_opus(2000, size=1600)
        raw_ab = [
            {"speaker": "spk_0", "start_ms": 0, "end_ms": 3000},
            {"speaker": "spk_1", "start_ms": 2000, "end_ms": 5000},
        ]
        ish_ab = compute_intervals_sha256(raw_ab)
        staged_wrong = {
            "spk_0": {
                "clip_window": "3000-5000",
                "sample_sha256": hashlib.sha256(wrong_clip).hexdigest(),
                "duration_ms": 2000,
                "audio_bytes": wrong_clip,
                "quote_text": "冲突证据",
                "occurred_at": r_a["start_time"],
                "validator_version": SAMPLE_VALIDATOR_VERSION,
                "intervals_sha256": ish_ab,
            }
        }
        pl_v2 = {
            "external_uid": "v2_uid", "endpoint_id": EP_A,
            "start_time": "2026-12-15T10:00:00.000+08:00", "end_time": "2026-12-15T10:00:06.000+08:00",
            "start_ms": 1797300000000, "end_ms": 1797300006000, "duration_sec": 6.0,
            "full_text": "错窗拦截", "utterances": [{"speaker": "spk_0", "start_ms": 0, "end_ms": 3000, "text": "错窗拦截"}],
            "room_id": "office",
        }
        with patch("office_asr.samples._clip_with_ffmpeg", return_value=(right_clip, 2000)), \
             patch("office_asr.samples.resolve_ffmpeg", return_value="ffmpeg"):
            got, _, _, _ = extract_speaker_samples_ex(
                pl_v2, str(opus), self.root, {"spk_0"},
                staged_samples=staged_wrong,
                raw_speakers=raw_ab,
                intervals_sha256=ish_ab,
            )
        self.assertEqual(len(got), 1)
        self.assertEqual(base64.b64decode(got[0]["audio_base64"]), right_clip)

    def test_u4_e9ea1ab_writing_recovery_binds_to_unique_legacy_target(self):
        rec_b = IsolatedReceiver(TOKEN)
        self.addCleanup(rec_b.close)
        url_a = self.push_url
        url_b = rec_b.url.replace("/push", "/um11/local-audio-archive/push/" + EP_A)
        db_path = _create_e9ea1ab_baseline_db(self.root, EP_A)
        w_rec = dict(FIXTURE["valid_short_answer"], segment_id="u4_writing_uid", endpoint_id=EP_A)
        stamp_record(w_rec, datetime.fromisoformat(w_rec["start_time"]),
                     datetime.fromisoformat(w_rec["end_time"]), self.settings, endpoint_id=EP_A)
        with closing(sqlite3.connect(db_path)) as db:
            db.execute(
                "UPDATE points SET halted=1, targets=? WHERE endpoint_id=?",
                (json.dumps([{"name": "a", "url": url_a}]), EP_A),
            )
            db.execute(
                "INSERT INTO writing(slot, ledger, pos, record) VALUES (1, '2026-12-15/transcripts.jsonl', 0, ?)",
                (json.dumps(w_rec, ensure_ascii=False),),
            )
            db.commit()
        # 先开 B 再开 A -> 断点稿必须归 A（已暂停），B 不得收到或发出！
        pb = Pusher(Settings(**{**vars(self.settings), "push_url": url_b}))
        self.assertEqual(pb.queue.pending_count(url_key=push_target_key(url_b)), 0)
        self.assertFalse(pb.pump_once())
        pa = Pusher(self.settings)
        self.assertTrue(pa.queue.halted)
        self.assertIsNotNone(pa.queue.item("u4_writing_uid", url_key=push_target_key(url_a)))

    def test_u6_multi_batch_deferral_never_advances_cursor_past_first_deferred_row(self):
        # 第 1 行为活跃空键 u，后续 99 行凑成 2 个 50 行批次
        r_u = _legacy_sample_row(
            start_time="2026-12-15T10:00:00.000", end_time="2026-12-15T10:00:03.000",
            duration_sec=3.0, audio_file="", full_text="u_deferred", utterances=[],
        )
        n_u, _ = normalize_legacy_record(r_u, EP_A)
        q_none = PushQueue(self.root, EP_A)
        q_none.enqueue(build_payload(n_u))
        c_u = q_none.claim_next_sendable(lease_ttl=30.0)
        self.assertEqual(c_u["external_uid"], n_u["segment_id"])

        rest = [
            json.dumps(_legacy_sample_row(
                start_time=f"2026-12-15T10:{1 + i // 60:02d}:{i % 60:02d}.000",
                end_time=f"2026-12-15T10:{1 + i // 60:02d}:{i % 60:02d}.500",
                duration_sec=0.5, audio_file="", full_text=f"rest_{i}", utterances=[],
            ), ensure_ascii=False)
            for i in range(99)
        ]
        ledger = self.root / "2026-12-15" / "transcripts.jsonl"
        ledger.write_text("\n".join([json.dumps(r_u, ensure_ascii=False)] + rest) + "\n", encoding="utf-8")

        pa = Pusher(self.settings)
        uk_a = push_target_key(self.push_url)
        self.assertEqual(pa.scan_backfill_once(), 99)
        prog = pa.queue.get_backfill_progress(uk_a, "2026-12-15/transcripts.jsonl")
        # 游标必须停在 0（绝不越过第 1 批中的暂缓行 u！）
        self.assertEqual(prog["byte_offset"], 0)
        # 释放 u 并追加 tail -> 下次扫描同时补出 u 和 tail！
        with q_none._db(write=True) as db:
            db.execute("UPDATE items SET lease_owner='', lease_until=0 WHERE push_url_key='' AND external_uid=?", (n_u["segment_id"],))
        tail = _legacy_sample_row(
            start_time="2026-12-15T12:00:00.000", end_time="2026-12-15T12:00:03.000",
            duration_sec=3.0, audio_file="", full_text="tail_after", utterances=[],
        )
        n_tail, _ = normalize_legacy_record(tail, EP_A)
        with ledger.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(tail, ensure_ascii=False) + "\n")
        self.assertEqual(pa.scan_backfill_once(), 2)
        self.assertIsNotNone(pa.queue.item(n_u["segment_id"], url_key=uk_a))
        self.assertIsNotNone(pa.queue.item(n_tail["segment_id"], url_key=uk_a))
