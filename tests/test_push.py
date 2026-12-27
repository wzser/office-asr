"""D0 落盘后轻量推送：合成稿隔离夹具，不访问真实接收端、NAS 或凭据。"""
import contextlib
import io
import json
import os
import sqlite3
import tempfile
import threading
import time
import unittest
from contextlib import closing
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import Mock, patch

from office_asr.config import Settings
from office_asr.push import (
    PushQueue,
    Pusher,
    build_payload,
    probe_push,
    push_configured,
    read_queue_status,
    receipt_matches,
    redact_endpoint_id,
    redact_location,
    redact_push_url,
    resolve_push_config,
    resolve_push_endpoint_id,
    stamp_record,
    to_epoch_ms,
)

FIXTURE = json.loads(
    (Path(__file__).resolve().parent / "fixtures" / "synthetic_segments.json").read_text(
        encoding="utf-8"
    )
)


class IsolatedReceiver:
    def __init__(self, token, port=0):
        self.token = token
        self.records = []
        self.attempts = []
        self.requests = []
        self.drop_ack = False
        self.status_code = 200
        self.response_body = None
        self.response_headers = {}
        self.lock = threading.Lock()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                return

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                auth = self.headers.get("Authorization", "")
                with outer.lock:
                    outer.requests.append({"path": self.path, "auth": auth})
                if self.headers.get_content_type() != "application/json":
                    self.send_error(415)
                    return
                if auth != "Bearer " + outer.token:
                    self.send_response(401)
                    self.end_headers()
                    self.wfile.write(b'{"error":"unauthorized"}')
                    return
                body = json.loads(raw.decode("utf-8"))
                with outer.lock:
                    outer.attempts.append(body)
                    code = outer.status_code
                    custom = outer.response_body
                    extra_headers = dict(outer.response_headers)
                    prior = None
                    if body:
                        prior = next((row for row in outer.records
                                      if row["endpoint_id"] == body["endpoint_id"]
                                      and row["external_uid"] == body["external_uid"]), None)
                    drop = outer.drop_ack
                    if code == 200 and custom is None and body:
                        if prior is None:
                            outer.records.append(body)
                        elif prior != body:
                            code, custom = 409, {"error": "conflict"}
                if drop:
                    self.close_connection = True
                    return
                payload = custom if custom is not None else {
                    "inserted": 0 if prior is not None else 1,
                    "endpoint_id": body.get("endpoint_id"),
                    "external_uid": body.get("external_uid"),
                }
                data = payload if isinstance(payload, bytes) else json.dumps(payload).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                for k, v in extra_headers.items():
                    self.send_header(k, v)
                self.end_headers()
                self.wfile.write(data)

        class _ReusableServer(ThreadingHTTPServer):
            allow_reuse_address = True

        self.httpd = _ReusableServer(("127.0.0.1", port), Handler)
        self.thread = threading.Thread(target=self.httpd.serve_forever, args=(0.02,), daemon=True)
        self.thread.start()

    @property
    def url(self):
        host, port = self.httpd.server_address
        return "http://%s:%s/push" % (host, port)

    def close(self):
        if getattr(self, "_closed", False):
            return
        self._closed = True
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=2)


class PushContractTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.settings = Settings(
            archive_root=str(self.root),
            room_id="office",
            push_url="",
            push_token=FIXTURE["token"],
            push_endpoint_id=FIXTURE["endpoint_a"],
            push_timezone=FIXTURE["timezone"],
            push_timeout_sec=1.0,
            push_retry_sec=0.05,
        )

    def start_receiver(self):
        receiver = IsolatedReceiver(FIXTURE["token"])
        self.addCleanup(receiver.close)
        self.settings.push_url = receiver.url
        return receiver

    def stamped(self, fixture_key, endpoint_id=None):
        record = dict(FIXTURE[fixture_key])
        start = datetime.fromisoformat(record["start_time"])
        end = datetime.fromisoformat(record["end_time"])
        stamp_record(record, start, end, self.settings, endpoint_id=endpoint_id)
        return record

    def test_start_ms_uses_explicit_timezone(self):
        start = datetime(2026, 12, 15, 10, 15, 2, 123000)
        self.assertEqual(
            to_epoch_ms(start, "Asia/Shanghai"),
            1797300902123,
        )

    def test_payload_keeps_ids_and_strips_paths(self):
        record = self.stamped("valid_dialogue")
        payload = build_payload(record)
        self.assertEqual(payload["external_uid"], record["segment_id"])
        self.assertEqual(payload["endpoint_id"], FIXTURE["endpoint_a"])
        self.assertEqual(payload["start_ms"], record["start_ms"])
        self.assertTrue(payload["start_time"].endswith("+08:00"))
        self.assertEqual(payload["full_text"], "今天下午先把方案定下来。")
        self.assertEqual(payload["utterances"][0]["speaker"], "spk_0")
        self.assertEqual(set(payload), {
            "endpoint_id", "external_uid", "start_time", "end_time", "start_ms", "end_ms",
            "duration_sec", "full_text", "utterances", "room_id",
        })
        self.assertEqual(set(payload["utterances"][0]), {"speaker", "start_ms", "end_ms", "text"})
        blob = json.dumps(payload, ensure_ascii=False)
        self.assertNotIn("should-not-be-pushed", blob)
        self.assertNotIn(".opus", blob)

    def test_short_answer_is_kept(self):
        record = self.stamped("valid_short_answer")
        payload = build_payload(record)
        self.assertEqual(payload["full_text"], "好")
        self.assertEqual(len(payload["utterances"]), 1)

    def test_device_contract_examples_match_real_payload_and_receipts(self):
        doc = Path(__file__).resolve().parents[1] / "docs" / "device-push.md"
        markdown = doc.read_text(encoding="utf-8")
        payload = json.loads(markdown.split("```json\n")[1].split("```")[0])
        record = self.stamped("valid_short_answer")
        record["segment_id"] = "a" * 32
        self.assertEqual(payload, build_payload(record))
        receipts = markdown.split("```jsonl\n")[1].split("```")[0].strip().splitlines()
        results = [receipt_matches(json.loads(line), record["endpoint_id"], record["segment_id"])
                   for line in receipts]
        self.assertEqual(results, [True, True, "pending_review"])

    def test_empty_text_is_not_enqueued(self):
        pusher = Pusher(self.settings)
        record = self.stamped("empty_discard")
        self.assertFalse(pusher.enqueue_record(record))
        queue = PushQueue(self.root, FIXTURE["endpoint_a"])
        self.assertEqual(queue.pending_in_order(), [])

    def test_segment_ids_are_stable_and_queue_order_is_monotonic(self):
        first = self.stamped("valid_short_answer")
        second = self.stamped("valid_dialogue")
        self.assertTrue(first["segment_id"])
        self.assertNotEqual(first["segment_id"], second["segment_id"])
        pusher = Pusher(self.settings)
        for record in (first, second, first):
            self.assertTrue(pusher.enqueue_record(record))
        again = PushQueue(self.root, FIXTURE["endpoint_a"])
        self.assertEqual([(row["seq"], row["external_uid"]) for row in again.pending_in_order()],
                         [(1, first["segment_id"]), (2, second["segment_id"])])

    def test_two_endpoints_do_not_share_ids_or_cursor(self):
        a = self.stamped("valid_short_answer", FIXTURE["endpoint_a"])
        other = Settings(**{**self.settings.__dict__, "push_endpoint_id": FIXTURE["endpoint_b"]})
        record = dict(FIXTURE["valid_dialogue"])
        stamp_record(
            record,
            datetime.fromisoformat(record["start_time"]),
            datetime.fromisoformat(record["end_time"]),
            other,
        )
        self.assertEqual(a["endpoint_id"], FIXTURE["endpoint_a"])
        self.assertEqual(record["endpoint_id"], FIXTURE["endpoint_b"])
        qa = PushQueue(self.root, FIXTURE["endpoint_a"])
        qb = PushQueue(self.root, FIXTURE["endpoint_b"])
        record["segment_id"] = a["segment_id"]
        qa.enqueue(build_payload(a))
        qb.enqueue(build_payload(record))
        qa.ack(a["segment_id"])
        self.assertEqual((qa.cursor_seq, qb.cursor_seq), (1, 0))
        self.assertEqual(qb.next_sendable()["payload"], build_payload(record))

    def test_push_success_acks_and_is_idempotent(self):
        receiver = self.start_receiver()
        pusher = Pusher(self.settings)
        record = self.stamped("valid_dialogue")
        self.assertTrue(pusher.enqueue_record(record))
        self.assertTrue(pusher.pump_once())
        self.assertEqual(len(receiver.records), 1)
        self.assertEqual(receiver.records[0]["external_uid"], record["segment_id"])
        queue = PushQueue(self.root, FIXTURE["endpoint_a"])
        self.assertEqual(queue.cursor_seq, 1)
        self.assertTrue(pusher.enqueue_record(record))
        pusher.pump_once()
        self.assertEqual(len(receiver.records), 1)

    def test_disconnect_does_not_drop_queue_and_resumes_in_order(self):
        receiver = self.start_receiver()
        pusher = Pusher(self.settings)
        first = self.stamped("valid_short_answer")
        second = self.stamped("valid_dialogue")
        pusher.enqueue_record(first)
        pusher.enqueue_record(second)
        old_port = receiver.httpd.server_address[1]
        receiver.close()
        self.assertFalse(pusher.pump_once())
        queue = PushQueue(self.root, FIXTURE["endpoint_a"])
        self.assertEqual(queue.cursor_seq, 0)
        self.assertEqual(
            [item["external_uid"] for item in queue.pending_in_order()],
            [first["segment_id"], second["segment_id"]],
        )
        restored = IsolatedReceiver(FIXTURE["token"], port=old_port)
        self.addCleanup(restored.close)
        self.settings.push_url = restored.url
        pusher = Pusher(self.settings)
        self.assertTrue(pusher.pump_once())
        self.assertTrue(pusher.pump_once())
        self.assertEqual(
            [row["external_uid"] for row in restored.records],
            [first["segment_id"], second["segment_id"]],
        )
        self.assertEqual(PushQueue(self.root, FIXTURE["endpoint_a"]).cursor_seq, 2)

    def test_lost_ack_retries_same_id_without_duplicate_store(self):
        receiver = self.start_receiver()
        receiver.drop_ack = True
        pusher = Pusher(self.settings)
        record = self.stamped("valid_dialogue")
        pusher.enqueue_record(record)
        self.assertFalse(pusher.pump_once())
        self.assertEqual(len(receiver.records), 1)
        self.assertEqual(PushQueue(self.root, FIXTURE["endpoint_a"]).cursor_seq, 0)
        receiver.drop_ack = False
        self.assertTrue(pusher.pump_once())
        self.assertEqual(len(receiver.records), 1)
        self.assertEqual(PushQueue(self.root, FIXTURE["endpoint_a"]).cursor_seq, 1)
        self.assertEqual(receiver.attempts, [build_payload(record)] * 2)

    def test_restart_loads_unacked_queue(self):
        receiver = self.start_receiver()
        pusher = Pusher(self.settings)
        record = self.stamped("valid_dialogue")
        pusher.enqueue_record(record)
        restarted = Pusher(self.settings)
        self.assertTrue(restarted.pump_once())
        self.assertEqual(receiver.records[0]["external_uid"], record["segment_id"])

    def test_pending_review_blocks_continuous_cursor(self):
        queue = PushQueue(self.root, FIXTURE["endpoint_a"])
        first = self.stamped("valid_short_answer")
        second = self.stamped("valid_dialogue")
        queue.enqueue(build_payload(first))
        queue.enqueue(build_payload(second))
        queue.mark_pending_review(first["segment_id"], "归属待核")
        queue.ack(second["segment_id"])
        self.assertEqual(queue.cursor_seq, 0)
        later = queue.item(second["segment_id"])
        self.assertEqual(later["status"], "acked")
        gap = queue.item(first["segment_id"])
        self.assertEqual(gap["status"], "pending_review")

    def test_replaceable_targets_and_send_after_hook(self):
        queue = PushQueue(self.root, FIXTURE["endpoint_a"])
        queue.set_targets([
            {"name": "direct", "url": "http://127.0.0.1:9/direct"},
            {"name": "relay", "url": "http://127.0.0.1:9/relay"},
        ])
        queue.set_send_after_ms(1797300960000)
        loaded = PushQueue(self.root, FIXTURE["endpoint_a"])
        self.assertEqual([t["name"] for t in loaded.targets], ["direct", "relay"])
        self.assertEqual(loaded.send_after_ms, 1797300960000)
        early = self.stamped("valid_short_answer")
        pusher = Pusher(self.settings)
        self.assertFalse(pusher.enqueue_record(early))

    def test_incremental_start_is_inclusive_and_uses_segment_start_not_end(self):
        pusher = Pusher(self.settings)
        record = self.stamped("valid_short_answer")
        pusher.queue.set_send_after_ms(record["start_ms"] + 1)
        self.assertFalse(pusher.enqueue_record(record))
        pusher.queue.set_send_after_ms(record["start_ms"])
        self.assertTrue(pusher.enqueue_record(record))
        self.assertEqual(pusher.queue.next_sendable()["seq"], 1)

    def test_offset_and_milliseconds_describe_the_same_instant(self):
        record = dict(FIXTURE["valid_short_answer"])
        stamp_record(record, datetime.fromisoformat("2026-12-14T21:15:02.123999-05:00"),
                     datetime.fromisoformat("2026-12-15T02:15:04+00:00"), self.settings)
        self.assertEqual(record["start_time"], "2026-12-15T10:15:02.123+08:00")
        self.assertEqual((record["start_ms"], record["end_ms"]), (1797300902123, 1797300904000))

    def test_mismatched_receipt_does_not_ack(self):
        receiver = self.start_receiver()
        receiver.response_body = {
            "inserted": 1,
            "endpoint_id": FIXTURE["endpoint_b"],
            "external_uid": "wrong",
        }
        pusher = Pusher(self.settings)
        record = self.stamped("valid_dialogue")
        pusher.enqueue_record(record)
        self.assertFalse(pusher.pump_once())
        self.assertEqual(PushQueue(self.root, FIXTURE["endpoint_a"]).cursor_seq, 0)

    def test_only_matching_explicit_receipts_can_ack(self):
        ep, uid = FIXTURE["endpoint_a"], "000000000001"
        ids = {"endpoint_id": ep, "external_uid": uid}
        for inserted in (0, 1):
            self.assertIs(receipt_matches(dict(ids, inserted=inserted), ep, uid), True)
        cases = [
            None, [], {}, {"inserted": 1}, {"inserted": 0}, ids,
            {"endpoint_id": ep, "inserted": 1}, {"external_uid": uid, "inserted": 1},
            dict(ids, endpoint_id=FIXTURE["endpoint_b"], inserted=1),
            dict(ids, external_uid="other", inserted=0),
            dict(ids, inserted=0, error="conflict"),
            dict(ids, inserted=1, status="unknown"),
            dict(ids, inserted=0, status="conflict"),
            dict(ids, inserted=0, status="rejected"),
            dict(ids, status="failed"), {"status": "pending_review"},
            dict(ids, status="pending_review", inserted=0),
            dict(ids, status="pending_review", reason="extra"),
            dict(ids, status="pending_review", external_uid="other"),
            dict(ids, status="pending_review", endpoint_id=FIXTURE["endpoint_b"]),
            *(dict(ids, inserted=x) for x in (False, True, -1, 2, None, "1", 1.0)),
        ]
        for response in cases:
            with self.subTest(response=response):
                self.assertIs(receipt_matches(response, ep, uid), False)
        self.assertIs(receipt_matches({"endpoint_id": ep, "external_uid": 1,
                                       "inserted": 1}, ep, "1"), False)

    def test_old_um_and_conflicting_receipts_keep_the_same_head(self):
        receiver = self.start_receiver()
        pusher = Pusher(self.settings)
        first = self.stamped("valid_short_answer")
        pusher.enqueue_record(first)
        pusher.enqueue_record(self.stamped("valid_dialogue"))
        uid = first["segment_id"]
        ids = {"endpoint_id": first["endpoint_id"], "external_uid": uid}
        for body in ({"inserted": 1}, {}, dict(ids, status="conflict", inserted=0),
                     dict(ids, inserted=1, status="unknown"), dict(ids, status="rejected")):
            receiver.response_body = body
            with self.subTest(body=body):
                self.assertFalse(pusher.pump_once())
                self.assertEqual(pusher.queue.cursor_seq, 0)
                # L3：畸形回执触发单条持久化退避（不污染全局退避）；状态仍为 pending 且仍在队首
                self.assertEqual(pusher.queue.item(uid)["status"], "pending")
                self.assertEqual(pusher._endpoint_backoff_until, 0.0)
                with pusher.queue._db(write=True) as db:
                    db.execute("UPDATE items SET next_retry_at=0 WHERE external_uid=?", (uid,))
                    db.execute("DELETE FROM receipt_failures WHERE external_uid=?", (uid,))
                self.assertEqual(pusher.queue.next_sendable()["external_uid"], uid)

    def test_review_gap_survives_restart_and_later_ack(self):
        receiver = self.start_receiver()
        pusher = Pusher(self.settings)
        first = self.stamped("valid_short_answer")
        second = self.stamped("valid_dialogue")
        pusher.enqueue_record(first)
        pusher.enqueue_record(second)
        uid = first["segment_id"]
        receiver.response_body = {"endpoint_id": first["endpoint_id"], "external_uid": uid,
                                  "status": "pending_review"}
        self.assertTrue(pusher.pump_once())
        receiver.response_body = None
        restarted = Pusher(self.settings)
        self.assertTrue(restarted.pump_once())
        queue = Pusher(self.settings).queue
        self.assertIsNone(queue.next_sendable())
        self.assertEqual(queue.item(uid)["status"], "pending_review")
        self.assertEqual(queue.item(second["segment_id"])["status"], "acked")
        self.assertEqual(queue.cursor_seq, 0)
        queue.ack(uid)
        self.assertEqual(Pusher(self.settings).queue.cursor_seq, 2)

    def test_queue_refuses_conflicting_payload_and_other_point(self):
        pusher = Pusher(self.settings)
        first = self.stamped("valid_short_answer")
        self.assertTrue(pusher.enqueue_record(first))
        self.assertFalse(pusher.enqueue_record(dict(first, full_text="不同内容")))
        self.assertFalse(pusher.enqueue_record(dict(first, endpoint_id=FIXTURE["endpoint_b"])))
        self.assertEqual(pusher.queue.next_sendable()["payload"], build_payload(first))

    def test_restart_does_not_ingest_history_even_if_stamped(self):
        old = self.root / "2020-01-01" / "transcripts.jsonl"
        old.parent.mkdir()
        old.write_text(json.dumps(self.stamped("valid_dialogue")) + "\n", encoding="utf-8")
        self.assertIsNone(Pusher(self.settings).queue.next_sendable())

    def test_rejected_point_stays_paused_across_restart_other_point_can_send(self):
        receiver = self.start_receiver()
        pusher = Pusher(self.settings)
        first = self.stamped("valid_short_answer")
        pusher.enqueue_record(first)
        for code in (401, 403):
            with self.subTest(http=code):
                pusher.queue.set_halted(False)
                receiver.status_code = code
                self.assertFalse(pusher.pump_once())
                receiver.status_code = 200
                restarted = Pusher(self.settings)
                self.assertTrue(restarted.queue.halted)
                self.assertFalse(restarted.pump_once())
                self.assertEqual(restarted.queue.cursor_seq, 0)
                self.assertEqual(len(restarted.queue.pending_in_order()), 1)
        self.assertEqual(receiver.records, [])
        other = Settings(**{**vars(self.settings), "push_endpoint_id": FIXTURE["endpoint_b"]})
        second = Pusher(other)
        second.enqueue_record(dict(first, endpoint_id=other.push_endpoint_id))
        self.assertTrue(second.pump_once())
        pusher.queue.set_halted(False)
        self.assertTrue(pusher.pump_once())
        self.assertEqual(len(receiver.records), 2)

    def test_invalid_json_no_ack_redirect_and_outage_do_not_advance(self):
        receiver = self.start_receiver()
        pusher = Pusher(self.settings)
        record = self.stamped("valid_dialogue")
        pusher.enqueue_record(record)
        ids = json.dumps({"endpoint_id": record["endpoint_id"], "external_uid": record["segment_id"]})
        ambiguous = (ids[:-1] + ', "inserted": 2, "inserted": 1}').encode()
        replies = ((200, b""), (200, b"not-json"), (200, ambiguous), (204, b""), (307, {}), (503, {}))
        for code, body in replies:
            with self.subTest(code=code, body=body):
                pusher._endpoint_backoff_until = 0.0
                with pusher.queue._db(write=True) as db:
                    db.execute("UPDATE items SET next_retry_at=0")
                receiver.status_code, receiver.response_body = code, body
                self.assertFalse(pusher.pump_once())
                self.assertEqual(Pusher(self.settings).queue.cursor_seq, 0)
        self.assertEqual(receiver.attempts, [build_payload(record)] * len(replies))
        self.assertEqual(receiver.records, [])
        pusher._endpoint_backoff_until = 0.0
        with pusher.queue._db(write=True) as db:
            db.execute("UPDATE items SET next_retry_at=0")
        receiver.status_code, receiver.response_body = 200, None
        self.assertTrue(pusher.pump_once())
        self.assertEqual(receiver.records, [build_payload(record)])

    def test_same_id_different_body_cannot_be_confirmed_as_duplicate(self):
        receiver = self.start_receiver()
        pusher = Pusher(self.settings)
        first = self.stamped("valid_short_answer")
        other = build_payload(dict(first, full_text="冲突"))
        receiver.records.append(other)
        pusher.enqueue_record(first)
        self.assertFalse(pusher.pump_once())
        self.assertEqual(receiver.records, [other])
        self.assertEqual(pusher.queue.cursor_seq, 0)
        self.assertEqual(pusher.queue.next_sendable()["payload"], build_payload(first))

    def test_missing_recording_start_cannot_be_replaced_by_delivery_time(self):
        pusher = Pusher(self.settings)
        for field in ("start_time", "start_ms"):
            record = self.stamped("valid_dialogue")
            del record[field]
            self.assertFalse(pusher.enqueue_record(record))
        self.assertIsNone(pusher.queue.next_sendable())

    def test_inflight_request_does_not_block_ledger_or_trigger_parallel_flush(self):
        self.settings.push_url = "http://127.0.0.1:9/"
        pusher = Pusher(self.settings)
        ledger = self.root / "transcripts.jsonl"
        waiting, release = threading.Event(), threading.Event()
        attempts = []

        def slow_receiver(url, *, data=None, json=None, headers, timeout, allow_redirects, **kwargs):
            self.assertFalse(allow_redirects)
            self.assertEqual(headers["Authorization"], "Bearer " + FIXTURE["token"])
            body = json if json is not None else __import__("json").loads(data.decode("utf-8"))
            attempts.append(body["external_uid"])
            waiting.set()
            self.assertTrue(release.wait(3))
            reply = Mock(status_code=200)
            reply.json.return_value = dict(inserted=1, endpoint_id=body["endpoint_id"],
                                           external_uid=body["external_uid"])
            return reply

        def archive(name):
            r = dict(FIXTURE[name])
            pusher.archive_record(ledger, r, datetime.fromisoformat(r["start_time"]),
                                  datetime.fromisoformat(r["end_time"]))
            return r["segment_id"]

        with patch("requests.Session.post", side_effect=slow_receiver):
            pusher.start()
            try:
                first = archive("valid_short_answer")
                self.assertTrue(waiting.wait(3))
                second = archive("valid_dialogue")
                self.assertEqual(len(ledger.read_bytes().splitlines()), 2)
                self.assertEqual(len(pusher.queue.pending_in_order()), 2)
                self.assertEqual(attempts, [first])
            finally:
                release.set()
                pusher.stop()
        self.assertEqual(attempts, [first, second])
        self.assertEqual(pusher.queue.cursor_seq, 2)

    def test_incomplete_settings_and_audio_only_never_open_the_push_queue(self):
        from office_asr import capture
        self.settings.push_url = "http://127.0.0.1:9/"
        with patch.object(capture, "resolve_ffmpeg", return_value=None):
            for name in ("push_url", "push_token", "push_endpoint_id", "transcribe"):
                with self.subTest(name=name), patch.object(self.settings, name, ""):
                    cap = capture.Capture(self.settings, auto_server=False)
                    self.assertIsNone(cap.pusher)
        self.assertFalse((self.root / "push_state").exists())

    def test_archive_hook_writes_ledger_when_receiver_down(self):
        import numpy as np
        from office_asr import capture

        receiver = self.start_receiver()
        receiver.close()
        settings = Settings(
            archive_root=str(self.root),
            room_id="office",
            transcribe=True,
            push_url=receiver.url,
            push_token=FIXTURE["token"],
            push_endpoint_id=FIXTURE["endpoint_a"],
            push_timezone="Asia/Shanghai",
            push_timeout_sec=0.3,
            calibrate=False,
        )
        cap = capture.Capture(settings, auto_server=False)
        cap.ffmpeg = None
        frames = [np.zeros((512, 1), dtype=np.float32)]
        start = datetime(2026, 12, 15, 10, 16, 10)
        end = datetime(2026, 12, 15, 10, 16, 18)
        with patch.object(capture, "compress_to_opus", lambda *a, **k: Path(a[2]).write_bytes(b"opus")), \
             patch.object(cap, "_request_asr", return_value={
                 "text": "好",
                 "sentences": [{"speaker": "spk_0", "start_ms": 10, "end_ms": 400, "text": "好"}],
             }), \
             patch.dict("sys.modules", soundfile=Mock(write=lambda path, data, sr: Path(path).write_bytes(b"wav"))):
            t0 = time.monotonic()
            cap._archive_one(frames, start, end)
            elapsed = time.monotonic() - t0
        self.assertLess(elapsed, 1.0)
        ledger = next(self.root.glob("*/transcripts.jsonl"))
        row = json.loads(ledger.read_text(encoding="utf-8").splitlines()[0])
        self.assertEqual(row["full_text"], "好")
        self.assertTrue(row["segment_id"])
        self.assertEqual(row["endpoint_id"], FIXTURE["endpoint_a"])
        self.assertIn("start_ms", row)
        queue = PushQueue(self.root, FIXTURE["endpoint_a"])
        self.assertEqual(len(queue.pending_in_order()), 1)
        self.assertEqual(queue.pending_in_order()[0]["payload"]["full_text"], "好")

    def test_infer_endpoint_id_from_url_and_two_var_push_flow(self):
        ep = FIXTURE["endpoint_a"]
        self.assertEqual(
            resolve_push_endpoint_id("https://nas.example.com/local-audio-archive/push/" + ep, ""),
            ep,
        )
        self.assertEqual(
            resolve_push_endpoint_id("https://nas.example.com:8443/um11/local-audio-archive/push/" + ep, ""),
            ep,
        )
        self.assertEqual(
            resolve_push_endpoint_id("https://nas.example.com/a/b/local-audio-archive/push/room_1.ok", "  "),
            "room_1.ok",
        )
        self.assertEqual(
            resolve_push_endpoint_id("http://127.0.0.1:9/push", ep),
            ep,
        )
        self.assertEqual(
            resolve_push_endpoint_id("https://nas.example.com/um11/local-audio-archive/push/" + ep, ep),
            ep,
        )
        # 仅传 URL + Token（不传 push_endpoint_id）也能完成归档推送与去重
        from office_asr import capture
        receiver = self.start_receiver()
        subpath_url = receiver.url.replace("/push", "/um11/local-audio-archive/push/" + ep)
        settings = Settings(
            archive_root=str(self.root),
            room_id="office",
            transcribe=True,
            push_url=subpath_url,
            push_token=FIXTURE["token"],
            push_endpoint_id="",
            push_timezone=FIXTURE["timezone"],
            push_timeout_sec=1.0,
            push_retry_sec=0.05,
        )
        self.assertTrue(push_configured(settings))
        with patch.object(capture, "resolve_ffmpeg", return_value=None):
            cap = capture.Capture(settings, auto_server=False)
        self.assertIsNotNone(cap.pusher)
        self.assertEqual(cap.pusher.queue.endpoint_id, ep)
        record = self.stamped("valid_dialogue", endpoint_id=ep)
        self.assertTrue(cap.pusher.enqueue_record(record))
        with self.assertLogs("office_asr.push", level="INFO") as logs:
            self.assertTrue(cap.pusher.pump_once())
        joined = "\n".join(logs.output)
        self.assertIn("已推送分段 %s（inserted=1，cursor=1）" % record["segment_id"][:8], joined)
        self.assertNotIn(FIXTURE["token"], joined)
        self.assertNotIn(record["full_text"], joined)
        # 新队列再次发送相同段号与正文时，接收端返回 inserted=0
        dup_settings = Settings(**{**vars(settings), "archive_root": str(self.root / "dup")})
        dup_pusher = Pusher(dup_settings)
        self.assertTrue(dup_pusher.enqueue_record(record))
        with self.assertLogs("office_asr.push", level="INFO") as logs:
            self.assertTrue(dup_pusher.pump_once())
        self.assertIn("已推送分段 %s（inserted=0，cursor=1）" % record["segment_id"][:8], "\n".join(logs.output))

    def test_invalid_push_urls_rejected(self):
        ep = FIXTURE["endpoint_a"]
        bad_urls = [
            "",
            "ftp://nas.example.com/local-audio-archive/push/" + ep,
            "https://user:pass@nas.example.com/local-audio-archive/push/" + ep,
            "https://@nas.example.com/local-audio-archive/push/" + ep,
            "https://nas.example.com:noport/local-audio-archive/push/" + ep,
            "https://nas.example.com:/local-audio-archive/push/" + ep,
            "https://example.invalid:/um11/local-audio-archive/push/a",
            "https://[::1]:/local-audio-archive/push/" + ep,
            "https://nas.example.com:65536/local-audio-archive/push/" + ep,
            "https://nas.example.com:0/local-audio-archive/push/" + ep,
            "https://nas.example.com/\u3000/local-audio-archive/push/" + ep,
            "https://nas.example.com/<tag>/local-audio-archive/push/" + ep,
            "https://nas.example.com/other/path/" + ep,
            "https://nas.example.com/local-audio-archive/push",
            "https://nas.example.com/um11/local-audio-archive/push",
            "https://nas.example.com/local-audio-archive/push/",
            "https://nas.example.com/local-audio-archive/push/" + ep + "/",
            "https://nas.example.com/local-audio-archive/push/" + ep + "/extra",
            "https://nas.example.com/local-audio-archive/push/" + ep + "?token=secret",
            "https://nas.example.com/local-audio-archive/push/" + ep + "#",
            "https://nas.example.com/local-audio-archive/push/" + ep + "#frag",
            "https://nas.example.com/local-audio-archive/push/../" + ep,
            "https://nas.example.com/um11/../local-audio-archive/push/" + ep,
            "https://nas.example.com/local-audio-archive/push/./" + ep,
            "https://nas.example.com/local-audio-archive/push/ep%2d1",
            "https://nas.example.com/local-audio-archive/push%2f" + ep,
            "https://nas.example.com//local-audio-archive/push/" + ep,
            "https://nas.example.com/local-audio-archive/push/bad$id",
            "https://nas.example.com/local-audio-archive/push/ep..1",
            "https://nas.example.com/local-audio-archive/push/_room",
            "https://nas.example.com/local-audio-archive/push/a/local-audio-archive/push/b",
            "https://nas.example.com/local-audio-archive/push\\/" + ep,
        ]
        for url in bad_urls:
            with self.subTest(url=url):
                with self.assertRaises(ValueError) as ctx:
                    resolve_push_endpoint_id(url, "")
                self.assertIsNone(ctx.exception.__cause__)
                settings = Settings(
                    archive_root=str(self.root),
                    push_url=url,
                    push_token=FIXTURE["token"],
                    push_endpoint_id="",
                )
                self.assertFalse(push_configured(settings))

        # 显式传入 ID 时，标准路径缺末段、查询串、userinfo、畸形主机也一律拒绝且不回显敏感片段
        for url in (
            "https://nas.example.com/local-audio-archive/push",
            "https://nas.example.com/um11/local-audio-archive/push",
            "https://nas.example.com/local-audio-archive/push/" + ep + "?a=1",
            "https://secretuser:secretpass@nas.example.com/push",
            "https://secretuser:secretpass@nas：8080/push",
        ):
            with self.subTest(explicit_url=url):
                with self.assertRaises(ValueError) as ctx:
                    resolve_push_endpoint_id(url, ep)
                self.assertIsNone(ctx.exception.__cause__)
                self.assertNotIn("secretuser", str(ctx.exception))
                self.assertNotIn("secretpass", str(ctx.exception))
                self.assertNotIn(ep, str(ctx.exception))

        # 全角冒号等畸形 URL 经 redact_push_url / doctor 处理不得回显 userinfo
        malformed = "https://secretuser:secretpass@nas：8080/local-audio-archive/push/" + ep
        self.assertNotIn("secretuser", redact_push_url(malformed))
        self.assertNotIn("secretpass", redact_push_url(malformed))

    def test_whitespace_normalization_and_userinfo_config_redaction(self):
        from office_asr import capture, cli
        ep = FIXTURE["endpoint_a"]
        token = FIXTURE["token"]
        receiver = self.start_receiver()
        clean_path = "/um11/local-audio-archive/push/" + ep
        clean_url = receiver.url.replace("/push", clean_path)
        padded = Settings(
            archive_root=str(self.root),
            room_id="office",
            transcribe=True,
            push_url="  " + clean_url + "  ",
            push_token="  " + token + "  ",
            push_endpoint_id="  ",
            push_timeout_sec=1.0,
            push_retry_sec=0.05,
        )
        cfg = resolve_push_config(padded)
        self.assertEqual((cfg.url, cfg.token, cfg.endpoint_id), (clean_url, token, ep))
        # PushConfig 全字段均隐去 repr（含 endpoint_id）
        overlap_cfg = resolve_push_config(Settings(
            archive_root=str(self.root),
            push_url=receiver.url.replace("/push", "/um11/local-audio-archive/push/" + token),
            push_token=token,
            push_endpoint_id="",
        ))
        self.assertNotIn(token, repr(overlap_cfg))
        self.assertEqual(repr(overlap_cfg), "PushConfig()")

        # DEBUG/INFO 日志级别下 urllib3/urllib3.connection/requests 不得向控制台或日志文件泄露重叠凭据或坏头查询串
        log_file = self.root / "debug.log"
        overlap_url = receiver.url.replace("/push", "/um11/local-audio-archive/push/" + token)
        overlap_settings = Settings(
            archive_root=str(self.root / "dbg_q"),
            push_url=overlap_url,
            push_token=token,
            push_endpoint_id="",
            log_level="DEBUG",
            log_file=str(log_file),
            push_timeout_sec=1.0,
            push_retry_sec=0.05,
        )
        receiver.status_code = 200
        stdout_buf = io.StringIO()
        import logging as _logging
        root_logger = _logging.getLogger()
        saved_level = root_logger.level
        saved_handlers = list(root_logger.handlers)
        http_names = ("urllib3", "urllib3.connection", "urllib3.connectionpool", "requests")
        saved_http_levels = {name: _logging.getLogger(name).level for name in http_names}
        try:
            # 先分离原 handler，避免 basicConfig(force=True) 关闭原 handler
            root_logger.handlers[:] = []
            with contextlib.redirect_stdout(stdout_buf):
                cli._setup_logging(overlap_settings)
                dbg_pusher = Pusher(overlap_settings)
                dbg_rec = self.stamped("valid_dialogue", endpoint_id=token)
                dbg_pusher.enqueue_record(dbg_rec)
                with patch.object(dbg_pusher, "_loop", return_value=None):
                    dbg_pusher.start()
                    dbg_pusher.stop()
                self.assertTrue(dbg_pusher.pump_once())
            for name in http_names:
                self.assertEqual(_logging.getLogger(name).level, _logging.ERROR)
        finally:
            for h in list(root_logger.handlers):
                root_logger.removeHandler(h)
                try:
                    h.close()
                except Exception:
                    pass
            root_logger.handlers[:] = saved_handlers
            root_logger.setLevel(saved_level)
            for name, lvl in saved_http_levels.items():
                _logging.getLogger(name).setLevel(lvl)
        self.assertEqual(root_logger.level, saved_level)
        self.assertEqual(root_logger.handlers, saved_handlers)
        for name, lvl in saved_http_levels.items():
            self.assertEqual(_logging.getLogger(name).level, lvl)
        self.assertNotIn(token, stdout_buf.getvalue())
        self.assertNotIn(token, log_file.read_text(encoding="utf-8"))

        # 真实回环畸形响应头（坏行置于 Location 前/后）在 INFO 与 DEBUG 下控制台和文件均零泄露
        def make_bad_hdr_server(bad_before_location):
            class BadHdrHandler(BaseHTTPRequestHandler):
                def log_message(self, format, *args):
                    return

                def do_POST(self):
                    length = int(self.headers.get("Content-Length", "0"))
                    self.rfile.read(length)
                    if bad_before_location:
                        raw = (
                            b"HTTP/1.1 302 Found\r\n"
                            b"MalformedHeaderNoColon\r\n"
                            b"Location: /login?ticket=SYNTHETIC-QUERY\r\n"
                            b"Content-Length: 0\r\n\r\n"
                        )
                    else:
                        raw = (
                            b"HTTP/1.1 302 Found\r\n"
                            b"Location: /login?ticket=SYNTHETIC-QUERY\r\n"
                            b"MalformedHeaderNoColon\r\n"
                            b"Content-Length: 0\r\n\r\n"
                        )
                    self.connection.sendall(raw)

            srv = ThreadingHTTPServer(("127.0.0.1", 0), BadHdrHandler)
            th = threading.Thread(target=srv.serve_forever, args=(0.02,), daemon=True)
            th.start()
            self.addCleanup(lambda: (srv.shutdown(), srv.server_close(), th.join(timeout=2)))
            return "http://127.0.0.1:%s/um11/local-audio-archive/push/%s" % (srv.server_address[1], token)

        for bad_before in (True, False):
            bad_url = make_bad_hdr_server(bad_before)
            for lvl_name in ("INFO", "DEBUG"):
                out_hdr = io.StringIO()
                lf = self.root / ("badhdr_%s_%s.log" % (bad_before, lvl_name))
                s_hdr = Settings(
                    archive_root=str(self.root / ("badq_%s_%s" % (bad_before, lvl_name))),
                    push_url=bad_url,
                    push_token=token,
                    push_endpoint_id="",
                    log_level=lvl_name,
                    log_file=str(lf),
                    push_timeout_sec=1.0,
                    push_retry_sec=0.05,
                )
                try:
                    root_logger.handlers[:] = []
                    with contextlib.redirect_stdout(out_hdr):
                        cli._setup_logging(s_hdr)
                        p_hdr = Pusher(s_hdr)
                        p_hdr.enqueue_record(self.stamped("valid_dialogue", endpoint_id=token))
                        self.assertFalse(p_hdr.pump_once())
                        res_hdr = probe_push(s_hdr)
                        self.assertFalse(res_hdr["ok"])
                finally:
                    for h in list(root_logger.handlers):
                        root_logger.removeHandler(h)
                        try:
                            h.close()
                        except Exception:
                            pass
                    root_logger.handlers[:] = saved_handlers
                    root_logger.setLevel(saved_level)
                    for name, lvl in saved_http_levels.items():
                        _logging.getLogger(name).setLevel(lvl)
                for blob in (out_hdr.getvalue(), lf.read_text(encoding="utf-8"), res_hdr["summary"]):
                    self.assertNotIn(token, blob)
                    self.assertNotIn("SYNTHETIC-QUERY", blob)
                    self.assertNotIn("Failed to parse headers", blob)
                    self.assertNotIn("unparsed data", blob)
        # probe 与实际发送均使用规范化后的 url 与 token（无 %20、无 401 paused）
        receiver.status_code = 400
        res = probe_push(padded)
        self.assertTrue(res["ok"])
        self.assertEqual(receiver.requests[-1], {"path": clean_path, "auth": "Bearer " + token})

        receiver.status_code = 200
        pusher = Pusher(padded)
        record = self.stamped("valid_dialogue", endpoint_id=ep)
        pusher.enqueue_record(record)
        self.assertTrue(pusher.pump_once())
        self.assertEqual(receiver.requests[-1], {"path": clean_path, "auth": "Bearer " + token})
        self.assertFalse(pusher.queue.halted)

        # repr(settings) 与 config 输出均不得泄露 URL（userinfo/query）与 token 或与 token 相同的 endpoint_id
        secret_url = "https://u:" + token + "@nas.example.com/local-audio-archive/push/" + ep + "?k=" + token
        leaky = Settings(archive_root=str(self.root), push_url=secret_url, push_token=token, push_endpoint_id=token)
        self.assertNotIn(token, repr(leaky))
        self.assertNotIn("secret", repr(leaky))
        self.assertEqual(redact_endpoint_id(token, secret=token), "***")
        cfg_file = self.root / "leaky.json"
        cfg_file.write_text(json.dumps({
            "push_url": secret_url,
            "push_token": token,
            "push_endpoint_id": token,
        }), encoding="utf-8")
        out = io.StringIO()
        with patch.dict(os.environ, {"HOME": str(self.root)}, clear=True), contextlib.redirect_stdout(out):
            cli.main(["config", "--config", str(cfg_file)])
        self.assertNotIn(token, out.getvalue())

        # userinfo URL 与内部空白 token 在 Capture 初始化时直接中止
        with patch.object(capture, "resolve_ffmpeg", return_value=None):
            with self.assertRaises(ValueError):
                capture.Capture(Settings(
                    archive_root=str(self.root),
                    transcribe=True,
                    push_url="http://user:pass@127.0.0.1:9/push",
                    push_token=token,
                    push_endpoint_id=ep,
                ), auto_server=False)
            with self.assertRaises(ValueError):
                capture.Capture(Settings(
                    archive_root=str(self.root),
                    transcribe=True,
                    push_url=clean_url,
                    push_token="bad token",
                    push_endpoint_id="",
                ), auto_server=False)

    def test_mismatched_explicit_endpoint_id_aborts_startup(self):
        from office_asr import capture
        url = "https://nas.example.com/um11/local-audio-archive/push/" + FIXTURE["endpoint_a"]
        with self.assertRaises(ValueError) as ctx:
            resolve_push_endpoint_id(url, FIXTURE["endpoint_b"])
        self.assertNotIn(FIXTURE["endpoint_a"], str(ctx.exception))
        self.assertNotIn(FIXTURE["endpoint_b"], str(ctx.exception))
        settings = Settings(
            archive_root=str(self.root),
            transcribe=True,
            push_url=url,
            push_token=FIXTURE["token"],
            push_endpoint_id=FIXTURE["endpoint_b"],
        )
        with self.assertRaises(ValueError):
            Pusher(settings)
        with patch.object(capture, "resolve_ffmpeg", return_value=None):
            with self.assertRaises(ValueError):
                capture.Capture(settings, auto_server=False)
        self.assertFalse((self.root / "push_state").exists())

    def test_startup_summary_log_is_redacted(self):
        ep = FIXTURE["endpoint_a"]
        token = FIXTURE["token"]
        settings = Settings(
            archive_root=str(self.root),
            push_url="https://nas.example.com:8443/um11/local-audio-archive/push/" + ep,
            push_token=token,
            push_endpoint_id="",
            push_timeout_sec=0.5,
            push_retry_sec=0.5,
        )
        self.assertEqual(
            redact_push_url("https://user:pass@nas.example.com:8443/um11/local-audio-archive/push/" + ep, secret=token),
            "https://nas.example.com:8443/um11/local-audio-archive/push",
        )
        pusher = Pusher(settings)
        pusher.enqueue_record(self.stamped("valid_dialogue", endpoint_id=ep))
        pusher.queue.set_halted(True)
        with patch.object(pusher, "_loop", return_value=None), \
             self.assertLogs("office_asr.push", level="INFO") as logs:
            pusher.start()
            pusher.stop()
        text = "\n".join(logs.output)
        self.assertIn("https://nas.example.com:8443/um11/local-audio-archive/push", text)
        self.assertIn("endpoint_id=" + ep, text)
        self.assertIn("pending=1", text)
        self.assertIn("halted=True", text)
        self.assertNotIn(token, text)
        self.assertNotIn("今天下午先把方案定下来", text)

    def test_redirect_mismatch_and_conflict_diagnostic_logs(self):
        token = FIXTURE["token"]
        ep = FIXTURE["endpoint_a"]
        record = self.stamped("valid_dialogue", endpoint_id=ep)
        self.settings.push_url = "https://nas.example.com/um11/local-audio-archive/push/" + ep
        pusher = Pusher(self.settings)
        pusher.enqueue_record(record)

        self.assertEqual(
            redact_location("https://user:pw@sso.example.com:9443/login?next=/a&tok=" + token + "#h", secret=token),
            "https://sso.example.com:9443/login",
        )
        self.assertEqual(
            redact_location("https://sso.example.com/login;jsessionid=TEMP123?next=other", secret=token),
            "https://sso.example.com/***",
        )
        self.assertEqual(
            redact_location("https://sso.example.com/sso/ticket/TEMP123", secret=token),
            "https://sso.example.com/sso/***",
        )
        self.assertEqual(redact_location("/auth/login?from=push", secret=token), "/auth/***")
        self.assertEqual(redact_location("/login?from=push", secret=token), "/login")
        self.assertEqual(redact_location("http://127.0.0.1:SYNTHETIC/login?next=HIDDEN", secret=token), "<invalid-host>")
        self.assertEqual(redact_location("https://example.invalid;jsessionid=TEMP123/login", secret=token), "<invalid-host>")
        self.assertEqual(redact_location("https://host%3Fticket%3DTEMP123/login", secret=token), "<invalid-host>")
        self.assertEqual(redact_location("https://example.invalid\\secret/login", secret=token), "<invalid-host>")
        self.assertEqual(redact_location("https://example.invalid:/login", secret=token), "<invalid-host>")
        self.assertEqual(redact_location("https://999.999.999.999/login", secret=token), "<invalid-host>")
        self.assertEqual(redact_location("https://sso.example.invalid./login", secret=token), "https://sso.example.invalid./login")
        self.assertEqual(redact_location("https://sso.example.invalid../login", secret=token), "<invalid-host>")
        self.assertEqual(redact_location("", secret=token), "(无 Location)")

        # 回环响应返回含畸形 host 的 302 Location：doctor 与 pump_once 均输出 <invalid-host> 且零泄露
        bad_host_receiver = self.start_receiver()
        bad_host_receiver.status_code = 302
        bad_host_url = bad_host_receiver.url.replace("/push", "/um11/local-audio-archive/push/" + ep)
        bad_settings = Settings(**{**vars(self.settings), "push_url": bad_host_url})
        bad_pusher = Pusher(bad_settings)
        bad_pusher.enqueue_record(record)
        for bad_loc in (
            "https://example.invalid;jsessionid=TEMP123/login",
            "https://host%3Fticket%3DTEMP123/login",
            "https://example.invalid\\secret/login",
        ):
            bad_host_receiver.response_headers = {"Location": bad_loc}
            with self.subTest(bad_loc=bad_loc), \
                 self.assertLogs("office_asr.push", level="WARNING") as logs:
                self.assertFalse(bad_pusher.pump_once())
            joined = "\n".join(logs.output)
            self.assertIn("<invalid-host>", joined)
            self.assertNotIn("TEMP123", joined)
            self.assertNotIn("jsessionid", joined)
            self.assertNotIn("ticket", joined)
            self.assertNotIn("secret", joined)
            bad_probe = probe_push(bad_settings)
            self.assertFalse(bad_probe["ok"])
            self.assertIn("<invalid-host>", bad_probe["summary"])
            self.assertNotIn("TEMP123", bad_probe["summary"])
            self.assertNotIn("jsessionid", bad_probe["summary"])
            self.assertNotIn("ticket", bad_probe["summary"])
            self.assertNotIn("secret", bad_probe["summary"])
        self.settings.push_url = "https://nas.example.com/um11/local-audio-archive/push/" + ep

        # 301/302/303/307/308 重定向警告（仅 scheme://host[:port] + 极简静态首段，无参数/动态段/token/正文）
        for code in (301, 302, 303, 307, 308):
            reply = Mock(
                status_code=code,
                headers={"Location": "https://user:pw@sso.example.com/sso/ticket/TEMP123;jsessionid=SID?token=" + token + "#f"},
            )
            with self.subTest(redirect=code), \
                 patch("requests.Session.post", return_value=reply), \
                 self.assertLogs("office_asr.push", level="WARNING") as logs:
                self.assertFalse(pusher.pump_once())
            joined = "\n".join(logs.output)
            self.assertIn("HTTP %d" % code, joined)
            self.assertIn("https://sso.example.com/sso/***", joined)
            self.assertIn("反向代理登录门拦截", joined)
            self.assertIn("POST .../local-audio-archive/push/*", joined)
            self.assertIn("Authorization", joined)
            self.assertNotIn(token, joined)
            self.assertNotIn("user:pw", joined)
            self.assertNotIn("TEMP123", joined)
            self.assertNotIn("jsessionid", joined)
            self.assertNotIn("SID", joined)
            self.assertNotIn(record["full_text"], joined)

        # 真实回环返回畸形 302 Location 端口：pump_once 与 probe_push 均不崩溃且不泄露 SYNTHETIC/HIDDEN
        receiver = self.start_receiver()
        receiver.status_code = 302
        receiver.response_headers = {"Location": "http://127.0.0.1:SYNTHETIC/login?next=HIDDEN"}
        syn_url = receiver.url.replace("/push", "/um11/local-audio-archive/push/" + ep)
        syn_settings = Settings(**{**vars(self.settings), "push_url": syn_url})
        syn_pusher = Pusher(syn_settings)
        syn_pusher.enqueue_record(record)
        with self.assertLogs("office_asr.push", level="WARNING") as logs:
            self.assertFalse(syn_pusher.pump_once())
        joined = "\n".join(logs.output)
        self.assertNotIn("SYNTHETIC", joined)
        self.assertNotIn("HIDDEN", joined)
        self.assertEqual(syn_pusher.queue.cursor_seq, 0)
        bad_probe = probe_push(syn_settings)
        self.assertFalse(bad_probe["ok"])
        self.assertNotIn("SYNTHETIC", bad_probe["summary"])
        self.assertNotIn("HIDDEN", bad_probe["summary"])
        self.settings.push_url = "https://nas.example.com/um11/local-audio-archive/push/" + ep

        # 回执字段不匹配：仅输出契约字段名集合与未知键数，严禁打印恶意转写正文顶层键
        for body, expected in (
            ({"inserted": 1, record["full_text"]: "x"}, "known_keys=['inserted'], unknown_keys=1"),
            ({"endpoint_id": ep, "external_uid": record["segment_id"], "status": "conflict"},
             "known_keys=['endpoint_id', 'external_uid', 'status'], unknown_keys=0"),
            (["bad", record["full_text"]], "type=list"),
            (None, "type=NoneType"),
        ):
            pusher._endpoint_backoff_until = 0.0
            with pusher.queue._db(write=True) as db:
                db.execute("UPDATE items SET next_retry_at=0")
                db.execute("DELETE FROM receipt_failures")
            reply = Mock(status_code=200, headers={})
            reply.json.return_value = body
            with self.subTest(receipt=body), \
                 patch("requests.Session.post", return_value=reply), \
                 self.assertLogs("office_asr.push", level="WARNING") as logs:
                self.assertFalse(pusher.pump_once())
            joined = "\n".join(logs.output)
            self.assertIn(expected, joined)
            self.assertNotIn(token, joined)
            self.assertNotIn(record["full_text"], joined)

        # 409 同号异稿冲突：ERROR 日志，保留队首不推进游标
        pusher._endpoint_backoff_until = 0.0
        with pusher.queue._db(write=True) as db:
            db.execute("UPDATE items SET next_retry_at=0")
        reply_409 = Mock(status_code=409, headers={})
        with patch("requests.Session.post", return_value=reply_409), \
             self.assertLogs("office_asr.push", level="ERROR") as logs:
            self.assertFalse(pusher.pump_once())
        joined = "\n".join(logs.output)
        self.assertIn("409", joined)
        self.assertIn("同号异稿冲突", joined)
        self.assertIn("人工排查", joined)
        self.assertNotIn(token, joined)
        self.assertNotIn(record["full_text"], joined)
        self.assertEqual(pusher.queue.cursor_seq, 0)
        self.assertEqual(pusher.queue.next_sendable()["external_uid"], record["segment_id"])

    def test_ack_log_with_pending_review_gap_keeps_cursor(self):
        ep = FIXTURE["endpoint_a"]
        receiver = self.start_receiver()
        self.settings.push_url = receiver.url.replace("/push", "/um11/local-audio-archive/push/" + ep)
        pusher = Pusher(self.settings)
        first = self.stamped("valid_short_answer", endpoint_id=ep)
        second = self.stamped("valid_dialogue", endpoint_id=ep)
        pusher.enqueue_record(first)
        pusher.enqueue_record(second)
        receiver.response_body = {"endpoint_id": ep, "external_uid": first["segment_id"], "status": "pending_review"}
        self.assertTrue(pusher.pump_once())
        receiver.response_body = None
        with self.assertLogs("office_asr.push", level="INFO") as logs:
            self.assertTrue(pusher.pump_once())
        self.assertIn("已推送分段 %s（inserted=1，cursor=0）" % second["segment_id"][:8], "\n".join(logs.output))

    def test_doctor_push_unconfigured_and_readonly_queue_and_probe_branches(self):
        import builtins
        import requests
        from office_asr import cli

        def run_doctor_push(settings):
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                result = cli._doctor_push(settings)
            return result, out.getvalue()

        # 未配置分支
        unconf = Settings(archive_root=str(self.root), push_url="", push_token="", push_endpoint_id="")
        ok, text = run_doctor_push(unconf)
        self.assertTrue(ok)
        self.assertIn("未启用", text)
        self.assertFalse((self.root / "push_state").exists())

        # 配置不全分支
        partial = Settings(archive_root=str(self.root), push_url="https://nas.example.com/local-audio-archive/push/" + FIXTURE["endpoint_a"],
                           push_token="", push_endpoint_id="")
        ok, text = run_doctor_push(partial)
        self.assertFalse(ok)
        self.assertIn("❌", text)

        # 接入点不一致分支（不回显原始 ID）
        mismatch = Settings(
            archive_root=str(self.root),
            push_url="https://nas.example.com/um11/local-audio-archive/push/" + FIXTURE["endpoint_a"],
            push_token=FIXTURE["token"],
            push_endpoint_id=FIXTURE["endpoint_b"],
        )
        ok, text = run_doctor_push(mismatch)
        self.assertFalse(ok)
        self.assertIn("不一致", text)
        self.assertNotIn(FIXTURE["endpoint_a"], text)
        self.assertNotIn(FIXTURE["endpoint_b"], text)

        # 只读检查：无队列目录时不创建目录
        ep = FIXTURE["endpoint_a"]
        configured = Settings(
            archive_root=str(self.root),
            push_url="https://nas.example.com/um11/local-audio-archive/push/" + ep,
            push_token=FIXTURE["token"],
            push_endpoint_id="",
            push_timeout_sec=1.5,
        )
        self.assertEqual(read_queue_status(self.root, ep),
                         {"exists": False, "pending": 0, "pending_review": 0, "halted": False})
        self.assertFalse((self.root / "push_state").exists())

        # 写入合成队列状态并切换为 WAL 模式关闭，验证只读检测不创建 -wal/-shm 且不改主库字节和 mtime
        q = PushQueue(self.root, ep, push_url=configured.push_url)
        r1 = self.stamped("valid_short_answer", endpoint_id=ep)
        r2 = self.stamped("valid_dialogue", endpoint_id=ep)
        q.enqueue(build_payload(r1))
        q.enqueue(build_payload(r2))
        q.mark_pending_review(r1["segment_id"], "归属待核")
        q.set_halted(True)
        db_path = self.root / "push_state" / "queue.sqlite3"
        with closing(sqlite3.connect(db_path)) as db:
            db.execute("PRAGMA journal_mode=WAL")
        before_files = sorted(p.name for p in db_path.parent.iterdir())
        before_bytes = db_path.read_bytes()
        before_mtime = db_path.stat().st_mtime_ns
        self.assertEqual(before_files, ["queue.sqlite3"])
        self.assertEqual(read_queue_status(self.root, ep),
                         {"exists": True, "pending": 1, "pending_review": 1, "halted": True})
        self.assertEqual(sorted(p.name for p in db_path.parent.iterdir()), before_files)
        self.assertEqual(db_path.read_bytes(), before_bytes)
        self.assertEqual(db_path.stat().st_mtime_ns, before_mtime)

        # 探针各状态码与网络/TLS 异常分支
        cases = [
            (Mock(status_code=400, headers={}), True, "✅", "先鉴权再拒绝空正文的约定接收端"),
            (Mock(status_code=401, headers={}), False, "❌", "密钥无效或接入点停用"),
            (Mock(status_code=403, headers={}), False, "❌", "密钥无效或接入点停用"),
            (Mock(status_code=302, headers={"Location": "https://sso.example.com/login;jsessionid=TEMP123?tok=" + FIXTURE["token"]}),
             False, "❌", "https://sso.example.com/***"),
            (Mock(status_code=404, headers={}), False, "❌", "路径或方法未放行"),
            (Mock(status_code=405, headers={}), False, "❌", "路径或方法未放行"),
            (Mock(status_code=200, headers={}), False, "❌", "非预期状态"),
            (requests.exceptions.SSLError("cert fail"), False, "❌", "TLS"),
            (requests.exceptions.ConnectionError("refused"), False, "❌", "连接失败"),
            (requests.exceptions.Timeout("timed out"), False, "❌", "超时"),
            (ValueError("SYNTHETIC"), False, "❌", "畸形"),
        ]
        for effect, expected_ok, icon, needle in cases:
            with self.subTest(effect=repr(effect)):
                mock_post = Mock(side_effect=effect) if isinstance(effect, Exception) else Mock(return_value=effect)
                with patch("requests.Session.post", mock_post):
                    ok, text = run_doctor_push(configured)
                self.assertEqual(ok, expected_ok)
                self.assertIn(icon, text)
                self.assertIn(needle, text)
                self.assertIn("pending=1，pending_review=1，halted=True", text)
                self.assertNotIn(FIXTURE["token"], text)
                self.assertNotIn("TEMP123", text)
                self.assertNotIn("SYNTHETIC", text)
                call = mock_post.call_args
                self.assertEqual(call.kwargs["json"], {})
                self.assertEqual(call.kwargs["headers"]["Authorization"], "Bearer " + FIXTURE["token"])
                self.assertFalse(call.kwargs["allow_redirects"])
                self.assertEqual(call.kwargs["timeout"], 1.5)

        # 缺 requests 依赖时优雅返回失败结论而不中断
        real_import = builtins.__import__
        def no_requests(name, *args, **kwargs):
            if name == "requests":
                raise ImportError("missing requests")
            return real_import(name, *args, **kwargs)
        with patch("builtins.__import__", side_effect=no_requests):
            ok, text = run_doctor_push(configured)
        self.assertFalse(ok)
        self.assertIn("缺少依赖 requests", text)

        # 验证 trust_env=False
        captured_trust_env = []
        real_post = Mock(return_value=Mock(status_code=400, headers={}))
        def fake_post(session_self, *args, **kwargs):
            captured_trust_env.append(session_self.trust_env)
            return real_post(*args, **kwargs)
        with patch("requests.Session.post", new=fake_post):
            res = probe_push(configured)
        self.assertTrue(res["ok"])
        self.assertEqual(captured_trust_env, [False])

        # 完整 CLI doctor 测试：清空 OFFICE_ASR_* 并隔离 HOME，确认 WAL 目录零新增文件、主库字节与 mtime 不变
        import types
        from office_asr import archive, capture, devices, transcribe
        fake_home = self.root / "fake_home"
        fake_home.mkdir()
        fake_mod = types.SimpleNamespace(__version__="0.0.0")
        with patch.dict(os.environ, {"HOME": str(fake_home)}, clear=True), \
             patch.object(transcribe, "pick_compute_device", return_value="cpu"), \
             patch.object(archive, "resolve_ffmpeg", return_value="/usr/bin/ffmpeg"), \
             patch.object(devices, "list_input_devices", return_value=[]), \
             patch.object(capture, "port_open", return_value=False), \
             patch("importlib.import_module", return_value=fake_mod):
            cfg_ok = self.root / "doctor_ok.json"
            cfg_ok.write_text(json.dumps({
                "archive_root": str(self.root),
                "push_url": configured.push_url,
                "push_token": FIXTURE["token"],
                "bank_path": "",
            }), encoding="utf-8")
            with patch.object(requests.Session, "post", return_value=Mock(status_code=400, headers={})), \
                 contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(cli.main(["doctor", "--config", str(cfg_ok)]), 0)
            with patch.object(requests.Session, "post", return_value=Mock(status_code=401, headers={})), \
                 contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(cli.main(["doctor", "--config", str(cfg_ok)]), 1)
        self.assertEqual(sorted(p.name for p in db_path.parent.iterdir()), before_files)
        self.assertEqual(db_path.read_bytes(), before_bytes)
        self.assertEqual(db_path.stat().st_mtime_ns, before_mtime)

    def test_wal_snapshot_consistency_and_permission_error(self):
        import shutil as _shutil
        from office_asr import cli
        ep = FIXTURE["endpoint_a"]
        root = self.root / "wal_race"
        q = PushQueue(root, ep)
        r1 = self.stamped("valid_short_answer", endpoint_id=ep)
        r2 = self.stamped("valid_dialogue", endpoint_id=ep)
        q.enqueue(build_payload(r1))
        q.mark_pending_review(r1["segment_id"], "归属待核")
        db_path = root / "push_state" / "queue.sqlite3"
        writer = sqlite3.connect(db_path)
        writer.execute("PRAGMA journal_mode=WAL")
        writer.execute("PRAGMA wal_autocheckpoint=0")
        writer.execute("BEGIN IMMEDIATE")
        payload_json = json.dumps(build_payload(r2), ensure_ascii=False, sort_keys=True)
        writer.execute(
            "INSERT INTO items(endpoint_id,seq,external_uid,payload,fingerprint,status) "
            "VALUES (?,?,?,?,?,'pending')",
            (ep, 2, r2["segment_id"], payload_json, "fp2"),
        )
        writer.execute("UPDATE points SET halted=1 WHERE endpoint_id=?", (ep,))
        # 再入一条确保最终为 pending=2, pending_review=1, halted=True
        r3 = self.stamped("valid_dialogue", endpoint_id=ep)
        r3["segment_id"] = "b" * 32
        writer.execute(
            "INSERT INTO items(endpoint_id,seq,external_uid,payload,fingerprint,status) "
            "VALUES (?,?,?,?,?,'pending')",
            (ep, 3, r3["segment_id"], json.dumps(build_payload(r3), ensure_ascii=False, sort_keys=True), "fp3"),
        )
        writer.commit()

        # 场景 1：在复制主库后、复制 -wal 前关闭最后写连接（触发自动 checkpoint 删除 -wal），重试后应读到最新 2/1/True
        real_copyfile = _shutil.copyfile
        closed_once = {"done": False}
        def close_between_copies(src, dst):
            res = real_copyfile(src, dst)
            if Path(src).resolve() == db_path.resolve() and not closed_once["done"]:
                closed_once["done"] = True
                writer.close()
            return res

        with patch("office_asr.push.shutil.copyfile", side_effect=close_between_copies):
            state = read_queue_status(root, ep)
        self.assertTrue(closed_once["done"])
        self.assertEqual(state, {"exists": True, "pending": 2, "pending_review": 1, "halted": True})
        self.assertEqual(sorted(p.name for p in db_path.parent.iterdir()), ["queue.sqlite3"])

        # 场景 2：持续 wal_checkpoint(TRUNCATE) 导致每次重试签名都变化，必须明确报错退出非 0
        writer2 = sqlite3.connect(db_path)
        writer2.execute("PRAGMA journal_mode=WAL")
        writer2.execute("PRAGMA wal_autocheckpoint=0")
        seq_counter = {"n": 10}
        def mutate_every_copy(src, dst):
            res = real_copyfile(src, dst)
            if Path(src).resolve() == db_path.resolve():
                seq_counter["n"] += 1
                writer2.execute("UPDATE points SET halted=? WHERE endpoint_id=?", (seq_counter["n"] % 2, ep))
                writer2.commit()
                writer2.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            return res

        try:
            with patch("office_asr.push.shutil.copyfile", side_effect=mutate_every_copy):
                with self.assertRaises(sqlite3.OperationalError):
                    read_queue_status(root, ep)
            settings = Settings(
                archive_root=str(root),
                push_url="https://nas.example.com/um11/local-audio-archive/push/" + ep,
                push_token=FIXTURE["token"],
                push_endpoint_id="",
            )
            out = io.StringIO()
            with patch("office_asr.push.shutil.copyfile", side_effect=mutate_every_copy), \
                 patch("requests.Session.post", return_value=Mock(status_code=400, headers={})), \
                 contextlib.redirect_stdout(out):
                self.assertFalse(cli._doctor_push(settings))
            self.assertIn("队列读取失败", out.getvalue())
        finally:
            writer2.close()

        # 场景 3：无权限目录不得误报“未创建/0/0/False”（非 root 运行）
        if hasattr(os, "geteuid") and os.geteuid() != 0:
            locked_root = self.root / "locked_arch"
            locked_dir = locked_root / "push_state"
            locked_dir.mkdir(parents=True)
            PushQueue(locked_root, ep)
            os.chmod(locked_dir, 0o000)
            try:
                settings = Settings(
                    archive_root=str(locked_root),
                    push_url="https://nas.example.com/um11/local-audio-archive/push/" + ep,
                    push_token=FIXTURE["token"],
                    push_endpoint_id="",
                )
                out = io.StringIO()
                with patch("requests.Session.post", return_value=Mock(status_code=400, headers={})), \
                     contextlib.redirect_stdout(out):
                    self.assertFalse(cli._doctor_push(settings))
                self.assertIn("队列读取失败", out.getvalue())
                self.assertNotIn("尚未创建", out.getvalue())
            finally:
                os.chmod(locked_dir, 0o700)

        # 场景 4：同目录符号链接 queue.sqlite3 -> data.sqlite3 + 活动 data.sqlite3-wal → 返回最新 2/1/True
        sym_root = self.root / "sym_wal"
        sym_dir = sym_root / "push_state"
        sym_dir.mkdir(parents=True)
        real_db = sym_dir / "data.sqlite3"
        sym_db = sym_dir / "queue.sqlite3"
        sym_db.symlink_to("data.sqlite3")
        with closing(sqlite3.connect(real_db)) as db:
            db.executescript("""
                CREATE TABLE points (
                    endpoint_id TEXT PRIMARY KEY, replay_namespace TEXT NOT NULL, targets TEXT DEFAULT '[]',
                    send_after_ms INTEGER, halted INTEGER DEFAULT 0);
                CREATE TABLE items (
                    endpoint_id TEXT NOT NULL, seq INTEGER NOT NULL, external_uid TEXT NOT NULL, payload TEXT,
                    fingerprint TEXT NOT NULL, status TEXT NOT NULL, reason TEXT DEFAULT '',
                    PRIMARY KEY(endpoint_id, seq), UNIQUE(endpoint_id, external_uid));
            """)
            db.execute("INSERT INTO points(endpoint_id,replay_namespace,halted) VALUES (?,'ns',0)", (ep,))
            db.execute("INSERT INTO items VALUES (?,1,'u1','{}','fp1','pending_review','归属待核')", (ep,))
            db.execute("INSERT INTO items VALUES (?,2,'u2','{}','fp2','pending','')", (ep,))
            db.commit()
        sym_writer = sqlite3.connect(real_db)
        try:
            sym_writer.execute("PRAGMA journal_mode=WAL")
            sym_writer.execute("PRAGMA wal_autocheckpoint=0")
            sym_writer.execute("INSERT INTO items VALUES (?,3,'u3','{}','fp3','pending','')", (ep,))
            sym_writer.execute("UPDATE points SET halted=1 WHERE endpoint_id=?", (ep,))
            sym_writer.commit()
            self.assertTrue((sym_dir / "data.sqlite3-wal").exists())
            self.assertEqual(read_queue_status(sym_root, ep),
                             {"exists": True, "pending": 2, "pending_review": 1, "halted": True})
        finally:
            sym_writer.close()

        # 场景 5：初始 DELETE 模式，复制前并发切换为 WAL 并关闭 → 源目录零 -wal/-shm 残留且读到最新状态
        switch_root = self.root / "del_to_wal"
        switch_dir = switch_root / "push_state"
        q_sw = PushQueue(switch_root, ep)
        q_sw.enqueue(build_payload(r1))
        q_sw.mark_pending_review(r1["segment_id"], "归属待核")
        q_sw.enqueue(build_payload(r2))
        sw_db = switch_dir / "queue.sqlite3"
        switched = {"done": False}
        def switch_mode_on_first_copy(src, dst):
            if Path(src).resolve() == sw_db.resolve() and not switched["done"]:
                switched["done"] = True
                w = sqlite3.connect(sw_db)
                try:
                    w.execute("PRAGMA journal_mode=WAL")
                    w.execute(
                        "INSERT INTO items(endpoint_id,seq,external_uid,payload,fingerprint,status,reason) "
                        "VALUES (?,3,'u3','{}','fp3','pending','')",
                        (ep,),
                    )
                    w.execute("UPDATE points SET halted=1 WHERE endpoint_id=?", (ep,))
                    w.commit()
                finally:
                    w.close()
            return real_copyfile(src, dst)

        with patch("office_asr.push.shutil.copyfile", side_effect=switch_mode_on_first_copy):
            sw_state = read_queue_status(switch_root, ep)
        self.assertTrue(switched["done"])
        self.assertEqual(sw_state, {"exists": True, "pending": 2, "pending_review": 1, "halted": True})
        self.assertEqual(sorted(p.name for p in switch_dir.iterdir()), ["queue.sqlite3"])
