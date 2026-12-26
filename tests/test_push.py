"""D0 落盘后轻量推送：合成稿隔离夹具，不访问真实接收端、NAS 或凭据。"""
import contextlib
import io
import json
import tempfile
import threading
import time
import unittest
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
    redact_location,
    redact_push_url,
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
    def __init__(self, token):
        self.token = token
        self.records = []
        self.attempts = []
        self.drop_ack = False
        self.status_code = 200
        self.response_body = None
        self.lock = threading.Lock()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                return

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                auth = self.headers.get("Authorization", "")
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
                    prior = next((row for row in outer.records
                                  if row["endpoint_id"] == body["endpoint_id"]
                                  and row["external_uid"] == body["external_uid"]), None)
                    drop = outer.drop_ack
                    code = outer.status_code
                    custom = outer.response_body
                    if code == 200 and custom is None:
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
                self.end_headers()
                self.wfile.write(data)

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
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
        receiver.close()
        self.assertFalse(pusher.pump_once())
        queue = PushQueue(self.root, FIXTURE["endpoint_a"])
        self.assertEqual(queue.cursor_seq, 0)
        self.assertEqual(
            [item["external_uid"] for item in queue.pending_in_order()],
            [first["segment_id"], second["segment_id"]],
        )
        restored = IsolatedReceiver(FIXTURE["token"])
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
                receiver.status_code, receiver.response_body = code, body
                self.assertFalse(pusher.pump_once())
                self.assertEqual(Pusher(self.settings).queue.cursor_seq, 0)
        self.assertEqual(receiver.attempts, [build_payload(record)] * len(replies))
        self.assertEqual(receiver.records, [])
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

        def slow_receiver(url, *, json, headers, timeout, allow_redirects):
            self.assertFalse(allow_redirects)
            self.assertEqual(headers["Authorization"], "Bearer " + FIXTURE["token"])
            attempts.append(json["external_uid"])
            waiting.set()
            self.assertTrue(release.wait(3))
            reply = Mock(status_code=200)
            reply.json.return_value = dict(inserted=1, endpoint_id=json["endpoint_id"],
                                           external_uid=json["external_uid"])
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
            "https://nas.example.com/other/path/" + ep,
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
            "https://nas.example.com/local-audio-archive/push/a/local-audio-archive/push/b",
            "https://nas.example.com/local-audio-archive/push\\/" + ep,
        ]
        for url in bad_urls:
            with self.subTest(url=url):
                with self.assertRaises(ValueError):
                    resolve_push_endpoint_id(url, "")
                settings = Settings(
                    archive_root=str(self.root),
                    push_url=url,
                    push_token=FIXTURE["token"],
                    push_endpoint_id="",
                )
                self.assertFalse(push_configured(settings))

        # 显式传入带标准路径但含查询串的 URL 同样报错
        with self.assertRaises(ValueError):
            resolve_push_endpoint_id(
                "https://nas.example.com/local-audio-archive/push/" + ep + "?a=1", ep
            )

    def test_mismatched_explicit_endpoint_id_aborts_startup(self):
        from office_asr import capture
        url = "https://nas.example.com/um11/local-audio-archive/push/" + FIXTURE["endpoint_a"]
        with self.assertRaises(ValueError):
            resolve_push_endpoint_id(url, FIXTURE["endpoint_b"])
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
            push_url="https://user:pass@nas.example.com:8443/um11/local-audio-archive/push/" + ep,
            push_token=token,
            push_endpoint_id="",
            push_timeout_sec=0.5,
            push_retry_sec=0.5,
        )
        self.assertEqual(
            redact_push_url(settings.push_url, secret=token),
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
        self.assertNotIn("user:pass", text)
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
            "sso.example.com:9443/login",
        )
        self.assertEqual(redact_location("/auth/login?from=push", secret=token), "/auth/login")
        self.assertEqual(redact_location("", secret=token), "(无 Location)")

        # 301/302/303/307/308 重定向警告（脱敏 Location，无 token / 正文）
        for code in (301, 302, 303, 307, 308):
            reply = Mock(
                status_code=code,
                headers={"Location": "https://user:pw@sso.example.com/login?token=" + token + "&next=/x#f"},
            )
            with self.subTest(redirect=code), \
                 patch("requests.Session.post", return_value=reply), \
                 self.assertLogs("office_asr.push", level="WARNING") as logs:
                self.assertFalse(pusher.pump_once())
            joined = "\n".join(logs.output)
            self.assertIn("HTTP %d" % code, joined)
            self.assertIn("sso.example.com/login", joined)
            self.assertIn("反向代理登录门拦截", joined)
            self.assertIn("POST .../local-audio-archive/push/*", joined)
            self.assertIn("Authorization", joined)
            self.assertNotIn(token, joined)
            self.assertNotIn("user:pw", joined)
            self.assertNotIn("next=/x", joined)
            self.assertNotIn(record["full_text"], joined)

        # 回执字段不匹配：输出脱敏顶层 keys 列表（非 dict 输出类型名）
        for body, expected in (
            ({"inserted": 1, "unexpected": record["full_text"]}, "keys=['inserted', 'unexpected']"),
            ({"endpoint_id": ep, "external_uid": record["segment_id"], "status": "conflict"},
             "keys=['endpoint_id', 'external_uid', 'status']"),
            (["bad", record["full_text"]], "type=list"),
            (None, "type=NoneType"),
        ):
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

    def test_doctor_push_unconfigured_and_readonly_queue_and_probe_branches(self):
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

        # 接入点不一致分支
        mismatch = Settings(
            archive_root=str(self.root),
            push_url="https://nas.example.com/um11/local-audio-archive/push/" + FIXTURE["endpoint_a"],
            push_token=FIXTURE["token"],
            push_endpoint_id=FIXTURE["endpoint_b"],
        )
        ok, text = run_doctor_push(mismatch)
        self.assertFalse(ok)
        self.assertIn("不一致", text)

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

        # 写入合成队列状态以验证只读统计
        q = PushQueue(self.root, ep)
        r1 = self.stamped("valid_short_answer", endpoint_id=ep)
        r2 = self.stamped("valid_dialogue", endpoint_id=ep)
        q.enqueue(build_payload(r1))
        q.enqueue(build_payload(r2))
        q.mark_pending_review(r1["segment_id"], "归属待核")
        q.set_halted(True)
        self.assertEqual(read_queue_status(self.root, ep),
                         {"exists": True, "pending": 1, "pending_review": 1, "halted": True})

        # 探针各状态码与网络/TLS 异常分支
        cases = [
            (Mock(status_code=400, headers={}), True, "✅", "连通且鉴权通过"),
            (Mock(status_code=401, headers={}), False, "❌", "密钥无效或接入点停用"),
            (Mock(status_code=403, headers={}), False, "❌", "密钥无效或接入点停用"),
            (Mock(status_code=302, headers={"Location": "https://sso.example.com/login?tok=" + FIXTURE["token"]}),
             False, "❌", "sso.example.com/login"),
            (Mock(status_code=404, headers={}), False, "❌", "路径或方法未放行"),
            (Mock(status_code=405, headers={}), False, "❌", "路径或方法未放行"),
            (Mock(status_code=200, headers={}), False, "❌", "非预期状态"),
            (requests.exceptions.SSLError("cert fail"), False, "❌", "TLS"),
            (requests.exceptions.ConnectionError("refused"), False, "❌", "连接失败"),
            (requests.exceptions.Timeout("timed out"), False, "❌", "超时"),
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
                # 确认零副作用探针参数
                call = mock_post.call_args
                self.assertEqual(call.kwargs["json"], {})
                self.assertEqual(call.kwargs["headers"]["Authorization"], "Bearer " + FIXTURE["token"])
                self.assertFalse(call.kwargs["allow_redirects"])
                self.assertEqual(call.kwargs["timeout"], 1.5)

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

        # 验证 cmd_doctor 退出码随推送探针结果变化
        import types
        from office_asr import archive, capture, devices, transcribe
        fake_mod = types.SimpleNamespace(__version__="0.0.0")
        with patch.object(transcribe, "pick_compute_device", return_value="cpu"), \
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
