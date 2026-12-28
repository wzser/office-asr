"""Protocol and production path tests. All identities, audio and receipts synthetic."""

import json
import os
import stat
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch

import numpy as np

from office_asr.bank import SpeakerBank
from office_asr.config import Settings
from office_asr.feedback import SpeakerSync, feedback_for
from office_asr.push import Pusher, push_target_key, receipt_matches
from office_asr.server import parse_context


def reply(groups, rev="12", enabled=True, endpoint="pt"):
    return {
        "v": 1,
        "endpoint_id": endpoint,
        "revision": rev,
        "enabled": enabled,
        "unchanged": False,
        "groups": groups,
    }


class SyncTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.path = self.root / "bank.json"
        self.generation = "a" * 32
        self.sync = SpeakerSync(self.path, "key", "pt", "service", "room")
        self.observe()

    def observe(self):
        self.sync.observe(self.generation)
        self.ticket = self.sync.prepare("key", "pt")

    def groups(self):
        return feedback_for(self.path, self.generation, self.sync.session)

    def test_shared_contract_and_retraction(self):
        self.assertEqual(self.ticket[1], {"v": 1})
        groups = {"spk_22": "gA", "spk_13": "gA"}
        self.assertTrue(self.sync.accept(self.ticket, reply(groups)))
        self.assertEqual(self.groups(), groups)
        if os.name == "posix":
            metadata = Path(self.sync.path).stat()
            self.assertEqual(stat.S_IMODE(metadata.st_mode), 0o600)
            self.assertEqual(metadata.st_uid, os.geteuid())
        self.assertFalse(self.sync.accept(self.ticket, reply({}, "9")))
        self.assertTrue(self.sync.accept(self.ticket, reply({"spk_22": "gB"}, "0013")))
        self.assertEqual(self.groups(), {"spk_22": "gB"})
        self.assertTrue(self.sync.accept(self.ticket, reply({}, "14", False)))
        self.assertFalse(self.sync.accept(self.ticket, reply(groups, "13")))
        self.assertFalse(self.sync.accept(self.ticket, reply(groups, "14")))
        self.assertEqual(self.groups(), {})
        self.assertTrue(self.sync.accept(self.ticket, reply(groups, "9" * 70)))

    def test_missing_or_invalid_optional_reply_never_clears_or_blocks_ack(self):
        groups = {"spk_13": "g"}
        self.sync.accept(self.ticket, reply(groups))
        for invalid in [
            None,
            [],
            {},
            reply({"spk_22": ""}),
            reply({"x\u0000": "g"}),
            reply({"x": "\ud800"}),
            reply({}, "12.0"),
            reply({"": "g"}),
            reply({"spk_13": "g"}, enabled=False),
            reply({}, endpoint="elsewhere"),
            reply({}, rev=12),
            dict(reply({}), v=True),
            dict(reply({}), v=2),
            dict(reply({}), name="x"),
            reply({}, enabled=1),
        ]:
            with self.subTest(invalid=invalid):
                self.assertFalse(self.sync.accept(self.ticket, invalid))
                self.assertEqual(self.groups(), groups)
                self.assertTrue(
                    receipt_matches(
                        {
                            "endpoint_id": "pt",
                            "external_uid": "s",
                            "inserted": 0,
                            "speaker_sync": invalid,
                        },
                        "pt",
                        "s",
                    )
                )
        self.assertFalse(
            receipt_matches(
                {
                    "endpoint_id": "pt",
                    "external_uid": "s",
                    "inserted": 0,
                    "speaker_sync": reply({}),
                    "samples_stored": 2,
                },
                "pt",
                "s",
                1,
            )
        )

    def test_restart_whole_snapshot_unchanged_and_repull(self):
        full = {f"external {i}": "opaque" for i in range(2000)}
        self.assertTrue(self.sync.accept(self.ticket, reply(full)))
        self.assertFalse(self.sync.accept(self.ticket, reply(dict(full, extra="x"), "13")))
        old = self.sync
        self.sync = SpeakerSync(self.path, "key", "pt", "service", "room")
        self.assertFalse(old.accept(self.ticket, reply({}, "13")))
        self.observe()
        self.assertEqual(self.ticket[1], {"v": 1, "known_revision": "12"})
        same = {"v": 1, "endpoint_id": "pt", "revision": "12", "enabled": True, "unchanged": True}
        self.assertTrue(self.sync.accept(self.ticket, same))
        self.assertEqual(self.groups(), full)
        Path(self.sync.path).unlink()
        self.assertFalse(self.sync.accept(self.ticket, same))
        self.assertEqual(self.sync.prepare("key", "pt")[1], {"v": 1})
        self.observe()
        self.assertTrue(self.sync.accept(self.ticket, reply({"spk_1": "g"}, "14")))
        self.assertEqual(self.groups(), {"spk_1": "g"})

    def test_legacy_opaque_ids_and_invalid_disk_cache(self):
        groups = {"custom raw" + "-" * 300 + " ": "a"}
        self.assertTrue(self.sync.accept(self.ticket, reply(groups)))
        self.assertEqual(self.groups(), groups)
        file = Path(self.sync.path)
        cache = json.loads(file.read_text())
        for key in list(cache):
            file.write_text(json.dumps({k: v for k, v in cache.items() if k != key}))
            self.assertEqual(self.sync.prepare("key", "pt")[1], {"v": 1})
            self.assertEqual(self.groups(), {})

    def test_changed_binding_or_generation_and_stale_session(self):
        for changes in [
            ("k2", "pt", "service", "room"),
            ("key", "p2", "service", "room"),
            ("key", "pt", "new", "room"),
            ("key", "pt", "service", "room2"),
        ]:
            self.sync = SpeakerSync(self.path, "key", "pt", "service", "room")
            self.observe()
            self.sync.accept(self.ticket, reply({"spk_22": "a"}))
            other = SpeakerSync(self.path, *changes)
            self.assertFalse(self.sync.accept(self.ticket, reply({"spk_22": "a"})))
            self.assertEqual(feedback_for(self.path, self.generation, other.session), {})
        self.sync = SpeakerSync(self.path, "key", "pt", "service", "room")
        self.observe()
        ticket = self.ticket
        self.generation = "b" * 32
        self.observe()
        self.assertFalse(self.sync.accept(ticket, reply({"spk_22": "a"})))
        self.assertEqual(self.groups(), {})

    def settings(self):
        return Settings(
            archive_root=str(self.root),
            push_url="https://example.invalid/push/pt",
            push_token="test",
            push_endpoint_id="pt",
            bank_path=str(self.path),
        )

    def pusher(self):
        p = Pusher(self.settings())
        p.sync = SpeakerSync(self.path, push_target_key(p.s.push_url), "pt", "service", "room")
        p.sync.observe(self.generation)
        return p

    def archive(self, p, uid="unit", asr=None):
        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        asr = asr or {
            "sentences": [{"speaker": "spk_22", "start_ms": 0, "end_ms": 2000, "text": "a"}],
        }
        record = {
            "segment_id": uid,
            "room_id": "r",
            "full_text": "a",
            "duration_sec": 2.0,
            "utterances": asr["sentences"],
            "pickup": {"clip": 0.001},
        }
        self.assertTrue(
            p.archive_record(
                self.root / "transcripts.jsonl", record, start, start + timedelta(seconds=2)
            )
        )

    def response(self, status=200, sync=None, uid="unit"):
        from office_asr.push import _BoundedResponse

        data = {
            "endpoint_id": "pt",
            "external_uid": uid,
            "inserted": 0,
            "speaker_sample_counts": {"spk_22": 2},
        }
        if sync is not None:
            data["speaker_sync"] = sync
        return _BoundedResponse(status, {}, json.dumps(data).encode())

    def test_legacy_retries_and_auth_halt(self):
        p = self.pusher()
        self.archive(p)
        with patch.object(
            p,
            "_send_wire_bytes",
            side_effect=[self.response(400), self.response(sync=reply({"spk_22": "x"}))],
        ) as send:
            self.assertTrue(p.pump_once())
        first, second = [json.loads(c.args[1]) for c in send.call_args_list]
        self.assertEqual(first.pop("speaker_sync"), {"v": 1})
        self.assertEqual(first, second)
        self.assertNotIn("pickup", first)
        self.assertEqual(feedback_for(self.path, self.generation, p.sync.session), {})
        self.archive(p, "old")
        with patch.object(p, "_send_wire_bytes", return_value=self.response(uid="old")) as send:
            self.assertTrue(p.pump_once())
            self.assertNotIn("speaker_sync", json.loads(send.call_args.args[1]))
        self.assertGreater(p._sync_retry_at, 0)
        p._sync_retry_at -= 601
        self.archive(p, "auth")
        with patch.object(p, "_send_wire_bytes", return_value=self.response(401)) as send:
            self.assertFalse(p.pump_once())
            send.assert_called_once()
            self.assertIn("speaker_sync", json.loads(send.call_args.args[1]))
        self.assertTrue(p.queue.halted)
        self.assertEqual(p.queue.pending_count(), 1)

    def test_receipt_loss_and_restart_use_current_revision(self):
        import requests

        p = self.pusher()
        self.archive(p)
        with patch.object(p, "_send_wire_bytes", side_effect=requests.ConnectionError):
            self.assertFalse(p.pump_once())
        self.assertNotIn("speaker_sync", p.queue.item("unit")["payload"])
        p.sync.observe(self.generation)
        with patch.object(
            p, "_send_wire_bytes", return_value=self.response(sync=reply({"spk_22": "a"}))
        ) as send:
            self.assertTrue(p.pump_once())
            self.assertEqual(json.loads(send.call_args.args[1])["speaker_sync"], {"v": 1})
        self.assertEqual(feedback_for(self.path, self.generation, p.sync.session), {"spk_22": "a"})
        self.archive(p, "older")
        restarted = self.pusher()
        with patch.object(
            restarted,
            "_send_wire_bytes",
            return_value=self.response(uid="older"),
        ) as send:
            self.assertTrue(restarted.pump_once())
            self.assertEqual(
                json.loads(send.call_args.args[1])["speaker_sync"], {"v": 1, "known_revision": "12"}
            )
        self.assertEqual(
            feedback_for(self.path, self.generation, restarted.sync.session), {"spk_22": "a"}
        )

    def test_history_never_syncs_or_consumes_a_reply(self):
        p = self.pusher()
        payload = {
            "external_uid": "history",
            "endpoint_id": "pt",
            "full_text": "x",
            "utterances": [],
            "start_ms": 1,
            "start_time": "2026-01-01T00:00:00Z",
        }
        p.queue.enqueue(payload, priority=1)
        with patch.object(
            p,
            "_send_wire_bytes",
            return_value=self.response(uid="history", sync=reply({"x": "bad"})),
        ) as send:
            self.assertTrue(p.pump_once())
            self.assertNotIn("speaker_sync", json.loads(send.call_args.args[1]))
        self.assertEqual(feedback_for(self.path, self.generation, p.sync.session), {})

    def test_rebind_in_flight_rejects_ticket_with_matching_generation(self):
        p = Pusher(self.settings())
        sync = p.speaker_sync_for_capture()
        sync.observe(self.generation)
        key = push_target_key(p.s.push_url)
        ticket = sync.prepare(key, "pt")
        self.assertTrue(sync.accept(ticket, reply({"spk_1": "a"})))
        self.assertIs(sync, p.speaker_sync_for_capture())
        p.s.endpoint = "http://other.invalid/transcribe"
        replacement = p.speaker_sync_for_capture()
        replacement.observe(self.generation)
        self.assertEqual(replacement.prepare(key, "pt")[1], {"v": 1})
        self.assertFalse(replacement.accept(ticket, reply({"spk_1": "a"})))
        self.assertEqual(feedback_for(self.path, self.generation, replacement.session), {})

    def test_double_400_is_an_error_not_a_capability_signal(self):
        p = self.pusher()
        self.archive(p)
        with (
            patch.object(p, "_send_wire_bytes", return_value=self.response(400)) as send,
            self.assertLogs("office_asr.push", level="ERROR"),
        ):
            self.assertTrue(p.pump_once())
            self.assertEqual(send.call_count, 2)
        self.assertEqual(p._sync_retry_at, 0)
        self.assertEqual(p.queue.item("unit")["status"], "failed")

    def test_legacy_retry_preserves_samples_then_falls_back_to_text(self):
        sample = {"speaker": "spk_22", "sample_sha256": "a" * 64, "audio_base64": "dGVzdA=="}
        for rejection, final in ((400, 200), (413, 200), (400, 400)):
            uid = f"sample-{rejection}-{final}"
            p = self.pusher()
            self.archive(p, uid)
            responses = [
                self.response(code, uid=uid, sync=reply({"x": "bad"}))
                for code in (400, rejection, final)
            ]
            with (
                self.subTest(rejection=rejection, final=final),
                patch.object(p, "_attach_speaker_samples", return_value=([sample], [], [], [])),
                patch.object(p, "_send_wire_bytes", side_effect=responses) as send,
                self.assertLogs("office_asr.push", level="WARNING"),
            ):
                self.assertTrue(p.pump_once())
                first, second, plain = [json.loads(c.args[1]) for c in send.call_args_list]
                self.assertEqual(first.pop("speaker_sync"), {"v": 1})
                self.assertEqual(first, second)
                self.assertEqual(second.pop("speaker_samples"), [sample])
                self.assertEqual(second, plain)
                self.assertEqual(plain["external_uid"], uid)
                self.assertEqual(p._sync_retry_at, 0)
                self.assertEqual(feedback_for(self.path, self.generation, p.sync.session), {})
                self.assertEqual(p.queue.item(uid)["status"], "acked" if final == 200 else "failed")

    def test_conflict_does_not_fallback_ack_or_change_sync(self):
        p = self.pusher()
        self.archive(p)
        with (
            patch.object(
                p, "_send_wire_bytes", return_value=self.response(409, reply({"x": "y"}))
            ) as send,
            self.assertLogs("office_asr.push", level="ERROR") as logs,
        ):
            self.assertFalse(p.pump_once())
        send.assert_called_once()
        self.assertEqual(json.loads(send.call_args.args[1])["speaker_sync"], {"v": 1})
        self.assertIn("409", " ".join(logs.output))
        self.assertEqual(p.queue.item("unit")["status"], "pending")
        self.assertEqual(p._sync_retry_at, 0)
        self.assertEqual(feedback_for(self.path, self.generation, p.sync.session), {})

    def test_no_room_for_sync_keeps_full_payload_and_sample_contract(self):
        from office_asr.push import _serialize_wire_bytes

        p = self.pusher()
        self.archive(p)
        wire = _serialize_wire_bytes(p.queue.item("unit")["payload"], [])
        with (
            patch("office_asr.push._MAX_HARD_WIRE_BYTES", len(wire)),
            patch.object(
                p, "_send_wire_bytes", return_value=self.response(sync=reply({"spk_22": "bad"}))
            ) as send,
        ):
            self.assertTrue(p.pump_once())
            self.assertEqual(send.call_args.args[1], wire)
        self.assertEqual(feedback_for(self.path, self.generation, p.sync.session), {})
        self.assertEqual(p._sync_retry_at, 0)

    def test_current_ownership_receipt_on_pending_segment_does_not_ack_text(self):
        from office_asr.push import _BoundedResponse

        p = self.pusher()
        self.archive(p)
        data = {
            "endpoint_id": "pt",
            "external_uid": "unit",
            "status": "pending_review",
            "speaker_sync": reply({"spk_22": "g"}),
        }
        self.assertFalse(receipt_matches(dict(data, inserted=1), "pt", "unit"))
        with patch.object(
            p, "_send_wire_bytes", return_value=_BoundedResponse(200, {}, json.dumps(data).encode())
        ):
            self.assertTrue(p.pump_once())
        self.assertEqual(p.queue.item("unit")["status"], "pending_review")
        self.assertEqual(feedback_for(self.path, self.generation, p.sync.session), {"spk_22": "g"})

    def test_unknown_speaker_is_not_a_sample_target(self):
        from office_asr.push import _extract_speaker_ids_from_payload

        data = {"utterances": [{"speaker": "未知"}, {"speaker": "spk_1"}]}
        self.assertEqual(_extract_speaker_ids_from_payload(data), ["spk_1"])

    def test_production_capture_to_server_next_request_reversible(self):
        from types import SimpleNamespace

        from fastapi.testclient import TestClient

        from office_asr.capture import Capture
        from office_asr.server import create_app
        from office_asr.transcribe import Transcriber

        # A short, close match can follow a confirmed sibling. Never learn from it.
        self.path.write_text(
            json.dumps(
                {
                    "next_id": 23,
                    "speakers": [
                        {"id": 22, "center": [1.0, 0.0], "weight": 10},
                        {"id": 13, "center": [0.0, 1.0], "weight": 10},
                    ],
                }
            )
        )
        bank = SpeakerBank(self.path, legacy_sha256=sha256(self.path.read_bytes()).hexdigest())
        centers = iter([[0.8, 0.6], [0.675, 0.737], [0.675, 0.737], [0.8, 0.6]])
        model = SimpleNamespace(
            cb_model=SimpleNamespace(unstable=set()),
            generate=lambda **kw: [
                {
                    "text": "a",
                    "sentence_info": [{"spk": 0, "start": 0, "end": 1200, "text": "a"}],
                    "spk_embedding_center": np.array([next(centers)]),
                }
            ],
        )
        asr = Transcriber.__new__(Transcriber)
        asr.model, asr.bank, asr.normalizer, asr.hotwords = model, bank, None, ""
        s = self.settings()
        cap = Capture(s, auto_server=False)
        cap._asr_context = {"v": 1, "stream": "e" * 32, "start_ms": 100}
        wav = self.root / "a.wav"
        import soundfile as sf

        wave = np.zeros(32000)
        wave[:19000] = np.random.default_rng(43).normal(0, 0.1, 19000)
        sf.write(wav, wave, 16000)
        with patch("office_asr.transcribe.Transcriber", return_value=asr):
            app = create_app(s)
        with (
            TestClient(app) as client,
            patch(
                "requests.post",
                side_effect=lambda url, **kw: client.post(
                    "/transcribe", files=kw["files"], data=kw["data"]
                ),
            ),
        ):
            before = cap._request_asr(wav)
            self.assertEqual(before["sentences"][0]["speaker"], "spk_22")
            self.archive(cap.pusher, asr=before)
            with patch.object(
                cap.pusher,
                "_send_wire_bytes",
                return_value=self.response(sync=reply({"spk_22": "gA", "spk_13": "gA"})),
            ) as send:
                self.assertTrue(cap.pusher.pump_once())
                wire = json.loads(send.call_args.args[1])
                self.assertEqual(wire["speaker_sync"], {"v": 1})
                self.assertNotIn("bank_generation", wire)
            cap._asr_context["start_ms"] = 1400
            after = cap._request_asr(wav)
            self.assertEqual(after["sentences"][0]["speaker"], "spk_22")
            self.archive(cap.pusher, "undo", after)
            with patch.object(
                cap.pusher,
                "_send_wire_bytes",
                return_value=self.response(uid="undo", sync=reply({"spk_22": "gA"}, "13")),
            ):
                self.assertTrue(cap.pusher.pump_once())
            cap._asr_context["start_ms"] = 2700
            self.assertEqual(cap._request_asr(wav)["sentences"][0]["speaker"], "spk_13")
            self.assertTrue(all(s["hits"] == 0 for s in bank.summary()))
            self.assertEqual(client.delete("/speakers").status_code, 200)
            self.assertNotEqual(bank.generation, before["bank_generation"])
            self.assertNotIn(
                "bank_generation",
                client.post("/transcribe", files={"file": ("demo.wav", b"test")}).json(),
            )

    def test_context_is_strict(self):
        forged = {"v": 1, "start_ms": 1, "stream": "1" * 32, "groups": {"spk_22": "g"}}
        self.assertEqual(parse_context(json.dumps(forged)), {})
        for value in ["", "[]", "null", "1", "{", json.dumps({"v": True}), "x" * 513]:
            self.assertEqual(parse_context(value), {})

    def test_independent_service_process_consumes_feedback_and_invalidates_on_reset(self):
        bank = SpeakerBank(self.path)
        ids, _, generation = bank.resolve(np.eye(2), [3, 3], [], {0, 1}, set(), {})
        self.generation = generation
        self.observe()
        self.assertTrue(self.sync.accept(self.ticket, reply({f"spk_{i}": "g" for i in ids})))
        service = """
import json,sys
from office_asr.bank import SpeakerBank
bank=SpeakerBank(sys.argv[1])
def pick(x,t):
    ctx={"stream":"a"*32,"start_ms":t,"session":sys.argv[2]}
    rows=[{"spk":0,"start":0,"end":1100}]
    return bank.resolve([x],[1.1],rows,{0},set(),ctx)[0][0]
print(json.dumps([pick([.8,.6],0),pick([.675,.737],1300)]))
bank.reset()
"""
        output = subprocess.check_output(
            [sys.executable, "-c", service, str(self.path), self.sync.session]
        )
        self.assertEqual(json.loads(output), [ids[0], ids[0]])
        self.assertIsNone(self.sync.prepare("key", "pt"))
        self.assertFalse(self.sync.accept(self.ticket, reply({}, "13")))
