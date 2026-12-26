"""合成单文件走 CLI 切片、过滤、归档和推送。无需模型、声卡或外部网络。"""
import contextlib
import io
import json
import os
import sys
import tempfile
import unittest
import wave
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import numpy as np

from office_asr import capture, cli
from office_asr.config import Settings
from office_asr.push import Pusher
from tests.isolated_replay import FixtureTranscriber, SAMPLES, replay
from tests.test_push import IsolatedReceiver


def read_wav(path, **kwargs):
    with wave.open(str(path), "rb") as wav:
        data = np.frombuffer(wav.readframes(wav.getnframes()), dtype="<i2")
        return data.astype(np.float32).reshape(-1, 1) / 32768, wav.getframerate()


def write_wav(path, data, sr):
    with wave.open(str(path), "wb") as wav:
        wav.setparams((1, 2, sr, 0, "NONE", "not compressed"))
        wav.writeframes((data * 32768).astype("<i2").tobytes())


class ReplayTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.settings = Settings(archive_root=directory.name, push_token=SAMPLES["token"],
                                 push_endpoint_id=SAMPLES["endpoint_a"], push_timeout_sec=2)

    def test_cli_replay_filtering_restart_and_duplicate_file(self):
        receiver = IsolatedReceiver(SAMPLES["token"])
        self.addCleanup(receiver.close)
        self.settings.push_url = receiver.url
        env = {"OFFICE_ASR_PUSH_ENDPOINT_ID": self.settings.push_endpoint_id,
               "OFFICE_ASR_PUSH_TOKEN": self.settings.push_token,
               "OFFICE_ASR_PUSH_URL": receiver.url}
        sf = SimpleNamespace(read=read_wav, write=write_wav)
        asr = Mock(side_effect=FixtureTranscriber(self.settings).transcribe)
        with patch.dict(os.environ, env, clear=True), patch.object(cli, "_setup_logging"), \
             patch.dict(sys.modules, soundfile=sf), patch.object(capture, "resolve_ffmpeg"), \
             patch.object(capture, "compress_to_opus", lambda _, __, path, rate: path.touch()), \
             patch.object(capture.Capture, "_request_asr", asr), \
             patch.object(capture, "open_input_stream", side_effect=AssertionError("unexpected mic")):
            replay("A", self.root)
            self.assertEqual(asr.call_count, 3)  # 短杂音未进入转写
            self.assertEqual([r["full_text"] for r in receiver.records], ["好", "今天下午先把方案定下来。"])
            self.assertEqual(len(list(self.root.glob("*/discarded/*.opus"))), 1)
            replay("A", self.root)
            self.assertEqual(len(receiver.attempts), 2)
            receiver.status_code = 503
            replay("B", self.root)
            pusher = Pusher(self.settings)
            self.assertEqual(pusher.queue.cursor_seq, 2)
            pending = pusher.queue.pending_in_order()
            self.assertEqual(len(pending), 2)
            receiver.status_code = 200
            receiver.drop_ack = True
            self.assertFalse(pusher.pump_once())
            receiver.drop_ack = False
            replay("B", self.root)
        rows = [json.loads(line) for path in sorted(self.root.glob("*/transcripts.jsonl"))
                for line in path.read_bytes().splitlines()]
        self.assertEqual(len(rows), 4)
        self.assertEqual([r["external_uid"] for r in receiver.records], [r["segment_id"] for r in rows])
        self.assertEqual([r["full_text"] for r in receiver.records[2:]],
                         ["好", "今天下午先把方案定下来。"])
        self.assertEqual([r["external_uid"] for r in receiver.records[2:]],
                         [r["external_uid"] for r in pending])
        self.assertEqual(len({r["segment_id"] for r in rows}), 4)
        self.assertEqual(pusher.queue.cursor_seq, 4)
        self.assertEqual(pusher.queue.pending_in_order(), [])

    def test_server_subprocess_and_config_display_have_no_push_secret(self):
        token = self.settings.push_token
        output = io.StringIO()
        config = self.root / "settings.json"
        config.write_text("{}", encoding="utf-8")
        with patch.dict(os.environ, {"OFFICE_ASR_PUSH_TOKEN": token}, clear=True), \
             patch.object(capture, "port_open", side_effect=[False, True]), \
             patch.object(capture.subprocess, "Popen") as popen, contextlib.redirect_stdout(output):
            popen.return_value.poll.return_value = None
            cli.main(["config", "--config", str(config)])
            _, log = capture.ensure_local_server(self.settings)
            log.close()
        self.assertNotIn(token, output.getvalue())
        self.assertNotIn(token, repr(self.settings))
        self.assertNotIn(token, (self.root / "server_config.json").read_text(encoding="utf-8"))
        self.assertNotIn("OFFICE_ASR_PUSH_TOKEN", popen.call_args.kwargs["env"])

    def test_explicit_resume_preserves_the_queue_for_reauthentication(self):
        self.settings.push_url = "http://127.0.0.1:9/"
        pusher = Pusher(self.settings)
        pusher.queue.set_halted(True)
        config = self.root / "fixture.json"
        config.write_text(json.dumps(vars(self.settings)), encoding="utf-8")
        with patch.dict(os.environ, {}, clear=True), patch.object(cli, "_setup_logging"), \
             patch.object(capture.Capture, "run"), patch.object(capture, "resolve_ffmpeg"):
            cli.main(["run", "--config", str(config)])
            self.assertTrue(pusher.queue.halted)
            cli.main(["run", "--config", str(config), "--resume-push"])
            self.assertFalse(pusher.queue.halted)

    def test_two_var_env_replay_archives_sends_and_resumes_only_target_point(self):
        from office_asr.push import PushQueue
        ep = SAMPLES["endpoint_a"]
        other_ep = SAMPLES["endpoint_b"]
        receiver = IsolatedReceiver(SAMPLES["token"])
        self.addCleanup(receiver.close)
        subpath = "/um11/local-audio-archive/push/" + ep
        url = receiver.url.replace("/push", subpath)
        PushQueue(self.root, ep).set_halted(True)
        PushQueue(self.root, other_ep).set_halted(True)
        fake_home = self.root / "fake_home"
        fake_home.mkdir()
        empty_cfg = self.root / "empty.json"
        empty_cfg.write_text("{}", encoding="utf-8")
        env = {
            "HOME": str(fake_home),
            "OFFICE_ASR_PUSH_URL": url,
            "OFFICE_ASR_PUSH_TOKEN": SAMPLES["token"],
        }
        sf = SimpleNamespace(read=read_wav, write=write_wav)
        asr = Mock(side_effect=FixtureTranscriber(self.settings).transcribe)
        with patch.dict(os.environ, env, clear=True), patch.object(cli, "_setup_logging"), \
             patch.dict(sys.modules, soundfile=sf), patch.object(capture, "resolve_ffmpeg"), \
             patch.object(capture, "compress_to_opus", lambda _, __, path, rate: path.touch()), \
             patch.object(capture.Capture, "_request_asr", asr), \
             patch.object(capture, "open_input_stream", side_effect=AssertionError("unexpected mic")):
            # 初始暂停：仅落盘入队，不发送
            replay("A", self.root)
            self.assertEqual(len(receiver.requests), 0)
            self.assertEqual(len(PushQueue(self.root, ep).pending_in_order()), 2)
            # --resume-push 仅恢复目标点 ep，不影响 other_ep（显式传空配置隔离真实用户配置）
            with patch.object(capture.Capture, "run"):
                cli.main(["run", "--config", str(empty_cfg), "--archive-root", str(self.root), "--resume-push"])
            self.assertFalse(PushQueue(self.root, ep).halted)
            self.assertTrue(PushQueue(self.root, other_ep).halted)
            # 重新回放发送已入队的两段
            replay("A", self.root)
        rows = [json.loads(line) for path in sorted(self.root.glob("*/transcripts.jsonl"))
                for line in path.read_bytes().splitlines()]
        self.assertEqual(len(rows), 2)
        self.assertTrue(all(r["endpoint_id"] == ep for r in rows))
        self.assertEqual([r["external_uid"] for r in receiver.records], [r["segment_id"] for r in rows])
        self.assertTrue(all(r["endpoint_id"] == ep for r in receiver.records))
        self.assertEqual(
            receiver.requests,
            [{"path": subpath, "auth": "Bearer " + SAMPLES["token"]}] * 2,
        )
        self.assertEqual(PushQueue(self.root, ep).cursor_seq, 2)
