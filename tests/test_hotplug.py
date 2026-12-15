"""不访问声卡或模型。用真实回调喂帧，保留切片、后台归档线程和 JSONL 写入。"""
import json
import sys
import tempfile
import threading
import time
import unittest
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import numpy as np

from office_asr import capture, devices
from office_asr.config import Settings

MIC = "USB MCP01 (hw:1,0)"
MOVED = "USB MCP01 (hw:2,0)"
OTHER = "内置麦克风"


class PortAudio:
    """和 ALSA 一样，重新初始化后才能看到下一份设备列表。"""
    def __init__(self):
        self._initialized = 1
        self.default = SimpleNamespace(device=(0, 0))
        self.names = [MIC]
        self.scans = []
        self.starts = []
        self.streams = []
        self.events = []

    def _terminate(self):
        self.events.append("terminate")
        self._initialized = 0

    def _initialize(self):
        self.events.append("initialize")
        if self.scans:
            names = self.scans.pop(0)
            if isinstance(names, Exception):
                raise names
            self.names = names
        self._initialized = 1

    def query_devices(self):
        self.events.append("query")
        return [dict(name=n, max_input_channels=1, default_samplerate=16000)
                for n in self.names]

    def InputStream(self, device, callback, finished_callback, blocksize, **kwargs):
        self.events.append("open %d" % device)
        stream = Mock(active=True, device=device, finish=finished_callback)

        def send(*values):
            for value in values:
                data = np.full((blocksize, 1), value, dtype=np.float32)
                callback(data, blocksize, None, None)
                data.fill(-1)  # 模拟下次回调复用同一缓冲

        stream.send = send
        stream.start.side_effect = lambda: self.starts.pop(0)(stream)
        stream.abort.side_effect = lambda: self.events.append("abort")
        stream.close.side_effect = lambda **kw: self.events.append("close")
        self.streams.append(stream)
        return stream


class HotplugTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.sd = PortAudio()
        # 用帧首采样点标识帧，模拟编解码时保留原始数据，方便核对归档内容。
        sf = SimpleNamespace(write=lambda path, data, sr: Path(path).write_bytes(data.tobytes()))
        self.start_patch(patch.dict(sys.modules, sounddevice=self.sd, soundfile=sf))
        self.start_patch(patch.object(capture, "compress_to_opus",
                                      lambda ff, wav, opus, bitrate: opus.write_bytes(wav.read_bytes())))
        self.start_patch(patch.object(capture, "resolve_ffmpeg", return_value=None))
        self.start_patch(patch.object(capture, "load_vad_model"))
        self.exit = self.start_patch(patch.object(capture.os, "_exit", side_effect=SystemExit))
        self.settings = Settings(device="0", archive_root=tmp.name, calibrate=False,
                                 min_speech_sec=0, stream_timeout_sec=0.05,
                                 reconnect_interval_sec=0.001)
        self.status = Mock()
        self.new_capture()

    def new_capture(self, replay_file=None):
        self.cap = capture.Capture(self.settings, replay_file, auto_server=False, status=self.status)
        self.cap._speech_prob = lambda chunk: float(chunk[0] >= 0.5)
        self.cap._request_asr = Mock(return_value={"text": "测试"})

    def start_patch(self, p):
        self.addCleanup(p.stop)
        return p.start()

    def run_capture(self):
        # 故障注入有误时让测试失败，不让持续监听挂住整套测试。
        timeout = threading.Event()

        def stop():
            timeout.set()
            self.cap.stop.set()

        timer = threading.Timer(3, stop)
        timer.start()
        try:
            with self.assertLogs("office_asr", level="INFO") as logs:
                self.cap.run()
        finally:
            timer.cancel()
        self.assertFalse(timeout.is_set(), "未按预期退出")
        self.assertEqual(self.cap.worker_q.unfinished_tasks, 0)
        return logs.output

    def segments(self):
        lines = next(self.root.glob("*/transcripts.jsonl")).read_text(encoding="utf-8").splitlines()
        return [np.fromfile(json.loads(line)["audio_file"], dtype=np.float32)[::512].tolist()
                for line in lines]

    def record_and_stop(self, stream):
        def speech(chunk):
            if chunk[0] == 5:
                self.cap.stop.set()
            return float(chunk[0])

        self.cap._speech_prob = speech
        stream.send(4, 5)

    def test_finished_drains_then_reopens_moved_card(self):
        self.settings.calibrate = True
        self.settings.calibrate_sec = 0.032
        self.sd.scans = [[], [OTHER], [OTHER, MOVED]]
        # 两次归档恰好同秒，音频也不能相互覆盖。
        self.start_patch(patch.object(capture, "datetime")).now.return_value = datetime(2026, 1, 1)
        self.cap._calibrate = Mock(wraps=self.cap._calibrate)

        def speech(chunk):
            if chunk[0] == 2:
                self.assertTrue(self.cap.is_recording)
                old = self.sd.streams[0]
                old.send(3)  # 拔线时还有一帧在队列里
                old.finish()
            if chunk[0] == 5:
                self.cap.stop.set()
            return float(chunk[0])

        def resume(stream):
            old = self.sd.streams[0]
            old.send(99)
            old.finish()  # 迟到的旧回调不能让新流断开
            stream.send(4, 5)

        self.cap._speech_prob = speech
        self.sd.starts = [lambda stream: stream.send(0.25, 1, 2), resume]
        logs = self.run_capture()
        self.assertEqual(self.segments(), [[0.25, 1, 2, 3], [4, 5]])
        self.assertEqual(self.cap._request_asr.call_count, 2)
        self.cap._calibrate.assert_called_once()
        self.assertEqual(self.sd.events, ["query", "open 0", "abort", "close"] +
                         ["terminate", "initialize", "query"] * 3 + ["open 1", "abort", "close"])
        self.assertEqual(sum("WARNING" in msg and "麦克风断流" in msg for msg in logs), 1)
        self.assertTrue(any("收到音频流结束通知" in msg for msg in logs))
        self.assertEqual(sum("等待麦克风重连" in msg for msg in logs), 1)
        self.assertTrue(any("已重连：[1] %s，采样率 16000Hz，中断" % MOVED in msg for msg in logs))
        self.assertIn("监听中", self.status.update.call_args.args[0])
        self.status.disable.assert_called_once()

    def test_no_frames_while_active(self):
        self.sd.starts = [lambda stream: stream.send(1), self.record_and_stop]
        logs = self.run_capture()
        self.assertTrue(any("未收到音频帧" in msg for msg in logs))
        self.assertTrue(self.sd.streams[0].active)
        self.assertEqual(self.segments(), [[1], [4, 5]])

    def test_timeout_during_calibration_keeps_partial_audio(self):
        self.settings.calibrate = True
        self.settings.pre_roll_chunks = 0
        self.new_capture()
        self.sd.starts = [lambda stream: stream.send(1), self.record_and_stop]
        self.run_capture()
        self.assertEqual(self.settings.vad_threshold, 0.5)
        self.assertEqual(self.segments(), [[1], [4, 5]])

    def test_failed_reinitialization_and_false_recovery_are_throttled(self):
        def broken_start(stream):
            stream.send(99)
            stream.finish()
            raise OSError("启动失败")

        self.sd.scans = [OSError("初始化失败"), [], [MOVED]]
        self.sd.starts = [lambda s: s.finish(), broken_start, lambda s: s.finish(), self.record_and_stop]
        clock = Mock()
        clock.monotonic.return_value = 0
        self.settings.reconnect_interval_sec = 10

        def advance(seconds):
            clock.monotonic.return_value += seconds

        self.cap.stop.wait = Mock(side_effect=advance)
        with patch.object(capture, "time", clock):
            logs = self.run_capture()
        self.assertEqual(self.cap.stop.wait.call_count, 4)
        self.assertEqual(self.sd.events[4:7], ["terminate", "initialize", "initialize"])
        self.assertEqual(self.sd.events.count("close"), 4)
        self.assertEqual(sum("麦克风断流" in msg for msg in logs), 1)
        self.assertEqual(sum("等待麦克风重连" in msg for msg in logs), 2)
        self.assertEqual(sum("麦克风已重连" in msg for msg in logs), 1)
        self.assertTrue(any("中断 40.0s" in msg for msg in logs))
        self.assertEqual(self.segments(), [[4, 5]])

    def test_inactive_clears_pre_roll_and_vad(self):
        def lose(stream):
            stream.send(0.25)
            stream.active = False

        def resume(stream):
            self.assertFalse(self.cap.pre_roll)
            self.cap.vad.reset_states.assert_called_once()
            self.record_and_stop(stream)

        self.sd.starts = [lose, resume]
        logs = self.run_capture()
        self.assertTrue(any("音频流已停止" in msg for msg in logs))
        self.assertEqual(self.segments(), [[4, 5]])

    def test_abort_error_still_closes_before_refresh(self):
        def unplug(stream):
            stream.abort.side_effect = OSError("设备已拔掉")
            stream.finish()

        self.sd.starts = [unplug, self.record_and_stop]
        self.run_capture()
        self.sd.streams[0].abort.assert_called_once()
        self.assertEqual(self.sd.events[2:4], ["close", "terminate"])
        self.assertEqual(self.segments(), [[4, 5]])

    def test_keyword_never_falls_back_to_another_mic(self):
        self.settings.device = "mcp01"
        self.sd.scans = [[OTHER], [OTHER, "USB MIC"], [OTHER, "新 MCP01"]]
        self.sd.starts = [lambda stream: stream.finish(), self.record_and_stop]
        self.run_capture()
        self.assertEqual([s.device for s in self.sd.streams], [0, 1])
        self.assertFalse(self.sd.scans)
        self.assertEqual(self.segments(), [[4, 5]])

    def test_empty_spec_prefers_original_then_default_or_only_device(self):
        self.sd.names = [OTHER, MOVED]
        self.assertEqual(devices.select_device("", MIC)["index"], 1)
        self.sd.names = [OTHER, "其它 USB 麦"]
        self.assertEqual(devices.select_device("", MIC)["index"], 0)
        self.sd.default.device = (-1, -1)
        self.sd.names = [OTHER]
        self.assertEqual(devices.select_device("", MIC)["index"], 0)
        with self.assertRaises(ValueError):
            devices.select_device("0", MIC)

    def test_missing_device_fails_at_startup(self):
        for spec in ("typo", "3"):
            self.settings.device = spec
            with self.assertRaisesRegex(SystemExit, r"可选设备：\[0\] USB MCP01"):
                self.cap.run()
        self.assertEqual(self.sd.events, ["query", "query"])

    def test_invalid_intervals_do_not_enter_busy_loop(self):
        for key, value in (("stream_timeout_sec", float("nan")), ("reconnect_interval_sec", 0)):
            with patch.object(self.settings, key, value), self.assertRaisesRegex(SystemExit, key):
                self.cap.run()
        self.assertEqual(self.sd.events, [])

    def test_stop_while_waiting_flushes_short_segment(self):
        self.settings.reconnect_interval_sec = 60
        self.cap.min_speech_chunks = 46
        self.sd.scans = [[]]

        def unplug(stream):
            stream.send(1)
            stream.finish()

        self.sd.starts = [unplug]
        wait = self.cap.stop.wait

        def interrupt(interval):
            self.assertEqual(interval, 60)
            threading.Timer(0.01, self.cap.stop.set).start()
            return wait(interval)

        self.cap.stop.wait = Mock(side_effect=interrupt)
        self.run_capture()
        self.cap.stop.wait.assert_called_once_with(60)
        self.assertEqual(self.segments(), [[1]])
        self.assertEqual(self.sd.events.count("terminate"), 1)

    def test_close_timeout_waits_for_archive_and_skips_terminate(self):
        self.start_patch(patch.object(devices, "CLOSE_TIMEOUT_SEC", 0.03))
        blocked = threading.Event()
        closed = threading.Event()

        def unplug(stream):
            stream.send(1, 2)
            stream.finish()
            stream.abort.side_effect = lambda: blocked.wait(2)
            stream.close.side_effect = lambda **kw: closed.set()

        self.sd.starts = [unplug]
        self.cap.worker_q.join = Mock(wraps=self.cap.worker_q.join)

        def exit_process(code):
            self.cap.worker_q.join.assert_called_once()
            self.assertEqual(self.cap.worker_q.unfinished_tasks, 0)
            self.assertEqual(self.segments(), [[1, 2]])
            raise SystemExit(code)

        self.exit.side_effect = exit_process
        try:
            with self.assertLogs("office_asr", "ERROR") as logs, self.assertRaises(SystemExit) as exc:
                self.cap.run()
            self.assertNotEqual(exc.exception.code, 0)
            self.assertIn("关闭超时", logs.output[0])
            self.assertNotIn("terminate", self.sd.events)
        finally:
            blocked.set()
            self.assertTrue(closed.wait(1))

    def test_file_eof_does_not_open_a_mic(self):
        self.new_capture("demo.wav")
        self.settings.calibrate = True
        self.settings.stream_timeout_sec = 0.001

        def slow_file(path, settings):
            for value in (1, 2):
                time.sleep(0.01)
                yield np.full(512, value, dtype=np.float32)

        with patch.object(capture, "iter_file_frames", slow_file):
            self.run_capture()
        self.assertEqual(self.sd.events, [])
        self.status.update.assert_not_called()
        self.assertEqual(self.segments(), [[1, 2]])

    def test_file_still_filters_short_noise(self):
        self.settings.min_speech_sec = 1.5
        self.new_capture("demo.wav")
        with patch.object(capture, "iter_file_frames", return_value=[np.ones(512)]):
            self.run_capture()
        self.cap._request_asr.assert_not_called()
        self.assertEqual(self.sd.events, [])

    def test_file_read_error_does_not_wait_for_reconnection(self):
        self.new_capture("missing.wav")
        with patch.object(capture, "iter_file_frames", side_effect=OSError("找不到文件")):
            with self.assertRaisesRegex(SystemExit, "回放失败"):
                self.run_capture()
        self.assertEqual(self.sd.events, [])
