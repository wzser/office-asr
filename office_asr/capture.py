# 持续录音：Silero VAD 切片 -> Opus 归档 -> 请求转写 -> 写 JSONL 台账。
import collections
import json
import logging
import math
import queue
import signal
import socket
import subprocess
import sys
import threading
import time
from dataclasses import asdict
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse

import numpy as np
import soundfile as sf
import torch

from .archive import append_ledger, compress_to_opus, resolve_ffmpeg
from .devices import iter_file_frames, open_input_stream, select_device

log = logging.getLogger(__name__)


def load_vad_model():
    """优先用 pip 包 silero-vad；torch.hub 要从 GitHub 拉仓库，部分网络下极慢。"""
    try:
        from silero_vad import load_silero_vad
        return load_silero_vad(onnx=False)
    except Exception as e:
        log.warning("silero-vad 包不可用（%s），回落到 torch.hub", e)
        model, _ = torch.hub.load(
            repo_or_dir="snakers4/silero-vad", model="silero_vad",
            force_reload=False, onnx=False, trust_repo=True)
        return model


def port_open(host, port, timeout=1.0):
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def ensure_local_server(settings, wait_sec=240):
    """转写端点是本机且端口没开时，自动拉起一个服务端子进程；远端端点不处理。

    子进程的输出写进归档目录的 server.log，不占终端（否则模型的进度条会刷屏）。
    返回 (子进程, 日志文件句柄)：句柄必须由调用方持有，否则被回收后子进程写日志会失败。
    """
    u = urlparse(settings.endpoint)
    host, port = u.hostname or "127.0.0.1", u.port or 8005
    if host not in ("127.0.0.1", "localhost", "::1"):
        log.info("转写端点是远端 %s:%s，不自动拉起服务端", host, port)
        return None, None
    if port_open(host, port):
        return None, None
    log_dir = settings.path("archive_root")
    log_dir.mkdir(parents=True, exist_ok=True)
    log_path = log_dir / "server.log"
    # 把当前生效的配置写成文件传给子进程，否则它会用默认值
    # （比如 --bank-path 不传的话，测试声纹会写进正式的声纹库）
    cfg_path = log_dir / "server_config.json"
    with open(cfg_path, "w", encoding="utf-8") as f:
        json.dump(asdict(settings), f, ensure_ascii=False, indent=1)
    log.info("本机 %s:%s 没有服务，正在拉起（日志：%s）...", host, port, log_path)
    log_file = open(log_path, "a", encoding="utf-8")
    proc = subprocess.Popen(
        [sys.executable, "-m", "office_asr", "serve", "--config", str(cfg_path),
         "--host", host, "--port", str(port)],
        stdout=log_file, stderr=subprocess.STDOUT)
    t0 = time.time()
    while time.time() - t0 < wait_sec:
        if proc.poll() is not None:
            raise SystemExit(
                "服务端启动失败（退出码 %s），请单独运行 `office-asr serve` 看日志" % proc.returncode)
        if port_open(host, port):
            log.info("服务端已就绪（%.0fs）", time.time() - t0)
            return proc, log_file
        time.sleep(1)
    proc.terminate()
    log_file.close()
    raise SystemExit("等待服务端就绪超时")


class Capture:
    def __init__(self, settings, replay_file=None, auto_server=True, status=None):
        self.s = settings
        self.replay_file = Path(replay_file) if replay_file else None
        self.auto_server = auto_server
        self.status = None if self.replay_file else status
        self.archived = 0
        self._peak = 0.0
        self._chunk_count = 0
        self.audio_q = queue.Queue()
        self.worker_q = queue.Queue()
        self.stop = threading.Event()
        self.vad = None
        self.ffmpeg = resolve_ffmpeg()

        chunk_sec = settings.chunk_samples / settings.sample_rate
        self.max_silence_chunks = int(settings.silence_limit_sec / chunk_sec)
        self.min_speech_chunks = int(settings.min_speech_sec / chunk_sec)
        self.max_seg_chunks = int(settings.max_segment_sec / chunk_sec)

        self.pre_roll = collections.deque(maxlen=settings.pre_roll_chunks)
        self.recording_frames = []
        self.is_recording = False
        self.seg_start_dt = None
        self.silence_chunks = 0
        self.speech_chunks = 0

    # ------------------------------------------------------------ 归档
    def _worker(self):
        while True:
            item = self.worker_q.get()
            if item is None:
                self.worker_q.task_done()
                break
            frames, start_dt, end_dt = item
            try:
                self._archive_one(frames, start_dt, end_dt)
            except Exception as e:
                log.error("归档失败：%s", e)
            finally:
                self.worker_q.task_done()

    def _request_asr(self, wav_path):
        import requests
        with open(wav_path, "rb") as f:
            resp = requests.post(self.s.endpoint,
                                 files={"file": (wav_path.name, f, "audio/wav")},
                                 timeout=self.s.asr_timeout_sec)
            resp.raise_for_status()
            return resp.json()

    def _archive_one(self, frames, start_dt, end_dt):
        s = self.s
        date_dir = s.path("archive_root") / start_dt.strftime("%Y-%m-%d")
        audio_dir = date_dir / "audio"
        audio_dir.mkdir(parents=True, exist_ok=True)
        stem = "%s_%s_%s" % (s.room_id, start_dt.strftime("%H%M%S"), end_dt.strftime("%H%M%S"))
        tmp_wav = audio_dir / (stem + ".wav")
        final_opus = audio_dir / (stem + ".opus")
        ledger = date_dir / "transcripts.jsonl"

        audio_np = np.concatenate(frames, axis=0)
        sf.write(str(tmp_wav), audio_np, s.sample_rate)
        peak_db = 20 * math.log10(max(float(np.abs(audio_np).max()), 1e-9))
        rms_db = 20 * math.log10(max(float(np.sqrt(np.mean(audio_np ** 2))), 1e-9))
        try:
            asr = self._request_asr(tmp_wav) if s.transcribe else None
            compress_to_opus(self.ffmpeg, tmp_wav, final_opus, s.opus_bitrate)
            tmp_wav.unlink(missing_ok=True)

            record = {
                "room_id": s.room_id,
                "start_time": start_dt.isoformat(),
                "end_time": end_dt.isoformat(),
                "duration_sec": round(len(audio_np) / s.sample_rate, 2),
                "audio_file": str(final_opus),
                "full_text": "",
                "utterances": [],
            }
            if asr is not None:
                text = asr.get("text", "").strip()
                if not text:
                    # 不删音频：空文本通常是环境噪声误触发 VAD，留着才能事后排查
                    discard_dir = date_dir / "discarded"
                    discard_dir.mkdir(parents=True, exist_ok=True)
                    kept = discard_dir / final_opus.name
                    final_opus.replace(kept)
                    log.info("[%s] 空文本片段（%.1fs，峰值 %.1f dB / RMS %.1f dB），未归档，"
                             "音频留在 %s", end_dt.strftime("%H:%M:%S"),
                             record["duration_sec"], peak_db, rms_db, kept)
                    return
                record["full_text"] = text
                record["utterances"] = asr.get("sentences", [])
            append_ledger(ledger, record)
            self.archived += 1
            log.info("✅ 已归档 %s~%s（%.1fs）",
                     start_dt.strftime("%H:%M:%S"), end_dt.strftime("%H:%M:%S"),
                     record["duration_sec"])
            for u in record["utterances"]:
                log.info("   [%s] %s", u["speaker"], u["text"])
        except Exception as e:
            # 转写失败时保留原始 WAV，方便之后补转写
            log.error("处理异常，保留原始 WAV（%s）：%s", tmp_wav, e)

    # ------------------------------------------------------------ 切片状态机
    def _close_segment(self, end_dt):
        s = self.s
        if self.speech_chunks >= self.min_speech_chunks:
            trim = max(0, self.silence_chunks - s.pre_roll_chunks)
            valid = self.recording_frames[:-trim] if trim > 0 else self.recording_frames
            self.worker_q.put((valid, self.seg_start_dt, end_dt))
        else:
            log.info("⚪ 过滤短杂音（< %.1fs），忽略", s.min_speech_sec)
        self.is_recording = False
        self.recording_frames = []
        # pre_roll 只在“监听中”才追加，录音期间一直是冻结的。不清空的话，强制切片
        # （单段顶到 max_segment_sec）后下一段会拿上一段开始前的旧音频当开头。
        self.pre_roll.clear()
        self.vad.reset_states()

    def _render_status(self):
        """每 8 帧（约 0.25s）刷新一次状态行：电平 + 是否在录音 + 已归档段数。"""
        db = 20 * math.log10(max(self._peak, 1e-6))
        self._peak = 0.0
        if self.status is None:
            return
        frac = min(1.0, max(0.0, (db + 60.0) / 60.0))
        filled = int(frac * 10)
        bar = "█" * filled + "░" * (10 - filled)
        if self.is_recording:
            dur = (datetime.now() - self.seg_start_dt).total_seconds()
            head = "🔴 录音中 %5.1fs" % dur
        else:
            head = "🎙  监听中      "
        self.status.update("%s  电平 %s %4.0fdB  已归档 %d 段" % (head, bar, db, self.archived))

    def _process_chunk(self, chunk):
        s = self.s
        self._peak = max(self._peak, float(np.abs(chunk).max()))
        self._chunk_count += 1
        if self._chunk_count % 8 == 0:
            self._render_status()

        with torch.no_grad():
            prob = self.vad(torch.from_numpy(chunk), s.sample_rate).item()
        is_speech = prob >= s.vad_threshold

        if not self.is_recording:
            self.pre_roll.append(chunk)
            if is_speech:
                self.is_recording = True
                self.seg_start_dt = datetime.now()
                self.recording_frames = list(self.pre_roll)
                self.speech_chunks = 1
                self.silence_chunks = 0
                log.info("🔴 检测到对话，开始切片（%s）", self.seg_start_dt.strftime("%H:%M:%S"))
            return

        self.recording_frames.append(chunk)
        if is_speech:
            self.speech_chunks += 1
            self.silence_chunks = 0
        else:
            self.silence_chunks += 1
        if (self.silence_chunks >= self.max_silence_chunks
                or len(self.recording_frames) >= self.max_seg_chunks):
            self._close_segment(datetime.now())

    # ------------------------------------------------------------ 启动自检
    def _calibrate(self):
        """启动时测一段环境音，只在噪声确实会误触发 VAD 时才抬高阈值。

        刻意保守，保证换回安静的麦克风（比如 MCP01）时行为完全不变：
          - 噪声不触发 VAD → 阈值原样保留，不做任何调整；
          - 只升不降，绝不把阈值调低；
          - 不改系统输入音量，也不加软件增益。
        自检期间采到的帧会照常送进状态机，不会丢音频。
        """
        s = self.s
        need = max(1, int(s.calibrate_sec * s.sample_rate / s.chunk_samples))
        frames = []
        t0 = time.time()
        if self.status is not None:
            self.status.update("🔧 启动自检中（%.0f 秒），请保持安静..." % s.calibrate_sec)
        while (len(frames) < need and not self.stop.is_set()
               and time.time() - t0 < s.calibrate_sec + 5):
            try:
                chunk = self.audio_q.get(timeout=0.5)
            except queue.Empty:
                continue
            if chunk is None:
                break
            frames.append(chunk)
        if not frames:
            log.warning("🔧 启动自检没采到音频，已跳过")
            return

        x = np.concatenate(frames, axis=0)
        peak = float(np.abs(x).max())
        rms = float(np.sqrt(np.mean(x ** 2)))
        frame_rms = np.array([float(np.sqrt(np.mean(f ** 2))) for f in frames])
        peak_db = 20 * math.log10(max(peak, 1e-9))
        rms_db = 20 * math.log10(max(rms, 1e-9))
        # 逐帧 RMS 的中位数比整体 RMS 更能代表底噪：有人突然出声不会把它拉高
        floor_db = 20 * math.log10(max(float(np.median(frame_rms)), 1e-9))

        probs = []
        with torch.no_grad():
            for f in frames:
                probs.append(self.vad(torch.from_numpy(f), s.sample_rate).item())
        max_prob = max(probs)
        over = sum(1 for p in probs if p >= s.vad_threshold)
        self.vad.reset_states()

        log.info("🔧 启动自检：%d 帧（%.1fs）  底噪 %.1f dB（逐帧中位）/ RMS %.1f dB / 峰值 %.1f dB",
                 len(frames), len(frames) * s.chunk_samples / s.sample_rate,
                 floor_db, rms_db, peak_db)
        log.info("   环境音在 VAD 上最大概率 %.3f，超过阈值 %.2f 的帧 %d/%d",
                 max_prob, s.vad_threshold, over, len(frames))

        if over > 0:
            new_thr = min(0.9, round(max_prob + 0.05, 2))
            if new_thr > s.vad_threshold:
                log.warning("   环境噪声会误触发 VAD，阈值自动 %.2f → %.2f",
                            s.vad_threshold, new_thr)
                s.vad_threshold = new_thr
            if s.vad_threshold <= max_prob:
                log.warning("   噪声概率 %.3f 已高于阈值 %.2f，仍会误触发；"
                            "建议换麦克风位置或调低系统输入音量", max_prob, s.vad_threshold)
        else:
            log.info("   环境噪声不触发 VAD，阈值保持 %.2f", s.vad_threshold)

        if peak == 0.0:
            log.error("   采到的音频全是 0：麦克风可能被静音或被系统禁用")
        elif peak_db < -60.0:
            log.warning("   峰值仅 %.1f dB，电平偏低（麦克风太远、被遮挡或增益太低）", peak_db)
        if peak >= 0.98:
            log.warning("   峰值 %.1f dB 已接近削波，建议调低系统输入音量", peak_db)
        if floor_db > -40.0:
            log.warning("   底噪 %.1f dB 偏高，误触发概率较大", floor_db)

        # 自检期间的帧照常送进状态机，不丢音频
        for f in frames:
            self._process_chunk(f)

    # ------------------------------------------------------------ 主循环
    def run(self):
        s = self.s
        self.vad = load_vad_model()
        self.vad.eval()
        worker = threading.Thread(target=self._worker, daemon=True)
        worker.start()

        server_proc = server_log = None
        if s.transcribe and self.auto_server:
            server_proc, server_log = ensure_local_server(s)

        stream = None
        if self.replay_file:
            log.info("回放模式：%s（不占用麦克风）", self.replay_file)

            def feed():
                for chunk in iter_file_frames(self.replay_file, s):
                    self.audio_q.put(chunk)
                self.audio_q.put(None)

            threading.Thread(target=feed, daemon=True).start()
        else:
            dev_id = select_device(s.device)
            try:
                stream, rate = open_input_stream(dev_id, s, self.audio_q)
                log.info("已开流：设备 %s，采样率 %dHz",
                         dev_id if dev_id is not None else "系统默认", rate)
            except Exception as e:
                log.error("无法启动录音设备：%s", e)
                self.worker_q.put(None)
                worker.join()
                raise SystemExit(1)

        def on_signal(signum, frame):
            self.stop.set()

        signal.signal(signal.SIGINT, on_signal)
        if hasattr(signal, "SIGTERM"):
            signal.signal(signal.SIGTERM, on_signal)

        if s.calibrate and stream is not None:
            self._calibrate()

        log.info("🎙️ 正在持续监听人声...（Ctrl+C 停止）")
        try:
            while not self.stop.is_set():
                try:
                    chunk = self.audio_q.get(timeout=0.5)
                except queue.Empty:
                    continue
                if chunk is None:
                    break
                self._process_chunk(chunk)
        finally:
            if stream is not None:
                try:
                    stream.stop()      # 先停流，队列不再增长
                    stream.close()
                except Exception:
                    pass
            # 退出前把队列里已采集的帧处理完，并封口正在录制的片段，避免丢段
            while True:
                try:
                    chunk = self.audio_q.get_nowait()
                except queue.Empty:
                    break
                if chunk is not None:
                    self._process_chunk(chunk)
            if self.is_recording:
                self._close_segment(datetime.now())
            self.worker_q.put(None)
            worker.join()      # 等归档线程把队列里的片段全部落盘
            if server_proc is not None:
                server_proc.terminate()
                server_log.close()
            if self.status is not None:
                self.status.disable()
            log.info("已退出。")
