# 持续录音：Silero VAD 切片 -> Opus 归档 -> 请求转写 -> 写 JSONL 台账。
import collections
import json
import logging
import math
import os
import queue
import signal
import socket
import subprocess
import sys
import threading
import time
from dataclasses import asdict
from datetime import datetime, timedelta
from itertools import chain
from pathlib import Path
from urllib.parse import urlparse
from uuid import uuid4

import numpy as np

from .archive import append_ledger, compress_to_opus, resolve_ffmpeg
from .devices import (
    StreamCloseError,
    close_input_stream,
    iter_file_frames,
    open_input_stream,
    refresh_devices,
    select_device,
)
from .quality import levels

log = logging.getLogger(__name__)


def load_vad_model():
    """优先用 pip 包 silero-vad；torch.hub 要从 GitHub 拉仓库，部分网络下极慢。"""
    try:
        from silero_vad import load_silero_vad
        return load_silero_vad(onnx=False)
    except Exception as e:
        log.warning("silero-vad 包不可用（%s），回落到 torch.hub", e)
        import torch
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
        server_settings = {k: v for k, v in asdict(settings).items() if not k.startswith("push_")}
        json.dump(server_settings, f, ensure_ascii=False, indent=1)
    log.info("本机 %s:%s 没有服务，正在拉起（日志：%s）...", host, port, log_path)
    log_file = open(log_path, "a", encoding="utf-8")
    proc = subprocess.Popen(
        [sys.executable, "-m", "office_asr", "serve", "--config", str(cfg_path),
         "--host", host, "--port", str(port)],
        stdout=log_file, stderr=subprocess.STDOUT,
        env={k: v for k, v in os.environ.items() if not k.startswith("OFFICE_ASR_PUSH_")})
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
        self.worker_q = queue.Queue()
        self.stop = threading.Event()
        self.vad = None
        self.ffmpeg = resolve_ffmpeg()
        self.pusher = None
        if settings.transcribe and any((settings.push_endpoint_id, settings.push_url, settings.push_token)):
            from .push import (
                _MISSING_ENDPOINT_MSG,
                Pusher,
                resolve_push_config,
                resolve_push_endpoint_id,
            )
            has_url = bool((settings.push_url or "").strip())
            has_token = bool((settings.push_token or "").strip())
            has_ep = bool((settings.push_endpoint_id or "").strip())
            if has_url and has_token:
                try:
                    resolve_push_config(settings)
                except ValueError as e:
                    # 仅在合法非标准 URL 且未填 push_endpoint_id 时视为配置不全；安全/格式/错点错误直接中止。
                    if not has_ep and str(e) == _MISSING_ENDPOINT_MSG:
                        log.warning("推送配置不全，仅归档到本机")
                    else:
                        raise
                else:
                    self.pusher = Pusher(settings)
            else:
                if has_url and has_ep:
                    resolve_push_endpoint_id(settings.push_url, settings.push_endpoint_id)
                log.warning("推送配置不全，仅归档到本机")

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
        self._stream_id = uuid4().hex
        self._frame_end = None
        self._asr_context = None
        self._continuation = False
        self._confident = 0

    # ------------------------------------------------------------ 归档
    def _worker(self):
        while True:
            item = self.worker_q.get()
            if item is None:
                self.worker_q.task_done()
                break
            frames, start_dt, end_dt, stream_id = item
            try:
                self._asr_context = {
                    "v": 1, "stream": stream_id, "start_ms": round(start_dt.timestamp() * 1000)
                }
                self._archive_one(frames, start_dt, end_dt)
            except Exception as e:
                log.error("归档失败：%s", e)
            finally:
                self.worker_q.task_done()

    def _request_asr(self, wav_path):
        import requests
        context = dict(self._asr_context or {})
        sync = None
        if self.pusher and self.s.bank_path and not self.replay_file:
            try:
                sync = self.pusher.speaker_sync_for_capture()
            except OSError:
                log.warning("共享声纹目录不可写，本次仅转写")
            if sync:
                context["session"] = sync.session
        with open(wav_path, "rb") as f:
            resp = requests.post(self.s.endpoint,
                                 data={"context": json.dumps(context)} if context else {},
                                 files={"file": (wav_path.name, f, "audio/wav")},
                                 timeout=self.s.asr_timeout_sec, allow_redirects=False)
            resp.raise_for_status()
            result = resp.json()
        if sync:
            try:
                sync.observe(result.get("bank_generation"))
            except OSError:
                log.warning("本地反馈缓存不可写，保留转写")
        return result

    def _archive_one(self, frames, start_dt, end_dt):
        import soundfile as sf
        s = self.s
        date_dir = s.path("archive_root") / start_dt.strftime("%Y-%m-%d")
        audio_dir = date_dir / "audio"
        audio_dir.mkdir(parents=True, exist_ok=True)
        base = "%s_%s_%s" % (s.room_id, start_dt.strftime("%H%M%S"), end_dt.strftime("%H%M%S"))
        # 瞬间断流再恢复时，两段可能在同一秒内开始、结束。不要覆盖旧音频。
        stem = base
        n = 1
        while ((audio_dir / (stem + ".wav")).exists() or (audio_dir / (stem + ".opus")).exists()
               or (date_dir / "discarded" / (stem + ".opus")).exists()):
            n += 1
            stem = "%s_%d" % (base, n)
        tmp_wav = audio_dir / (stem + ".wav")
        final_opus = audio_dir / (stem + ".opus")
        ledger = date_dir / "transcripts.jsonl"

        audio_np = np.concatenate(frames, axis=0)
        replay_id = None
        if self.pusher is not None and self.replay_file is not None:
            replay_id = self.pusher.replay_id(self.replay_file, audio_np)
            if self.pusher.queue.item(replay_id):
                log.info("该文件分段已有归档，保留原编号和推送进度")
                return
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
                "pickup": levels(audio_np, s.sample_rate),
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
            if self.pusher is not None:
                if replay_id:
                    record["segment_id"] = replay_id
                # 采集时钟来自本机 datetime.now()，先还原真实瞬间再转为业务时区。
                if not self.pusher.archive_record(ledger, record, start_dt.astimezone(), end_dt.astimezone()):
                    return
            else:
                append_ledger(ledger, record)
            self.archived += 1
            log.info("✅ 已归档 %s~%s（%.1fs）",
                     start_dt.strftime("%H:%M:%S"), end_dt.strftime("%H:%M:%S"),
                     record["duration_sec"])
            if not record["pickup"]["usable"]:
                log.info("拾音质量受限 %s", record["pickup"])
        except Exception as e:
            # 转写失败时保留原始 WAV，方便之后补转写
            log.error("处理异常，保留原始 WAV（%s）：%s", tmp_wav, e)

    # ------------------------------------------------------------ 切片状态机
    def _reset_segment(self, continuing=False):
        self.is_recording = False
        self.recording_frames = []
        self.seg_start_dt = None
        self.speech_chunks = self.silence_chunks = 0
        self._confident = 0
        self._continuation = continuing
        # pre_roll 只在“监听中”才追加，录音期间一直是冻结的。不清空的话，强制切片
        # （单段顶到 max_segment_sec）后下一段会拿上一段开始前的旧音频当开头。
        self.pre_roll.clear()
        if not continuing:
            self.vad.reset_states()

    def _close_segment(self, continuing=False):
        trim = max(0, self.silence_chunks - self.s.pre_roll_chunks)
        valid = self.recording_frames[:-trim] if trim > 0 else self.recording_frames
        tail = self.recording_frames[-trim:] if trim else []
        end_dt = self.seg_start_dt + timedelta(
            seconds=sum(len(f) for f in valid) / self.s.sample_rate)
        if valid and self.speech_chunks:
            self.worker_q.put((valid, self.seg_start_dt, end_dt, self._stream_id))
        self._reset_segment(continuing)
        self.pre_roll.extend(tail)

    def _filter_or_close(self, continuing=False):
        short_answer = (not self.replay_file and self._confident * self.s.chunk_samples
                        >= 0.48 * self.s.sample_rate)
        if self.speech_chunks >= self.min_speech_chunks or self._continuation or short_answer:
            self._close_segment(continuing)
        else:
            log.info("⚪ 过滤短杂音（< %.1fs），忽略", self.s.min_speech_sec)
            self._reset_segment()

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

    def _speech_prob(self, chunk):
        import torch
        with torch.no_grad():
            return self.vad(torch.from_numpy(chunk), self.s.sample_rate).item()

    def _process_chunk(self, chunk):
        s = self.s
        self._peak = max(self._peak, float(np.abs(chunk).max()))
        self._chunk_count += 1
        if self._chunk_count % 8 == 0:
            self._render_status()

        prob = self._speech_prob(chunk)
        is_speech = prob >= s.vad_threshold
        self._frame_end = (datetime.now() if self._frame_end is None else
                           self._frame_end + timedelta(seconds=len(chunk)/s.sample_rate))

        if not self.is_recording:
            if is_speech or self._continuation:
                self.is_recording = True
                self.recording_frames = [*self.pre_roll, chunk]
                self.seg_start_dt = self._frame_end - timedelta(
                    seconds=sum(len(f) for f in self.recording_frames)/s.sample_rate)
                self.speech_chunks = int(is_speech)
                self._confident = int(prob >= .90)
                self.silence_chunks = int(not is_speech)
                log.info("🔴 检测到对话，开始切片（%s）", self.seg_start_dt.strftime("%H:%M:%S"))
            else:
                self.pre_roll.append(chunk)
            return

        self.recording_frames.append(chunk)
        if is_speech:
            self.speech_chunks += 1
            self._confident += int(prob >= .90)
            self.silence_chunks = 0
        else:
            self.silence_chunks += 1
        # Prefer a pause in the last two seconds. At a hard cut keep the VAD
        # state and the next frame, without feeding any frame to ASR twice.
        near_cap = len(self.recording_frames) >= max(
            self.max_seg_chunks * .9, self.max_seg_chunks - 2*s.sample_rate/s.chunk_samples)
        if self.silence_chunks >= self.max_silence_chunks or (
                near_cap and self.silence_chunks*s.chunk_samples >= .32*s.sample_rate):
            self._filter_or_close()
        elif len(self.recording_frames) >= self.max_seg_chunks:
            self._filter_or_close(continuing=True)

    # ------------------------------------------------------------ 启动自检
    def _calibrate(self, chunks):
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
        deadline = time.monotonic() + s.calibrate_sec + s.stream_timeout_sec
        if self.status is not None:
            self.status.update("🔧 启动自检中（%.0f 秒），请保持安静..." % s.calibrate_sec)
        for chunk in chunks:
            frames.append(chunk)
            if len(frames) >= need or time.monotonic() >= deadline:
                break
        else:
            # 自检时断流或停止，用原阈值处理已收到的帧。
            for f in frames:
                self._process_chunk(f)
            return

        x = np.concatenate(frames, axis=0)
        peak = float(np.abs(x).max())
        rms = float(np.sqrt(np.mean(x ** 2)))
        frame_rms = np.array([float(np.sqrt(np.mean(f ** 2))) for f in frames])
        peak_db = 20 * math.log10(max(peak, 1e-9))
        rms_db = 20 * math.log10(max(rms, 1e-9))
        # 逐帧 RMS 的中位数比整体 RMS 更能代表底噪：有人突然出声不会把它拉高
        floor_db = 20 * math.log10(max(float(np.median(frame_rms)), 1e-9))

        probs = [self._speech_prob(f) for f in frames]
        max_prob = max(probs)
        over = sum(1 for p in probs if p >= s.vad_threshold)
        self.vad.reset_states()

        log.info("🔧 启动自检：%d 帧（%.1fs）  底噪 %.1f dB（逐帧中位）/ RMS %.1f dB / 峰值 %.1f dB",
                 len(frames), len(frames) * s.chunk_samples / s.sample_rate,
                 floor_db, rms_db, peak_db)
        log.info("   环境音在 VAD 上最大概率 %.3f，超过阈值 %.2f 的帧 %d/%d",
                 max_prob, s.vad_threshold, over, len(frames))

        if over > 0 and floor_db > -50 and peak_db - floor_db < 18:
            new_thr = min(0.9, round(max_prob + 0.05, 2))
            if new_thr > s.vad_threshold:
                log.warning("   环境噪声会误触发 VAD，阈值自动 %.2f → %.2f",
                            s.vad_threshold, new_thr)
                s.vad_threshold = new_thr
            if s.vad_threshold <= max_prob:
                log.warning("   噪声概率 %.3f 已高于阈值 %.2f，仍会误触发；"
                            "建议换麦克风位置或调低系统输入音量", max_prob, s.vad_threshold)
        elif over:
            log.info("自检中存在语音或瞬态，保留原阈值")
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
        self._frame_end = datetime.now() - timedelta(seconds=len(x)/s.sample_rate)
        for f in frames:
            self._process_chunk(f)

    # ------------------------------------------------------------ 音频源
    def _mic_frames(self, mic):
        """自检和监听都从这里取帧。静音也会有帧，只有驱动不再送帧才算超时。"""
        timeout = self.s.stream_timeout_sec
        deadline = time.monotonic() + timeout
        while not self.stop.is_set():
            if mic.ended_event.is_set():
                mic.error = "收到音频流结束通知"
                return
            try:
                if not mic.stream.active:
                    mic.error = "音频流已停止"
                    return
            except Exception as e:
                mic.error = "读取音频流状态失败：%s" % e
                return
            try:
                remaining = max(0, deadline - time.monotonic())
                chunk = mic.audio_q.get(timeout=min(0.5, remaining))
            except queue.Empty:
                if not self.stop.is_set() and time.monotonic() >= deadline:
                    mic.error = "连续 %gs 未收到音频帧" % timeout
                    return
                continue
            deadline = time.monotonic() + timeout
            yield chunk

    def _drain(self, audio_q, disconnected=False):
        # 用结束标记划定边界，避免退出时新到的回调让队列永远排不完。
        audio_q.put(None)
        while (chunk := audio_q.get()) is not None:
            self._process_chunk(chunk)
        if not self.is_recording:
            self._reset_segment()
        elif disconnected:
            # 拔线可能截短一句话，不能按短杂音过滤。
            self._close_segment()
        else:
            self._filter_or_close()

    def _release(self, mic):
        try:
            self._drain(mic.audio_q, disconnected=bool(mic.error))
        finally:
            self.pre_roll.clear()
            self._frame_end = None
            self._stream_id = uuid4().hex
            close_input_stream(mic.stream)

    def _reconnect(self, original_name, lost_at):
        if self.status is not None:
            self.status.update("🎙  麦克风断流，等待重连...")
        next_notice = lost_at
        while not self.stop.is_set():
            try:
                refresh_devices()
                device = select_device(self.s.device, original_name)
                mic = open_input_stream(device, self.s, attempts=1)
            except StreamCloseError:
                raise
            except Exception as e:
                reason = str(e)
            else:
                # 驱动可能开流成功却立即停流。收到第一帧才算恢复，避免空转、刷屏。
                chunks = self._mic_frames(mic)
                first = next(chunks, None)
                if first is not None:
                    log.info("麦克风已重连：[%d] %s，采样率 %dHz，中断 %.1fs",
                             device["index"], device["name"], mic.rate, time.monotonic() - lost_at)
                    self._peak = 0.0
                    self._render_status()
                    return mic, chain((first,), chunks)
                self._release(mic)
                reason = mic.error
            if self.stop.is_set():
                break
            now = time.monotonic()
            if now >= next_notice:
                log.info("等待麦克风重连：%s", reason)
                next_notice = now + 30
            self.stop.wait(self.s.reconnect_interval_sec)
        return None, None

    def _listen(self, device):
        try:
            mic = open_input_stream(device, self.s)
        except StreamCloseError:
            raise
        except Exception as e:
            raise SystemExit("无法启动录音设备：%s" % e) from e
        log.info("已开流：[%d] %s，采样率 %dHz", device["index"], device["name"], mic.rate)
        if mic.rate != self.s.sample_rate:
            log.info("设备不支持 %dHz，已按 %dHz 开流并重采样", self.s.sample_rate, mic.rate)
        chunks = self._mic_frames(mic)
        calibrate = self.s.calibrate
        log.info("🎙️ 正在持续监听人声...（Ctrl+C 停止）")
        while mic is not None:
            try:
                if calibrate:
                    self._calibrate(chunks)
                    calibrate = False
                for chunk in chunks:
                    self._process_chunk(chunk)
            finally:
                lost_at = time.monotonic()
                if mic.error:
                    log.warning("麦克风断流：%s", mic.error)
                self._release(mic)
            if self.stop.is_set():
                return
            mic, chunks = self._reconnect(device["name"], lost_at)

    def _replay(self):
        log.info("回放模式：%s（不占用麦克风）", self.replay_file)
        audio_q = queue.Queue()
        errors = []

        def feed():
            try:
                for chunk in iter_file_frames(self.replay_file, self.s):
                    if self.stop.is_set():
                        break
                    audio_q.put(chunk)
            except Exception as e:
                errors.append(e)
            finally:
                audio_q.put(None)

        threading.Thread(target=feed, daemon=True).start()
        while not self.stop.is_set():
            try:
                chunk = audio_q.get(timeout=0.5)
            except queue.Empty:
                continue
            if chunk is None:
                break
            self._process_chunk(chunk)
        self._drain(audio_q)
        if errors:
            raise SystemExit("回放失败：%s" % errors[0])

    # ------------------------------------------------------------ 主循环
    def run(self):
        s = self.s
        if not self.replay_file:
            for name in ("stream_timeout_sec", "reconnect_interval_sec"):
                value = getattr(s, name)
                if not math.isfinite(value) or value <= 0:
                    raise SystemExit("%s 必须是正数" % name)
            try:
                device = select_device(s.device)
            except ValueError as e:
                raise SystemExit(str(e)) from e

        self.vad = load_vad_model()
        self.vad.eval()
        server_proc = server_log = None
        if s.transcribe and self.auto_server:
            server_proc, server_log = ensure_local_server(s)

        def on_signal(signum, frame):
            self.stop.set()

        worker = threading.Thread(target=self._worker, daemon=True)
        worker.start()
        if self.pusher is not None:
            self.pusher.start()
        handlers = {sig: signal.signal(sig, on_signal) for sig in (signal.SIGINT, signal.SIGTERM)}
        fatal = None
        try:
            if self.replay_file:
                self._replay()
            else:
                self._listen(device)
        except StreamCloseError as e:
            fatal = e
        finally:
            self.worker_q.put(None)
            self.worker_q.join()
            worker.join()
            if self.pusher is not None:
                self.pusher.stop()
            try:
                if server_proc is not None:
                    server_proc.terminate()
                    server_log.close()
                if self.status is not None:
                    self.status.disable()
            finally:
                for sig, handler in handlers.items():
                    signal.signal(sig, handler)
                if fatal:
                    # 正常退出会触发 sounddevice 的 atexit，再次进入已死锁的 PortAudio。
                    log.error("%s，已等待归档完成，跳过 PortAudio 清理并强制退出，请由守护进程重启", fatal)
                    os._exit(1)
        log.info("已退出。")
