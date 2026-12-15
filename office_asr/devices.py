# 音频输入设备：列举、选择、开流，并把任意采样率统一成 VAD 要的 16kHz 帧。
#
# 跨平台要点：不同机器上设备支持的采样率不一样。macOS 的 CoreAudio 会替我们重采样，
# 但 Linux 的 ALSA 后端常常只支持设备原生采样率，直接请求 16kHz 会开流失败。
# 所以这里先试 16kHz，失败就按设备默认采样率开流，再自己重采样成 16kHz。
import logging
import queue
import re
import sys
import threading
import time
from dataclasses import dataclass
from math import gcd

import numpy as np

log = logging.getLogger(__name__)
CLOSE_TIMEOUT_SEC = 5.0


def refresh_devices():
    """PortAudio 只在初始化时枚举 ALSA 设备。所有旧流关闭后才能调用。"""
    import sounddevice as sd
    try:
        # 上次初始化失败时直接重试初始化，避免反复终止未启动的后端。
        if getattr(sd, "_initialized", True):
            sd._terminate()
        sd._initialize()
    except Exception as e:
        raise RuntimeError("刷新 PortAudio 设备列表失败：%s" % e) from e


def list_input_devices():
    import sounddevice as sd
    out = []
    for idx, dev in enumerate(sd.query_devices()):
        if dev["max_input_channels"] > 0:
            out.append({
                "index": idx,
                "name": dev["name"],
                "channels": dev["max_input_channels"],
                "sample_rate": int(dev["default_samplerate"]),
            })
    return out


def _base_name(name):
    return re.sub(r"\s*\(hw:\d+,\d+\)\s*$", "", name).casefold()


def select_device(spec, original_name=None):
    """首次按配置选择。重连时编号可能已被别的麦占用，只认关键字或原设备名。"""
    import sounddevice as sd
    devs = list_input_devices()
    spec = str(spec) if spec is not None else ""
    if spec and not spec.isdigit():
        for d in devs:
            if spec.casefold() in d["name"].casefold():
                return d
    else:
        if original_name is not None:
            original = _base_name(original_name)
            for d in devs:
                if _base_name(d["name"]) == original:
                    return d
            if spec:
                raise ValueError("原输入设备 %r 尚未恢复" % original_name)
        if not spec and len(devs) == 1:
            return devs[0]
        if not spec and original_name is None and sys.stdin.isatty() and devs:
            print("\n=== 可用的音频输入设备 ===")
            for d in devs:
                print("  [%d] %s（%d 通道，%dHz）" % (
                    d["index"], d["name"], d["channels"], d["sample_rate"]))
            spec = input("\n输入设备编号（直接回车用系统默认）：").strip()
        idx = int(spec) if spec.isdigit() else sd.default.device[0]
        for d in devs:
            if d["index"] == idx:
                return d
    choices = ", ".join("[%d] %s" % (d["index"], d["name"]) for d in devs)
    raise ValueError("找不到输入设备 %r。可选设备：%s" % (spec or "系统默认", choices or "无"))


def pick_blocksize(in_rate, out_rate, frame):
    """选一个输入块大小，使重采样后的输出正好是 frame 的整数倍。

    返回 (输入块采样点数, 输出块采样点数)。
    """
    g = gcd(out_rate, in_rate)
    up, down = out_rate // g, in_rate // g
    k = 1
    while (up * k) % frame != 0:
        k += 1
    return down * k, up * k


def _make_callback(out_q, in_rate, out_rate, frame):
    """注意：indata 是 sounddevice 每次回调复用的内部缓冲，回调返回后就会被下一次覆盖。

    所以放进队列的每一帧都必须拷贝一份。早先用 np.ascontiguousarray 是个坑：
    数据已经是 float32 且连续时它直接返回原视图，于是整段录音退化成
    "最后一帧重复 N 次"，ASR 只会判成 empty speech。
    """
    if in_rate == out_rate:
        def cb(indata, frames, time_info, status):
            if status:
                log.warning("音频流告警：%s", status)
            x = indata[:, 0]
            for i in range(0, len(x) - frame + 1, frame):
                out_q.put(np.array(x[i:i + frame], dtype=np.float32, copy=True))
        return cb

    from scipy.signal import resample_poly
    g = gcd(out_rate, in_rate)
    up, down = out_rate // g, in_rate // g

    def cb(indata, frames, time_info, status):
        if status:
            log.warning("音频流告警：%s", status)
        y = resample_poly(indata[:, 0], up, down).astype(np.float32)
        for i in range(0, len(y) - frame + 1, frame):
            out_q.put(np.array(y[i:i + frame], dtype=np.float32, copy=True))
    return cb


class StreamCloseError(RuntimeError):
    """旧流无法安全释放，不能再调用 PortAudio。"""


def close_input_stream(stream):
    """拔掉设备后 stop 可能卡在 flush，连 abort / close 也要防底层死锁。"""
    errors = []

    def close():
        try:
            stream.abort()
        except Exception as e:
            log.debug("中止音频流失败，继续关闭：%s", e)
        try:
            stream.close(ignore_errors=False)
        except Exception as e:
            errors.append(e)

    thread = threading.Thread(target=close, daemon=True)
    thread.start()
    thread.join(CLOSE_TIMEOUT_SEC)
    if thread.is_alive():
        raise StreamCloseError("音频流关闭超时（%.1fs）" % CLOSE_TIMEOUT_SEC)
    if errors:
        raise StreamCloseError("音频流关闭失败：%s" % errors[0])


@dataclass
class Microphone:
    stream: object
    rate: int
    audio_q: queue.Queue
    ended_event: threading.Event
    error: str = ""


def open_input_stream(device, settings, attempts=3, delay=1.5):
    """每次开流独占队列和结束事件，连采样率回退时也不复用旧回调的目标。"""
    import sounddevice as sd
    target, frame = settings.sample_rate, settings.chunk_samples
    rates = [target]
    if device["sample_rate"] != target:
        rates.append(device["sample_rate"])
    last = None
    for attempt in range(1, attempts + 1):
        for rate in rates:
            audio_q = queue.Queue()
            ended_event = threading.Event()
            stream = None
            try:
                blocksize = pick_blocksize(rate, target, frame)[0]
                stream = sd.InputStream(
                    samplerate=rate, channels=1, dtype="float32", blocksize=blocksize,
                    device=device["index"], callback=_make_callback(audio_q, rate, target, frame),
                    finished_callback=ended_event.set)
                stream.start()
                return Microphone(stream, rate, audio_q, ended_event)
            except Exception as e:
                last = e
                if stream is not None:
                    close_input_stream(stream)
        if attempt < attempts:
            log.warning("设备启动失败（第 %d/%d 次）：%s；%.1fs 后重试", attempt, attempts, last, delay)
            time.sleep(delay)
    raise last


def iter_file_frames(path, settings):
    """回放模式：把音频文件切成 VAD 要的帧，不占用麦克风。"""
    import soundfile as sf
    data, sr = sf.read(str(path), dtype="float32", always_2d=True)
    data = data[:, 0]
    frame = settings.chunk_samples
    if sr != settings.sample_rate:
        from scipy.signal import resample_poly
        g = gcd(settings.sample_rate, sr)
        data = resample_poly(data, settings.sample_rate // g, sr // g).astype(np.float32)
    for i in range(0, len(data) - frame + 1, frame):
        yield data[i:i + frame]
