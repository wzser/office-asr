# 音频输入设备：列举、选择、开流，并把任意采样率统一成 VAD 要的 16kHz 帧。
#
# 跨平台要点：不同机器上设备支持的采样率不一样。macOS 的 CoreAudio 会替我们重采样，
# 但 Linux 的 ALSA 后端常常只支持设备原生采样率，直接请求 16kHz 会开流失败。
# 所以这里先试 16kHz，失败就按设备默认采样率开流，再自己重采样成 16kHz。
import logging
import sys
import time
from math import gcd

import numpy as np

log = logging.getLogger(__name__)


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


def select_device(spec, interactive=True):
    """spec 可以是设备编号或名称关键字；返回 PortAudio 设备下标，None 表示系统默认。"""
    devs = list_input_devices()
    if spec:
        if str(spec).isdigit():
            idx = int(spec)
            if idx not in {d["index"] for d in devs}:
                raise SystemExit("没有编号为 %d 的输入设备；用 `office-asr devices` 查看" % idx)
            return idx
        for d in devs:
            if str(spec).lower() in d["name"].lower():
                return d["index"]
        raise SystemExit(
            "找不到名称包含 %r 的输入设备。可选设备：%s" % (
                spec, ", ".join("[%d] %s" % (d["index"], d["name"]) for d in devs) or "无"))

    if len(devs) == 1:
        return devs[0]["index"]
    if interactive and sys.stdin.isatty() and devs:
        print("\n=== 可用的音频输入设备 ===")
        for d in devs:
            print("  [%d] %s（%d 通道，%dHz）" % (
                d["index"], d["name"], d["channels"], d["sample_rate"]))
        choice = input("\n输入设备编号（直接回车用系统默认）：").strip()
        return int(choice) if choice.isdigit() else None
    return None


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


def _candidate_rates(dev_id, target):
    import sounddevice as sd
    try:
        info = (sd.query_devices(dev_id) if dev_id is not None
                else sd.query_devices(sd.default.device[0]))
        default_rate = int(info["default_samplerate"])
    except Exception:
        default_rate = target
    cands = [(target, False)]
    if default_rate != target:
        cands.append((default_rate, True))
    return cands


def open_input_stream(dev_id, settings, out_q, attempts=3, delay=1.5):
    """打开输入流并启动，返回 (stream, 实际采样率)。失败会重试。"""
    import sounddevice as sd
    target, frame = settings.sample_rate, settings.chunk_samples
    last = None
    for attempt in range(1, attempts + 1):
        for rate, resample in _candidate_rates(dev_id, target):
            stream = None
            try:
                blocksize = pick_blocksize(rate, target, frame)[0] if resample else frame
                stream = sd.InputStream(
                    samplerate=rate, channels=1, dtype="float32", blocksize=blocksize,
                    device=dev_id, callback=_make_callback(out_q, rate, target, frame))
                stream.start()
                if resample:
                    log.info("设备不支持 %dHz，已按 %dHz 开流并重采样", target, rate)
                return stream, rate
            except Exception as e:
                last = e
                if stream is not None:
                    try:
                        stream.close()
                    except Exception:
                        pass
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
