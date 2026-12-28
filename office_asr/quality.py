"""Cheap level and late-energy diagnostics. No gain changes or stored audio."""

import numpy as np


def levels(audio, rate=16000):
    x = np.asarray(audio, dtype=np.float32).reshape(-1)
    size = max(1, rate // 50)
    if len(x) < size or not np.isfinite(x).all():
        return {"usable": False, "learnable": False}
    frames = x[: len(x) // size * size].reshape(-1, size)
    db = 10 * np.log10(np.maximum(np.mean(frames**2, axis=1), 1e-12))
    low, mid, high = (float(v) for v in np.percentile(db, (10, 50, 95)))
    clip = float(np.mean(np.abs(x) >= 0.995))
    # Slow decay after a local peak. A proxy only, not a room RT60 estimate.
    peaks = np.flatnonzero((db[:-16] >= high) & (db[4:-12] <= db[:-16] - 8))
    tails = [
        float(np.median(db[p + 10 : p + 16]) - db[p])
        for p in peaks[::5]
        if db[p + 4 : p + 16].max() < db[p] - 6
    ]
    tail = round(float(np.median(tails)), 1) if tails else None
    usable = bool(high >= -48 and high - low >= 12 and clip < 0.002)
    return {
        "floor_dbfs": round(low, 1),
        "median_dbfs": round(mid, 1),
        "speech_dbfs": round(high, 1),
        "contrast_db": round(high - low, 1),
        "clip_fraction": round(clip, 6),
        "tail_db": tail,
        "usable": usable,
        "learnable": usable and (tail is None or tail <= -12),
    }


def inspect_audio(path, sentences, count):
    """Return per-cluster usable seconds and hard overlap exclusions."""
    seconds = np.zeros(count)
    blocked = set()
    spans = []
    last_end = -1
    last_k = None
    for row in sentences:
        k = row.get("spk", -1)
        a, b = row.get("start", 0), row.get("end", 0)
        if not 0 <= k < count or not 0 <= a < b:
            blocked.add(k)
            continue
        if a < last_end:
            blocked.update((k, last_k))
        if b > last_end:
            last_k, last_end = k, b
        spans.append((a, b, k))
        seconds[k] += (b - a) / 1000
    try:
        import soundfile as sf

        x, rate = sf.read(str(path), dtype="float32")
        if x.ndim != 1:
            return seconds, blocked, set(), set()
        stats = levels(x, rate)
    except (OSError, ValueError, RuntimeError):
        return seconds, blocked, set(), set()
    if not stats["usable"]:
        return seconds, blocked, set(), set()
    good = set(range(count)) - blocked
    for a, b, k in spans:
        clip = x[int(a * rate / 1000) : int(b * rate / 1000)]
        if (
            not len(clip)
            or b > len(x) * 1000 / rate + 100
            or np.mean(np.abs(clip) >= 0.995) >= 0.002
            or np.mean(clip**2) < 10 ** (max(-52, stats["floor_dbfs"] + 8) / 10)
        ):
            good.discard(k)
    return seconds, blocked, good, good.copy() if stats["learnable"] else set()
