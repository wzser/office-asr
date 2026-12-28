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
    """Count usable, singly covered audio. A bad sentence only costs its own time."""
    seconds = np.zeros(count)
    events = []
    invalid = set()
    for i, row in enumerate(sentences):
        k = row.get("spk", -1)
        a, b = row.get("start", 0), row.get("end", 0)
        if not 0 <= a < b:
            invalid.add(k)
            continue
        # Include unknown speakers in the sweep so they also veto overlapping time.
        events.extend(((a, 1, i), (b, 0, i)))
    active = set()
    end = 0
    spans = []
    overlapped = set()
    for t, opening, i in sorted(events):
        if t > end and len(active) == 1:
            j = next(iter(active))
            k = sentences[j].get("spk", -1)
            if 0 <= k < count:
                spans.append((end, t, k))
        if opening:
            if active:
                overlapped.add(i)
                # All but the first participant have already been marked when entering.
                if len(active) == 1:
                    overlapped.add(next(iter(active)))
            active.add(i)
        else:
            active.remove(i)
        end = t
    blocked = invalid | {sentences[j].get("spk", -1) for j in overlapped}
    try:
        import soundfile as sf

        x, rate = sf.read(str(path), dtype="float32")
        if x.ndim != 1:
            return seconds, blocked, set(), set()
        stats = levels(x, rate)
    except (OSError, ValueError, RuntimeError):
        return seconds, blocked, set(), set()
    if stats.get("speech_dbfs", -120) < -48 or stats.get("contrast_db", 0) < 12:
        return seconds, blocked, set(), set()
    floor = 10 ** (max(-52, stats["floor_dbfs"] + 8) / 10)
    for a, b, k in spans:
        clip = x[int(a * rate / 1000) : int(b * rate / 1000)]
        if (
            not len(clip)
            or b > len(x) * 1000 / rate + 100
            or np.mean(np.abs(clip) >= 0.995) >= 0.002
            or np.mean(clip**2) < floor
        ):
            continue
        seconds[k] += len(clip) / rate
    good = set(np.flatnonzero(seconds > 0))
    tail = stats["tail_db"]
    return seconds, blocked - good, good, good.copy() if tail is None or tail <= -12 else set()
