"""Offline real-audio comparison. See docs/speaker-evaluation.md for input format."""

import argparse
import importlib.util
import json
import logging
import os
import shutil
import subprocess
import sys
import tempfile
import time
from collections import Counter
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch


def baseline(package, folder):
    package_dir = folder / "office_asr"
    spec = importlib.util.spec_from_file_location(package, package_dir / "__init__.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[package] = module
    spec.loader.exec_module(module)
    return module


def isolated(event, args):
    if event == "socket.connect":
        raise OSError("offline evaluation")


def evidence(items):
    return [(s["start_ms"], s["end_ms"], s["text"]) for s in items]


def identity(raw, groups):
    return ("group", groups[raw]) if raw in groups else ("raw", raw)


def measure(rows, groups, initial, reference):
    total = Counter()
    if len(rows) != len(reference):
        raise ValueError("mismatched batch length")
    new = set()
    prev = None
    for ix, (start, end, duration, markers, elapsed, result) in enumerate(rows):
        utterances = result["sentences"]
        total.update(clips=1, audio_sec=duration, elapsed=elapsed, sentences=len(utterances))
        total["under_1s"] += sum(u["end_ms"] - u["start_ms"] <= 1000 for u in utterances)
        expected = reference[ix][-1]
        a, b = evidence(expected["sentences"]), evidence(utterances)
        total["lost"] += sum((Counter(a) - Counter(b)).values())
        total["extra"] += sum((Counter(b) - Counter(a)).values())
        total["changed"] += int(a != b or expected["text"] != result["text"])
        ids = [u["speaker"] for u in utterances]
        new.update(i for i in ids if i not in initial and i.startswith("spk_"))
        total["frozen"] += result.get("frozen", 0)
        total["unassigned"] += ids.count("未知")
        total["time_mismatch"] += sum(x[:2] != y[:2] for x, y in zip(a, b))
        for x, y in zip(a, b):
            total["max_delta_ms"] = max(total["max_delta_ms"], abs(x[0] - y[0]), abs(x[1] - y[1]))
        # Compare only boundaries within 250 ms, each at most once.
        if isinstance(markers, list):
            edges = {j: u["end_ms"] for j, u in enumerate(utterances[:-1])}
            for marker in markers:
                total["marked"] += 1
                j = min(edges, key=lambda j: abs(edges[j] - marker), default=None)
                if j is None or abs(edges[j] - marker) > 250:
                    total["unaligned"] += 1
                    continue
                edges.pop(j)
                left, right = ids[j : j + 2]
                same = identity(left, groups) == identity(right, groups)
                if a == b:
                    former = [
                        identity(u["speaker"], groups) for u in expected["sentences"][j : j + 2]
                    ]
                    total["new_join_at_marker"] += int(same and former[0] != former[1])
                    total["new_split_at_marker"] += int(not same and former[0] == former[1])
                if same:
                    total["same_at_marker"] += 1
                else:
                    total["split_at_marker"] += 1
                    if left in groups and right in groups:
                        total["both_confirmed_at_marker"] += 1

        def pair(prefix, first, second):
            total[prefix + "_pairs"] += 1
            total[prefix + "_switch"] += first != second
            total[prefix + "_mapped"] += identity(first, groups) != identity(second, groups)
            if first in groups and second in groups:
                total[prefix + "_confirmed"] += 1
                total[prefix + "_confirmed_switch"] += groups[first] != groups[second]

        for first, second in zip(ids, ids[1:]):
            pair("within", first, second)
        # Legacy timestamps are local to the recorder (set TZ accordingly).
        # Newer ledgers contain an explicit offset. Compare absolute instants.
        if prev and ids and 0 <= datetime.fromisoformat(start).timestamp() - prev[0] <= 10:
            pair("across", prev[1], ids[0])
        prev = (datetime.fromisoformat(end).timestamp(), ids[-1]) if ids else None
    total["freeze_pct"] = 100 * total["frozen"] / max(1, total["sentences"])
    total["observed_new"] = len(new)
    total["observed_new_per_hour"] = 3600 * len(new) / max(1, total["audio_sec"])
    return {k: round(v, 3) for k, v in total.items()}


def capture_probe(paths, module, settings):
    """Replay each retained clip through the real VAD and track input frame identity."""
    import numpy as np
    import soundfile as sf

    from office_asr.quality import levels

    cap = module.Capture(settings(transcribe=False), auto_server=False)
    cap.vad = module.load_vad_model()
    cap.vad.eval()
    stats = Counter()
    diagnostics = []
    start = time.monotonic()
    for path in paths:
        audio, rate = sf.read(path, dtype="float32")
        diagnostics.append(levels(audio, rate))
        assert rate == 16000 and audio.ndim == 1
        cap._reset_segment()
        frames = np.pad(audio, (0, (-len(audio)) % 512 + 128 * 512)).reshape(-1, 512)
        chunks = list(frames)
        seen = set()
        for f in chunks:
            cap._process_chunk(f)
        if cap.is_recording:
            cap._filter_or_close()
        if cap.worker_q.empty():
            stats["no_packet"] += 1
        while not cap.worker_q.empty():
            packet, begin, end = cap.worker_q.get_nowait()[:3]
            stats["packets"] += 1
            stats["clock_mismatch"] += (
                abs((end - begin).total_seconds() - len(packet) * 0.032) > 0.001
            )
            for f in packet:
                stats["repeated_frames"] += id(f) in seen
                seen.add(id(f))
        stats["unretained_loud_frames"] += sum(
            id(f) not in seen and bool(np.mean(f * f) > 1e-4) for f in chunks
        )
    stats["elapsed"] = round(time.monotonic() - start, 3)
    stats["usable"] = sum(d["usable"] for d in diagnostics)
    stats["learnable"] = sum(d["learnable"] for d in diagnostics)
    stats["clipped"] = sum(d.get("clip_fraction", 0) >= 0.002 for d in diagnostics)
    stats["weak_contrast"] = sum(d.get("contrast_db", 0) < 12 for d in diagnostics)
    for key in ("floor_dbfs", "speech_dbfs", "tail_db"):
        values = [d[key] for d in diagnostics if d.get(key) is not None]
        if values:
            stats[key] = np.round(np.percentile(values, [10, 50, 90]), 1).tolist()
    return dict(stats)


def run_arm(args, scratch, name):
    import funasr
    import torch

    if name == "original":
        baseline("ref_server", args.reference)
        from ref_server import config, transcribe
    elif name == "previous":
        baseline("previous_server", args.previous)
        from previous_server import config, transcribe
        from previous_server.feedback import SpeakerSync
    else:
        from office_asr import config, transcribe
        from office_asr.feedback import SpeakerSync
    torch.set_num_threads(4)
    bank = args.data / "speaker_bank.json"
    batch = json.loads(args.batch.read_text())
    original = funasr.AutoModel
    aliases = {"paraformer-zh": "seaco", "fsmn-vad": "fsmn", "ct-punc": "punc", "cam++": "campplus"}

    def local(**kwargs):
        for key in ("model", "spk_model", "vad_model", "punc_model"):
            kwargs[key] = str(next((args.data / "models").glob("*" + aliases[kwargs[key]] + "*")))
        return original(**kwargs)

    dest = scratch / (name + ".json")
    shutil.copyfile(bank, dest)
    settings = config.Settings(
        compute_device="cpu",
        bank_path=str(dest),
        terms_file=str(args.data / "office_asr_terms.txt"),
        hotwords_file=str(args.data / "office_asr_hotwords.txt"),
    )
    settings.bank_legacy_sha256 = sha256(dest.read_bytes()).hexdigest()
    with patch.object(funasr, "AutoModel", local):
        asr = transcribe.Transcriber(settings)
    if name != "original":
        sync = SpeakerSync(dest, "offline", "point", "local", "room")
        sync.observe(asr.bank.generation)
        if not sync.accept(
            sync.prepare("offline", "point"),
            {
                "v": 1,
                "revision": "1",
                "endpoint_id": "point",
                "enabled": True,
                "unchanged": False,
                "groups": json.loads(args.groups.read_text()),
            },
        ):
            raise ValueError("invalid test snapshot")
    rows = []
    for i, (start, end, duration, markers) in enumerate(batch.values()):
        path = scratch / f"{i}.wav"
        ts = time.monotonic()
        if name == "original":
            result = asr.transcribe(path)
        else:
            result = asr.transcribe(
                path,
                {
                    "session": sync.session,
                    "stream": "a" * 32,
                    "start_ms": int(datetime.fromisoformat(start).timestamp() * 1000),
                },
            )
            result["frozen"] = asr.frozen_sentences
        elapsed = time.monotonic() - ts
        # Only digests of text leave the arm, within this temporary directory.
        for row in [result] + result["sentences"]:
            row["text"] = sha256(row["text"].encode()).hexdigest()
        rows.append((start, end, duration, markers, elapsed, result))
    allocated = (
        asr.bank._next_id - json.loads(bank.read_bytes())["next_id"]
        if name == "original"
        else asr.bank.allocations
    )
    (scratch / (name + ".rows")).write_text(json.dumps([allocated, rows]))


def evaluate(args, scratch):
    import imageio_ffmpeg
    import torch

    from office_asr import capture, config

    baseline("ref_capture", args.capture)
    from ref_capture import capture as old_capture
    from ref_capture import config as cap_settings

    torch.set_num_threads(4)
    profiles = json.loads(args.groups.read_text())
    bank = args.data / "speaker_bank.json"
    initial = {f"spk_{r['id']}" for r in json.loads(bank.read_bytes())["speakers"]}
    batch = json.loads(args.batch.read_text())
    wavs = []
    for f in batch:
        if Path(f).name != f or not f.endswith(".opus"):
            raise ValueError("expect a local Opus basename")
        wav = scratch / f"{len(wavs)}.wav"
        subprocess.run(
            [
                imageio_ffmpeg.get_ffmpeg_exe(),
                "-loglevel",
                "error",
                "-protocol_whitelist",
                "file",
                "-i",
                str(args.data / "audio" / f),
                "-ar",
                "16000",
                "-ac",
                "1",
                str(wav),
            ],
            check=True,
        )
        wavs.append(wav)
    report = {}
    for name, mod, cls in (
        ("capture_old", old_capture, cap_settings.Settings),
        ("capture_new", capture, config.Settings),
    ):
        report[name] = capture_probe(wavs, mod, cls)
    if args.capture_only:
        return report
    # CT-Transformer loads into module-global jieba. Each arm must start in a
    # fresh interpreter; a second model changes token frequencies.
    arms = ("original", "previous", "candidate") if args.previous else ("original", "candidate")
    for name in arms:
        subprocess.run(
            [sys.executable, *sys.argv, "--arm", name, "--scratch", str(scratch)],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        allocated, rows = json.loads((scratch / (name + ".rows")).read_text())
        if name == "original":
            reference = rows
            report["mapping_only"] = measure(rows, profiles, initial, reference)
            report["mapping_only"]["allocated"] = allocated
        report[name] = measure(rows, profiles if name != "original" else {}, initial, reference)
        if name == "previous":
            previous = rows
        if name == "candidate" and args.previous:
            versus_previous = measure(rows, profiles, initial, previous)
            for key in ("new_join_at_marker", "new_split_at_marker"):
                if key in versus_previous:
                    report[name][key + "_vs_previous"] = versus_previous[key]
        report[name]["allocated"] = allocated
        report[name]["allocated_per_hour"] = round(3600 * allocated / report[name]["audio_sec"], 2)
        if name == "original":
            report["mapping_only"]["allocated_per_hour"] = report[name]["allocated_per_hour"]
        if args.repeat:
            subprocess.run(
                [sys.executable, *sys.argv, "--arm", name, "--scratch", str(scratch)],
                check=True,
                stdout=subprocess.DEVNULL,
            )
            count, again = json.loads((scratch / (name + ".rows")).read_text())
            if signature(again, initial) != signature(rows, initial) or count != allocated:
                raise ValueError("non-reproducible speaker or sentence evidence")
            report[name]["reproduced"] = True
    return report


def signature(rows, initial):
    """New IDs have independent namespaces. Compare their order of appearance."""
    novel = {}

    def canonical(raw):
        if raw in initial or not raw.startswith("spk_"):
            return raw
        return novel.setdefault(raw, len(novel))

    return [
        (
            r["text"],
            evidence(r["sentences"]),
            [canonical(u["speaker"]) for u in r["sentences"]],
            r.get("frozen"),
        )
        for *_, r in rows
    ]


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    for arg in ("reference", "capture", "data", "groups", "batch"):
        parser.add_argument("--" + arg, type=Path, required=True)
    parser.add_argument("--capture-only", action="store_true")
    parser.add_argument("--previous", type=Path, help="optional prior candidate with feedback")
    parser.add_argument("--repeat", action="store_true")
    parser.add_argument(
        "--arm", choices=["original", "previous", "candidate"], help=argparse.SUPPRESS
    )
    parser.add_argument("--scratch", type=Path, help=argparse.SUPPRESS)
    options = parser.parse_args()
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    sys.addaudithook(isolated)
    logging.disable(logging.CRITICAL)
    with tempfile.TemporaryDirectory() as temp, open(os.devnull, "w") as devnull:
        os.environ.update(
            HOME=temp,
            HF_HUB_OFFLINE="1",
            MODELSCOPE_OFFLINE="1",
            OMP_NUM_THREADS="4",
            MPLCONFIGDIR=temp,
        )
        with redirect_stdout(devnull), redirect_stderr(devnull):
            if options.arm:
                run_arm(options, options.scratch, options.arm)
                sys.exit(0)
            result = evaluate(options, Path(temp))
    print(json.dumps(result, indent=2))
