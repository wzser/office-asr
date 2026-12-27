# 纯人声代表样片提取与安全校验（UM-REQ-073）。
# 只读本地归档 .opus，不修改原始音频或 speaker_bank.json，任何异常均优雅降级。
from __future__ import annotations

import base64
import hashlib
import json
import logging
import math
import os
import re
import stat
import struct
import subprocess
import tempfile
import time
from pathlib import Path

from .archive import resolve_ffmpeg

log = logging.getLogger(__name__)

MAX_SAMPLES_PER_SPEAKER = 3
MAX_SAMPLES_PER_REQUEST = 10
MIN_SAMPLE_DURATION_MS = 1500
FALLBACK_MIN_SAMPLE_DURATION_MS = 500
MIN_CLIPPED_AUDIO_MS = 200
MAX_SAMPLE_DURATION_MS = 15000
MAX_SAMPLE_BYTES = 192 * 1024  # 192 KiB（服务端硬上限 256 KiB）
SAMPLE_PAD_MS = 150
MAX_SAME_SPEAKER_GAP_MS = 2000
OGG_MAGIC = b"OggS"
OPUS_HEAD_MAGIC = b"OpusHead"
OPUS_TAGS_MAGIC = b"OpusTags"
OPUS_GRANULE_HZ = 48000.0
SAMPLE_MIME_TYPE = "audio/ogg"
SAMPLE_VALIDATOR_VERSION = 2  # H6：旧缓存缺少完整单流/时长/说话人边界校验时必须作废重准备
FFMPEG_TIMEOUT_SEC = 15.0
MAX_QUOTE_CHARS = 120
_OGG_HEADER_SIZE = 27
_OGG_NO_GRANULE = 0xFFFFFFFFFFFFFFFF
_PROBE_HEAD_BYTES = 64 * 1024
_PROBE_TAIL_BYTES = 128 * 1024
_PROBE_FULL_LIMIT = 256 * 1024

_RELOCATED_SUFFIX_RE = re.compile(r"(?:^|[/\\])(\d{4}-\d{2}-\d{2})[/\\](audio)[/\\]([^/\\]+)$")


def _is_within_root(target: Path, root: Path) -> bool:
    try:
        return os.path.commonpath([str(root), str(target)]) == str(root)
    except ValueError:
        return False


def _has_parent_traversal(raw_path: str) -> bool:
    parts = re.split(r"[/\\]+", raw_path)
    return ".." in parts


def normalize_audio_key(raw_path, archive_root) -> str:
    """U10：将绝对/相对/重映射/归档内符号链接路径规范为归档内 POSIX 相对键（指向同文件共用同一键）。"""
    if not isinstance(raw_path, str) or not raw_path.strip() or "\x00" in raw_path:
        return ""
    if archive_root is None:
        return ""
    raw = raw_path.strip()
    if _has_parent_traversal(raw):
        return ""
    # 优先安全解析真实存在的文件（跟随归档内符号链接，统一使用 resolved.relative_to(root_resolved)）
    resolved_existing = resolve_safe_audio_path(raw, archive_root)
    if resolved_existing is not None:
        try:
            root_strict = Path(archive_root).resolve(strict=True)
            rel = resolved_existing.relative_to(root_strict).as_posix()
            if rel and rel != "." and not _has_parent_traversal(rel):
                return rel
        except (OSError, ValueError):
            pass
    try:
        root_resolved = Path(archive_root).resolve(strict=False)
    except OSError:
        root_resolved = Path(archive_root)
    p = Path(raw)
    if p.is_absolute():
        try:
            cand = p.resolve(strict=False)
            if _is_within_root(cand, root_resolved):
                rel = cand.relative_to(root_resolved).as_posix()
                if rel and rel != "." and not _has_parent_traversal(rel):
                    return rel
        except (OSError, ValueError):
            pass
        m = _RELOCATED_SUFFIX_RE.search(raw)
        if m:
            return "%s/%s/%s" % (m.group(1), m.group(2), m.group(3))
        return ""
    m = _RELOCATED_SUFFIX_RE.search(raw)
    if m and (raw.startswith("/") or raw.startswith("\\") or ":" in raw):
        return "%s/%s/%s" % (m.group(1), m.group(2), m.group(3))
    norm = raw.replace("\\", "/").lstrip("/")
    parts = [seg for seg in norm.split("/") if seg and seg != "."]
    if not parts or ".." in parts:
        return ""
    return "/".join(parts)


def compute_intervals_sha256(raw_speakers) -> str:
    """计算未过滤原始说话人区间的规范固定长度 SHA-256 摘要（64 hex，仅基于 speaker/start_ms/end_ms）。"""
    if not isinstance(raw_speakers, list):
        return ""
    norm = []
    for item in raw_speakers:
        if not isinstance(item, dict):
            return ""
        norm.append({
            "speaker": item.get("speaker"),
            "start_ms": item.get("start_ms"),
            "end_ms": item.get("end_ms"),
        })
    canonical = json.dumps(norm, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def resolve_safe_audio_path(raw_path, archive_root) -> Path | None:
    """安全解析本地 audio_file 路径：统一拒绝 .. 父目录分量、空字节、非普通文件与越界符号链接。"""
    if not isinstance(raw_path, str) or not raw_path.strip() or "\x00" in raw_path:
        return None
    if archive_root is None:
        return None
    raw = raw_path.strip()
    # 绝对、相对及重映射路径一律先拒绝父目录分量 ..
    if _has_parent_traversal(raw):
        return None
    try:
        root_resolved = Path(archive_root).resolve(strict=True)
    except OSError:
        return None

    candidates: list[Path] = []
    p = Path(raw)
    if p.is_absolute():
        candidates.append(p)
        m = _RELOCATED_SUFFIX_RE.search(raw)
        if m:
            candidates.append(root_resolved / m.group(1) / m.group(2) / m.group(3))
    else:
        candidates.append(root_resolved / p)
        m = _RELOCATED_SUFFIX_RE.search(raw)
        if m:
            candidates.append(root_resolved / m.group(1) / m.group(2) / m.group(3))

    for cand in candidates:
        try:
            resolved = cand.resolve(strict=True)
        except OSError:
            continue
        if not _is_within_root(resolved, root_resolved):
            continue
        try:
            st = resolved.stat()
            if stat.S_ISREG(st.st_mode):
                return resolved
        except OSError:
            continue
    return None


def _parse_ogg_page_at(buf: bytes, pos: int):
    """解析 buf[pos:] 处单个 Ogg 页；无效返回 None，否则返回 (header_type, granule, serial, page_seq, seg_table, body, next_pos)。"""
    if pos < 0 or pos + _OGG_HEADER_SIZE > len(buf):
        return None
    if buf[pos:pos + 4] != OGG_MAGIC:
        return None
    version = buf[pos + 4]
    if version != 0:
        return None
    header_type = buf[pos + 5]
    granule, serial, page_seq = struct.unpack_from("<QII", buf, pos + 6)
    page_segments = buf[pos + 26]
    table_end = pos + _OGG_HEADER_SIZE + page_segments
    if table_end > len(buf):
        return None
    seg_table = buf[pos + _OGG_HEADER_SIZE:table_end]
    body_len = sum(seg_table)
    next_pos = table_end + body_len
    if next_pos > len(buf):
        return None
    return header_type, granule, serial, page_seq, seg_table, buf[table_end:next_pos], next_pos


def _parse_opus_head_pre_skip(packet: bytes) -> int | None:
    if len(packet) < 19 or not packet.startswith(OPUS_HEAD_MAGIC):
        return None
    version = packet[8]
    channels = packet[9]
    if version != 1 or channels < 1:
        return None
    (pre_skip,) = struct.unpack_from("<H", packet, 10)
    return pre_skip


def _probe_ogg_opus_buffers(head_buf: bytes, tail_buf: bytes | None = None,
                            require_complete_single_stream: bool = False) -> int | None:
    """从 Ogg Opus 字节缓冲校验 OpusHead、真实音频包与末页 granule。

    require_complete_single_stream=True 时严格校验完整单逻辑流（F15）：
    - 无尾部残页或未闭合字节；
    - 仅 1 个 BOS（在第 0 页），拒绝链式 Ogg；
    - 连续 page_seq、单一 serial、末页带 EOS 标志。
    """
    if len(head_buf) < _OGG_HEADER_SIZE + 19 or not head_buf.startswith(OGG_MAGIC):
        return None
    pos = 0
    stream_serial = None
    expected_seq = 0
    pre_skip = None
    packet_buf = bytearray()
    packet_index = 0
    has_audio_packet = False
    last_granule = None
    last_header_type = 0
    bos_count = 0

    while pos < len(head_buf):
        page = _parse_ogg_page_at(head_buf, pos)
        if page is None:
            if require_complete_single_stream:
                return None
            break
        header_type, granule, serial, page_seq, seg_table, body, next_pos = page
        pos = next_pos
        last_header_type = header_type
        if header_type & 0x02:
            bos_count += 1
            if bos_count > 1:
                if require_complete_single_stream:
                    return None
                # 非严格探测模式遇到第 2 个 BOS（链式流）仅停止，不把后续流当第一条延长
                break
        if stream_serial is None:
            if not (header_type & 0x02):
                return None
            if len(body) < 19 or not body.startswith(OPUS_HEAD_MAGIC):
                return None
            pre_skip = _parse_opus_head_pre_skip(body)
            if pre_skip is None:
                return None
            stream_serial = serial
            expected_seq = page_seq
        elif serial != stream_serial:
            if require_complete_single_stream:
                return None
            continue

        if require_complete_single_stream and page_seq != expected_seq:
            return None
        expected_seq += 1

        body_off = 0
        if header_type & 0x01 and packet_index == 0:
            return None
        for lacing in seg_table:
            packet_buf.extend(body[body_off:body_off + lacing])
            body_off += lacing
            if lacing < 255:
                pkt = bytes(packet_buf)
                packet_buf.clear()
                if packet_index == 0:
                    if not pkt.startswith(OPUS_HEAD_MAGIC):
                        return None
                elif packet_index == 1:
                    if not pkt.startswith(OPUS_TAGS_MAGIC):
                        return None
                else:
                    if pkt:
                        has_audio_packet = True
                packet_index += 1
        if packet_index >= 2 and granule != _OGG_NO_GRANULE and granule > 0 and has_audio_packet:
            last_granule = granule

    if stream_serial is None or pre_skip is None or not has_audio_packet:
        return None

    if require_complete_single_stream:
        if tail_buf is not None or pos != len(head_buf) or bos_count != 1:
            return None
        if not (last_header_type & 0x04):
            return None

    if tail_buf is not None:
        search_end = len(tail_buf)
        tail_granule = None
        while search_end >= _OGG_HEADER_SIZE:
            idx = tail_buf.rfind(OGG_MAGIC, 0, search_end)
            if idx == -1:
                break
            page = _parse_ogg_page_at(tail_buf, idx)
            if page is not None:
                _, granule, serial, _, _, _, _ = page
                if serial == stream_serial and granule != _OGG_NO_GRANULE and granule > 0:
                    tail_granule = granule
                    break
            search_end = idx
        if tail_granule is not None:
            last_granule = tail_granule

    if last_granule is None:
        return None
    playable_samples = last_granule - pre_skip
    if playable_samples <= 0:
        return None
    return int(round((playable_samples * 1000.0) / OPUS_GRANULE_HZ))


def probe_ogg_opus_duration_ms(source: bytes | Path, require_complete_single_stream: bool = False) -> int | None:
    """探测 Ogg Opus 真实可播放时长（ms）；假 OggS、仅头空文件或链式/截断流（严格模式下）一律返回 None。"""
    try:
        if isinstance(source, (bytes, bytearray)):
            return _probe_ogg_opus_buffers(
                bytes(source), require_complete_single_stream=require_complete_single_stream
            )
        st = source.stat()
        if not stat.S_ISREG(st.st_mode) or st.st_size < _OGG_HEADER_SIZE + 19:
            return None
        with source.open("rb") as f:
            if st.st_size <= _PROBE_FULL_LIMIT:
                return _probe_ogg_opus_buffers(
                    f.read(_PROBE_FULL_LIMIT),
                    require_complete_single_stream=require_complete_single_stream,
                )
            if require_complete_single_stream:
                return None
            head = f.read(_PROBE_HEAD_BYTES)
            f.seek(max(0, st.st_size - _PROBE_TAIL_BYTES))
            tail = f.read(_PROBE_TAIL_BYTES)
            return _probe_ogg_opus_buffers(head, tail, require_complete_single_stream=False)
    except OSError:
        return None


def is_valid_ogg_file(path: Path) -> bool:
    """校验本地文件为包含真实可播放音频帧的 Ogg Opus。"""
    dur = probe_ogg_opus_duration_ms(path)
    return dur is not None and dur > 0


def _truncate_quote(text: str) -> str:
    cleaned = " ".join((text or "").split())
    if len(cleaned) <= MAX_QUOTE_CHARS:
        return cleaned
    return cleaned[:MAX_QUOTE_CHARS - 1] + "…"


def _valid_ms_interval(row):
    s = row.get("start_ms")
    e = row.get("end_ms")
    if isinstance(s, bool) or isinstance(e, bool):
        return None
    if not isinstance(s, int) or not isinstance(e, int):
        return None
    if s < 0 or e <= s:
        return None
    return (s, e)


def _inspect_raw_utterances(utterances, count_empty_text=True):
    """检查原始 utterances：保留空文本异说话人区间（F7），区分定位与未定位句段。"""
    all_speakers = []
    seen = set()
    located_rows = []
    unlocated_speakers = set()
    has_unattributed_speech = False

    if not isinstance(utterances, list):
        return all_speakers, located_rows, unlocated_speakers, has_unattributed_speech

    for row in utterances:
        if not isinstance(row, dict):
            has_unattributed_speech = True
            continue
        raw_text = row.get("text")
        text = raw_text.strip() if isinstance(raw_text, str) else ""
        raw_spk = row.get("speaker")
        speaker = raw_spk if isinstance(raw_spk, str) and raw_spk.strip() else ""
        if not speaker:
            if text or count_empty_text:
                has_unattributed_speech = True
            continue
        if speaker not in seen:
            seen.add(speaker)
            all_speakers.append(speaker)
        interval = _valid_ms_interval(row)
        if interval is None:
            unlocated_speakers.add(speaker)
            continue
        located_rows.append({
            "speaker": speaker,
            "start_ms": interval[0],
            "end_ms": interval[1],
            "text": text,
        })
    located_rows.sort(key=lambda r: (r["start_ms"], r["end_ms"]))
    return all_speakers, located_rows, unlocated_speakers, has_unattributed_speech


def _merge_intervals(intervals):
    if not intervals:
        return []
    ordered = sorted(intervals, key=lambda x: (x[0], x[1]))
    merged = [list(ordered[0])]
    for s, e in ordered[1:]:
        if s <= merged[-1][1]:
            if e > merged[-1][1]:
                merged[-1][1] = e
        else:
            merged.append([s, e])
    return [(s, e) for s, e in merged]


def _subtract_intervals(base_start: int, base_end: int, forbidden):
    """从 [base_start, base_end] 中严格扣除 forbidden（已排序合并）并集。"""
    if base_end <= base_start:
        return []
    pieces = []
    cur = base_start
    for f_start, f_end in forbidden:
        if f_end <= cur:
            continue
        if f_start >= base_end:
            break
        if f_start > cur:
            pieces.append((cur, f_start))
        if f_end > cur:
            cur = f_end
        if cur >= base_end:
            break
    if cur < base_end:
        pieces.append((cur, base_end))
    return pieces


def pick_speaker_span(utterances, speaker_id: str, seg_duration_ms: int = 0):
    """选取指定说话人严格扣除所有其他说话人时间并集后的最长纯净区间（缓冲绝不跨界）。"""
    if not speaker_id or not isinstance(utterances, list):
        return None
    all_speakers, located_rows, unlocated_speakers, has_unattributed = _inspect_raw_utterances(utterances)
    if speaker_id not in all_speakers:
        return None
    # 存在无法定位时间的其他说话人或无归属语音时，无法保证纯净度，直接放弃
    if has_unattributed or any(spk != speaker_id for spk in unlocated_speakers):
        return None
    if not located_rows:
        return None

    forbidden = _merge_intervals(
        [(r["start_ms"], r["end_ms"]) for r in located_rows if r["speaker"] != speaker_id]
    )

    # 先对目标说话人的每一句扣除异说话人时间并集，得到严格纯净子区间
    pure_pieces = []
    for row in located_rows:
        if row["speaker"] != speaker_id:
            continue
        for p_start, p_end in _subtract_intervals(row["start_ms"], row["end_ms"], forbidden):
            if p_end > p_start:
                pure_pieces.append((p_start, p_end, row["text"]))

    if not pure_pieces:
        return None

    # 合并相邻且中间无任何异说话人介入的纯净句段（间隙 <= MAX_SAME_SPEAKER_GAP_MS，总长 <= 15s）
    pure_pieces.sort(key=lambda x: (x[0], x[1]))
    runs = []
    r_start, r_end, r_texts = pure_pieces[0][0], pure_pieces[0][1], [pure_pieces[0][2]]
    for p_start, p_end, text in pure_pieces[1:]:
        gap = p_start - r_end
        blocked = any(f_start < p_start and f_end > r_end for f_start, f_end in forbidden)
        if not blocked and gap <= MAX_SAME_SPEAKER_GAP_MS and (p_end - r_start) <= MAX_SAMPLE_DURATION_MS:
            r_end = max(r_end, p_end)
            if text:
                r_texts.append(text)
        else:
            runs.append((r_start, r_end, " ".join(t for t in r_texts if t)))
            r_start, r_end, r_texts = p_start, p_end, [text]
    runs.append((r_start, r_end, " ".join(t for t in r_texts if t)))

    normalized_runs = []
    for s, e, txt in runs:
        if e - s > MAX_SAMPLE_DURATION_MS:
            e = s + MAX_SAMPLE_DURATION_MS
        normalized_runs.append((e - s, s, e, txt))

    preferred = [r for r in normalized_runs if r[0] >= MIN_SAMPLE_DURATION_MS]
    pool = preferred if preferred else [r for r in normalized_runs if r[0] >= FALLBACK_MIN_SAMPLE_DURATION_MS]
    if not pool:
        return None

    _, run_start, run_end, joined_text = max(pool, key=lambda r: (r[0], len(r[3])))

    # +-150ms 缓冲严格钳制在相邻 forbidden 边缘与文件真实时长之内，绝不反向越界
    prev_forbidden_end = max((f_end for f_start, f_end in forbidden if f_end <= run_start), default=0)
    next_forbidden_start = min((f_start for f_start, f_end in forbidden if f_start >= run_end), default=None)

    clip_start = max(0, run_start - SAMPLE_PAD_MS, prev_forbidden_end)
    clip_end = run_end + SAMPLE_PAD_MS
    if next_forbidden_start is not None:
        clip_end = min(clip_end, next_forbidden_start)
    if seg_duration_ms > 0:
        clip_end = min(clip_end, seg_duration_ms)
    if clip_end - clip_start > MAX_SAMPLE_DURATION_MS:
        clip_end = clip_start + MAX_SAMPLE_DURATION_MS
    clip_dur = clip_end - clip_start
    if clip_dur <= 0:
        return None
    # 最终二次防线：确保裁剪区间与异说话人并集零交叠
    if any(f_start < clip_end and f_end > clip_start for f_start, f_end in forbidden):
        return None
    return {
        "start_ms": int(clip_start),
        "end_ms": int(clip_end),
        "duration_ms": int(clip_dur),
        "quote_text": _truncate_quote(joined_text),
        "clip_window": "%d-%d" % (int(clip_start), int(clip_end)),
    }


def _read_direct_ogg(path: Path) -> bytes | None:
    try:
        st = path.stat()
        if not stat.S_ISREG(st.st_mode) or st.st_size < _OGG_HEADER_SIZE + 19 or st.st_size > MAX_SAMPLE_BYTES:
            return None
        with path.open("rb") as f:
            data = f.read(MAX_SAMPLE_BYTES + 1)
    except OSError:
        return None
    if len(data) < _OGG_HEADER_SIZE + 19 or len(data) > MAX_SAMPLE_BYTES or not data.startswith(OGG_MAGIC):
        return None
    return data


def _clip_with_ffmpeg(ffmpeg_bin: str, audio_path: Path, start_ms: int, duration_ms: int,
                       timeout_sec: float = FFMPEG_TIMEOUT_SEC) -> tuple[bytes, int] | None:
    if not ffmpeg_bin or duration_ms <= 0 or not math.isfinite(timeout_sec) or timeout_sec <= 0:
        return None
    try:
        with tempfile.TemporaryDirectory(prefix="office-asr-sample-") as tmp:
            out_path = Path(tmp) / "sample.opus"
            cmd = [
                ffmpeg_bin, "-y", "-loglevel", "error",
                "-ss", "%.3f" % (start_ms / 1000.0),
                "-t", "%.3f" % (duration_ms / 1000.0),
                "-i", str(audio_path),
                "-vn", "-ac", "1", "-ar", "16000",
                "-c:a", "libopus", "-b:a", "24k",
                "-f", "ogg", str(out_path),
            ]
            proc = subprocess.run(
                cmd,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=timeout_sec,
                check=False,
            )
            if proc.returncode != 0:
                log.warning("声纹样片裁剪返回非零状态（code=%d），跳过本次样片", proc.returncode)
                return None
            data = _read_direct_ogg(out_path)
            if data is None:
                return None
            probed_ms = probe_ogg_opus_duration_ms(data, require_complete_single_stream=True)
            if probed_ms is None or probed_ms < MIN_CLIPPED_AUDIO_MS or probed_ms > MAX_SAMPLE_DURATION_MS:
                return None
            return data, probed_ms
    except (OSError, subprocess.TimeoutExpired) as e:
        log.warning("声纹样片裁剪失败（%s），跳过本次样片", type(e).__name__)
        return None
    except Exception as e:
        log.warning("声纹样片裁剪异常（%s），跳过本次样片", type(e).__name__)
        return None


def _build_sample_entry(speaker_id: str, segment_id: str, data: bytes, duration_ms: int,
                        quote_text: str, occurred_at: str) -> dict:
    return {
        "speaker": speaker_id,
        "segment_id": segment_id,
        "sample_sha256": hashlib.sha256(data).hexdigest(),
        "duration_ms": int(duration_ms),
        "mime_type": SAMPLE_MIME_TYPE,
        "audio_base64": base64.b64encode(data).decode("ascii"),
        "quote_text": quote_text,
        "occurred_at": occurred_at,
    }


def has_trusted_raw_speakers(raw_speakers) -> bool:
    """M8：严格校验未过滤原始说话人区间非空且每句均含合法起止毫秒。"""
    if not isinstance(raw_speakers, list) or not raw_speakers:
        return False
    for row in raw_speakers:
        if not isinstance(row, dict):
            return False
        if _valid_ms_interval(row) is None:
            return False
    return True


def can_direct_read_single_speaker(audio_path: Path, raw_speakers, payload: dict) -> bool:
    """判断单人文件是否无需 ffmpeg 即可安全整段直读（完整单流 + 1.5s..15s + <=192KiB + 可信纯单人）。"""
    try:
        if not has_trusted_raw_speakers(raw_speakers):
            return False
        all_speakers, _, unlocated_speakers, has_unattributed = _inspect_raw_utterances(raw_speakers)
        if unlocated_speakers or has_unattributed:
            return False
        if isinstance(payload, dict):
            payload_spks, _, _, _ = _inspect_raw_utterances(payload.get("utterances"), count_empty_text=False)
            for ps in payload_spks:
                if ps not in all_speakers:
                    all_speakers.append(ps)
        if len(all_speakers) != 1:
            return False
        st = audio_path.stat()
        if not stat.S_ISREG(st.st_mode) or st.st_size < _OGG_HEADER_SIZE + 19 or st.st_size > MAX_SAMPLE_BYTES:
            return False
        dur_ms = probe_ogg_opus_duration_ms(audio_path, require_complete_single_stream=True)
        return dur_ms is not None and MIN_SAMPLE_DURATION_MS <= dur_ms <= MAX_SAMPLE_DURATION_MS
    except OSError:
        return False


def _quote_for_clip_window(payload: dict, speaker_id: str, clip_start_ms: int, clip_end_ms: int) -> str:
    """J7：严格按最终裁剪窗口 [clip_start_ms, clip_end_ms] 与 utterances 时间交集拼接原话，无交集留空。"""
    if not isinstance(payload, dict) or not speaker_id or clip_end_ms <= clip_start_ms:
        return ""
    hits = []
    for row in (payload.get("utterances") or ()):
        if not isinstance(row, dict):
            continue
        spk = row.get("speaker")
        if not isinstance(spk, str) or spk != speaker_id:
            continue
        text = row.get("text")
        if not isinstance(text, str) or not text.strip():
            continue
        interval = _valid_ms_interval(row)
        if interval is None:
            continue
        u_start, u_end = interval
        if u_end > clip_start_ms and u_start < clip_end_ms:
            hits.append((u_start, u_end, text.strip()))
    if not hits:
        return ""
    hits.sort(key=lambda x: (x[0], x[1]))
    return _truncate_quote(" ".join(t for _, _, t in hits))


def extract_speaker_samples_ex(payload: dict, audio_file: str, archive_root, needed_speakers,
                               ffmpeg_bin: str | None = None,
                               staged_samples: dict | None = None,
                               on_stage=None,
                               deadline_monotonic: float | None = None,
                               should_abort=None,
                               raw_speakers=None,
                               intervals_sha256: str = "",
                               missing_audio_out: set[str] | None = None) -> tuple[list[dict], set[str], set[str], set[str]]:
    """提取纯人声样片并返回 4 元组：(samples, deferred, transient_failed, unavailable)。

    - deferred：因 10 人上限 / 抢占 / 时间预算未入包，拆下一包处理，绝不封死（H8）。
    - transient_failed：因暂存写失败 / ffmpeg 临时失败 / 缺依赖未成，保留有限退避重试（H8）。
    - unavailable：确定性损坏 / 越界 / 无法保证纯人声区间（H6/H8）。
    - missing_audio_out（可选）：本地合法路径文件暂缺或瞬时不可读，可放回重开（S11）。
    """
    deferred: set[str] = set()
    transient_failed: set[str] = set()
    unavailable: set[str] = set()
    try:
        if not needed_speakers or not isinstance(payload, dict):
            return [], deferred, transient_failed, unavailable
        needed_set = {s for s in needed_speakers if isinstance(s, str) and s.strip()}
        if not needed_set:
            return [], deferred, transient_failed, unavailable

        # M8：严格要求可信非空且每句均含合法起止毫秒的未过滤原始说话人区间，禁止退回过滤后正文！
        if not has_trusted_raw_speakers(raw_speakers):
            unavailable.update(needed_set)
            return [], deferred, transient_failed, unavailable
        inspect_source = raw_speakers
        expected_ish = intervals_sha256 or compute_intervals_sha256(inspect_source)
        all_speakers, located_rows, unlocated_speakers, has_unattributed = _inspect_raw_utterances(
            inspect_source
        )
        if unlocated_speakers or has_unattributed:
            unavailable.update(needed_set)
            return [], deferred, transient_failed, unavailable
        payload_spks, _, _, _ = _inspect_raw_utterances(payload.get("utterances"), count_empty_text=False)
        for ps in payload_spks:
            if ps not in all_speakers:
                all_speakers.append(ps)
        if not all_speakers:
            unavailable.update(needed_set)
            return [], deferred, transient_failed, unavailable

        ordered_needed = [s for s in all_speakers if s in needed_set]
        if not ordered_needed:
            return [], deferred, transient_failed, unavailable
        # H8：超过单次 10 人上限的说话人放入 deferred 等待下一包，绝不丢弃或标记 unavailable！
        target_speakers = ordered_needed[:MAX_SAMPLES_PER_REQUEST]
        if len(ordered_needed) > MAX_SAMPLES_PER_REQUEST:
            deferred.update(ordered_needed[MAX_SAMPLES_PER_REQUEST:])

        segment_id = payload.get("external_uid") or payload.get("segment_id") or ""
        occurred_at = payload.get("start_time") or ""
        staged = staged_samples if isinstance(staged_samples, dict) else {}
        allow_direct = len(all_speakers) == 1 and not has_unattributed

        def _staged_matches(cached_item, required_window=None):
            if not isinstance(cached_item, dict) or not isinstance(cached_item.get("audio_bytes"), (bytes, bytearray)):
                return None
            ver = cached_item.get("validator_version", 0)
            if ver < SAMPLE_VALIDATOR_VERSION:
                return None
            # S8：暂存必须严格匹配当前原始区间摘要，证据变化立即作废旧片！
            cached_ish = cached_item.get("intervals_sha256") or ""
            if expected_ish and cached_ish != expected_ish:
                return None
            cached_win = cached_item.get("clip_window") or ""
            if cached_win == "direct" and not allow_direct:
                return None
            if required_window is not None and cached_win != required_window:
                return None
            if not cached_win or (not allow_direct and cached_win == "direct"):
                return None
            raw_bytes = bytes(cached_item["audio_bytes"])
            if not (0 < len(raw_bytes) <= MAX_SAMPLE_BYTES and raw_bytes.startswith(OGG_MAGIC)):
                return None
            probed_cached = probe_ogg_opus_duration_ms(raw_bytes, require_complete_single_stream=True)
            if probed_cached is None or not (0 < probed_cached <= MAX_SAMPLE_DURATION_MS):
                return None
            return raw_bytes, probed_cached

        audio_path_for_win = resolve_safe_audio_path(audio_file, archive_root)
        expected_windows: dict[str, str] = {}
        # V2：非直读暂存复用前重算当前应裁窗口，防止同摘要但错窗（如他人窗口 B）的旧暂存被复用！
        needs_win_calc = any(
            isinstance(staged.get(s), dict) and (staged[s].get("clip_window") or "") not in ("", "direct")
            for s in target_speakers
        )
        if needs_win_calc and audio_path_for_win is not None and not has_unattributed:
            dur_for_win = probe_ogg_opus_duration_ms(audio_path_for_win, require_complete_single_stream=False)
            if dur_for_win is not None and dur_for_win > 0:
                for s in target_speakers:
                    sp = pick_speaker_span(inspect_source, s, seg_duration_ms=dur_for_win)
                    if sp is not None:
                        expected_windows[s] = sp["clip_window"]

        samples = []
        remaining_speakers = []
        for spk in target_speakers:
            cached = staged.get(spk)
            req_win = None
            if isinstance(cached, dict) and (cached.get("clip_window") or "") not in ("", "direct"):
                # 非直读缓存必须校验当前计算出的应裁窗口；无法算出窗口时拒绝复用
                if spk not in expected_windows:
                    remaining_speakers.append(spk)
                    continue
                req_win = expected_windows[spk]
            matched_cached = _staged_matches(cached, required_window=req_win)
            if matched_cached is not None:
                raw_bytes, probed_cached = matched_cached
                samples.append(_build_sample_entry(
                    spk,
                    segment_id,
                    raw_bytes,
                    probed_cached,
                    cached.get("quote_text") or "",
                    cached.get("occurred_at") or occurred_at,
                ))
                continue
            remaining_speakers.append(spk)

        if not remaining_speakers:
            return samples, deferred, transient_failed, unavailable

        if should_abort is not None and should_abort():
            deferred.update(remaining_speakers)
            return samples, deferred, transient_failed, unavailable
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            deferred.update(remaining_speakers)
            return samples, deferred, transient_failed, unavailable

        audio_path = resolve_safe_audio_path(audio_file, archive_root)
        if audio_path is None:
            # S11：合法归档路径但文件暂缺/瞬时不可读 -> 记入 missing_audio_out 供放回重开
            if missing_audio_out is not None and normalize_audio_key(audio_file, archive_root):
                missing_audio_out.update(remaining_speakers)
            else:
                unavailable.update(remaining_speakers)
            return samples, deferred, transient_failed, unavailable

        def _persist_and_build(spk, clip_window, data, probed_ms, quote, occ):
            if on_stage is not None:
                winner = on_stage(
                    spk, clip_window, data, probed_ms, quote, occ,
                    SAMPLE_VALIDATOR_VERSION, expected_ish,
                )
                if not isinstance(winner, dict) or not isinstance(winner.get("audio_bytes"), (bytes, bytearray)):
                    return None
                # S8：最终选中字节同样必须通过当前校验版本、区间摘要、窗口与单流探测！
                w_ver = int(winner.get("validator_version") or 0)
                w_ish = winner.get("intervals_sha256") or ""
                w_win = winner.get("clip_window") or ""
                if w_ver < SAMPLE_VALIDATOR_VERSION:
                    return None
                if expected_ish and w_ish != expected_ish:
                    return None
                if w_win != clip_window:
                    return None
                w_bytes = bytes(winner["audio_bytes"])
                if not (0 < len(w_bytes) <= MAX_SAMPLE_BYTES and w_bytes.startswith(OGG_MAGIC)):
                    return None
                w_ms = probe_ogg_opus_duration_ms(w_bytes, require_complete_single_stream=True)
                if w_ms is None or not (0 < w_ms <= MAX_SAMPLE_DURATION_MS):
                    return None
                w_quote = winner.get("quote_text") if isinstance(winner.get("quote_text"), str) else quote
                w_occ = winner.get("occurred_at") if isinstance(winner.get("occurred_at"), str) else occ
                return _build_sample_entry(spk, segment_id, w_bytes, w_ms, w_quote, w_occ)
            return _build_sample_entry(spk, segment_id, data, probed_ms, quote, occ)

        # 单说话人直读严格要求完整单逻辑流 + 可信时间交集引文（M8/N1）
        if allow_direct and len(remaining_speakers) == 1:
            spk = remaining_speakers[0]
            try:
                exists_now = audio_path.is_file()
            except OSError:
                exists_now = False
            if not exists_now:
                if missing_audio_out is not None and normalize_audio_key(audio_file, archive_root):
                    missing_audio_out.add(spk)
                else:
                    unavailable.add(spk)
                return samples, deferred, transient_failed, unavailable
            direct = _read_direct_ogg(audio_path)
            if direct is not None:
                direct_ms = probe_ogg_opus_duration_ms(direct, require_complete_single_stream=True)
                if direct_ms is not None and MIN_SAMPLE_DURATION_MS <= direct_ms <= MAX_SAMPLE_DURATION_MS:
                    quote = _quote_for_clip_window(payload, spk, 0, direct_ms)
                    if not quote:
                        # N1：直读窗口 [0, direct_ms) 与有效原话无交集，放弃该不可信样片
                        unavailable.add(spk)
                        return samples, deferred, transient_failed, unavailable
                    entry = _persist_and_build(spk, "direct", direct, direct_ms, quote, occurred_at)
                    if entry is not None:
                        samples.append(entry)
                    else:
                        transient_failed.add(spk)
                    return samples, deferred, transient_failed, unavailable

        # 非完整单流 / 多说话人（含空文本或无时间异说话人）：严格探测时长并走 ffmpeg 裁剪
        if has_unattributed:
            unavailable.update(remaining_speakers)
            return samples, deferred, transient_failed, unavailable
        real_dur_ms = probe_ogg_opus_duration_ms(audio_path, require_complete_single_stream=False)
        if real_dur_ms is None or real_dur_ms <= 0:
            try:
                still_exists = audio_path.is_file()
            except OSError:
                still_exists = False
            if not still_exists and missing_audio_out is not None and normalize_audio_key(audio_file, archive_root):
                missing_audio_out.update(remaining_speakers)
            else:
                unavailable.update(remaining_speakers)
            return samples, deferred, transient_failed, unavailable
        resolved_ff = ffmpeg_bin if ffmpeg_bin is not None else resolve_ffmpeg()
        if not resolved_ff:
            log.warning("未找到可用 ffmpeg，跳过声纹样片裁剪（不阻塞文字稿推送）")
            transient_failed.update(remaining_speakers)
            return samples, deferred, transient_failed, unavailable

        for idx, spk in enumerate(remaining_speakers):
            if should_abort is not None and should_abort():
                deferred.update(remaining_speakers[idx:])
                break
            timeout = FFMPEG_TIMEOUT_SEC
            if deadline_monotonic is not None:
                left = deadline_monotonic - time.monotonic()
                if left <= 0.1:
                    deferred.update(remaining_speakers[idx:])
                    break
                timeout = min(FFMPEG_TIMEOUT_SEC, max(0.2, left))
            span = pick_speaker_span(inspect_source, spk, seg_duration_ms=real_dur_ms)
            if span is None:
                unavailable.add(spk)
                continue
            clipped = _clip_with_ffmpeg(resolved_ff, audio_path, span["start_ms"], span["duration_ms"],
                                        timeout_sec=timeout)
            if clipped is None:
                # H8：单次 ffmpeg 失败或超时属暂时性故障，保留有限退避重试
                transient_failed.add(spk)
                continue
            data, probed_ms = clipped
            # J7：严格按最终裁剪窗口与 utterances 时间交集选取 quote_text，无交集留空
            quote = _quote_for_clip_window(payload, spk, span["start_ms"], span["end_ms"])
            entry = _persist_and_build(spk, span["clip_window"], data, probed_ms, quote, occurred_at)
            if entry is not None:
                samples.append(entry)
            else:
                transient_failed.add(spk)
        return samples, deferred, transient_failed, unavailable
    except Exception as e:
        log.warning("声纹样片准备异常（%s），降级为纯文字推送", type(e).__name__)
        return [], deferred, transient_failed | set(needed_speakers or ()), unavailable


def extract_speaker_samples(payload: dict, audio_file: str, archive_root, needed_speakers,
                            ffmpeg_bin: str | None = None,
                            staged_samples: dict | None = None,
                            on_stage=None,
                            deadline_monotonic: float | None = None,
                            should_abort=None,
                            raw_speakers=None) -> list[dict]:
    """兼容入口：返回提取到的样片列表。"""
    samples, _, _, _ = extract_speaker_samples_ex(
        payload, audio_file, archive_root, needed_speakers,
        ffmpeg_bin=ffmpeg_bin, staged_samples=staged_samples, on_stage=on_stage,
        deadline_monotonic=deadline_monotonic, should_abort=should_abort,
        raw_speakers=raw_speakers,
    )
    return samples
