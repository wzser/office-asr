# 有效转写落盘后异步送稿。所有网络调用均在台账与队列事务外执行。
from __future__ import annotations

import hashlib
import ipaddress
import json
import logging
import math
import os
import re
import shutil
import socket
import sqlite3
import stat
import tempfile
import threading
import time
from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID, uuid4, uuid5
from zoneinfo import ZoneInfo

from .archive import append_ledger, resolve_ffmpeg
from .samples import (
    MAX_SAMPLES_PER_SPEAKER,
    SAMPLE_VALIDATOR_VERSION,
    can_direct_read_single_speaker,
    compute_intervals_sha256,
    extract_speaker_samples_ex,
    has_trusted_raw_speakers,
    is_valid_ogg_file,
    normalize_audio_key,
    resolve_safe_audio_path,
)

log = logging.getLogger(__name__)
DEFAULT_TIMEZONE = "Asia/Shanghai"
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_PUSH_PATH_MARKER = "/local-audio-archive/push/"
_PUSH_PATH_NO_SLASH = "/local-audio-archive/push"
_MISSING_ENDPOINT_MSG = "push_endpoint_id 留空时，推送 URL 路径须以 /local-audio-archive/push/<id> 结尾"
_ENDPOINT_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_DATE_DIR_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_REDIRECT_CODES = (301, 302, 303, 307, 308)
_BACKOFF_HTTP_CODES = (429, 502, 503)
_MAX_BACKOFF_SEC = 60.0
_MAX_RETRY_AFTER_SEC = 120.0
_MAX_BACKFILL_INTERVAL_SEC = 300.0
_MAX_HARD_WIRE_BYTES = 4 * 1024 * 1024  # 服务端真实 4 MiB 上限
_MAX_SOFT_WIRE_BYTES = _MAX_HARD_WIRE_BYTES  # K8：统一按服务端真实 4 MiB 硬上限打包，单条超限直接终结
_MAX_WIRE_BYTES = _MAX_HARD_WIRE_BYTES  # 兼容常量别名：真实纯文字硬上限
_PREFIX_SIG_CHUNK = 1024 * 1024  # 流式完整前缀 SHA-256 分块大小
_MAX_NO_PROGRESS_ATTEMPTS = 2
_MAX_TRANSIENT_ATTEMPTS = 5
_MAX_MALFORMED_RECEIPT_ATTEMPTS = 5  # 既兼容既有 3/4 次畸形回执契约测试，又防止无限卡死队首（F12）
_RESCAN_INTERVAL_SEC = 30.0
_LEASE_TTL_SEC = 60.0
_SCHEMA_VERSION = '2'
_SAMPLE_REALTIME_BUDGET_SEC = 5.0
_SAMPLE_BACKFILL_BUDGET_SEC = 15.0
_SAMPLE_DEFER_RETRY_SEC = 10
_SAMPLE_MISSING_FFMPEG_RETRY_SEC = 60
_MAX_HTTP_RESPONSE_BYTES = 4 * 1024 * 1024  # bounded full snapshot with up to 2000 members
_MAX_RETRY_AFTER_DIGITS = 9
_UID_LOOKUP_BATCH = 200
_CONTRACT_RECEIPT_KEYS = (
    "endpoint_id", "external_uid", "inserted", "status",
    "cursor", "samples_stored", "speaker_sample_counts", "speaker_sync",
)
_OPTIONAL_INSERTED_KEYS = frozenset({"cursor", "samples_stored", "speaker_sample_counts", "speaker_sync"})
_SAFE_STATIC_REDIRECT_SEGMENTS = frozenset({
    "login", "signin", "sign-in", "logout", "auth", "sso", "oauth", "oauth2", "authorize", "callback",
})
PRIORITY_REALTIME = 0
PRIORITY_BACKFILL = 1
ORIGIN_REALTIME = "realtime"
ORIGIN_BACKFILL = "backfill"


_DNS_LABEL_RE = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?$")
_DNS_NAME_RE = re.compile(r"^[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*$")
_WAL_SNAPSHOT_ATTEMPTS = 3


@dataclass(frozen=True)
class PushConfig:
    url: str = field(repr=False)
    token: str = field(repr=False)
    endpoint_id: str = field(repr=False)


def _safe_urlsplit(raw):
    try:
        return urlsplit(raw)
    except ValueError:
        return None


def _has_empty_port(parsed):
    netloc = parsed.netloc or ""
    hostpart = netloc.rsplit("@", 1)[-1]
    if hostpart.startswith("["):
        end = hostpart.find("]")
        if end == -1:
            return True
        return hostpart[end + 1:] == ":"
    return hostpart.endswith(":")


def _is_valid_host(hostname):
    if not hostname or len(hostname) > 253:
        return False
    if any(ord(c) <= 32 or ord(c) >= 127 for c in hostname):
        return False
    try:
        ipaddress.ip_address(hostname)
        return True
    except ValueError:
        pass
    if hostname.endswith(".."):
        return False
    has_root_dot = hostname.endswith(".")
    dns_name = hostname[:-1] if has_root_dot else hostname
    if not dns_name:
        return False
    labels = dns_name.split(".")
    # 所有分段均为纯数字时（如 999.999.999.999），只允许严格 IPv4，严禁回退为 DNS 放行。
    if all(label.isdigit() for label in labels):
        if has_root_dot:
            return False
        try:
            ipaddress.IPv4Address(dns_name)
            return True
        except ValueError:
            return False
    if not _DNS_NAME_RE.match(dns_name):
        return False
    return all(_DNS_LABEL_RE.match(label) for label in labels)


def _safe_port(parsed):
    if _has_empty_port(parsed):
        return None, False
    try:
        port = parsed.port
    except ValueError:
        return None, False
    if port is None:
        return None, True
    if isinstance(port, int) and 1 <= port <= 65535:
        return port, True
    return None, False


def _format_netloc(parsed):
    host = parsed.hostname or ""
    if ":" in host and not host.startswith("["):
        host = "[%s]" % host
    port, port_ok = _safe_port(parsed)
    return "%s:%s" % (host, port) if (port_ok and port is not None) else host


def _validate_push_url(url):
    if not url:
        raise ValueError("缺少推送 URL") from None
    if any(ord(c) <= 32 or ord(c) >= 127 or c in "\\<>" for c in url):
        raise ValueError("推送 URL 含非法字符（不允许空白、控制字符、非 ASCII、反斜杠或尖括号）") from None
    if "?" in url or "#" in url:
        raise ValueError("推送 URL 不允许包含查询参数或锚点") from None
    if "%" in url:
        raise ValueError("推送 URL 不允许包含百分号编码") from None
    parsed = _safe_urlsplit(url)
    if parsed is None or parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise ValueError("推送 URL 必须是有效的 http/https 地址") from None
    if parsed.username is not None or parsed.password is not None or "@" in (parsed.netloc or ""):
        raise ValueError("推送 URL 不允许包含 userinfo（用户名或密码）") from None
    _, port_ok = _safe_port(parsed)
    if not port_ok:
        raise ValueError("推送 URL 端口无效（须为 1..65535 整数）") from None
    if parsed.query or parsed.fragment:
        raise ValueError("推送 URL 不允许包含查询参数或锚点") from None
    path = parsed.path or ""
    if any(seg in (".", "..") for seg in path.split("/")):
        raise ValueError("推送 URL 不允许包含路径穿越") from None
    return parsed


def _validate_endpoint_id(endpoint_id, label="endpoint_id"):
    if not endpoint_id or ".." in endpoint_id or not _ENDPOINT_ID_RE.match(endpoint_id):
        raise ValueError(
            "%s 格式无效（须为 1..128 位，以字母或数字开头，仅允许字母、数字、点、下划线、连字符且不含 ..）"
            % label
        ) from None
    return endpoint_id


def redact_endpoint_id(endpoint_id, secret=""):
    """若 endpoint_id 与凭据相同或包含凭据，显示前屏蔽为 ***。"""
    raw = (endpoint_id or "").strip()
    if not raw:
        return ""
    sec = (secret or "").strip()
    if sec and (raw == sec or sec in raw):
        return "***"
    return raw


def redact_uid(uid, secret=""):
    """返回稳定短 UID 摘要；若与凭据存在重叠则遮盖为 ***。"""
    raw = (uid or "").strip()
    if not raw:
        return ""
    sec = (secret or "").strip()
    prefix = raw[:8]
    if sec and (raw == sec or sec in raw or raw in sec or prefix in sec or sec in prefix):
        return "***"
    return prefix


def resolve_push_endpoint_id(push_url, push_endpoint_id=""):
    """解析并校验推送接入点。

    push_endpoint_id 留空时从 .../local-audio-archive/push/<id> 解析；
    两者同时给出且与标准 URL 末尾不一致时直接报错，防止串点写入。
    """
    url = (push_url or "").strip()
    explicit = (push_endpoint_id or "").strip()
    if not url:
        if explicit:
            return _validate_endpoint_id(explicit, "push_endpoint_id")
        raise ValueError("缺少推送 URL 和接入点") from None
    parsed = _validate_push_url(url)
    path = parsed.path or ""
    inferred = None
    if path == _PUSH_PATH_NO_SLASH or path.endswith(_PUSH_PATH_NO_SLASH):
        raise ValueError("标准推送路径缺少末尾 endpoint_id，须以 /local-audio-archive/push/<id> 结尾") from None
    if _PUSH_PATH_MARKER in path:
        if "//" in path:
            raise ValueError("推送 URL 不允许包含空路径段") from None
        parts = path.split(_PUSH_PATH_MARKER)
        if len(parts) != 2 or not parts[1] or "/" in parts[1]:
            raise ValueError("无法从推送 URL 解析 endpoint_id，路径须以 /local-audio-archive/push/<id> 结尾") from None
        inferred = _validate_endpoint_id(parts[1], "URL 中的 endpoint_id")
    if explicit:
        _validate_endpoint_id(explicit, "push_endpoint_id")
        if inferred is not None and inferred != explicit:
            raise ValueError("push_endpoint_id 与推送 URL 末尾接入点不一致，已中止以防串点写入") from None
        return explicit
    if inferred is None:
        raise ValueError(_MISSING_ENDPOINT_MSG) from None
    return inferred


def resolve_push_config(settings):
    """统一规范化并校验推送 URL、Token 与接入点，作为启动、探测与发送的单一真源。"""
    url = (settings.push_url or "").strip()
    token = (settings.push_token or "").strip()
    if not url:
        raise ValueError("缺少推送 URL") from None
    if not token:
        raise ValueError("缺少推送凭证") from None
    if any(ord(c) <= 32 or ord(c) >= 127 for c in token):
        raise ValueError("推送凭证含非法空白、控制字符或非 ASCII 字符") from None
    endpoint_id = resolve_push_endpoint_id(url, settings.push_endpoint_id)
    return PushConfig(url=url, token=token, endpoint_id=endpoint_id)


def redact_push_url(url, secret=""):
    """返回脱敏后的目标摘要：scheme://host[:port]/path-prefix，不带 userinfo、查询串、锚点或段号。"""
    raw = (url or "").strip()
    if not raw:
        return "(未配置)"
    parsed = _safe_urlsplit(raw)
    if parsed is None or parsed.scheme not in ("http", "https") or not parsed.hostname:
        return "(无效 URL)"
    _, port_ok = _safe_port(parsed)
    if not port_ok:
        return "(无效 URL)"
    netloc = _format_netloc(parsed)
    sec = (secret or "").strip()
    if sec and sec in netloc:
        netloc = "***"
    path = parsed.path or ""
    if _PUSH_PATH_MARKER in path:
        prefix = path.split(_PUSH_PATH_MARKER, 1)[0] + _PUSH_PATH_NO_SLASH
    elif path.endswith(_PUSH_PATH_NO_SLASH):
        prefix = path
    else:
        prefix = path or "/"
    if any(ord(c) < 32 or ord(c) >= 127 for c in prefix) or (sec and sec in prefix):
        prefix = "/***"
    return "%s://%s%s" % (parsed.scheme, netloc, prefix)


def _redact_redirect_path(path):
    raw_path = path or ""
    if not raw_path or raw_path == "/":
        return raw_path
    if "%" in raw_path or "\\" in raw_path:
        return "/***"
    stripped = raw_path.lstrip("/")
    if not stripped:
        return "/"
    segs = stripped.split("/")
    first = segs[0]
    if (";" in first or "?" in first or "#" in first
            or first.lower() not in _SAFE_STATIC_REDIRECT_SEGMENTS):
        return "/***"
    if len(segs) == 1:
        return "/" + first.lower()
    return "/" + first.lower() + "/***"


def redact_location(location, secret=""):
    """脱敏重定向 Location：仅保留合法 scheme://host[:port] 与允许的极简静态首段。"""
    if not isinstance(location, str) or not location.strip():
        return "(无 Location)"
    raw = location.strip()
    if any(ord(c) < 32 or ord(c) == 127 for c in raw):
        return "(无效 Location)"
    parsed = _safe_urlsplit(raw)
    if parsed is None:
        return "(无效 Location)"
    redacted_path = _redact_redirect_path(parsed.path)
    if parsed.hostname or parsed.netloc:
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            return "<invalid-host>"
        hostpart = (parsed.netloc or "").rsplit("@", 1)[-1]
        if any(c in hostpart for c in ";%\\") or any(ord(c) <= 32 or ord(c) >= 127 for c in hostpart):
            return "<invalid-host>"
        if not _is_valid_host(parsed.hostname):
            return "<invalid-host>"
        _, port_ok = _safe_port(parsed)
        if not port_ok:
            return "<invalid-host>"
        netloc = _format_netloc(parsed)
        sec = (secret or "").strip()
        if sec and sec in netloc:
            netloc = "***"
        return "%s://%s%s" % (parsed.scheme, netloc, redacted_path)
    return redacted_path or "/"


def _describe_receipt_shape(body):
    if isinstance(body, dict):
        known = [k for k in _CONTRACT_RECEIPT_KEYS if k in body]
        unknown_count = sum(1 for k in body.keys() if k not in _CONTRACT_RECEIPT_KEYS)
        return "known_keys=%s, unknown_keys=%d" % (known, unknown_count)
    return "type=%s" % type(body).__name__


def to_epoch_ms(dt, tz_name=DEFAULT_TIMEZONE):
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=ZoneInfo(tz_name))
    delta = dt.astimezone(timezone.utc) - EPOCH
    return (delta.days * 86400 + delta.seconds) * 1000 + delta.microseconds // 1000


def push_configured(settings):
    try:
        resolve_push_config(settings)
        return True
    except ValueError:
        return False


def stamp_record(record, start_dt, end_dt, settings, endpoint_id=None):
    """原段编号在追加前生成一次。发送顺序另由每点的入队序号决定。"""
    zone = ZoneInfo(settings.push_timezone)
    record.setdefault("segment_id", uuid4().hex)
    if endpoint_id is None:
        endpoint_id = resolve_push_endpoint_id(settings.push_url, settings.push_endpoint_id)
    record["endpoint_id"] = endpoint_id
    record["timezone"] = zone.key
    for name, dt in (("start", start_dt), ("end", end_dt)):
        local = dt.replace(tzinfo=zone) if dt.tzinfo is None else dt.astimezone(zone)
        record[name + "_ms"] = to_epoch_ms(local)
        record[name + "_time"] = local.isoformat(timespec="milliseconds")
    return record


def build_payload(record):
    # 只选设备可提交的事实。台账里的路径、音频与其他本地字段均不出设备。
    return {
        "external_uid": record["segment_id"],
        "endpoint_id": record["endpoint_id"],
        "start_time": record["start_time"],
        "end_time": record["end_time"],
        "start_ms": record["start_ms"],
        "end_ms": record["end_ms"],
        "duration_sec": record["duration_sec"],
        "full_text": record["full_text"].strip(),
        "utterances": [
            {key: row[key] for key in ("speaker", "start_ms", "end_ms", "text")}
            for row in record["utterances"] if row["text"].strip()
        ],
        "room_id": record["room_id"],
    }


def push_target_key(push_url):
    """为 (push_url, endpoint_id) 维度生成不含明文地址或凭据的稳定哈希键。"""
    raw = (push_url or "").strip()
    if not raw:
        return ""
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def parse_retry_after(value, now=None):
    """解析 HTTP Retry-After（纯数字饱和钳位或 HTTP-date），杜绝超长数字退回短间隔。"""
    if value is None:
        return None
    raw = str(value).strip()
    if not raw:
        return None
    if re.match(r"^\d+$", raw):
        stripped = raw.lstrip("0") or "0"
        if len(stripped) > _MAX_RETRY_AFTER_DIGITS:
            return _MAX_RETRY_AFTER_SEC
        return max(0.1, min(_MAX_RETRY_AFTER_SEC, float(int(stripped))))
    dec_match = re.match(r"^(\d+)\.(\d+)$", raw)
    if dec_match:
        int_part = dec_match.group(1).lstrip("0") or "0"
        if len(int_part) > _MAX_RETRY_AFTER_DIGITS:
            return _MAX_RETRY_AFTER_SEC
        try:
            secs = float(raw)
        except (ValueError, OverflowError):
            return _MAX_RETRY_AFTER_SEC
        if not math.isfinite(secs):
            return _MAX_RETRY_AFTER_SEC
        return max(0.1, min(_MAX_RETRY_AFTER_SEC, secs))
    try:
        target = parsedate_to_datetime(raw)
    except (TypeError, ValueError, IndexError, OverflowError):
        return None
    if target.tzinfo is None:
        target = target.replace(tzinfo=timezone.utc)
    ref = now if now is not None else datetime.now(timezone.utc)
    if ref.tzinfo is None:
        ref = ref.replace(tzinfo=timezone.utc)
    try:
        delta = (target - ref).total_seconds()
    except (OverflowError, ValueError):
        return _MAX_RETRY_AFTER_SEC
    if not math.isfinite(delta):
        return _MAX_RETRY_AFTER_SEC
    return max(0.1, min(_MAX_RETRY_AFTER_SEC, delta))


def _resolve_local_timezone(fallback_tz=DEFAULT_TIMEZONE):
    """解析本地时区：优先合法 TZ 环境变量，其次配置的 push_timezone，兜底 Asia/Shanghai。"""
    tz_env = os.environ.get("TZ", "").strip()
    if tz_env and not tz_env.startswith(":"):
        try:
            return ZoneInfo(tz_env)
        except Exception:
            pass
    name = (fallback_tz or "").strip() or DEFAULT_TIMEZONE
    try:
        return ZoneInfo(name)
    except Exception:
        return ZoneInfo(DEFAULT_TIMEZONE)


def _parse_iso_raw(raw):
    """解析 ISO 字符串，返回 (datetime, was_aware) 或 (None, False)。"""
    if not isinstance(raw, str):
        return None, False
    s = raw.strip()
    if not s:
        return None, False
    if s.endswith(("Z", "z")):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
    except (ValueError, OverflowError):
        return None, False
    return dt, (dt.tzinfo is not None and dt.utcoffset() is not None)


def _is_ambiguous_local_dt(naive_dt, zone):
    try:
        off0 = naive_dt.replace(tzinfo=zone, fold=0).utcoffset()
        off1 = naive_dt.replace(tzinfo=zone, fold=1).utcoffset()
        return off0 != off1
    except (OverflowError, ValueError):
        return False


def _epoch_ms_to_dt(ms, zone):
    try:
        return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).astimezone(zone)
    except (OverflowError, OSError, ValueError):
        return None


def _disambiguate_naive_pair(start_naive, end_naive, zone, duration_sec):
    """夏令时回拨时间歧义消解：枚举 fold=0/1 并结合顺序与 duration_sec 消歧。"""
    s_amb = _is_ambiguous_local_dt(start_naive, zone)
    e_amb = _is_ambiguous_local_dt(end_naive, zone) if end_naive is not None else False
    if not s_amb and not e_amb:
        try:
            s_dt = start_naive.replace(tzinfo=zone)
            e_dt = end_naive.replace(tzinfo=zone) if end_naive is not None else None
            return s_dt, e_dt
        except (OverflowError, ValueError):
            return None, None
    if end_naive is None:
        return None, None
    s_folds = (0, 1) if s_amb else (0,)
    e_folds = (0, 1) if e_amb else (0,)
    candidates = []
    for sf in s_folds:
        for ef in e_folds:
            try:
                s_dt = start_naive.replace(tzinfo=zone, fold=sf)
                e_dt = end_naive.replace(tzinfo=zone, fold=ef)
                s_ms = to_epoch_ms(s_dt)
                e_ms = to_epoch_ms(e_dt)
            except (OverflowError, ValueError):
                continue
            if e_ms < s_ms:
                continue
            if duration_sec is not None:
                if abs((e_ms - s_ms) / 1000.0 - duration_sec) <= 1.0:
                    candidates.append((s_dt, e_dt))
            else:
                candidates.append((s_dt, e_dt))
    if len(candidates) == 1:
        return candidates[0]
    return None, None




def _coerce_nonneg_int_ms(value, strict=False):
    """L6：统一时间类型校验。已盖戳原稿要求严格 int（拒绝 bool / float 隐式取整）。"""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value >= 0 else None
    if not strict and isinstance(value, float) and math.isfinite(value):
        return max(0, int(round(value)))
    return None


def _extract_raw_speakers(raw_utterances):
    """在空文本过滤前提取完整原始说话人区间（保留原始 speaker 标识，不出设备）。"""
    if not isinstance(raw_utterances, list):
        return []
    out = []
    for row in raw_utterances:
        if not isinstance(row, dict):
            out.append({"speaker": "", "start_ms": None, "end_ms": None})
            continue
        raw_spk = row.get("speaker")
        # L6：保留原始说话人标识（仅空白视为无归属说话人）
        spk = raw_spk if isinstance(raw_spk, str) and raw_spk.strip() else ""
        s_ms = _coerce_nonneg_int_ms(row.get("start_ms"), strict=False)
        e_ms = _coerce_nonneg_int_ms(row.get("end_ms"), strict=False)
        out.append({"speaker": spk, "start_ms": s_ms, "end_ms": e_ms})
    return out


def _sanitize_local_audio_file(raw_audio, rel_path="", line_no=0):
    """校验本地 audio_file 可安全 UTF-8 编码且无空字节，坏路径清空并保留正文。"""
    if not isinstance(raw_audio, str):
        return ""
    audio_file = raw_audio.strip()
    if not audio_file or "\x00" in audio_file:
        return ""
    try:
        audio_file.encode("utf-8")
    except UnicodeEncodeError:
        log.warning("历史补推清理非法音频路径（%s#%d，UnicodeEncodeError），保留正文", rel_path, line_no)
        return ""
    return audio_file


def _normalize_utterances(raw_utterances, preserve_whitespace=False, strict_ms=False):
    if not isinstance(raw_utterances, list):
        return []
    out = []
    for row in raw_utterances:
        if not isinstance(row, dict):
            continue
        raw_text = row.get("text")
        if not isinstance(raw_text, str) or not raw_text.strip():
            continue
        text = raw_text if preserve_whitespace else raw_text.strip()
        raw_spk = row.get("speaker")
        # L6：utterances / speaker_samples / 回执计数统一保留原始说话人标识
        speaker_str = raw_spk if isinstance(raw_spk, str) else ""
        if strict_ms:
            s_raw = row.get("start_ms")
            e_raw = row.get("end_ms")
            if type(s_raw) is not int or type(e_raw) is not int or s_raw < 0 or e_raw < s_raw:
                raise ValueError("已盖戳句子时间戳非法")
            s_ms, e_ms = s_raw, e_raw
        else:
            s_ms = _coerce_nonneg_int_ms(row.get("start_ms"), strict=False)
            e_ms = _coerce_nonneg_int_ms(row.get("end_ms"), strict=False)
            if s_ms is None:
                s_ms = 0
            if e_ms is None or e_ms < s_ms:
                e_ms = s_ms
        out.append({
            "speaker": speaker_str,
            "start_ms": s_ms,
            "end_ms": e_ms,
            "text": text,
        })
    return out


def compute_legacy_segment_id(endpoint_id, room_id, start_ms, end_ms, duration_sec, full_text, utterances):
    """为缺失 segment_id 的历史记录计算确定性 32 位小写 hex SHA-256。"""
    canonical = {
        "endpoint_id": endpoint_id,
        "room_id": room_id,
        "start_ms": start_ms,
        "end_ms": end_ms,
        "duration_sec": duration_sec,
        "full_text": full_text,
        "utterances": utterances,
    }
    encoded = json.dumps(canonical, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()[:32]


def _payload_fingerprint(payload):
    data = json.dumps(payload, ensure_ascii=False, sort_keys=True, allow_nan=False)
    return hashlib.sha256(data.encode("utf-8")).hexdigest()


def _serialize_wire_bytes(payload, samples):
    wire = dict(payload)
    if samples:
        wire["speaker_samples"] = samples
    return json.dumps(wire, ensure_ascii=False, allow_nan=False).encode("utf-8")


def _fit_wire_budget(payload, samples, soft_bytes=_MAX_SOFT_WIRE_BYTES):
    """按实际发送 UTF-8 JSON 字节裁减可选 speaker_samples。"""
    kept = list(samples) if samples else []
    body = _serialize_wire_bytes(payload, kept)
    while kept and len(body) > soft_bytes:
        largest_idx = max(range(len(kept)), key=lambda i: len(kept[i].get("audio_base64") or ""))
        kept.pop(largest_idx)
        body = _serialize_wire_bytes(payload, kept)
    return kept, body


def _partition_samples_by_wire_budget(payload, samples, hard_bytes=_MAX_HARD_WIRE_BYTES):
    """K8：区分『单条本身永久超 4 MiB』（too_large）与『多条合包超限需拆包』（deferred）。"""
    kept = []
    too_large = []
    deferred = []
    fittable = []
    for s in (samples or ()):
        single_bytes = _serialize_wire_bytes(payload, [s])
        if len(single_bytes) > hard_bytes:
            too_large.append(s)
        else:
            fittable.append(s)
    # 按体积从小到大贪心打包，最大化单包可装入说话人数
    fittable_sorted = sorted(fittable, key=lambda x: len(x.get("audio_base64") or ""))
    for s in fittable_sorted:
        trial = kept + [s]
        if len(_serialize_wire_bytes(payload, trial)) <= hard_bytes:
            kept = trial
        else:
            deferred.append(s)
    body = _serialize_wire_bytes(payload, kept)
    return kept, body, too_large, deferred


def _resolve_end_dt_independently(end_raw_dt, end_aware, has_end_ms, raw_end_ms,
                                  start_dt, zone, duration_sec):
    """独立解析结束时间：缺 end_ms 时优先使用有效 end_time，仅缺失 end_time 时才用时长推断。"""
    if has_end_ms:
        tz_target = start_dt.tzinfo if (end_aware and end_raw_dt is None) else (end_raw_dt.tzinfo if end_aware else zone)
        dt = _epoch_ms_to_dt(raw_end_ms, tz_target)
        if dt is not None:
            return dt
    if end_raw_dt is not None:
        if end_aware:
            return end_raw_dt
        try:
            if not _is_ambiguous_local_dt(end_raw_dt, zone):
                return end_raw_dt.replace(tzinfo=zone)
            candidates = [end_raw_dt.replace(tzinfo=zone, fold=0), end_raw_dt.replace(tzinfo=zone, fold=1)]
            valid = [c for c in candidates if c >= start_dt]
            if len(valid) == 1:
                return valid[0]
            if duration_sec is not None and valid:
                target_ms = to_epoch_ms(start_dt) + int(round(duration_sec * 1000))
                return min(valid, key=lambda c: abs(to_epoch_ms(c) - target_ms))
            return None
        except (OverflowError, ValueError):
            return None
    if duration_sec is not None:
        try:
            return start_dt + timedelta(seconds=duration_sec)
        except (OverflowError, ValueError):
            return None
    return start_dt


def normalize_legacy_record(record, endpoint_id, tz_name=DEFAULT_TIMEZONE, default_room_id="office",
                            rel_path="", line_no=0):
    """规范化旧历史或现行已盖戳记录，返回 (normalized_record, safe_audio_file) 或 (None, "")。"""
    if not isinstance(record, dict):
        return None, ""
    raw_text = record.get("full_text")
    if not isinstance(raw_text, str) or not raw_text.strip():
        return None, ""
    full_text = raw_text.strip()

    zone = _resolve_local_timezone(tz_name)
    # M3：仅在记录缺失 endpoint_id 时补全；显式带非空异点 endpoint_id 时直接跳过，严禁篡改归属！
    raw_ep = record.get("endpoint_id")
    if isinstance(raw_ep, str) and raw_ep.strip():
        if raw_ep != endpoint_id:
            return None, ""
        rec_endpoint_id = raw_ep
    elif raw_ep is not None and raw_ep != "":
        return None, ""
    else:
        rec_endpoint_id = endpoint_id

    raw_seg_id = record.get("segment_id")
    # N4：已显式提供非空 segment_id 时逐字原样沿用（不再 strip 改号），含控制字符则判非法
    if raw_seg_id is not None and raw_seg_id != "":
        if (not isinstance(raw_seg_id, str) or not raw_seg_id.strip()
                or any(ord(c) < 32 or ord(c) == 127 for c in raw_seg_id)):
            return None, ""
        has_seg_id = True
    else:
        has_seg_id = False
    raw_start_ms = record.get("start_ms")
    raw_end_ms = record.get("end_ms")
    has_start_ms = type(raw_start_ms) is int and raw_start_ms >= 0
    has_end_ms = type(raw_end_ms) is int and raw_end_ms >= 0

    duration_raw = record.get("duration_sec")
    duration_sec = None
    if not isinstance(duration_raw, bool) and isinstance(duration_raw, (int, float)) and math.isfinite(duration_raw):
        duration_sec = max(0.0, float(duration_raw))

    start_raw_dt, start_aware = _parse_iso_raw(record.get("start_time"))
    end_raw_dt, end_aware = _parse_iso_raw(record.get("end_time"))
    is_already_stamped = has_seg_id and has_start_ms and has_end_ms and start_aware and end_aware

    if not is_already_stamped and duration_sec is not None:
        duration_sec = round(duration_sec, 2)
    elif is_already_stamped and not isinstance(duration_raw, bool) and isinstance(duration_raw, int):
        duration_sec = duration_raw

    start_dt = start_raw_dt
    if start_dt is None:
        if not has_start_ms:
            return None, ""
        start_dt = _epoch_ms_to_dt(raw_start_ms, zone)
        if start_dt is None:
            return None, ""
        end_dt = _resolve_end_dt_independently(
            end_raw_dt, end_aware, has_end_ms, raw_end_ms, start_dt, zone, duration_sec
        )
        if end_dt is None:
            return None, ""
    elif not start_aware:
        if has_start_ms:
            start_dt = _epoch_ms_to_dt(raw_start_ms, zone)
            if start_dt is None:
                return None, ""
            end_dt = _resolve_end_dt_independently(
                end_raw_dt, end_aware, has_end_ms, raw_end_ms, start_dt, zone, duration_sec
            )
            if end_dt is None:
                return None, ""
        else:
            end_naive = end_raw_dt if (end_raw_dt is not None and not end_aware) else None
            resolved_s, resolved_e = _disambiguate_naive_pair(start_dt, end_naive, zone, duration_sec)
            if resolved_s is None:
                return None, ""
            start_dt = resolved_s
            if end_naive is not None:
                end_dt = resolved_e
            else:
                end_dt = _resolve_end_dt_independently(
                    end_raw_dt, end_aware, has_end_ms, raw_end_ms, start_dt, zone, duration_sec
                )
                if end_dt is None:
                    return None, ""
    else:
        end_dt = _resolve_end_dt_independently(
            end_raw_dt, end_aware, has_end_ms, raw_end_ms, start_dt, zone, duration_sec
        )
        if end_dt is None:
            return None, ""

    try:
        start_ms = raw_start_ms if (is_already_stamped and has_start_ms) else to_epoch_ms(start_dt)
        end_ms = raw_end_ms if (is_already_stamped and has_end_ms) else to_epoch_ms(end_dt)
    except (OverflowError, ValueError):
        return None, ""
    if end_ms < start_ms:
        end_dt = start_dt
        end_ms = start_ms

    if duration_sec is None:
        duration_sec = round(max(0, end_ms - start_ms) / 1000.0, 2)

    try:
        utterances = _normalize_utterances(
            record.get("utterances"),
            preserve_whitespace=is_already_stamped,
            strict_ms=is_already_stamped,
        )
    except ValueError:
        return None, ""
    room_raw = record.get("room_id")
    if is_already_stamped and isinstance(room_raw, str):
        room_id = room_raw
    else:
        room_id = room_raw.strip() if isinstance(room_raw, str) and room_raw.strip() else default_room_id

    if has_seg_id:
        segment_id = raw_seg_id
    else:
        segment_id = compute_legacy_segment_id(
            rec_endpoint_id, room_id, start_ms, end_ms, duration_sec, full_text, utterances
        )

    audio_file = _sanitize_local_audio_file(record.get("audio_file"), rel_path=rel_path, line_no=line_no)
    orig_tz = record.get("timezone")
    tz_label = orig_tz.strip() if (isinstance(orig_tz, str) and orig_tz.strip() and start_aware) else zone.key

    normalized = {
        "segment_id": segment_id,
        "endpoint_id": rec_endpoint_id,
        "timezone": tz_label,
        "start_time": record["start_time"] if (is_already_stamped and isinstance(record.get("start_time"), str) and start_aware) else start_dt.isoformat(timespec="milliseconds"),
        "end_time": record["end_time"] if (is_already_stamped and isinstance(record.get("end_time"), str) and end_aware) else end_dt.isoformat(timespec="milliseconds"),
        "start_ms": start_ms,
        "end_ms": end_ms,
        "duration_sec": duration_sec,
        "full_text": full_text,
        "utterances": utterances,
        "room_id": room_id,
        # M8：normalize_legacy_record 产物已过滤空文本句段，重入 enqueue_record 时不可当作未过滤原始区间证据
        "_raw_speakers_trusted": False,
    }
    return normalized, audio_file


def _stream_hash_prefix(f, byte_offset):
    """在同一个已打开文件句柄上单遍流式计算 [0, byte_offset) 滚动 SHA-256。"""
    hasher = hashlib.sha256()
    f.seek(0)
    remaining = byte_offset
    while remaining > 0:
        chunk = f.read(min(_PREFIX_SIG_CHUNK, remaining))
        if not chunk:
            break
        hasher.update(chunk)
        remaining -= len(chunk)
    return hasher


def _iter_normalized_ledger_lines_from_handle(f, rel_path, endpoint_id, tz_name, default_room_id):
    """流式产出完整换行记录 (raw_line, line_end, line_no, kind, data)，显式捕获 RecursionError。"""
    line_no = 0
    while True:
        raw_line = f.readline()
        if not raw_line:
            break
        if not raw_line.endswith(b"\n"):
            break
        line_end = f.tell()
        line_no += 1
        stripped = raw_line.strip()
        if not stripped:
            yield raw_line, line_end, line_no, "skip", None
            continue
        try:
            parsed = json.loads(stripped.decode("utf-8"))
            raw_speakers = _extract_raw_speakers(parsed.get("utterances")) if isinstance(parsed, dict) else []
            # Q6：显式标为已过滤/不可信（_raw_speakers_trusted=False）的行绝不因含时间戳而恢复信任！
            if isinstance(parsed, dict) and parsed.get("_raw_speakers_trusted") is False:
                raw_trusted = False
            else:
                raw_trusted = has_trusted_raw_speakers(raw_speakers)
            normalized, audio_file = normalize_legacy_record(
                parsed,
                endpoint_id=endpoint_id,
                tz_name=tz_name,
                default_room_id=default_room_id,
                rel_path=rel_path,
                line_no=line_no,
            )
            if normalized is None:
                yield raw_line, line_end, line_no, "skip", None
                continue
            payload = build_payload(normalized)
            fp = _payload_fingerprint(payload)
            json.dumps(payload, ensure_ascii=False, allow_nan=False).encode("utf-8")
            raw_spk_json = json.dumps(raw_speakers, ensure_ascii=False)
            raw_spk_json.encode("utf-8")
        except (
            UnicodeDecodeError, UnicodeEncodeError, ValueError, TypeError, OverflowError, RecursionError
        ) as e:
            log.warning("历史补推跳过异常行（%s#%d，%s）", rel_path, line_no, type(e).__name__)
            yield raw_line, line_end, line_no, "skip", None
            continue
        yield raw_line, line_end, line_no, "record", (payload, fp, audio_file, raw_spk_json, raw_trusted)


def _iter_normalized_ledger_lines(ledger_path, rel_path, start_offset, endpoint_id,
                                  tz_name, default_room_id):
    with ledger_path.open("rb") as f:
        if start_offset > 0:
            f.seek(start_offset)
        for _, line_end, line_no, kind, data in _iter_normalized_ledger_lines_from_handle(
            f, rel_path, endpoint_id, tz_name, default_room_id
        ):
            yield line_end, line_no, kind, data


def _is_valid_sample_counts(value):
    if not isinstance(value, dict):
        return False
    return all(
        isinstance(k, str) and bool(k.strip()) and type(v) is int and 0 <= v <= MAX_SAMPLES_PER_SPEAKER
        for k, v in value.items()
    )


def _extract_speaker_ids_from_payload(payload):
    """L6：保留原始说话人标识（与 utterances / speaker_samples / 回执严格同键）。"""
    out = []
    seen = set()
    for row in (payload.get("utterances") or ()):
        if isinstance(row, dict):
            spk = row.get("speaker")
            if isinstance(spk, str) and spk.strip() and spk != "未知" and spk not in seen:
                seen.add(spk)
                out.append(spk)
    return out


def _is_valid_archive_date_dir(name):
    if not _DATE_DIR_RE.match(name):
        return False
    try:
        datetime.strptime(name, "%Y-%m-%d")
        return True
    except ValueError:
        return False


def _is_within_root(target, root):
    try:
        return os.path.commonpath([str(root), str(target)]) == str(root)
    except ValueError:
        return False


def _list_archive_ledgers(archive_root):
    """按日期升序返回安全落在归档根目录内的 YYYY-MM-DD/transcripts.jsonl。"""
    try:
        root_resolved = Path(archive_root).resolve(strict=True)
    except OSError:
        return []
    if not root_resolved.is_dir():
        return []
    ledgers = []
    try:
        entries = sorted(root_resolved.iterdir(), key=lambda p: p.name)
    except OSError:
        return []
    for entry in entries:
        if not _is_valid_archive_date_dir(entry.name):
            continue
        try:
            dir_resolved = entry.resolve(strict=True)
        except OSError:
            continue
        if not dir_resolved.is_dir() or not _is_within_root(dir_resolved, root_resolved):
            continue
        ledger = dir_resolved / "transcripts.jsonl"
        try:
            ledger_resolved = ledger.resolve(strict=True)
        except OSError:
            continue
        if not ledger_resolved.is_file() or not _is_within_root(ledger_resolved, root_resolved):
            continue
        ledgers.append((entry.name + "/transcripts.jsonl", ledger_resolved))
    return ledgers


def receipt_matches(body, endpoint_id, external_uid, sent_sample_count=None):
    """回执须关联到本次请求；N2 校验 samples_stored 不超过本次实发样片数。"""
    if (not isinstance(endpoint_id, str) or not endpoint_id
            or not isinstance(external_uid, str) or not external_uid
            or not isinstance(body, dict) or body.get("endpoint_id") != endpoint_id
            or body.get("external_uid") != external_uid):
        return False
    if (body.get("status") == "pending_review"
            and body.keys() - {"speaker_sync"} == {"endpoint_id", "external_uid", "status"}):
        return "pending_review"
    inserted = body.get("inserted")
    if type(inserted) is not int or inserted not in (0, 1):
        return False
    required = {"endpoint_id", "external_uid", "inserted"}
    keys = set(body.keys())
    if not required.issubset(keys) or not (keys - required).issubset(_OPTIONAL_INSERTED_KEYS):
        return False
    if "cursor" in body and (type(body["cursor"]) is not int or body["cursor"] < 0):
        return False
    if "samples_stored" in body:
        stored = body["samples_stored"]
        if type(stored) is not int or stored < 0:
            return False
        if sent_sample_count is not None and stored > int(sent_sample_count):
            return False
    if "speaker_sample_counts" in body and not _is_valid_sample_counts(body["speaker_sample_counts"]):
        return False
    return True


def _receipt_object(pairs):
    body = dict(pairs)
    if len(body) != len(pairs):
        raise ValueError("回执含重复字段")
    return body


def _apply_sample_updates_in_tx(db, url_key, endpoint_id, uploaded_samples, server_counts,
                                expected_speakers, samples_stored, now):
    """K10：权威库存独立校准；严禁 samples_stored==0 或模糊总数冒充本次新上传成功。"""
    reset_speakers = set()
    sample_progress = {}
    if not url_key:
        return reset_speakers, sample_progress

    sent_list = [
        s for s in (uploaded_samples or ())
        if s.get("speaker") and s.get("sample_sha256")
        and (expected_speakers is None or s["speaker"] in expected_speakers)
    ]
    total_sent = len(sent_list)
    valid_stored = samples_stored if (type(samples_stored) is int and samples_stored >= 0) else None
    has_counts_obj = isinstance(server_counts, dict)

    filtered_auth = {}
    if has_counts_obj:
        for spk, cnt in server_counts.items():
            if (isinstance(spk, str) and spk.strip()
                    and (expected_speakers is None or spk in expected_speakers)
                    and type(cnt) is int and 0 <= cnt <= MAX_SAMPLES_PER_SPEAKER):
                filtered_auth[spk] = cnt

    def _get_state(spk):
        row = db.execute("""
            SELECT server_count, local_count, effective_count, unreported_uploads
            FROM speaker_sample_state
            WHERE push_url_key=? AND endpoint_id=? AND speaker_id=?
        """, (url_key, endpoint_id, spk)).fetchone()
        if row is None:
            return None, 0, 0, 0
        return row["server_count"], row["local_count"], row["effective_count"], row["unreported_uploads"]

    all_touched = set(filtered_auth.keys()) | {s["speaker"] for s in sent_list}
    prev_states = {spk: _get_state(spk) for spk in all_touched}

    # 1) 权威库存下降：清理旧已确认记录与终态候选，保护所有 pending 在途暂存
    for spk, cnt in filtered_auth.items():
        _, _, prev_eff, _ = prev_states[spk]
        if cnt < prev_eff:
            db.execute("""
                DELETE FROM speaker_sample_uploads
                WHERE push_url_key=? AND endpoint_id=? AND speaker_id=?
            """, (url_key, endpoint_id, spk))
            db.execute("""
                DELETE FROM sample_staging
                WHERE push_url_key=? AND endpoint_id=? AND speaker_id=?
                  AND NOT EXISTS (
                      SELECT 1 FROM items i
                      WHERE i.push_url_key=sample_staging.push_url_key
                        AND i.endpoint_id=sample_staging.endpoint_id
                        AND i.external_uid=sample_staging.external_uid AND i.status='pending'
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM sample_backfill_speakers sbs
                      WHERE sbs.push_url_key=sample_staging.push_url_key
                        AND sbs.endpoint_id=sample_staging.endpoint_id
                        AND sbs.external_uid=sample_staging.external_uid
                        AND sbs.speaker_id=sample_staging.speaker_id AND sbs.status='pending'
                  )
            """, (url_key, endpoint_id, spk))
            db.execute("""
                DELETE FROM sample_backfill_speakers
                WHERE push_url_key=? AND endpoint_id=? AND speaker_id=?
                  AND status IN ('confirmed', 'saturated', 'no_progress', 'unavailable', 'rejected', 'pending_review')
            """, (url_key, endpoint_id, spk))
            reset_speakers.add(spk)

    # 2) K10/N2 严格归因：区分『已满额无需再补（saturated）』与『本次新保存确认（confirmed）』
    if valid_stored == 0:
        for sample in sent_list:
            spk = sample["speaker"]
            if spk in filtered_auth and filtered_auth[spk] >= MAX_SAMPLES_PER_SPEAKER:
                sample_progress[spk] = "saturated"
            else:
                sample_progress[spk] = "no_progress"
    elif (not has_counts_obj) and (samples_stored is None):
        # 两个统计字段都缺失：纯旧版服务端兼容本地累加
        for sample in sent_list:
            spk = sample["speaker"]
            cur = db.execute("""
                INSERT OR IGNORE INTO speaker_sample_uploads(
                    push_url_key, endpoint_id, speaker_id, sample_sha256,
                    external_uid, duration_ms, uploaded_at
                ) VALUES (?,?,?,?,?,?,?)
            """, (url_key, endpoint_id, spk, sample["sample_sha256"],
                  sample.get("segment_id") or "", int(sample.get("duration_ms") or 0), now))
            newly_inserted = bool(cur.rowcount)
            cur_srv, cur_loc, cur_eff, cur_unrep = _get_state(spk)
            new_loc = cur_loc + (1 if newly_inserted else 0)
            new_unrep = cur_unrep + (1 if newly_inserted else 0)
            base_srv = cur_srv if cur_srv is not None else 0
            new_eff = min(MAX_SAMPLES_PER_SPEAKER, max(cur_eff, base_srv + new_unrep))
            db.execute("""
                INSERT INTO speaker_sample_state(
                    push_url_key, endpoint_id, speaker_id, server_count, local_count,
                    effective_count, unreported_uploads, updated_at
                ) VALUES (?,?,?,?,?,?,?,?)
                ON CONFLICT(push_url_key, endpoint_id, speaker_id) DO UPDATE SET
                    local_count=excluded.local_count,
                    effective_count=excluded.effective_count,
                    unreported_uploads=excluded.unreported_uploads,
                    updated_at=excluded.updated_at
            """, (url_key, endpoint_id, spk, cur_srv, int(new_loc), int(new_eff), int(new_unrep), now))
            sample_progress[spk] = "confirmed"
    else:
        proven_new = []
        for sample in sent_list:
            spk = sample["speaker"]
            _, _, prev_eff, _ = prev_states[spk]
            if spk in filtered_auth:
                srv_cnt = filtered_auth[spk]
                if srv_cnt == 0:
                    sample_progress[spk] = "no_progress"
                elif srv_cnt > prev_eff:
                    proven_new.append(sample)
                elif srv_cnt >= MAX_SAMPLES_PER_SPEAKER:
                    sample_progress[spk] = "saturated"
                elif spk in reset_speakers and srv_cnt > 0 and valid_stored is not None and valid_stored > 0:
                    proven_new.append(sample)
                else:
                    sample_progress[spk] = "no_progress"
            else:
                if has_counts_obj:
                    sample_progress[spk] = "no_progress"
                elif valid_stored is not None and valid_stored == total_sent and total_sent > 0:
                    proven_new.append(sample)
                else:
                    sample_progress[spk] = "no_progress"

        if valid_stored is not None and len(proven_new) > valid_stored:
            for sample in proven_new:
                sample_progress[sample["speaker"]] = "no_progress"
        else:
            for sample in proven_new:
                spk = sample["speaker"]
                cur = db.execute("""
                    INSERT OR IGNORE INTO speaker_sample_uploads(
                        push_url_key, endpoint_id, speaker_id, sample_sha256,
                        external_uid, duration_ms, uploaded_at
                    ) VALUES (?,?,?,?,?,?,?)
                """, (url_key, endpoint_id, spk, sample["sample_sha256"],
                      sample.get("segment_id") or "", int(sample.get("duration_ms") or 0), now))
                if spk not in filtered_auth:
                    newly_inserted = bool(cur.rowcount)
                    cur_srv, cur_loc, cur_eff, cur_unrep = _get_state(spk)
                    new_loc = cur_loc + (1 if newly_inserted else 0)
                    new_unrep = cur_unrep + (1 if newly_inserted else 0)
                    base_srv = cur_srv if cur_srv is not None else 0
                    new_eff = min(MAX_SAMPLES_PER_SPEAKER, max(cur_eff, base_srv + new_unrep))
                    db.execute("""
                        INSERT INTO speaker_sample_state(
                            push_url_key, endpoint_id, speaker_id, server_count, local_count,
                            effective_count, unreported_uploads, updated_at
                        ) VALUES (?,?,?,?,?,?,?,?)
                        ON CONFLICT(push_url_key, endpoint_id, speaker_id) DO UPDATE SET
                            local_count=excluded.local_count,
                            effective_count=excluded.effective_count,
                            unreported_uploads=excluded.unreported_uploads,
                            updated_at=excluded.updated_at
                    """, (url_key, endpoint_id, spk, cur_srv, int(new_loc), int(new_eff), int(new_unrep), now))
                sample_progress[spk] = "confirmed"

    # 3) 用权威库存独立校准 speaker_sample_state
    for spk, cnt in filtered_auth.items():
        new_loc = db.execute("""
            SELECT COUNT(*) FROM speaker_sample_uploads
            WHERE push_url_key=? AND endpoint_id=? AND speaker_id=?
        """, (url_key, endpoint_id, spk)).fetchone()[0]
        db.execute("""
            INSERT INTO speaker_sample_state(
                push_url_key, endpoint_id, speaker_id, server_count, local_count,
                effective_count, unreported_uploads, updated_at
            ) VALUES (?,?,?,?,?,?,0,?)
            ON CONFLICT(push_url_key, endpoint_id, speaker_id) DO UPDATE SET
                server_count=excluded.server_count,
                local_count=excluded.local_count,
                effective_count=excluded.effective_count,
                unreported_uploads=0,
                updated_at=excluded.updated_at
        """, (url_key, endpoint_id, spk, int(cnt), int(new_loc), int(cnt), now))

    # S9：权威库存下降触发重置时，在同一写事务内递增共享 sample_reset_epoch，
    # 确保即使最终计数/摘要恰巧回到旧值也立即失效补片文件缓存！
    if reset_speakers:
        db.execute("""
            INSERT INTO target_state(push_url_key, endpoint_id, halted, backoff_until, sample_reset_epoch)
            VALUES (?,?,0,0,1)
            ON CONFLICT(push_url_key, endpoint_id) DO UPDATE SET
                sample_reset_epoch=target_state.sample_reset_epoch+1
        """, (url_key, endpoint_id))

    return reset_speakers, sample_progress


def _cleanup_sample_backfill_if_terminal_in_tx(db, url_key, endpoint_id, external_uid):
    has_pending = db.execute("""
        SELECT 1 FROM sample_backfill_speakers
        WHERE push_url_key=? AND endpoint_id=? AND external_uid=? AND status='pending' LIMIT 1
    """, (url_key, endpoint_id, external_uid)).fetchone()
    if has_pending is not None:
        return
    # S11：存在暂缺音频子项时保留父表 payload/audio_file/raw_speakers，标为 audio_missing（不占活跃名额），
    # 等待文件放回后自动原子重开为 pending！
    has_missing = db.execute("""
        SELECT 1 FROM sample_backfill_speakers
        WHERE push_url_key=? AND endpoint_id=? AND external_uid=? AND status='audio_missing' LIMIT 1
    """, (url_key, endpoint_id, external_uid)).fetchone()
    if has_missing is not None:
        db.execute("""
            UPDATE sample_backfill SET status='audio_missing', lease_owner='', lease_until=0
            WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
        """, (url_key, endpoint_id, external_uid))
        db.execute("""
            DELETE FROM sample_staging
            WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
        """, (url_key, endpoint_id, external_uid))
        return
    db.execute("""
        UPDATE sample_backfill SET status='done', payload=NULL, audio_file='', raw_speakers='',
            lease_owner='', lease_until=0
        WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
    """, (url_key, endpoint_id, external_uid))
    db.execute("""
        DELETE FROM sample_staging
        WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
    """, (url_key, endpoint_id, external_uid))


def _record_audio_evidence_in_tx(db, endpoint_id, audio_key, external_uid,
                                 raw_speakers_json="", raw_trusted=False):
    """S6/S7/T7：持久化规范 (endpoint_id, audio_key, external_uid) 说话人区间摘要。

    - 一旦冲突或出现显式不可信标记，永久升级为 'conflict'，后续旧行/重复行永不得恢复为 'trusted'！
    - 升级为 'conflict' 时立即撤销同源已有 pending 补片候选并清理暂存 BLOB。
    返回 (is_trusted, intervals_sha256)。
    """
    if not endpoint_id or not audio_key or not external_uid:
        return False, ""
    ish = ""
    raw_canon = ""
    if raw_trusted and raw_speakers_json:
        try:
            parsed = json.loads(raw_speakers_json)
            if has_trusted_raw_speakers(parsed):
                ish = compute_intervals_sha256(parsed)
                canon_list = [
                    {"speaker": r.get("speaker"), "start_ms": r.get("start_ms"), "end_ms": r.get("end_ms")}
                    for r in parsed
                ]
                raw_canon = json.dumps(canon_list, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
            else:
                raw_trusted = False
        except Exception:
            raw_trusted = False

    row = db.execute("""
        SELECT state, intervals_sha256 FROM audio_evidence
        WHERE endpoint_id=? AND audio_key=? AND external_uid=?
    """, (endpoint_id, audio_key, external_uid)).fetchone()

    def _revoke_dependents():
        # 撤销同 (endpoint_id, external_uid) 下仍待发送的音频信任位与暂存/候选
        db.execute("""
            UPDATE items SET raw_speakers_trusted=0
            WHERE endpoint_id=? AND external_uid=? AND status='pending'
        """, (endpoint_id, external_uid))
        sb_rows = db.execute("""
            SELECT push_url_key FROM sample_backfill
            WHERE endpoint_id=? AND external_uid=?
        """, (endpoint_id, external_uid)).fetchall()
        now_int = int(time.time())
        for (sb_uk,) in sb_rows:
            db.execute("""
                UPDATE sample_backfill_speakers SET status='unavailable', updated_at=?
                WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
                  AND status IN ('pending', 'audio_missing')
            """, (now_int, sb_uk, endpoint_id, external_uid))
            _cleanup_sample_backfill_if_terminal_in_tx(db, sb_uk, endpoint_id, external_uid)
        db.execute("""
            DELETE FROM sample_staging
            WHERE endpoint_id=? AND external_uid=?
        """, (endpoint_id, external_uid))

    if row is None:
        if raw_trusted and ish:
            db.execute("""
                INSERT INTO audio_evidence(endpoint_id, audio_key, external_uid, state, intervals_sha256, raw_speakers_json)
                VALUES (?,?,?,'trusted',?,?)
            """, (endpoint_id, audio_key, external_uid, ish, raw_canon))
            return True, ish
        db.execute("""
            INSERT INTO audio_evidence(endpoint_id, audio_key, external_uid, state, intervals_sha256, raw_speakers_json)
            VALUES (?,?,?,'conflict','','')
        """, (endpoint_id, audio_key, external_uid))
        _revoke_dependents()
        return False, ""

    cur_state, cur_ish = row[0], row[1] or ""
    if cur_state == "conflict":
        return False, ""
    if not raw_trusted or not ish or (cur_ish and cur_ish != ish):
        db.execute("""
            UPDATE audio_evidence SET state='conflict', intervals_sha256='', raw_speakers_json=''
            WHERE endpoint_id=? AND audio_key=? AND external_uid=?
        """, (endpoint_id, audio_key, external_uid))
        _revoke_dependents()
        return False, ""
    return True, cur_ish


def _check_audio_evidence_in_tx(db, endpoint_id, audio_key, external_uid):
    """返回 ('trusted', intervals_sha256, raw_speakers_json) | ('conflict', '', '') | ('none', '', '')."""
    if not endpoint_id or not audio_key or not external_uid:
        return "none", "", ""
    row = db.execute("""
        SELECT state, intervals_sha256, raw_speakers_json FROM audio_evidence
        WHERE endpoint_id=? AND audio_key=? AND external_uid=?
    """, (endpoint_id, audio_key, external_uid)).fetchone()
    if row is None:
        return "none", "", ""
    return row[0], row[1] or "", row[2] or ""


def _extract_legacy_single_target_key(raw_targets_json):
    """S5：从 e9ea1ab 基线 points.targets 解析唯一旧线路 URL 键；为空或多线路时返回 ''。"""
    if not raw_targets_json:
        return ""
    try:
        items = json.loads(raw_targets_json)
    except Exception:
        return ""
    if not isinstance(items, list):
        return ""
    keys = set()
    for entry in items:
        if isinstance(entry, dict) and isinstance(entry.get("url"), str) and entry["url"].strip():
            uk = push_target_key(entry["url"].strip())
            if uk:
                keys.add(uk)
    return next(iter(keys)) if len(keys) == 1 else ""


def _has_legacy_halt_in_tx(db, endpoint_id):
    row = db.execute(
        "SELECT value FROM schema_meta WHERE key=?",
        ("legacy_halted:" + endpoint_id,),
    ).fetchone()
    return row is not None and row[0] == "1"


class _BoundedResponse:
    """S1：总墙钟限时读取完成后的不可变轻量响应对象。"""

    def __init__(self, status_code, headers, content):
        self.status_code = status_code
        self.headers = headers
        self.content = content

    def json(self, **kwargs):
        return json.loads(self.content.decode("utf-8"), **kwargs)

    def close(self):
        pass


def _get_response_socket(resp):
    """尽力定位 requests/urllib3 响应底层 OS socket（兼容 urllib3 1.x/2.x）。"""
    raw = getattr(resp, "raw", None)
    if raw is None:
        return None
    for chain in (
        ("_connection", "sock"),
        ("_fp", "fp", "raw", "_sock"),
        ("_fp", "fp", "_sock"),
    ):
        cur = raw
        for attr in chain:
            cur = getattr(cur, attr, None)
            if cur is None:
                break
        if cur is not None and hasattr(cur, "settimeout"):
            return cur
    return None


def _close_response_socket(resp):
    """尽力立即关闭底层 socket 以打断阻塞中的慢读。"""
    sock = _get_response_socket(resp)
    if sock is not None:
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            sock.close()
        except OSError:
            pass
    try:
        resp.close()
    except Exception:
        pass


_V2_SCHEMA_STATEMENTS = (
    "CREATE TABLE IF NOT EXISTS schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
    """CREATE TABLE IF NOT EXISTS points (
        endpoint_id TEXT PRIMARY KEY, replay_namespace TEXT NOT NULL, targets TEXT DEFAULT '[]',
        send_after_ms INTEGER, halted INTEGER DEFAULT 0)""",
    """CREATE TABLE IF NOT EXISTS target_state (
        push_url_key TEXT NOT NULL, endpoint_id TEXT NOT NULL,
        halted INTEGER NOT NULL DEFAULT 0, backoff_until REAL NOT NULL DEFAULT 0,
        sample_reset_epoch INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY(push_url_key, endpoint_id))""",
    """CREATE TABLE IF NOT EXISTS items (
        push_url_key TEXT NOT NULL DEFAULT '', endpoint_id TEXT NOT NULL,
        seq INTEGER NOT NULL, external_uid TEXT NOT NULL,
        payload TEXT, fingerprint TEXT NOT NULL, status TEXT NOT NULL,
        reason TEXT NOT NULL DEFAULT '', priority INTEGER NOT NULL DEFAULT 0,
        origin TEXT NOT NULL DEFAULT 'realtime', audio_file TEXT NOT NULL DEFAULT '',
        raw_speakers TEXT NOT NULL DEFAULT '', raw_speakers_trusted INTEGER NOT NULL DEFAULT 0,
        downgraded_plain INTEGER NOT NULL DEFAULT 0,
        lease_owner TEXT NOT NULL DEFAULT '', lease_until REAL NOT NULL DEFAULT 0,
        lease_version INTEGER NOT NULL DEFAULT 0, next_retry_at REAL NOT NULL DEFAULT 0,
        PRIMARY KEY(push_url_key, endpoint_id, seq),
        UNIQUE(push_url_key, endpoint_id, external_uid))""",
    "CREATE INDEX IF NOT EXISTS pending ON items(push_url_key, endpoint_id, status, priority, next_retry_at, seq)",
    "CREATE INDEX IF NOT EXISTS gaps ON items(push_url_key, endpoint_id, seq) WHERE status != 'acked'",
    "CREATE INDEX IF NOT EXISTS idx_items_ep_status ON items(endpoint_id, status, seq)",
    """CREATE TABLE IF NOT EXISTS writing (
        slot INTEGER PRIMARY KEY CHECK(slot=1), ledger TEXT, pos INTEGER, record TEXT)""",
    """CREATE TABLE IF NOT EXISTS backfill_progress (
        push_url_key TEXT NOT NULL, endpoint_id TEXT NOT NULL, rel_path TEXT NOT NULL,
        file_ino INTEGER NOT NULL DEFAULT 0, file_dev INTEGER NOT NULL DEFAULT 0,
        file_size INTEGER NOT NULL DEFAULT 0, file_mtime_ns INTEGER NOT NULL DEFAULT 0,
        file_ctime_ns INTEGER NOT NULL DEFAULT 0, byte_offset INTEGER NOT NULL DEFAULT 0,
        prefix_sig TEXT NOT NULL DEFAULT '', line_count INTEGER NOT NULL DEFAULT 0,
        enqueued_count INTEGER NOT NULL DEFAULT 0, updated_at INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY(push_url_key, endpoint_id, rel_path))""",
    """CREATE TABLE IF NOT EXISTS speaker_sample_state (
        push_url_key TEXT NOT NULL, endpoint_id TEXT NOT NULL, speaker_id TEXT NOT NULL,
        server_count INTEGER, local_count INTEGER NOT NULL DEFAULT 0,
        effective_count INTEGER NOT NULL DEFAULT 0, unreported_uploads INTEGER NOT NULL DEFAULT 0,
        updated_at INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY(push_url_key, endpoint_id, speaker_id))""",
    """CREATE TABLE IF NOT EXISTS speaker_sample_uploads (
        push_url_key TEXT NOT NULL, endpoint_id TEXT NOT NULL, speaker_id TEXT NOT NULL,
        sample_sha256 TEXT NOT NULL, external_uid TEXT NOT NULL,
        duration_ms INTEGER NOT NULL DEFAULT 0, uploaded_at INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY(push_url_key, endpoint_id, speaker_id, sample_sha256))""",
    "CREATE INDEX IF NOT EXISTS idx_sample_uploads_lookup ON speaker_sample_uploads(push_url_key, endpoint_id, external_uid)",
    """CREATE TABLE IF NOT EXISTS sample_staging (
        push_url_key TEXT NOT NULL, endpoint_id TEXT NOT NULL, external_uid TEXT NOT NULL,
        speaker_id TEXT NOT NULL, clip_window TEXT NOT NULL, sample_sha256 TEXT NOT NULL,
        duration_ms INTEGER NOT NULL, audio_bytes BLOB NOT NULL,
        quote_text TEXT NOT NULL DEFAULT '', occurred_at TEXT NOT NULL DEFAULT '',
        validator_version INTEGER NOT NULL DEFAULT 2,
        intervals_sha256 TEXT NOT NULL DEFAULT '',
        PRIMARY KEY(push_url_key, endpoint_id, external_uid, speaker_id))""",
    """CREATE TABLE IF NOT EXISTS sample_backfill (
        push_url_key TEXT NOT NULL, endpoint_id TEXT NOT NULL, external_uid TEXT NOT NULL,
        payload TEXT, audio_file TEXT NOT NULL DEFAULT '',
        fingerprint TEXT NOT NULL DEFAULT '', raw_speakers TEXT NOT NULL DEFAULT '',
        needs_ffmpeg INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'pending',
        lease_owner TEXT NOT NULL DEFAULT '', lease_until REAL NOT NULL DEFAULT 0,
        lease_version INTEGER NOT NULL DEFAULT 0, next_retry_at REAL NOT NULL DEFAULT 0,
        PRIMARY KEY(push_url_key, endpoint_id, external_uid))""",
    """CREATE TABLE IF NOT EXISTS sample_backfill_speakers (
        push_url_key TEXT NOT NULL, endpoint_id TEXT NOT NULL, speaker_id TEXT NOT NULL,
        external_uid TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending',
        attempts INTEGER NOT NULL DEFAULT 0, next_retry_at INTEGER NOT NULL DEFAULT 0,
        updated_at INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY(push_url_key, endpoint_id, speaker_id, external_uid))""",
    "CREATE INDEX IF NOT EXISTS idx_sbs_pending ON sample_backfill_speakers(push_url_key, endpoint_id, status, next_retry_at)",
    "CREATE INDEX IF NOT EXISTS idx_sbs_uid_cover ON sample_backfill_speakers(push_url_key, endpoint_id, external_uid, speaker_id)",
    """CREATE TABLE IF NOT EXISTS receipt_failures (
        push_url_key TEXT NOT NULL, endpoint_id TEXT NOT NULL, kind TEXT NOT NULL,
        external_uid TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
        updated_at INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY(push_url_key, endpoint_id, kind, external_uid))""",
    """CREATE TABLE IF NOT EXISTS audio_evidence (
        endpoint_id TEXT NOT NULL, audio_key TEXT NOT NULL, external_uid TEXT NOT NULL,
        state TEXT NOT NULL, intervals_sha256 TEXT NOT NULL DEFAULT '',
        raw_speakers_json TEXT NOT NULL DEFAULT '',
        PRIMARY KEY(endpoint_id, audio_key, external_uid))""",
)


class PushQueue:
    """单一权威 schema_version=2 队列，实时与历史统一落在 items 并严格按 (push_url_key, endpoint_id) 隔离。"""

    def __init__(self, archive_root, endpoint_id, push_url=""):
        if not endpoint_id:
            raise ValueError("缺少推送接入点")
        self.root = Path(archive_root)
        self.endpoint_id = endpoint_id
        self.url_key = push_target_key(push_url)
        self.owner = uuid4().hex
        self.path = self.root / "push_state" / "queue.sqlite3"
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        self._init_schema_atomic()
        self.recover()

    def _bind_unbound_items_in_tx(self, db, url_key, endpoint_id):
        """S5/T2/T3/R3：集合绑定无碰撞行（保序）、键集分页跳过冲突、同事务迁移附表、严禁覆盖活跃租约或错绑 legacy_halted。"""
        now = time.time()
        # 1) T3：找出最早发生纯 seq 碰撞（同 seq、异 UID）的空键序号，避免其后的无碰撞行抢先跳到前面破坏顺序
        collide_row = db.execute("""
            SELECT MIN(u.seq) FROM items u
            JOIN items b ON b.push_url_key=? AND b.endpoint_id=u.endpoint_id
             AND b.seq=u.seq AND b.external_uid!=u.external_uid
            WHERE u.push_url_key='' AND u.endpoint_id=? AND u.lease_until<=?
        """, (url_key, endpoint_id, now)).fetchone()
        min_collide_seq = collide_row[0] if collide_row is not None else None

        # 2) R3：对无 UID/seq 碰撞且位于最早纯 seq 碰撞之前的存量行做单条集合 SQL 批量绑定（零正文进内存）
        if min_collide_seq is None:
            db.execute("""
                UPDATE items SET push_url_key=?
                WHERE push_url_key='' AND endpoint_id=? AND lease_until<=?
                  AND NOT EXISTS (
                      SELECT 1 FROM items b
                      WHERE b.push_url_key=? AND b.endpoint_id=items.endpoint_id
                        AND (b.external_uid=items.external_uid OR b.seq=items.seq)
                  )
            """, (url_key, endpoint_id, now, url_key))
        else:
            db.execute("""
                UPDATE items SET push_url_key=?
                WHERE push_url_key='' AND endpoint_id=? AND lease_until<=? AND seq<?
                  AND NOT EXISTS (
                      SELECT 1 FROM items b
                      WHERE b.push_url_key=? AND b.endpoint_id=items.endpoint_id
                        AND (b.external_uid=items.external_uid OR b.seq=items.seq)
                  )
            """, (url_key, endpoint_id, now, int(min_collide_seq), url_key))

        # 3) T3/Q4/R3：键集分页（seq > last_seq）处理剩余碰撞/后缀行，遇冲突跳过绝不卡死第 101 条，且保持原 seq 顺序
        last_seq = None
        reallocated_any = False
        next_seq = int(db.execute(
            "SELECT COALESCE(MAX(seq),0)+1 FROM items WHERE push_url_key=? AND endpoint_id=?",
            (url_key, endpoint_id),
        ).fetchone()[0])
        while True:
            if last_seq is None:
                batch = db.execute("""
                    SELECT external_uid, seq, fingerprint, status
                    FROM items
                    WHERE push_url_key='' AND endpoint_id=? AND lease_until<=?
                    ORDER BY seq ASC LIMIT 100
                """, (endpoint_id, now)).fetchall()
            else:
                batch = db.execute("""
                    SELECT external_uid, seq, fingerprint, status
                    FROM items
                    WHERE push_url_key='' AND endpoint_id=? AND lease_until<=? AND seq>?
                    ORDER BY seq ASC LIMIT 100
                """, (endpoint_id, now, int(last_seq))).fetchall()
            if not batch:
                break
            last_seq = batch[-1]["seq"]
            for row in batch:
                uid = row["external_uid"]
                orig_seq = int(row["seq"])
                existing = db.execute("""
                    SELECT fingerprint, status, lease_until
                    FROM items WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
                """, (url_key, endpoint_id, uid)).fetchone()
                if existing is not None:
                    if existing["fingerprint"] != row["fingerprint"] or existing["lease_until"] > now:
                        continue
                    # Q4：同号同稿不让来源不明的空键覆盖已绑定目标；清理冗余空键行及空键孤立附表
                    db.execute(
                        "DELETE FROM items WHERE push_url_key='' AND endpoint_id=? AND external_uid=? AND lease_until<=?",
                        (endpoint_id, uid, now),
                    )
                    db.execute(
                        "DELETE FROM sample_staging WHERE push_url_key='' AND endpoint_id=? AND external_uid=?",
                        (endpoint_id, uid),
                    )
                    db.execute(
                        "DELETE FROM receipt_failures WHERE push_url_key='' AND endpoint_id=? AND external_uid=?",
                        (endpoint_id, uid),
                    )
                    continue
                seq_taken = db.execute(
                    "SELECT 1 FROM items WHERE push_url_key=? AND endpoint_id=? AND seq=?",
                    (url_key, endpoint_id, orig_seq),
                ).fetchone() is not None
                if seq_taken or reallocated_any:
                    target_seq = next_seq
                    next_seq += 1
                    reallocated_any = True
                else:
                    target_seq = orig_seq
                cur = db.execute(
                    "UPDATE items SET push_url_key=?, seq=? "
                    "WHERE push_url_key='' AND endpoint_id=? AND external_uid=? AND lease_until<=?",
                    (url_key, target_seq, endpoint_id, uid, now),
                )
                if cur.rowcount and target_seq >= next_seq:
                    next_seq = target_seq + 1

        # 4) T2：同事务迁移所有已改绑行（无碰撞批量 + 序号重分配）的 sample_staging 与 receipt_failures，零孤儿残留
        db.execute("""
            INSERT OR IGNORE INTO sample_staging(
                push_url_key, endpoint_id, external_uid, speaker_id, clip_window,
                sample_sha256, duration_ms, audio_bytes, quote_text, occurred_at,
                validator_version, intervals_sha256
            )
            SELECT ?, s.endpoint_id, s.external_uid, s.speaker_id, s.clip_window,
                   s.sample_sha256, s.duration_ms, s.audio_bytes, s.quote_text, s.occurred_at,
                   s.validator_version, s.intervals_sha256
            FROM sample_staging s
            WHERE s.push_url_key='' AND s.endpoint_id=?
              AND EXISTS (
                  SELECT 1 FROM items b
                  WHERE b.push_url_key=? AND b.endpoint_id=s.endpoint_id AND b.external_uid=s.external_uid
              )
              AND NOT EXISTS (
                  SELECT 1 FROM items u
                  WHERE u.push_url_key='' AND u.endpoint_id=s.endpoint_id AND u.external_uid=s.external_uid
              )
        """, (url_key, endpoint_id, url_key))
        db.execute("""
            DELETE FROM sample_staging
            WHERE push_url_key='' AND endpoint_id=?
              AND EXISTS (
                  SELECT 1 FROM items b
                  WHERE b.push_url_key=? AND b.endpoint_id=sample_staging.endpoint_id AND b.external_uid=sample_staging.external_uid
              )
              AND NOT EXISTS (
                  SELECT 1 FROM items u
                  WHERE u.push_url_key='' AND u.endpoint_id=sample_staging.endpoint_id AND u.external_uid=sample_staging.external_uid
              )
        """, (endpoint_id, url_key))
        db.execute("""
            INSERT OR IGNORE INTO receipt_failures(
                push_url_key, endpoint_id, kind, external_uid, attempts, updated_at
            )
            SELECT ?, r.endpoint_id, r.kind, r.external_uid, r.attempts, r.updated_at
            FROM receipt_failures r
            WHERE r.push_url_key='' AND r.endpoint_id=?
              AND EXISTS (
                  SELECT 1 FROM items b
                  WHERE b.push_url_key=? AND b.endpoint_id=r.endpoint_id AND b.external_uid=r.external_uid
              )
              AND NOT EXISTS (
                  SELECT 1 FROM items u
                  WHERE u.push_url_key='' AND u.endpoint_id=r.endpoint_id AND u.external_uid=r.external_uid
              )
        """, (url_key, endpoint_id, url_key))
        db.execute("""
            DELETE FROM receipt_failures
            WHERE push_url_key='' AND endpoint_id=?
              AND EXISTS (
                  SELECT 1 FROM items b
                  WHERE b.push_url_key=? AND b.endpoint_id=receipt_failures.endpoint_id AND b.external_uid=receipt_failures.external_uid
              )
              AND NOT EXISTS (
                  SELECT 1 FROM items u
                  WHERE u.push_url_key='' AND u.endpoint_id=receipt_failures.endpoint_id AND u.external_uid=receipt_failures.external_uid
              )
        """, (endpoint_id, url_key))

    def _init_schema_atomic(self):
        """K13/S5/M1/M5/Q5：单一 BEGIN IMMEDIATE 写事务内完成检测、重建迁移与 schema_version=2 写入。"""
        with closing(sqlite3.connect(self.path, timeout=30.0, isolation_level=None)) as db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA busy_timeout=15000")
            db.execute("PRAGMA synchronous=EXTRA")
            db.execute("BEGIN IMMEDIATE")
            try:
                db.execute(_V2_SCHEMA_STATEMENTS[0])
                ver_row = db.execute("SELECT value FROM schema_meta WHERE key='schema_version'").fetchone()
                if ver_row is None or ver_row[0] != _SCHEMA_VERSION:
                    info = db.execute("PRAGMA table_info(items)").fetchall()
                    if info:
                        cols = {r[1] for r in info}
                        if "push_url_key" not in cols:
                            db.execute("DROP INDEX IF EXISTS pending")
                            db.execute("DROP INDEX IF EXISTS gaps")
                            db.execute("DROP TABLE IF EXISTS items_e9ea1ab_old")
                            db.execute("ALTER TABLE items RENAME TO items_e9ea1ab_old")
                            db.execute(_V2_SCHEMA_STATEMENTS[3])
                            db.execute("""
                                INSERT INTO items(
                                    push_url_key, endpoint_id, seq, external_uid,
                                    payload, fingerprint, status, reason, priority, origin
                                )
                                SELECT '', endpoint_id, seq, external_uid,
                                       payload, fingerprint, status, COALESCE(reason, ''), 0, 'realtime'
                                FROM items_e9ea1ab_old
                            """)
                            db.execute("DROP TABLE items_e9ea1ab_old")
                    for stmt in _V2_SCHEMA_STATEMENTS[1:]:
                        db.execute(stmt)
                    # S5/U4：优先从基线 points.targets 解析唯一旧线路 URL；
                    # 能确定时直接把旧稿件、旧 401 暂停及旧 writing 断点原子绑定到该旧线路，即使先开 B 也不认错！
                    # 不能确定时（为空或多条）保留未决 legacy_halted 参与全局门禁，绝不猜首个新线路。
                    pt_rows = db.execute("SELECT endpoint_id, targets, halted FROM points").fetchall()
                    legacy_keys_by_ep = {}
                    for pt in pt_rows:
                        hep = pt["endpoint_id"]
                        legacy_uk = _extract_legacy_single_target_key(pt["targets"])
                        legacy_keys_by_ep[hep] = legacy_uk
                        if legacy_uk:
                            self._bind_unbound_items_in_tx(db, legacy_uk, hep)
                            if pt["halted"]:
                                db.execute("""
                                    INSERT INTO target_state(push_url_key, endpoint_id, halted, backoff_until, sample_reset_epoch)
                                    VALUES (?,?,1,0,0)
                                    ON CONFLICT(push_url_key, endpoint_id) DO UPDATE SET halted=1
                                """, (legacy_uk, hep))
                                db.execute("UPDATE points SET halted=0 WHERE endpoint_id=?", (hep,))
                        elif pt["halted"]:
                            db.execute(
                                "INSERT OR REPLACE INTO schema_meta(key, value) VALUES (?, '1')",
                                ("legacy_halted:" + hep,),
                            )
                            db.execute("UPDATE points SET halted=0 WHERE endpoint_id=?", (hep,))
                    # U4：迁移旧库 writing 断点时按记录自身 endpoint_id 绑定唯一旧线路键（未知则留空键 ''，禁错归首开异目标）
                    w_rows = db.execute("SELECT slot, record FROM writing WHERE record IS NOT NULL").fetchall()
                    for w_slot, w_rec_raw in w_rows:
                        try:
                            w_rec = json.loads(w_rec_raw)
                        except Exception:
                            continue
                        if isinstance(w_rec, dict) and "_push_url_key" not in w_rec:
                            w_ep = w_rec.get("endpoint_id") or ""
                            w_rec["_push_url_key"] = legacy_keys_by_ep.get(w_ep, "")
                            db.execute(
                                "UPDATE writing SET record=? WHERE slot=?",
                                (json.dumps(w_rec, ensure_ascii=False), w_slot),
                            )
                    db.execute(
                        "INSERT OR REPLACE INTO schema_meta(key, value) VALUES ('schema_version', ?)",
                        (_SCHEMA_VERSION,),
                    )
                else:
                    db.execute(_V2_SCHEMA_STATEMENTS[2])
                    db.execute(_V2_SCHEMA_STATEMENTS[-1])  # audio_evidence
                    it_cols = {r[1] for r in db.execute("PRAGMA table_info(items)").fetchall()}
                    if "raw_speakers_trusted" not in it_cols:
                        db.execute("ALTER TABLE items ADD COLUMN raw_speakers_trusted INTEGER NOT NULL DEFAULT 0")
                    ts_cols = {r[1] for r in db.execute("PRAGMA table_info(target_state)").fetchall()}
                    if "sample_reset_epoch" not in ts_cols:
                        db.execute("ALTER TABLE target_state ADD COLUMN sample_reset_epoch INTEGER NOT NULL DEFAULT 0")
                    ss_cols = {r[1] for r in db.execute("PRAGMA table_info(sample_staging)").fetchall()}
                    if "intervals_sha256" not in ss_cols:
                        db.execute("ALTER TABLE sample_staging ADD COLUMN intervals_sha256 TEXT NOT NULL DEFAULT ''")
                if self.url_key:
                    self._bind_unbound_items_in_tx(db, self.url_key, self.endpoint_id)
                db.execute(
                    "INSERT OR IGNORE INTO points(endpoint_id, replay_namespace) VALUES (?,?)",
                    (self.endpoint_id, uuid4().hex),
                )
                db.execute("COMMIT")
            except BaseException:
                if db.in_transaction:
                    db.execute("ROLLBACK")
                raise

    @contextmanager
    def _db(self, write=False):
        with closing(sqlite3.connect(self.path, timeout=30.0)) as db, db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA busy_timeout=15000")
            db.execute("PRAGMA synchronous=EXTRA")
            if write:
                db.execute("BEGIN IMMEDIATE")
            yield db

    def _effective_key(self, url_key=None):
        return self.url_key if url_key is None else url_key

    def replay_id(self, key):
        with self._db() as db:
            ns = db.execute("SELECT replay_namespace FROM points WHERE endpoint_id=?",
                            (self.endpoint_id,)).fetchone()[0]
        return uuid5(UUID(ns), key).hex

    @property
    def targets(self):
        with self._db() as db:
            return json.loads(db.execute("SELECT targets FROM points WHERE endpoint_id=?",
                                         (self.endpoint_id,)).fetchone()[0])

    def set_targets(self, targets):
        # M11：恢复字段白名单投影，只保存 name 与 url，严禁持久化 token 等未知字段
        clean = []
        for item in (targets or ()):
            if not isinstance(item, dict):
                continue
            name = item.get("name")
            url = item.get("url")
            if isinstance(name, str) and name.strip() and isinstance(url, str) and url.strip():
                clean.append({"name": name.strip(), "url": url.strip()})
        with self._db(write=True) as db:
            db.execute("UPDATE points SET targets=? WHERE endpoint_id=?",
                       (json.dumps(clean, ensure_ascii=False), self.endpoint_id))

    @property
    def send_after_ms(self):
        with self._db() as db:
            return db.execute("SELECT send_after_ms FROM points WHERE endpoint_id=?",
                              (self.endpoint_id,)).fetchone()[0]

    def set_send_after_ms(self, start_ms):
        with self._db(write=True) as db:
            db.execute("UPDATE points SET send_after_ms=? WHERE endpoint_id=?", (start_ms, self.endpoint_id))

    @property
    def halted(self):
        """S5/M6：鉴权暂停按 (push_url_key, endpoint_id) 隔离；同时尊重显式点级暂停与未决 legacy_halted。"""
        with self._db() as db:
            p_row = db.execute("SELECT halted FROM points WHERE endpoint_id=?",
                               (self.endpoint_id,)).fetchone()
            if p_row is not None and p_row[0]:
                return True
            if _has_legacy_halt_in_tx(db, self.endpoint_id):
                return True
            eff_uk = self.url_key
            if not eff_uk:
                bound = db.execute(
                    "SELECT DISTINCT push_url_key FROM items WHERE endpoint_id=? AND push_url_key!=''",
                    (self.endpoint_id,),
                ).fetchall()
                if len(bound) == 1:
                    eff_uk = bound[0][0]
            if eff_uk:
                t_row = db.execute(
                    "SELECT halted FROM target_state WHERE push_url_key=? AND endpoint_id=?",
                    (eff_uk, self.endpoint_id),
                ).fetchone()
                return bool(t_row[0]) if t_row is not None else False
            return False

    def set_halted(self, halted, clear_point=False):
        """S5/Q5：目标级恢复仅更新当前 (push_url_key, endpoint_id)；仅显式 clear_point=True（CLI --resume-push）才清点级与未决 legacy_halted。"""
        val = int(bool(halted))
        with self._db(write=True) as db:
            if self.url_key:
                db.execute("""
                    INSERT INTO target_state(push_url_key, endpoint_id, halted, backoff_until)
                    VALUES (?,?,?,0)
                    ON CONFLICT(push_url_key, endpoint_id) DO UPDATE SET halted=excluded.halted
                """, (self.url_key, self.endpoint_id, val))
                if not val and clear_point:
                    db.execute("UPDATE points SET halted=0 WHERE endpoint_id=?", (self.endpoint_id,))
                    db.execute("DELETE FROM schema_meta WHERE key=?", ("legacy_halted:" + self.endpoint_id,))
            else:
                db.execute("UPDATE points SET halted=? WHERE endpoint_id=?", (val, self.endpoint_id))
                if not val and clear_point:
                    db.execute("DELETE FROM schema_meta WHERE key=?", ("legacy_halted:" + self.endpoint_id,))

    @property
    def cursor_seq(self):
        with self._db() as db:
            if self.url_key:
                return db.execute("""
                    SELECT COALESCE(
                        (SELECT MIN(seq)-1 FROM items WHERE push_url_key=? AND endpoint_id=? AND status!='acked'),
                        (SELECT MAX(seq) FROM items WHERE push_url_key=? AND endpoint_id=?), 0)
                """, (self.url_key, self.endpoint_id, self.url_key, self.endpoint_id)).fetchone()[0]
            return db.execute("""
                SELECT COALESCE(
                    (SELECT MIN(seq)-1 FROM items WHERE endpoint_id=? AND status!='acked'),
                    (SELECT MAX(seq) FROM items WHERE endpoint_id=?), 0)
            """, (self.endpoint_id, self.endpoint_id)).fetchone()[0]

    def _upsert_item_in_tx(self, db, url_key, endpoint_id, payload, priority=PRIORITY_REALTIME,
                           origin=ORIGIN_REALTIME, audio_file="", raw_speakers_json="",
                           raw_speakers_trusted=False, ignore_send_after=False):
        """S6/K6/M8：双向去重、原位升优与持久化 audio_evidence 冲突判定。"""
        ep, uid = payload["endpoint_id"], payload["external_uid"]
        if (ep != endpoint_id or not isinstance(uid, str) or not uid.strip()
                or not payload["full_text"].strip()
                or type(payload["start_ms"]) is not int or not payload.get("start_time")):
            return False
        if not ignore_send_after and priority == PRIORITY_REALTIME:
            row_after = db.execute("SELECT send_after_ms FROM points WHERE endpoint_id=?", (ep,)).fetchone()
            after = row_after[0] if row_after is not None else None
            if after is not None and payload["start_ms"] < after:
                return False
        data = json.dumps(payload, ensure_ascii=False, sort_keys=True, allow_nan=False)
        fingerprint = hashlib.sha256(data.encode("utf-8")).hexdigest()
        local_audio = _sanitize_local_audio_file(audio_file)
        audio_key = normalize_audio_key(local_audio, self.root) if local_audio else ""
        raw_spk = raw_speakers_json or ""
        trusted_bool = bool(raw_speakers_trusted)
        if audio_key:
            ev_trusted, _ = _record_audio_evidence_in_tx(
                db, ep, audio_key, uid, raw_spk, trusted_bool,
            )
            trusted_int = 1 if ev_trusted else 0
        else:
            trusted_int = 1 if trusted_bool else 0

        prior = db.execute("""
            SELECT fingerprint, status, priority, audio_file, raw_speakers, raw_speakers_trusted
            FROM items WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
        """, (url_key, ep, uid)).fetchone()
        if prior is not None:
            if prior["fingerprint"] != fingerprint:
                log.error("同一接入点分段编号冲突，保留原稿")
                return False
            # S6/M8：以持久化 audio_evidence 为准；冲突时强制 raw_speakers_trusted=0，永不恢复信任
            prior_key = normalize_audio_key(prior["audio_file"], self.root) if prior["audio_file"] else ""
            if not prior["audio_file"] and local_audio:
                new_audio = local_audio
                new_raw = raw_spk
                new_trusted = trusted_int
            elif audio_key and prior_key and audio_key == prior_key:
                ev_state, _, ev_raw = _check_audio_evidence_in_tx(db, ep, audio_key, uid)
                if ev_state == "conflict":
                    new_audio = prior["audio_file"]
                    new_raw = prior["raw_speakers"]
                    new_trusted = 0
                elif ev_state == "trusted":
                    new_audio = prior["audio_file"]
                    new_raw = ev_raw or prior["raw_speakers"] or raw_spk
                    new_trusted = 1
                else:
                    new_audio = prior["audio_file"]
                    new_raw = prior["raw_speakers"]
                    new_trusted = 0
            else:
                new_audio = prior["audio_file"]
                new_raw = prior["raw_speakers"]
                new_trusted = int(prior["raw_speakers_trusted"] or 0)
                if prior_key:
                    ev_state, _, _ = _check_audio_evidence_in_tx(db, ep, prior_key, uid)
                    if ev_state == "conflict":
                        new_trusted = 0

            if prior["status"] == "pending" and int(priority) < int(prior["priority"]):
                db.execute("""
                    UPDATE items SET priority=?, origin=?, next_retry_at=0,
                        audio_file=?, raw_speakers=?, raw_speakers_trusted=?
                    WHERE push_url_key=? AND endpoint_id=? AND external_uid=? AND status='pending'
                """, (int(priority), origin, new_audio, new_raw, new_trusted, url_key, ep, uid))
                return True
            if (new_audio != prior["audio_file"]
                    or new_raw != prior["raw_speakers"]
                    or new_trusted != int(prior["raw_speakers_trusted"] or 0)):
                db.execute("""
                    UPDATE items SET audio_file=?, raw_speakers=?, raw_speakers_trusted=?
                    WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
                """, (new_audio, new_raw, new_trusted, url_key, ep, uid))
            return prior["status"] in ("pending", "acked")

        db.execute("""
            INSERT INTO items(
                push_url_key, endpoint_id, seq, external_uid, payload, fingerprint,
                status, priority, origin, audio_file, raw_speakers, raw_speakers_trusted
            )
            SELECT ?, ?, COALESCE(MAX(seq),0)+1, ?, ?, ?, 'pending', ?, ?, ?, ?, ?
            FROM items WHERE push_url_key=? AND endpoint_id=?
        """, (url_key, ep, uid, data, fingerprint, int(priority), origin,
              local_audio, raw_spk, trusted_int, url_key, ep))
        return True

    def enqueue(self, payload, priority=PRIORITY_REALTIME, audio_file="",
                raw_speakers_json="", raw_speakers_trusted=None, url_key=None):
        if payload["endpoint_id"] != self.endpoint_id:
            return False
        origin = ORIGIN_BACKFILL if priority >= PRIORITY_BACKFILL else ORIGIN_REALTIME
        if raw_speakers_trusted is None:
            try:
                parsed = json.loads(raw_speakers_json) if raw_speakers_json else None
                raw_speakers_trusted = has_trusted_raw_speakers(parsed)
            except Exception:
                raw_speakers_trusted = False
        with self._db(write=True) as db:
            # S3：无 URL 写入统一在事务内解析唯一目标（唯一非空键直绑，多目标拒绝歧义！）
            uk = self._resolve_target_key_in_tx(db, self._effective_key(url_key))
            return self._upsert_item_in_tx(
                db, uk, self.endpoint_id, payload,
                priority=priority, origin=origin,
                audio_file=audio_file, raw_speakers_json=raw_speakers_json,
                raw_speakers_trusted=raw_speakers_trusted,
                ignore_send_after=(priority >= PRIORITY_BACKFILL),
            )

    def enqueue_backfill_batch(self, url_key, entries, secret="", deferred_out=None):
        """S4/N3：遇活跃未绑定同号项延后跳过并标记 deferred_out；sqlite3.Error 回滚整批抛出。"""
        if not entries or not url_key:
            return 0
        added = 0
        with self._db(write=True) as db:
            now = time.time()
            for item in entries:
                if len(item) == 5:
                    payload, fp, audio_file, raw_spk_json, raw_trusted = item
                elif len(item) == 4:
                    payload, fp, audio_file, raw_spk_json = item
                    try:
                        raw_trusted = has_trusted_raw_speakers(json.loads(raw_spk_json) if raw_spk_json else None)
                    except Exception:
                        raw_trusted = False
                else:
                    payload, fp, audio_file = item
                    raw_spk_json, raw_trusted = "", False
                if payload["endpoint_id"] != self.endpoint_id:
                    continue
                uid = payload["external_uid"]
                db.execute("SAVEPOINT bf_row")
                try:
                    # S4：若存在同点同号的活跃未绑定记录（lease_until > now），延后处理不重建重复行！
                    active_ub = db.execute(
                        "SELECT 1 FROM items WHERE push_url_key='' AND endpoint_id=? AND external_uid=? AND lease_until>?",
                        (self.endpoint_id, uid, now),
                    ).fetchone()
                    if active_ub is not None:
                        if deferred_out is not None:
                            deferred_out.append(uid)
                        db.execute("RELEASE SAVEPOINT bf_row")
                        continue
                    prior = db.execute(
                        "SELECT fingerprint FROM items WHERE push_url_key=? AND endpoint_id=? AND external_uid=?",
                        (url_key, self.endpoint_id, uid),
                    ).fetchone()
                    if prior is not None:
                        if prior["fingerprint"] != fp:
                            log.error("历史分段同号异稿冲突（%s），保留原队列稿件", redact_uid(uid, secret))
                        else:
                            self._upsert_item_in_tx(
                                db, url_key, self.endpoint_id, payload,
                                priority=PRIORITY_BACKFILL, origin=ORIGIN_BACKFILL,
                                audio_file=audio_file, raw_speakers_json=raw_spk_json,
                                raw_speakers_trusted=raw_trusted, ignore_send_after=True,
                            )
                        db.execute("RELEASE SAVEPOINT bf_row")
                        continue
                    if self._upsert_item_in_tx(
                        db, url_key, self.endpoint_id, payload,
                        priority=PRIORITY_BACKFILL, origin=ORIGIN_BACKFILL,
                        audio_file=audio_file, raw_speakers_json=raw_spk_json,
                        raw_speakers_trusted=raw_trusted, ignore_send_after=True,
                    ):
                        added += 1
                    db.execute("RELEASE SAVEPOINT bf_row")
                except (ValueError, UnicodeEncodeError, OverflowError) as e:
                    db.execute("ROLLBACK TO SAVEPOINT bf_row")
                    db.execute("RELEASE SAVEPOINT bf_row")
                    log.warning("历史补推跳过单条入队异常（%s，%s）", redact_uid(uid, secret), type(e).__name__)
        return added

    def archive(self, ledger, record, url_key=None):
        if record["endpoint_id"] != self.endpoint_id:
            raise ValueError("接入点不匹配")
        raw_spks = _extract_raw_speakers(record.get("utterances"))
        raw_spk_json = json.dumps(raw_spks, ensure_ascii=False)
        # Q6：保留显式 _raw_speakers_trusted=False 标记，严禁因含时间戳结构而恢复信任
        raw_trusted = False if record.get("_raw_speakers_trusted") is False else has_trusted_raw_speakers(raw_spks)
        with self._db(write=True) as db:
            self._finish_write(db)
            # S3：无 URL 归档统一在事务内解析唯一目标（唯一非空键直绑，多目标拒绝歧义！）
            uk = self._resolve_target_key_in_tx(db, self._effective_key(url_key))
            prior = db.execute(
                "SELECT 1 FROM items WHERE push_url_key=? AND endpoint_id=? AND external_uid=?",
                (uk, self.endpoint_id, record["segment_id"]),
            ).fetchone()
            if prior is not None:
                self._upsert_item_in_tx(
                    db, uk, self.endpoint_id, build_payload(record),
                    priority=PRIORITY_REALTIME, origin=ORIGIN_REALTIME,
                    audio_file=record.get("audio_file") or "",
                    raw_speakers_json=raw_spk_json, raw_speakers_trusted=raw_trusted,
                )
                return False
            pos = ledger.stat().st_size if ledger.exists() else 0
            rec_to_write = dict(record)
            rec_to_write["_push_url_key"] = uk
            rec_to_write["_raw_speakers_trusted"] = raw_trusted
            db.execute("INSERT INTO writing VALUES (1,?,?,?)",
                       (str(ledger.relative_to(self.root)), pos, json.dumps(rec_to_write, ensure_ascii=False)))
        self.recover()
        return True

    def _finish_write(self, db):
        """M2/Q6：按断点记录自身的 endpoint_id、push_url_key 与 _raw_speakers_trusted 恢复。"""
        pending = db.execute("SELECT * FROM writing").fetchone()
        if pending:
            record = json.loads(pending["record"])
            rec_ep = record.get("endpoint_id") or self.endpoint_id
            uk = record.pop("_push_url_key", self.url_key if rec_ep == self.endpoint_id else "")
            explicit_trusted = record.pop("_raw_speakers_trusted", None)
            if explicit_trusted is False:
                # Q6：保留显式不可信标记落入台账，防止后续 _recover_raw_speakers_from_ledger 误信任已过滤句段
                record["_raw_speakers_trusted"] = False
            append_ledger(self.root / pending["ledger"], record, offset=pending["pos"])
            db.execute("INSERT OR IGNORE INTO points(endpoint_id, replay_namespace) VALUES (?,?)",
                       (rec_ep, uuid4().hex))
            raw_spks = _extract_raw_speakers(record.get("utterances"))
            raw_spk_json = json.dumps(raw_spks, ensure_ascii=False)
            raw_trusted = False if explicit_trusted is False else has_trusted_raw_speakers(raw_spks)
            payload = build_payload(record)
            # 检查 send_after_ms 明确跳过情况：只有真正持久化或同号同稿已存在或因下限被跳过时才清理断点
            after_row = db.execute("SELECT send_after_ms FROM points WHERE endpoint_id=?", (rec_ep,)).fetchone()
            below_floor = (after_row is not None and after_row[0] is not None
                           and type(payload.get("start_ms")) is int and payload["start_ms"] < after_row[0])
            ok = self._upsert_item_in_tx(
                db, uk, rec_ep, payload,
                priority=PRIORITY_REALTIME, origin=ORIGIN_REALTIME,
                audio_file=record.get("audio_file") or "",
                raw_speakers_json=raw_spk_json, raw_speakers_trusted=raw_trusted,
            )
            if ok or below_floor:
                db.execute("DELETE FROM writing")
            else:
                # 仅当目标表已存在同号记录（如 pending_review/failed/conflict）时才允许结束断点
                exists = db.execute(
                    "SELECT 1 FROM items WHERE push_url_key=? AND endpoint_id=? AND external_uid=?",
                    (uk, rec_ep, payload["external_uid"]),
                ).fetchone()
                if exists is not None:
                    db.execute("DELETE FROM writing")

    def recover(self):
        with self._db(write=True) as db:
            self._finish_write(db)

    @staticmethod
    def _item(row):
        if row is not None:
            item = dict(row)
            if item.get("payload"):
                item["payload"] = json.loads(item["payload"])
            return item

    def item(self, external_uid, url_key=None):
        with self._db() as db:
            uk = self._resolve_target_key_in_tx(db, self._effective_key(url_key))
            row = db.execute(
                "SELECT * FROM items WHERE push_url_key=? AND endpoint_id=? AND external_uid=?",
                (uk, self.endpoint_id, external_uid),
            ).fetchone()
            return self._item(row)

    def pending_in_order(self, url_key=None):
        with self._db() as db:
            uk = self._resolve_target_key_in_tx(db, self._effective_key(url_key))
            rows = db.execute(
                "SELECT * FROM items WHERE push_url_key=? AND endpoint_id=? AND status='pending' ORDER BY priority ASC, seq ASC",
                (uk, self.endpoint_id),
            )
            return [self._item(r) for r in rows]

    def pending_count(self, url_key=None):
        with self._db() as db:
            uk = self._resolve_target_key_in_tx(db, self._effective_key(url_key))
            return db.execute(
                "SELECT COUNT(*) FROM items WHERE push_url_key=? AND endpoint_id=? AND status='pending'",
                (uk, self.endpoint_id),
            ).fetchone()[0]

    def combined_pending_count(self, url_key=None):
        return self.pending_count(url_key=url_key)

    def _resolve_target_key_in_tx(self, db, explicit_uk):
        """S3/M4：统一唯一目标解析器——仅 1 个已绑定非空目标时直绑该目标，多目标一律拒绝歧义。"""
        if explicit_uk:
            return explicit_uk
        bound = db.execute(
            "SELECT DISTINCT push_url_key FROM items WHERE endpoint_id=? AND push_url_key!=''",
            (self.endpoint_id,),
        ).fetchall()
        if len(bound) == 1:
            return bound[0][0]
        if len(bound) > 1:
            raise ValueError("该接入点存在多个推送目标 URL，请显式指定 push_url")
        return ""

    def has_realtime_pending(self, url_key=None):
        """S5/M10/M6/N8：抢占判定与实时领取使用 100% 相同的可领取谓词。"""
        now = time.time()
        with self._db() as db:
            if _has_legacy_halt_in_tx(db, self.endpoint_id):
                return False
            uk = self._resolve_target_key_in_tx(db, self._effective_key(url_key))
            return db.execute("""
                SELECT 1 FROM items i
                JOIN points p ON p.endpoint_id = i.endpoint_id
                LEFT JOIN target_state ts
                  ON ts.push_url_key = i.push_url_key AND ts.endpoint_id = i.endpoint_id
                WHERE i.push_url_key=? AND i.endpoint_id=? AND i.status='pending'
                  AND i.priority=? AND NOT p.halted AND COALESCE(ts.halted, 0)=0
                  AND COALESCE(ts.backoff_until, 0)<=?
                  AND i.next_retry_at<=? AND i.lease_until<=? LIMIT 1
            """, (uk, self.endpoint_id, PRIORITY_REALTIME, now, now, now)).fetchone() is not None

    def next_sendable(self, url_key=None, max_priority=None):
        now = time.time()
        with self._db() as db:
            if _has_legacy_halt_in_tx(db, self.endpoint_id):
                return None
            uk = self._resolve_target_key_in_tx(db, self._effective_key(url_key))
            sql = """
                SELECT i.* FROM items i
                JOIN points p ON p.endpoint_id = i.endpoint_id
                LEFT JOIN target_state ts
                  ON ts.push_url_key = i.push_url_key AND ts.endpoint_id = i.endpoint_id
                WHERE i.push_url_key=? AND i.endpoint_id=? AND i.status='pending'
                  AND NOT p.halted AND COALESCE(ts.halted, 0)=0
                  AND COALESCE(ts.backoff_until, 0)<=?
                  AND i.next_retry_at<=? AND i.lease_until<=?
            """
            params = [uk, self.endpoint_id, now, now, now]
            if max_priority is not None:
                sql += " AND i.priority<=?"
                params.append(int(max_priority))
            sql += " ORDER BY i.priority ASC, i.seq ASC LIMIT 1"
            return self._item(db.execute(sql, params).fetchone())

    def claim_next_sendable(self, url_key=None, max_priority=None, lease_ttl=_LEASE_TTL_SEC):
        """S5/Q2/Q4/K4：在 BEGIN IMMEDIATE 内统一解析目标、检查 legacy_halted、采样 now 并领取排他租约。"""
        with self._db(write=True) as db:
            now = time.time()
            lease_until = now + max(1.0, float(lease_ttl))
            uk = self._resolve_target_key_in_tx(db, self._effective_key(url_key))
            if _has_legacy_halt_in_tx(db, self.endpoint_id):
                return None
            sql = """
                SELECT i.* FROM items i
                JOIN points p ON p.endpoint_id = i.endpoint_id
                LEFT JOIN target_state ts
                  ON ts.push_url_key = i.push_url_key AND ts.endpoint_id = i.endpoint_id
                WHERE i.push_url_key=? AND i.endpoint_id=? AND i.status='pending'
                  AND NOT p.halted AND COALESCE(ts.halted, 0)=0
                  AND COALESCE(ts.backoff_until, 0)<=?
                  AND i.next_retry_at<=? AND i.lease_until<=?
            """
            params = [uk, self.endpoint_id, now, now, now]
            if max_priority is not None:
                sql += " AND i.priority<=?"
                params.append(int(max_priority))
            sql += " ORDER BY i.priority ASC, i.seq ASC LIMIT 1"
            row = db.execute(sql, params).fetchone()
            if row is None:
                return None
            new_ver = int(row["lease_version"] or 0) + 1
            cur = db.execute("""
                UPDATE items SET lease_owner=?, lease_until=?, lease_version=?
                WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
                  AND status='pending' AND lease_until<=?
            """, (self.owner, lease_until, new_ver, uk, self.endpoint_id, row["external_uid"], now))
            if not cur.rowcount:
                return None
            item = self._item(row)
            item["lease_owner"] = self.owner
            item["lease_until"] = lease_until
            item["lease_version"] = new_ver
            return item

    def renew_item_lease(self, url_key, external_uid, lease_version, lease_ttl=_LEASE_TTL_SEC):
        """Q1/Q2/S5：降级二次发送前条件续租（取得写锁后采样 now，失租或未决暂停立即返回 False）。"""
        with self._db(write=True) as db:
            now = time.time()
            if _has_legacy_halt_in_tx(db, self.endpoint_id):
                return False
            new_until = now + max(1.0, float(lease_ttl))
            ok = db.execute("""
                SELECT 1 FROM items i
                JOIN points p ON p.endpoint_id = i.endpoint_id
                LEFT JOIN target_state ts
                  ON ts.push_url_key = i.push_url_key AND ts.endpoint_id = i.endpoint_id
                WHERE i.push_url_key=? AND i.endpoint_id=? AND i.external_uid=?
                  AND i.status='pending' AND i.lease_owner=? AND i.lease_version=?
                  AND i.lease_until>?
                  AND NOT p.halted AND COALESCE(ts.halted, 0)=0
                  AND COALESCE(ts.backoff_until, 0)<=?
            """, (url_key, self.endpoint_id, external_uid, self.owner, int(lease_version), now, now)).fetchone()
            if ok is None:
                return False
            cur = db.execute("""
                UPDATE items SET lease_until=?
                WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
                  AND status='pending' AND lease_owner=? AND lease_version=? AND lease_until>?
            """, (new_until, url_key, self.endpoint_id, external_uid, self.owner, int(lease_version), now))
            return bool(cur.rowcount)

    def verify_item_lease(self, url_key, external_uid, lease_version,
                          check_realtime_preempt=False, lease_ttl=_LEASE_TTL_SEC,
                          expected_audio_key="", expected_intervals_sha256=""):
        """S2/S5/U9/M7/N9：取得 BEGIN IMMEDIATE 写锁后采样 now，原子校验租约/暂停/冷却/抢占/音频证据并条件续租。"""
        with self._db(write=True) as db:
            now = time.time()
            if _has_legacy_halt_in_tx(db, self.endpoint_id):
                return False
            # U9：待发正文携带样片时，在同一写锁内复核对应 audio_evidence 仍为 trusted 且摘要未变
            if expected_audio_key:
                ev_state, ev_ish, _ = _check_audio_evidence_in_tx(
                    db, self.endpoint_id, expected_audio_key, external_uid,
                )
                if ev_state != "trusted" or (expected_intervals_sha256 and ev_ish != expected_intervals_sha256):
                    return False
            new_until = now + max(1.0, float(lease_ttl))
            sql = """
                SELECT 1 FROM items i
                JOIN points p ON p.endpoint_id = i.endpoint_id
                LEFT JOIN target_state ts
                  ON ts.push_url_key = i.push_url_key AND ts.endpoint_id = i.endpoint_id
                WHERE i.push_url_key=? AND i.endpoint_id=? AND i.external_uid=?
                  AND i.status='pending' AND i.lease_owner=? AND i.lease_version=?
                  AND i.lease_until>?
                  AND NOT p.halted AND COALESCE(ts.halted, 0)=0
                  AND COALESCE(ts.backoff_until, 0)<=?
            """
            params = [url_key, self.endpoint_id, external_uid, self.owner, int(lease_version), now, now]
            if check_realtime_preempt:
                sql += """
                  AND NOT EXISTS (
                      SELECT 1 FROM items r
                      WHERE r.push_url_key=i.push_url_key AND r.endpoint_id=i.endpoint_id
                        AND r.status='pending' AND r.priority=?
                        AND r.next_retry_at<=? AND r.lease_until<=?
                  )
                """
                params.extend([PRIORITY_REALTIME, now, now])
            if db.execute(sql, params).fetchone() is None:
                return False
            cur = db.execute("""
                UPDATE items SET lease_until=?
                WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
                  AND status='pending' AND lease_owner=? AND lease_version=? AND lease_until>?
            """, (new_until, url_key, self.endpoint_id, external_uid, self.owner, int(lease_version), now))
            return bool(cur.rowcount)

    def release_item_lease(self, url_key, external_uid, lease_version, delay_sec=None):
        """Q2/Q3：释放租约强制在写锁内校验 status='pending' AND lease_owner=? AND lease_version=? AND lease_until > now。"""
        with self._db(write=True) as db:
            now = time.time()
            if delay_sec is not None:
                return bool(db.execute("""
                    UPDATE items SET lease_owner='', lease_until=0, next_retry_at=?
                    WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
                      AND status='pending' AND lease_owner=? AND lease_version=? AND lease_until>?
                """, (now + max(0.05, float(delay_sec)), url_key, self.endpoint_id, external_uid,
                      self.owner, int(lease_version), now)).rowcount)
            return bool(db.execute("""
                UPDATE items SET lease_owner='', lease_until=0
                WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
                  AND status='pending' AND lease_owner=? AND lease_version=? AND lease_until>?
            """, (url_key, self.endpoint_id, external_uid, self.owner, int(lease_version), now)).rowcount)

    def set_target_halted_atomic(self, url_key, external_uid, lease_version, source="items"):
        """Q2/M6/M7：在 BEGIN IMMEDIATE 写锁内采样 now 并核验未过期租约后才暂停当前目标。"""
        tbl = "sample_backfill" if source == "sample_backfill" else "items"
        with self._db(write=True) as db:
            now = time.time()
            cur = db.execute(
                "UPDATE " + tbl + " SET lease_owner='', lease_until=0 "
                "WHERE push_url_key=? AND endpoint_id=? AND external_uid=? "
                "AND status='pending' AND lease_owner=? AND lease_version=? AND lease_until>?",
                (url_key, self.endpoint_id, external_uid, self.owner, int(lease_version), now),
            )
            if not cur.rowcount:
                return False
            db.execute("""
                INSERT INTO target_state(push_url_key, endpoint_id, halted, backoff_until)
                VALUES (?,?,1,0)
                ON CONFLICT(push_url_key, endpoint_id) DO UPDATE SET halted=1
            """, (url_key, self.endpoint_id))
            return True

    def set_target_backoff_atomic(self, url_key, external_uid, lease_version, delay_sec, source="items"):
        """Q2/N8/M7：在 BEGIN IMMEDIATE 写锁内采样 now 并核验未过期租约后才写入冷却期限。"""
        tbl = "sample_backfill" if source == "sample_backfill" else "items"
        with self._db(write=True) as db:
            now = time.time()
            until = now + max(0.05, float(delay_sec))
            cur = db.execute(
                "UPDATE " + tbl + " SET lease_owner='', lease_until=0 "
                "WHERE push_url_key=? AND endpoint_id=? AND external_uid=? "
                "AND status='pending' AND lease_owner=? AND lease_version=? AND lease_until>?",
                (url_key, self.endpoint_id, external_uid, self.owner, int(lease_version), now),
            )
            if not cur.rowcount:
                return False
            db.execute("""
                INSERT INTO target_state(push_url_key, endpoint_id, halted, backoff_until)
                VALUES (?,?,0,?)
                ON CONFLICT(push_url_key, endpoint_id) DO UPDATE SET
                    backoff_until=MAX(target_state.backoff_until, excluded.backoff_until)
            """, (url_key, self.endpoint_id, until))
            return True

    def mark_downgraded_plain(self, url_key, external_uid, lease_version):
        with self._db(write=True) as db:
            now = time.time()
            changed = bool(db.execute("""
                UPDATE items SET downgraded_plain=1
                WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
                  AND status='pending' AND lease_owner=? AND lease_version=? AND lease_until>?
            """, (url_key, self.endpoint_id, external_uid, self.owner, int(lease_version), now)).rowcount)
            if changed:
                db.execute(
                    "DELETE FROM sample_staging WHERE push_url_key=? AND endpoint_id=? AND external_uid=?",
                    (url_key, self.endpoint_id, external_uid),
                )
            return changed

    def ack(self, external_uid, url_key=None, lease_version=None, require_owner=True):
        """Q2/Q3/M4：写锁内采样 now；传 lease_version 时一律强制校验 owner + version + lease_until > now。"""
        with self._db(write=True) as db:
            now = time.time()
            uk = self._resolve_target_key_in_tx(db, self._effective_key(url_key))
            if lease_version is not None:
                cond = (
                    "push_url_key=? AND endpoint_id=? AND external_uid=? AND status='pending' "
                    "AND lease_owner=? AND lease_version=? AND lease_until>?"
                )
                params = [uk, self.endpoint_id, external_uid, self.owner, int(lease_version), now]
            else:
                cond = (
                    "push_url_key=? AND endpoint_id=? AND external_uid=? "
                    "AND status IN ('pending', 'pending_review') AND lease_until<=?"
                )
                params = [uk, self.endpoint_id, external_uid, now]
            changed = bool(db.execute(
                "UPDATE items SET status='acked', payload=NULL, raw_speakers='', raw_speakers_trusted=0, "
                "reason='', lease_owner='', lease_until=0 WHERE " + cond,
                params,
            ).rowcount)
            if changed:
                db.execute(
                    "DELETE FROM sample_staging WHERE push_url_key=? AND endpoint_id=? AND external_uid=?",
                    (uk, self.endpoint_id, external_uid),
                )
                db.execute(
                    "DELETE FROM receipt_failures WHERE push_url_key=? AND endpoint_id=? AND kind='text' AND external_uid=?",
                    (uk, self.endpoint_id, external_uid),
                )
            return changed

    def _terminal_item_in_tx(self, db, url_key, external_uid, status, reason,
                             lease_version=None, require_owner=True, now=None):
        now_f = time.time() if now is None else float(now)
        if lease_version is not None:
            cond = (
                "push_url_key=? AND endpoint_id=? AND external_uid=? AND status='pending' "
                "AND lease_owner=? AND lease_version=? AND lease_until>?"
            )
            params = [status, reason, url_key, self.endpoint_id, external_uid,
                      self.owner, int(lease_version), now_f]
        else:
            cond = "push_url_key=? AND endpoint_id=? AND external_uid=? AND status='pending' AND lease_until<=?"
            params = [status, reason, url_key, self.endpoint_id, external_uid, now_f]
        changed = bool(db.execute(
            "UPDATE items SET status=?, reason=?, lease_owner='', lease_until=0 WHERE " + cond,
            params,
        ).rowcount)
        if changed:
            db.execute(
                "DELETE FROM sample_staging WHERE push_url_key=? AND endpoint_id=? AND external_uid=?",
                (url_key, self.endpoint_id, external_uid),
            )
            db.execute(
                "DELETE FROM receipt_failures WHERE push_url_key=? AND endpoint_id=? AND kind='text' AND external_uid=?",
                (url_key, self.endpoint_id, external_uid),
            )
        return changed

    def mark_pending_review(self, external_uid, reason, url_key=None,
                            lease_version=None, require_owner=True):
        with self._db(write=True) as db:
            now = time.time()
            uk = self._resolve_target_key_in_tx(db, self._effective_key(url_key))
            return self._terminal_item_in_tx(
                db, uk, external_uid, "pending_review", reason,
                lease_version=lease_version, require_owner=True, now=now,
            )

    def mark_failed(self, external_uid, reason, url_key=None,
                    lease_version=None, require_owner=True):
        with self._db(write=True) as db:
            now = time.time()
            uk = self._resolve_target_key_in_tx(db, self._effective_key(url_key))
            return self._terminal_item_in_tx(
                db, uk, external_uid, "failed", reason,
                lease_version=lease_version, require_owner=True, now=now,
            )

    def record_item_receipt_failure_atomic(self, url_key, external_uid, lease_version,
                                           max_attempts=_MAX_MALFORMED_RECEIPT_ATTEMPTS):
        """Q2/K5/M7/L2/L3：写锁内采样 now 并强制 lease_until > now，原子提交计数与退避。"""
        with self._db(write=True) as db:
            now = time.time()
            now_int = int(now)
            ok = db.execute("""
                SELECT 1 FROM items
                WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
                  AND status='pending' AND lease_owner=? AND lease_version=? AND lease_until>?
            """, (url_key, self.endpoint_id, external_uid, self.owner, int(lease_version), now)).fetchone()
            if ok is None:
                return 0, False, 0.0
            row = db.execute("""
                SELECT attempts FROM receipt_failures
                WHERE push_url_key=? AND endpoint_id=? AND kind='text' AND external_uid=?
            """, (url_key, self.endpoint_id, external_uid)).fetchone()
            attempts = (row["attempts"] if row else 0) + 1
            if attempts >= max_attempts:
                self._terminal_item_in_tx(
                    db, url_key, external_uid, "pending_review", "连续异常回执待核",
                    lease_version=lease_version, require_owner=True, now=now,
                )
                return attempts, True, 0.0
            delay = min(_MAX_BACKOFF_SEC, 2.0 * (2 ** min(attempts - 1, 5)))
            db.execute("""
                INSERT INTO receipt_failures(push_url_key, endpoint_id, kind, external_uid, attempts, updated_at)
                VALUES (?,?, 'text', ?, ?, ?)
                ON CONFLICT(push_url_key, endpoint_id, kind, external_uid) DO UPDATE SET
                    attempts=excluded.attempts, updated_at=excluded.updated_at
            """, (url_key, self.endpoint_id, external_uid, attempts, now_int))
            db.execute("""
                UPDATE items SET next_retry_at=?, lease_owner='', lease_until=0
                WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
                  AND status='pending' AND lease_owner=? AND lease_version=? AND lease_until>?
            """, (now + delay, url_key, self.endpoint_id, external_uid, self.owner, int(lease_version), now))
            return attempts, False, delay

    def commit_ack_atomic(self, url_key, external_uid, uploaded_samples=None, server_counts=None,
                          expected_speakers=None, samples_stored=None,
                          lease_version=None, require_owner=True):
        """Q2/Q3/K4/K10：写锁内采样 now；有 lease_version 一律强制校验 owner + version + lease_until > now。"""
        with self._db(write=True) as db:
            now_f = time.time()
            now = int(now_f)
            if lease_version is not None:
                cond = (
                    "push_url_key=? AND endpoint_id=? AND external_uid=? AND status='pending' "
                    "AND lease_owner=? AND lease_version=? AND lease_until>?"
                )
                params = [url_key, self.endpoint_id, external_uid, self.owner, int(lease_version), now_f]
            else:
                cond = "push_url_key=? AND endpoint_id=? AND external_uid=? AND status='pending' AND lease_until<=?"
                params = [url_key, self.endpoint_id, external_uid, now_f]
            changed = bool(db.execute(
                "UPDATE items SET status='acked', payload=NULL, raw_speakers='', raw_speakers_trusted=0, "
                "reason='', lease_owner='', lease_until=0 WHERE " + cond,
                params,
            ).rowcount)
            if not changed:
                return False, set()
            db.execute(
                "DELETE FROM sample_staging WHERE push_url_key=? AND endpoint_id=? AND external_uid=?",
                (url_key, self.endpoint_id, external_uid),
            )
            db.execute(
                "DELETE FROM receipt_failures WHERE push_url_key=? AND endpoint_id=? AND kind='text' AND external_uid=?",
                (url_key, self.endpoint_id, external_uid),
            )
            reset_speakers, _ = _apply_sample_updates_in_tx(
                db, url_key, self.endpoint_id, uploaded_samples, server_counts,
                expected_speakers, samples_stored, now,
            )
            return True, reset_speakers

    def stage_and_get_sample(self, url_key, external_uid, speaker_id, clip_window,
                             audio_bytes, duration_ms, quote_text, occurred_at,
                             validator_version=SAMPLE_VALIDATOR_VERSION,
                             intervals_sha256="",
                             source=None, lease_version=None, require_owner=True):
        """S8/Q2/Q3：写锁内采样 now；绑定 intervals_sha256 与 clip_window，证据或窗口不匹配即替换旧暂存。"""
        sha = hashlib.sha256(audio_bytes).hexdigest()
        ish = intervals_sha256 or ""
        try:
            with self._db(write=True) as db:
                now = time.time()
                if lease_version is not None:
                    tbl = "sample_backfill" if source == "sample_backfill" else "items"
                    ok = db.execute(
                        "SELECT 1 FROM " + tbl +
                        " WHERE push_url_key=? AND endpoint_id=? AND external_uid=? "
                        "AND status='pending' AND lease_owner=? AND lease_version=? AND lease_until>?",
                        (url_key, self.endpoint_id, external_uid, self.owner, int(lease_version), now),
                    ).fetchone()
                    if ok is None:
                        return None
                else:
                    # 无版本兼容调用仅允许落向存在且未持租的 pending 任务（绝不写终态！）
                    ok_it = db.execute(
                        "SELECT 1 FROM items WHERE push_url_key=? AND endpoint_id=? AND external_uid=? "
                        "AND status='pending' AND lease_until<=?",
                        (url_key, self.endpoint_id, external_uid, now),
                    ).fetchone()
                    ok_sb = db.execute(
                        "SELECT 1 FROM sample_backfill WHERE push_url_key=? AND endpoint_id=? AND external_uid=? "
                        "AND status='pending' AND lease_until<=?",
                        (url_key, self.endpoint_id, external_uid, now),
                    ).fetchone()
                    if ok_it is None and ok_sb is None:
                        return None

                existing = db.execute("""
                    SELECT validator_version, intervals_sha256, clip_window FROM sample_staging
                    WHERE push_url_key=? AND endpoint_id=? AND external_uid=? AND speaker_id=?
                """, (url_key, self.endpoint_id, external_uid, speaker_id)).fetchone()
                if existing is not None:
                    stale_ver = int(existing["validator_version"] or 0) < int(validator_version)
                    stale_ish = bool(ish) and (existing["intervals_sha256"] or "") != ish
                    stale_win = (existing["clip_window"] or "") != clip_window
                    if stale_ver or stale_ish or stale_win:
                        db.execute("""
                            DELETE FROM sample_staging
                            WHERE push_url_key=? AND endpoint_id=? AND external_uid=? AND speaker_id=?
                        """, (url_key, self.endpoint_id, external_uid, speaker_id))

                db.execute("""
                    INSERT OR IGNORE INTO sample_staging(
                        push_url_key, endpoint_id, external_uid, speaker_id, clip_window,
                        sample_sha256, duration_ms, audio_bytes, quote_text, occurred_at,
                        validator_version, intervals_sha256
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
                """, (url_key, self.endpoint_id, external_uid, speaker_id, clip_window,
                      sha, int(duration_ms), sqlite3.Binary(audio_bytes), quote_text, occurred_at,
                      int(validator_version), ish))
                row = db.execute("""
                    SELECT clip_window, sample_sha256, duration_ms, audio_bytes,
                           quote_text, occurred_at, validator_version, intervals_sha256
                    FROM sample_staging
                    WHERE push_url_key=? AND endpoint_id=? AND external_uid=? AND speaker_id=?
                """, (url_key, self.endpoint_id, external_uid, speaker_id)).fetchone()
                if row is None:
                    return None
                return {
                    "clip_window": row["clip_window"],
                    "sample_sha256": row["sample_sha256"],
                    "duration_ms": row["duration_ms"],
                    "audio_bytes": bytes(row["audio_bytes"]),
                    "quote_text": row["quote_text"],
                    "occurred_at": row["occurred_at"],
                    "validator_version": int(row["validator_version"] or 0),
                    "intervals_sha256": row["intervals_sha256"] or "",
                }
        except (sqlite3.Error, OSError) as e:
            log.warning("声纹样片暂存失败（%s），降级放弃本次样片", type(e).__name__)
            return None

    def stage_sample(self, url_key, external_uid, speaker_id, clip_window,
                     audio_bytes, duration_ms, quote_text, occurred_at,
                     validator_version=SAMPLE_VALIDATOR_VERSION, intervals_sha256=""):
        return self.stage_and_get_sample(
            url_key, external_uid, speaker_id, clip_window,
            audio_bytes, duration_ms, quote_text, occurred_at,
            validator_version=validator_version, intervals_sha256=intervals_sha256,
        )

    def load_staged_samples(self, url_key, external_uid):
        with self._db() as db:
            rows = db.execute("""
                SELECT speaker_id, clip_window, sample_sha256, duration_ms,
                       audio_bytes, quote_text, occurred_at, validator_version, intervals_sha256
                FROM sample_staging
                WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
            """, (url_key, self.endpoint_id, external_uid)).fetchall()
        return {
            r["speaker_id"]: {
                "clip_window": r["clip_window"],
                "sample_sha256": r["sample_sha256"],
                "duration_ms": r["duration_ms"],
                "audio_bytes": bytes(r["audio_bytes"]),
                "quote_text": r["quote_text"],
                "occurred_at": r["occurred_at"],
                "validator_version": int(r["validator_version"] or 0),
                "intervals_sha256": r["intervals_sha256"] or "",
            }
            for r in rows
        }

    def get_backfill_progress(self, url_key, rel_path):
        with self._db() as db:
            row = db.execute(
                "SELECT * FROM backfill_progress WHERE push_url_key=? AND endpoint_id=? AND rel_path=?",
                (url_key, self.endpoint_id, rel_path),
            ).fetchone()
            return dict(row) if row is not None else None

    def set_backfill_progress(self, url_key, rel_path, file_ino, file_dev, file_size,
                              file_mtime_ns, file_ctime_ns, byte_offset, prefix_sig,
                              line_count, enqueued_count):
        now = int(time.time())
        with self._db(write=True) as db:
            db.execute("""
                INSERT INTO backfill_progress(
                    push_url_key, endpoint_id, rel_path, file_ino, file_dev, file_size,
                    file_mtime_ns, file_ctime_ns, byte_offset, prefix_sig,
                    line_count, enqueued_count, updated_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(push_url_key, endpoint_id, rel_path) DO UPDATE SET
                    file_ino=excluded.file_ino, file_dev=excluded.file_dev,
                    file_size=excluded.file_size, file_mtime_ns=excluded.file_mtime_ns,
                    file_ctime_ns=excluded.file_ctime_ns, byte_offset=excluded.byte_offset,
                    prefix_sig=excluded.prefix_sig, line_count=excluded.line_count,
                    enqueued_count=excluded.enqueued_count, updated_at=excluded.updated_at
            """, (url_key, self.endpoint_id, rel_path, int(file_ino), int(file_dev),
                  int(file_size), int(file_mtime_ns), int(file_ctime_ns),
                  int(byte_offset), prefix_sig, int(line_count), int(enqueued_count), now))

    def speaker_sample_counts(self, url_key, speakers=None):
        if not url_key:
            return {}
        with self._db() as db:
            if speakers is None:
                rows = db.execute("""
                    SELECT speaker_id, server_count, local_count, effective_count
                    FROM speaker_sample_state WHERE push_url_key=? AND endpoint_id=?
                """, (url_key, self.endpoint_id)).fetchall()
                return {
                    r["speaker_id"]: (
                        r["effective_count"] if r["effective_count"] > 0
                        else (r["server_count"] if r["server_count"] is not None else r["local_count"])
                    )
                    for r in rows
                }
            out = {}
            for spk in speakers:
                row = db.execute("""
                    SELECT server_count, local_count, effective_count
                    FROM speaker_sample_state WHERE push_url_key=? AND endpoint_id=? AND speaker_id=?
                """, (url_key, self.endpoint_id, spk)).fetchone()
                out[spk] = 0 if row is None else (
                    row["effective_count"] if row["effective_count"] > 0
                    else (row["server_count"] if row["server_count"] is not None else row["local_count"])
                )
            return out

    def speakers_needing_samples(self, url_key, speaker_ids):
        counts = self.speaker_sample_counts(url_key, speaker_ids)
        return {spk for spk in speaker_ids if counts.get(spk, 0) < MAX_SAMPLES_PER_SPEAKER}

    def sample_reset_epoch(self, url_key):
        """S9：返回该目标权威库存下降重置的共享单调递增代数。"""
        if not url_key:
            return 0
        with self._db() as db:
            row = db.execute(
                "SELECT sample_reset_epoch FROM target_state WHERE push_url_key=? AND endpoint_id=?",
                (url_key, self.endpoint_id),
            ).fetchone()
            return int(row[0]) if row is not None and row[0] is not None else 0

    def acked_watermark_for_uids(self, url_key, uids):
        """T6：按台账实际引用的带音频 UID 集合查询已 ACK 水位（不要求队列行自身带 audio_file）。"""
        if not url_key or not uids:
            return (0, 0)
        total = 0
        max_seq = 0
        with self._db() as db:
            for i in range(0, len(uids), _UID_LOOKUP_BATCH):
                chunk = uids[i:i + _UID_LOOKUP_BATCH]
                ph = ",".join("?" for _ in chunk)
                row = db.execute(
                    "SELECT COUNT(*), COALESCE(MAX(seq), 0) FROM items "
                    "WHERE push_url_key=? AND endpoint_id=? AND status='acked' AND external_uid IN (" + ph + ")",
                    [url_key, self.endpoint_id, *chunk],
                ).fetchone()
                total += int(row[0])
                if int(row[1]) > max_seq:
                    max_seq = int(row[1])
        return (total, max_seq)

    def record_audio_evidence_batch(self, entries):
        """S6/S7/T7：批量写入规范 (audio_key, external_uid) 说话人区间摘要。"""
        if not entries:
            return
        with self._db(write=True) as db:
            for audio_key, uid, raw_spk_json, raw_trusted in entries:
                _record_audio_evidence_in_tx(
                    db, self.endpoint_id, audio_key, uid, raw_spk_json, raw_trusted,
                )

    def check_audio_evidence_batch(self, pairs):
        """批量查询 {(audio_key, external_uid): (state, intervals_sha256, raw_speakers_json)}。"""
        if not pairs:
            return {}
        out = {}
        with self._db() as db:
            for ak, uid in pairs:
                out[(ak, uid)] = _check_audio_evidence_in_tx(db, self.endpoint_id, ak, uid)
        return out

    def check_audio_evidence(self, audio_file, external_uid):
        ak = normalize_audio_key(audio_file, self.root) if audio_file else ""
        if not ak or not external_uid:
            return "none", "", ""
        with self._db() as db:
            return _check_audio_evidence_in_tx(db, self.endpoint_id, ak, external_uid)

    def sample_acked_watermark(self, url_key):
        """Q8/R4：轻量索引摘要，仅追踪有音频的已 ACK 记录，跨进程感知外部 ACK 且不因无音频 ACK 失效。"""
        if not url_key:
            return (0, 0)
        with self._db() as db:
            row = db.execute("""
                SELECT COUNT(*), COALESCE(MAX(seq), 0)
                FROM items
                WHERE push_url_key=? AND endpoint_id=? AND status='acked' AND audio_file!=''
            """, (url_key, self.endpoint_id)).fetchone()
            return (int(row[0]), int(row[1]))

    def delivered_fingerprints_for_uids(self, url_key, uids):
        """K11：单一权威来源——仅从当前 (url_key, endpoint_id) 的 items WHERE status='acked' 读取指纹。"""
        if not url_key or not uids:
            return {}
        out = {}
        with self._db() as db:
            for i in range(0, len(uids), _UID_LOOKUP_BATCH):
                chunk = uids[i:i + _UID_LOOKUP_BATCH]
                ph = ",".join("?" for _ in chunk)
                rows = db.execute(
                    "SELECT external_uid, fingerprint FROM items "
                    "WHERE push_url_key=? AND endpoint_id=? AND status='acked' AND external_uid IN (" + ph + ")",
                    [url_key, self.endpoint_id, *chunk],
                ).fetchall()
                for uid, fp in rows:
                    out[uid] = fp or ""
        return out

    def existing_sample_candidates_for_uids(self, url_key, uids):
        if not url_key or not uids:
            return set(), set()
        uploaded = set()
        tracked = set()
        with self._db() as db:
            for i in range(0, len(uids), _UID_LOOKUP_BATCH):
                chunk = uids[i:i + _UID_LOOKUP_BATCH]
                ph = ",".join("?" for _ in chunk)
                for spk, uid in db.execute(
                    "SELECT speaker_id, external_uid FROM speaker_sample_uploads "
                    "WHERE push_url_key=? AND endpoint_id=? AND external_uid IN (" + ph + ")",
                    [url_key, self.endpoint_id, *chunk],
                ).fetchall():
                    uploaded.add((spk, uid))
                for spk, uid in db.execute(
                    "SELECT speaker_id, external_uid FROM sample_backfill_speakers "
                    "WHERE push_url_key=? AND endpoint_id=? AND external_uid IN (" + ph + ")",
                    [url_key, self.endpoint_id, *chunk],
                ).fetchall():
                    tracked.add((spk, uid))
        return uploaded, tracked

    def active_sample_candidate_counts(self, url_key, has_ffmpeg=True):
        """K9：缺 ffmpeg 时释放 needs_ffmpeg=1 的旧候选活跃名额，让可直读短片立刻进入。"""
        if not url_key:
            return {}
        now_int = int(time.time())
        with self._db() as db:
            sql = """
                SELECT sbs.speaker_id, COUNT(*)
                FROM sample_backfill_speakers sbs
                JOIN sample_backfill sb
                  ON sb.push_url_key=sbs.push_url_key
                 AND sb.endpoint_id=sbs.endpoint_id
                 AND sb.external_uid=sbs.external_uid
                WHERE sbs.push_url_key=? AND sbs.endpoint_id=?
                  AND sbs.status='pending' AND sb.status='pending'
                  AND sbs.next_retry_at<=?
            """
            params = [url_key, self.endpoint_id, now_int + _SAMPLE_DEFER_RETRY_SEC + 5]
            if not has_ffmpeg:
                sql += " AND sb.needs_ffmpeg=0"
            sql += " GROUP BY sbs.speaker_id"
            return {r[0]: r[1] for r in db.execute(sql, params).fetchall()}

    def enqueue_sample_backfill(self, url_key, payload, audio_file, target_speakers,
                                fingerprint="", raw_speakers_json="", needs_ffmpeg=False,
                                expected_intervals_sha256=""):
        """S6/S7/U12/N11/N12：指纹一律现算；入队前在写事务内校验 audio_evidence 未冲突且摘要一致。"""
        if not url_key or not target_speakers or payload.get("endpoint_id") != self.endpoint_id:
            return False
        uid = payload["external_uid"]
        # N12：忽略调用方传入的不可信 fingerprint 参数，一律从实际 payload 计算权威指纹
        computed_fp = _payload_fingerprint(payload)
        safe_audio = _sanitize_local_audio_file(audio_file)
        if not safe_audio:
            return False
        audio_key = normalize_audio_key(safe_audio, self.root)
        data = json.dumps(payload, ensure_ascii=False, sort_keys=True, allow_nan=False)
        now = int(time.time())
        added = False
        with self._db(write=True) as db:
            if audio_key:
                ev_state, ev_ish, ev_raw = _check_audio_evidence_in_tx(db, self.endpoint_id, audio_key, uid)
                if ev_state == "conflict":
                    return False
                # U12：若第二遍扫描实测区间摘要与库内持久证据不一致，立即升级为 conflict 并阻断入队！
                if expected_intervals_sha256 and ev_state == "trusted" and ev_ish and ev_ish != expected_intervals_sha256:
                    _record_audio_evidence_in_tx(
                        db, self.endpoint_id, audio_key, uid, raw_speakers_json, False,
                    )
                    return False
                if ev_state == "trusted" and ev_raw:
                    raw_speakers_json = ev_raw
            for spk in target_speakers:
                cur = db.execute("""
                    INSERT OR IGNORE INTO sample_backfill_speakers(
                        push_url_key, endpoint_id, speaker_id, external_uid, status, attempts, next_retry_at, updated_at
                    ) VALUES (?,?,?,?,'pending',0,0,?)
                """, (url_key, self.endpoint_id, spk, uid, now))
                if cur.rowcount:
                    added = True
            if added:
                db.execute("""
                    INSERT INTO sample_backfill(
                        push_url_key, endpoint_id, external_uid, payload, audio_file,
                        fingerprint, raw_speakers, needs_ffmpeg, status
                    ) VALUES (?,?,?,?,?,?,?,?,'pending')
                    ON CONFLICT(push_url_key, endpoint_id, external_uid) DO UPDATE SET
                        payload=COALESCE(sample_backfill.payload, excluded.payload),
                        audio_file=CASE WHEN sample_backfill.audio_file='' THEN excluded.audio_file ELSE sample_backfill.audio_file END,
                        fingerprint=CASE WHEN sample_backfill.fingerprint='' THEN excluded.fingerprint ELSE sample_backfill.fingerprint END,
                        raw_speakers=CASE WHEN sample_backfill.raw_speakers='' THEN excluded.raw_speakers ELSE sample_backfill.raw_speakers END,
                        needs_ffmpeg=excluded.needs_ffmpeg,
                        status='pending'
                """, (url_key, self.endpoint_id, uid, data, safe_audio, computed_fp, raw_speakers_json or "", int(bool(needs_ffmpeg))))
            else:
                _cleanup_sample_backfill_if_terminal_in_tx(db, url_key, self.endpoint_id, uid)
        return added

    def reopen_audio_missing_candidates(self, url_key, archive_root):
        """S11：检查暂缺音频候选，文件放回原位且可读、未满额且证据未冲突时原子重开为 pending。"""
        if not url_key:
            return 0
        with self._db() as db:
            rows = db.execute("""
                SELECT DISTINCT sb.external_uid, sb.audio_file, sbs.speaker_id
                FROM sample_backfill sb
                JOIN sample_backfill_speakers sbs
                  ON sbs.push_url_key=sb.push_url_key
                 AND sbs.endpoint_id=sb.endpoint_id
                 AND sbs.external_uid=sb.external_uid
                WHERE sb.push_url_key=? AND sb.endpoint_id=?
                  AND sbs.status='audio_missing' AND sb.payload IS NOT NULL
            """, (url_key, self.endpoint_id)).fetchall()
        if not rows:
            return 0
        counts = self.speaker_sample_counts(url_key, {r["speaker_id"] for r in rows})
        reopen_pairs = []
        audio_ok_cache = {}
        for r in rows:
            spk = r["speaker_id"]
            if counts.get(spk, 0) >= MAX_SAMPLES_PER_SPEAKER:
                continue
            af = r["audio_file"]
            if af not in audio_ok_cache:
                ap = resolve_safe_audio_path(af, archive_root)
                audio_ok_cache[af] = (ap is not None and is_valid_ogg_file(ap))
            if audio_ok_cache[af]:
                reopen_pairs.append((r["external_uid"], spk, af))
        if not reopen_pairs:
            return 0
        reopened = 0
        now_int = int(time.time())
        with self._db(write=True) as db:
            for uid, spk, af in reopen_pairs:
                ak = normalize_audio_key(af, self.root) if af else ""
                if ak:
                    ev_state, _, _ = _check_audio_evidence_in_tx(db, self.endpoint_id, ak, uid)
                    if ev_state == "conflict":
                        db.execute("""
                            UPDATE sample_backfill_speakers SET status='unavailable', updated_at=?
                            WHERE push_url_key=? AND endpoint_id=? AND speaker_id=? AND external_uid=? AND status='audio_missing'
                        """, (now_int, url_key, self.endpoint_id, spk, uid))
                        _cleanup_sample_backfill_if_terminal_in_tx(db, url_key, self.endpoint_id, uid)
                        continue
                cur = db.execute("""
                    UPDATE sample_backfill_speakers SET status='pending', next_retry_at=0, updated_at=?
                    WHERE push_url_key=? AND endpoint_id=? AND speaker_id=? AND external_uid=? AND status='audio_missing'
                """, (now_int, url_key, self.endpoint_id, spk, uid))
                if cur.rowcount:
                    db.execute("""
                        UPDATE sample_backfill SET status='pending', next_retry_at=0
                        WHERE push_url_key=? AND endpoint_id=? AND external_uid=? AND status IN ('audio_missing', 'done')
                    """, (url_key, self.endpoint_id, uid))
                    reopened += 1
        return reopened

    def claim_next_sample_backfill(self, url_key, has_ffmpeg=True, lease_ttl=_LEASE_TTL_SEC):
        """S5/S7/Q2/K4/M6/N8/N12：BEGIN IMMEDIATE 写锁内采样 now、检查 legacy_halted、证据冲突与三方指纹。"""
        if not url_key:
            return None
        with self._db(write=True) as db:
            now = time.time()
            if _has_legacy_halt_in_tx(db, self.endpoint_id):
                return None
            now_int = int(now)
            lease_until = now + max(1.0, float(lease_ttl))
            sql = """
                SELECT sb.external_uid, sb.payload, sb.audio_file, sb.fingerprint,
                       sb.raw_speakers, sb.needs_ffmpeg, sb.lease_version,
                       i.fingerprint AS acked_fp
                FROM sample_backfill sb
                JOIN points p ON p.endpoint_id = sb.endpoint_id
                LEFT JOIN target_state ts
                  ON ts.push_url_key = sb.push_url_key AND ts.endpoint_id = sb.endpoint_id
                LEFT JOIN items i
                  ON i.push_url_key = sb.push_url_key
                 AND i.endpoint_id = sb.endpoint_id
                 AND i.external_uid = sb.external_uid
                 AND i.status = 'acked'
                WHERE sb.push_url_key=? AND sb.endpoint_id=? AND sb.status='pending'
                  AND sb.payload IS NOT NULL AND NOT p.halted
                  AND COALESCE(ts.halted, 0)=0 AND COALESCE(ts.backoff_until, 0)<=?
                  AND sb.next_retry_at<=? AND sb.lease_until<=?
                  AND EXISTS (
                      SELECT 1 FROM sample_backfill_speakers sbs
                      WHERE sbs.push_url_key=sb.push_url_key
                        AND sbs.endpoint_id=sb.endpoint_id
                        AND sbs.external_uid=sb.external_uid
                        AND sbs.status='pending' AND sbs.next_retry_at<=?
                  )
            """
            params = [url_key, self.endpoint_id, now, now, now, now_int]
            if not has_ffmpeg:
                sql += " AND sb.needs_ffmpeg=0"
            sql += " ORDER BY sb.needs_ffmpeg ASC, sb.rowid ASC LIMIT 20"
            rows = db.execute(sql, params).fetchall()
            for row in rows:
                uid = row["external_uid"]
                acked_fp = row["acked_fp"] or ""
                cand_fp = row["fingerprint"] or ""
                # S7：领取时同步复核持久 audio_evidence，若已冲突立即撤销并清理暂存！
                ak = normalize_audio_key(row["audio_file"], self.root) if row["audio_file"] else ""
                ev_raw = row["raw_speakers"]
                if ak:
                    ev_state, _, db_raw = _check_audio_evidence_in_tx(db, self.endpoint_id, ak, uid)
                    if ev_state == "conflict":
                        db.execute("""
                            UPDATE sample_backfill_speakers SET status='unavailable', updated_at=?
                            WHERE push_url_key=? AND endpoint_id=? AND external_uid=? AND status IN ('pending', 'audio_missing')
                        """, (now_int, url_key, self.endpoint_id, uid))
                        _cleanup_sample_backfill_if_terminal_in_tx(db, url_key, self.endpoint_id, uid)
                        continue
                    if ev_state == "trusted" and db_raw:
                        ev_raw = db_raw
                try:
                    pl_obj = json.loads(row["payload"])
                    real_fp = _payload_fingerprint(pl_obj)
                except Exception:
                    pl_obj, real_fp = None, ""
                # N12：三方指纹核对（payload 实算 == 候选指纹 == ACK 指纹，且全部非空）
                if not acked_fp or not cand_fp or not real_fp or not (acked_fp == cand_fp == real_fp):
                    db.execute("""
                        UPDATE sample_backfill_speakers SET status='pending_review', updated_at=?
                        WHERE push_url_key=? AND endpoint_id=? AND external_uid=? AND status='pending'
                    """, (now_int, url_key, self.endpoint_id, uid))
                    _cleanup_sample_backfill_if_terminal_in_tx(db, url_key, self.endpoint_id, uid)
                    log.error("声纹样片候选三方指纹核验失败（%s），已隔离待核", redact_uid(uid))
                    continue
                new_ver = int(row["lease_version"] or 0) + 1
                cur = db.execute("""
                    UPDATE sample_backfill SET lease_owner=?, lease_until=?, lease_version=?
                    WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
                      AND status='pending' AND lease_until<=?
                """, (self.owner, lease_until, new_ver, url_key, self.endpoint_id, uid, now))
                if not cur.rowcount:
                    continue
                spk_rows = db.execute("""
                    SELECT speaker_id FROM sample_backfill_speakers
                    WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
                      AND status='pending' AND next_retry_at<=?
                    ORDER BY speaker_id ASC
                """, (url_key, self.endpoint_id, uid, now_int)).fetchall()
                return {
                    "external_uid": uid,
                    "payload": pl_obj,
                    "audio_file": row["audio_file"],
                    "fingerprint": cand_fp,
                    "raw_speakers": ev_raw,
                    "needs_ffmpeg": bool(row["needs_ffmpeg"]),
                    "lease_owner": self.owner,
                    "lease_until": lease_until,
                    "lease_version": new_ver,
                    "target_speakers": [r[0] for r in spk_rows],
                }
            return None

    def verify_sample_backfill_lease(self, url_key, external_uid, lease_version,
                                     check_realtime_preempt=False, lease_ttl=_LEASE_TTL_SEC):
        """S2/S5/M7/N9：取得 BEGIN IMMEDIATE 写锁后采样 now，原子校验租约/暂停/冷却/抢占并条件续租。"""
        with self._db(write=True) as db:
            now = time.time()
            if _has_legacy_halt_in_tx(db, self.endpoint_id):
                return False
            new_until = now + max(1.0, float(lease_ttl))
            sql = """
                SELECT 1 FROM sample_backfill sb
                JOIN points p ON p.endpoint_id = sb.endpoint_id
                LEFT JOIN target_state ts
                  ON ts.push_url_key = sb.push_url_key AND ts.endpoint_id = sb.endpoint_id
                WHERE sb.push_url_key=? AND sb.endpoint_id=? AND sb.external_uid=?
                  AND sb.status='pending' AND sb.lease_owner=? AND sb.lease_version=?
                  AND sb.lease_until>?
                  AND NOT p.halted AND COALESCE(ts.halted, 0)=0
                  AND COALESCE(ts.backoff_until, 0)<=?
            """
            params = [url_key, self.endpoint_id, external_uid, self.owner, int(lease_version), now, now]
            if check_realtime_preempt:
                sql += """
                  AND NOT EXISTS (
                      SELECT 1 FROM items r
                      WHERE r.push_url_key=sb.push_url_key AND r.endpoint_id=sb.endpoint_id
                        AND r.status='pending' AND r.priority=?
                        AND r.next_retry_at<=? AND r.lease_until<=?
                  )
                """
                params.extend([PRIORITY_REALTIME, now, now])
            if db.execute(sql, params).fetchone() is None:
                return False
            cur = db.execute("""
                UPDATE sample_backfill SET lease_until=?
                WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
                  AND status='pending' AND lease_owner=? AND lease_version=? AND lease_until>?
            """, (new_until, url_key, self.endpoint_id, external_uid, self.owner, int(lease_version), now))
            return bool(cur.rowcount)

    def release_sample_backfill_lease(self, url_key, external_uid, lease_version,
                                      deferred_speakers=None, delay_sec=_SAMPLE_DEFER_RETRY_SEC):
        """Q2/Q3：写锁内采样 now 并强制 lease_until > now，过期发送者严禁延期子项或改写租约。"""
        with self._db(write=True) as db:
            now = time.time()
            now_int = int(now)
            ok = db.execute("""
                SELECT 1 FROM sample_backfill
                WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
                  AND status='pending' AND lease_owner=? AND lease_version=? AND lease_until>?
            """, (url_key, self.endpoint_id, external_uid, self.owner, int(lease_version), now)).fetchone()
            if ok is None:
                return False
            for spk in (deferred_speakers or ()):
                db.execute("""
                    UPDATE sample_backfill_speakers
                    SET status='pending', next_retry_at=?, updated_at=?
                    WHERE push_url_key=? AND endpoint_id=? AND speaker_id=? AND external_uid=? AND status='pending'
                """, (now_int + int(max(1, delay_sec)), now_int, url_key, self.endpoint_id, spk, external_uid))
            db.execute("""
                UPDATE sample_backfill SET lease_owner='', lease_until=0
                WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
                  AND status='pending' AND lease_owner=? AND lease_version=? AND lease_until>?
            """, (url_key, self.endpoint_id, external_uid, self.owner, int(lease_version), now))
            return True

    def record_sample_receipt_failure_atomic(self, url_key, external_uid, target_speakers,
                                             uploaded_samples, lease_version,
                                             deferred_speakers=None, transient_failed_speakers=None,
                                             unavailable_speakers=None,
                                             max_attempts=_MAX_MALFORMED_RECEIPT_ATTEMPTS):
        """Q2/K5/M7/L2：写锁内采样 now 并强制 lease_until > now，同事务提交错误计数与退避。"""
        with self._db(write=True) as db:
            now = time.time()
            now_int = int(now)
            ok = db.execute("""
                SELECT 1 FROM sample_backfill
                WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
                  AND status='pending' AND lease_owner=? AND lease_version=? AND lease_until>?
            """, (url_key, self.endpoint_id, external_uid, self.owner, int(lease_version), now)).fetchone()
            if ok is None:
                return 0, False, 0.0
            row = db.execute("""
                SELECT attempts FROM receipt_failures
                WHERE push_url_key=? AND endpoint_id=? AND kind='sample' AND external_uid=?
            """, (url_key, self.endpoint_id, external_uid)).fetchone()
            attempts = (row["attempts"] if row else 0) + 1
            if attempts >= max_attempts:
                self._commit_sample_backfill_in_tx(
                    db, url_key, external_uid, target_speakers, uploaded_samples, None, set(), None,
                    outcome="rejected", deferred_speakers=deferred_speakers,
                    transient_failed_speakers=transient_failed_speakers,
                    unavailable_speakers=unavailable_speakers, now=now_int,
                )
                return attempts, True, 0.0
            delay = min(_MAX_BACKOFF_SEC, 2.0 * (2 ** min(attempts - 1, 5)))
            db.execute("""
                INSERT INTO receipt_failures(push_url_key, endpoint_id, kind, external_uid, attempts, updated_at)
                VALUES (?,?, 'sample', ?, ?, ?)
                ON CONFLICT(push_url_key, endpoint_id, kind, external_uid) DO UPDATE SET
                    attempts=excluded.attempts, updated_at=excluded.updated_at
            """, (url_key, self.endpoint_id, external_uid, attempts, now_int))
            db.execute("""
                UPDATE sample_backfill SET next_retry_at=?, lease_owner='', lease_until=0
                WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
                  AND status='pending' AND lease_owner=? AND lease_version=? AND lease_until>?
            """, (now + delay, url_key, self.endpoint_id, external_uid, self.owner, int(lease_version), now))
            return attempts, False, delay

    def _commit_sample_backfill_in_tx(self, db, url_key, external_uid, target_speakers,
                                      uploaded_samples, server_counts, expected_speakers,
                                      samples_stored, outcome=None, deferred_speakers=None,
                                      transient_failed_speakers=None, unavailable_speakers=None,
                                      already_full_speakers=None, audio_missing_speakers=None,
                                      now=None):
        now_int = int(time.time()) if now is None else int(now)
        deferred_set = set(deferred_speakers or ())
        transient_set = set(transient_failed_speakers or ())
        unavail_set = set(unavailable_speakers or ())
        missing_set = set(audio_missing_speakers or ())
        full_set = set(already_full_speakers or ())
        sent_set = {s["speaker"] for s in (uploaded_samples or ()) if s.get("speaker")}

        db.execute(
            "DELETE FROM receipt_failures WHERE push_url_key=? AND endpoint_id=? AND kind='sample' AND external_uid=?",
            (url_key, self.endpoint_id, external_uid),
        )
        for spk in full_set:
            # S10：写锁内现场复核最新有效计数；若另一实例已清库归零（< 3），严禁落 saturated！
            st_row = db.execute("""
                SELECT server_count, local_count, effective_count
                FROM speaker_sample_state
                WHERE push_url_key=? AND endpoint_id=? AND speaker_id=?
            """, (url_key, self.endpoint_id, spk)).fetchone()
            live_cnt = 0 if st_row is None else (
                st_row["effective_count"] if st_row["effective_count"] > 0
                else (st_row["server_count"] if st_row["server_count"] is not None else st_row["local_count"])
            )
            if live_cnt < MAX_SAMPLES_PER_SPEAKER:
                # 保持 pending、保留暂存，释放租约后立刻可被重新领取补传
                db.execute("""
                    UPDATE sample_backfill_speakers SET status='pending', next_retry_at=0, updated_at=?
                    WHERE push_url_key=? AND endpoint_id=? AND speaker_id=? AND external_uid=? AND status='pending'
                """, (now_int, url_key, self.endpoint_id, spk, external_uid))
                continue
            # R2：仍满额 3 的候选统一标 saturated（纳入清库归零自愈重置）
            db.execute("""
                UPDATE sample_backfill_speakers SET status='saturated', updated_at=?
                WHERE push_url_key=? AND endpoint_id=? AND speaker_id=? AND external_uid=? AND status='pending'
            """, (now_int, url_key, self.endpoint_id, spk, external_uid))
            db.execute(
                "DELETE FROM sample_staging WHERE push_url_key=? AND endpoint_id=? AND external_uid=? AND speaker_id=?",
                (url_key, self.endpoint_id, external_uid, spk),
            )

        if outcome in ("pending_review", "rejected"):
            affected = list(sent_set) if sent_set else list(target_speakers)
            for spk in affected:
                if spk in full_set:
                    continue
                db.execute("""
                    UPDATE sample_backfill_speakers SET status=?, attempts=attempts+1, updated_at=?
                    WHERE push_url_key=? AND endpoint_id=? AND speaker_id=? AND external_uid=? AND status='pending'
                """, (outcome, now_int, url_key, self.endpoint_id, spk, external_uid))
                db.execute(
                    "DELETE FROM sample_staging WHERE push_url_key=? AND endpoint_id=? AND external_uid=? AND speaker_id=?",
                    (url_key, self.endpoint_id, external_uid, spk),
                )
            for spk in deferred_set:
                db.execute("""
                    UPDATE sample_backfill_speakers SET status='pending', next_retry_at=?, updated_at=?
                    WHERE push_url_key=? AND endpoint_id=? AND speaker_id=? AND external_uid=? AND status='pending'
                """, (now_int + _SAMPLE_DEFER_RETRY_SEC, now_int, url_key, self.endpoint_id, spk, external_uid))
            db.execute(
                "UPDATE sample_backfill SET lease_owner='', lease_until=0 WHERE push_url_key=? AND endpoint_id=? AND external_uid=?",
                (url_key, self.endpoint_id, external_uid),
            )
            _cleanup_sample_backfill_if_terminal_in_tx(db, url_key, self.endpoint_id, external_uid)
            return set()

        reset_speakers, sample_progress = _apply_sample_updates_in_tx(
            db, url_key, self.endpoint_id, uploaded_samples, server_counts,
            expected_speakers, samples_stored, now_int,
        )
        for spk in target_speakers:
            if spk in full_set:
                continue
            if spk in missing_set and spk not in sent_set:
                # S11：音频暂缺释放活跃名额，保留父表 payload/audio_file，放回后自动原子重开！
                db.execute("""
                    UPDATE sample_backfill_speakers SET status='audio_missing', attempts=attempts+1, updated_at=?
                    WHERE push_url_key=? AND endpoint_id=? AND speaker_id=? AND external_uid=? AND status='pending'
                """, (now_int, url_key, self.endpoint_id, spk, external_uid))
                db.execute(
                    "DELETE FROM sample_staging WHERE push_url_key=? AND endpoint_id=? AND external_uid=? AND speaker_id=?",
                    (url_key, self.endpoint_id, external_uid, spk),
                )
                continue
            if spk in unavail_set and spk not in sent_set:
                db.execute("""
                    UPDATE sample_backfill_speakers SET status='unavailable', attempts=attempts+1, updated_at=?
                    WHERE push_url_key=? AND endpoint_id=? AND speaker_id=? AND external_uid=? AND status='pending'
                """, (now_int, url_key, self.endpoint_id, spk, external_uid))
                db.execute(
                    "DELETE FROM sample_staging WHERE push_url_key=? AND endpoint_id=? AND external_uid=? AND speaker_id=?",
                    (url_key, self.endpoint_id, external_uid, spk),
                )
                continue
            if spk in deferred_set and spk not in sent_set:
                db.execute("""
                    UPDATE sample_backfill_speakers SET status='pending', next_retry_at=?, updated_at=?
                    WHERE push_url_key=? AND endpoint_id=? AND speaker_id=? AND external_uid=? AND status='pending'
                """, (now_int + _SAMPLE_DEFER_RETRY_SEC, now_int, url_key, self.endpoint_id, spk, external_uid))
                continue
            if spk in transient_set and spk not in sent_set:
                row = db.execute("""
                    SELECT attempts FROM sample_backfill_speakers
                    WHERE push_url_key=? AND endpoint_id=? AND speaker_id=? AND external_uid=?
                """, (url_key, self.endpoint_id, spk, external_uid)).fetchone()
                next_attempts = (row["attempts"] if row else 0) + 1
                new_status = "no_progress" if next_attempts >= _MAX_TRANSIENT_ATTEMPTS else "pending"
                next_retry = now_int + min(300, 15 * (2 ** min(next_attempts, 4)))
                db.execute("""
                    UPDATE sample_backfill_speakers SET status=?, attempts=?, next_retry_at=?, updated_at=?
                    WHERE push_url_key=? AND endpoint_id=? AND speaker_id=? AND external_uid=? AND status='pending'
                """, (new_status, next_attempts, next_retry, now_int, url_key, self.endpoint_id, spk, external_uid))
                if new_status != "pending":
                    db.execute(
                        "DELETE FROM sample_staging WHERE push_url_key=? AND endpoint_id=? AND external_uid=? AND speaker_id=?",
                        (url_key, self.endpoint_id, external_uid, spk),
                    )
                continue
            prog = sample_progress.get(spk)
            if prog in ("confirmed", "saturated"):
                # N2：saturated 表示服务端已满额 3 无需再补，confirmed 表示本次新保存已证实
                db.execute("""
                    UPDATE sample_backfill_speakers SET status=?, attempts=attempts+1, updated_at=?
                    WHERE push_url_key=? AND endpoint_id=? AND speaker_id=? AND external_uid=? AND status='pending'
                """, (prog, now_int, url_key, self.endpoint_id, spk, external_uid))
                db.execute(
                    "DELETE FROM sample_staging WHERE push_url_key=? AND endpoint_id=? AND external_uid=? AND speaker_id=?",
                    (url_key, self.endpoint_id, external_uid, spk),
                )
            else:
                # M9：未分类目标同样视为 no_progress/transient 计数并退避，绝不静默丢弃成 attempts=0 忙循环！
                row = db.execute("""
                    SELECT attempts FROM sample_backfill_speakers
                    WHERE push_url_key=? AND endpoint_id=? AND speaker_id=? AND external_uid=?
                """, (url_key, self.endpoint_id, spk, external_uid)).fetchone()
                next_attempts = (row["attempts"] if row else 0) + 1
                new_status = "no_progress" if next_attempts >= _MAX_NO_PROGRESS_ATTEMPTS else "pending"
                next_retry = now_int + (60 * next_attempts)
                db.execute("""
                    UPDATE sample_backfill_speakers SET status=?, attempts=?, next_retry_at=?, updated_at=?
                    WHERE push_url_key=? AND endpoint_id=? AND speaker_id=? AND external_uid=? AND status='pending'
                """, (new_status, next_attempts, next_retry, now_int, url_key, self.endpoint_id, spk, external_uid))
                if new_status != "pending":
                    db.execute(
                        "DELETE FROM sample_staging WHERE push_url_key=? AND endpoint_id=? AND external_uid=? AND speaker_id=?",
                        (url_key, self.endpoint_id, external_uid, spk),
                    )
        db.execute(
            "UPDATE sample_backfill SET lease_owner='', lease_until=0 WHERE push_url_key=? AND endpoint_id=? AND external_uid=?",
            (url_key, self.endpoint_id, external_uid),
        )
        _cleanup_sample_backfill_if_terminal_in_tx(db, url_key, self.endpoint_id, external_uid)
        return reset_speakers

    def commit_sample_backfill_atomic(self, url_key, external_uid, target_speakers,
                                      uploaded_samples, server_counts, expected_speakers,
                                      samples_stored, outcome=None, deferred_speakers=None,
                                      transient_failed_speakers=None, unavailable_speakers=None,
                                      already_full_speakers=None, audio_missing_speakers=None,
                                      lease_version=None, require_owner=True):
        """Q2/Q3：写锁内采样 now；传 lease_version 一律强校验 owner+version+lease_until>now。"""
        with self._db(write=True) as db:
            now = time.time()
            if lease_version is not None:
                cond = (
                    "push_url_key=? AND endpoint_id=? AND external_uid=? AND status='pending' "
                    "AND lease_owner=? AND lease_version=? AND lease_until>?"
                )
                params = [url_key, self.endpoint_id, external_uid, self.owner, int(lease_version), now]
            else:
                cond = "push_url_key=? AND endpoint_id=? AND external_uid=? AND status='pending' AND lease_until<=?"
                params = [url_key, self.endpoint_id, external_uid, now]
            if db.execute("SELECT 1 FROM sample_backfill WHERE " + cond, params).fetchone() is None:
                return False, set()
            reset_speakers = self._commit_sample_backfill_in_tx(
                db, url_key, external_uid, target_speakers, uploaded_samples, server_counts,
                expected_speakers, samples_stored, outcome=outcome,
                deferred_speakers=deferred_speakers,
                transient_failed_speakers=transient_failed_speakers,
                unavailable_speakers=unavailable_speakers,
                already_full_speakers=already_full_speakers,
                audio_missing_speakers=audio_missing_speakers,
                now=int(now),
            )
            return True, reset_speakers

    def commit_zero_samples_atomic(self, url_key, external_uid, target_speakers, lease_version,
                                   deferred_speakers=None, transient_failed_speakers=None,
                                   unavailable_speakers=None, already_full_speakers=None,
                                   audio_missing_speakers=None):
        """S10/S11/Q2/K5/M7/K8/K9：写锁内采样 now、复核满额计数并强制 lease_until > now。"""
        with self._db(write=True) as db:
            now = time.time()
            ok = db.execute("""
                SELECT 1 FROM sample_backfill
                WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
                  AND status='pending' AND lease_owner=? AND lease_version=? AND lease_until>?
            """, (url_key, self.endpoint_id, external_uid, self.owner, int(lease_version), now)).fetchone()
            if ok is None:
                return False
            self._commit_sample_backfill_in_tx(
                db, url_key, external_uid, target_speakers, [], None, set(), None,
                deferred_speakers=deferred_speakers,
                transient_failed_speakers=transient_failed_speakers,
                unavailable_speakers=unavailable_speakers,
                already_full_speakers=already_full_speakers,
                audio_missing_speakers=audio_missing_speakers,
                now=int(now),
            )
            return True

    def next_sample_backfill(self, url_key, has_ffmpeg=True):
        if not url_key:
            return None
        now = time.time()
        now_int = int(now)
        with self._db() as db:
            if _has_legacy_halt_in_tx(db, self.endpoint_id):
                return None
            sql = """
                SELECT sb.external_uid, sb.payload, sb.audio_file, sb.fingerprint, sb.raw_speakers,
                       sb.needs_ffmpeg
                FROM sample_backfill sb
                JOIN points p ON p.endpoint_id = sb.endpoint_id
                LEFT JOIN target_state ts
                  ON ts.push_url_key = sb.push_url_key AND ts.endpoint_id = sb.endpoint_id
                WHERE sb.push_url_key=? AND sb.endpoint_id=? AND sb.status='pending'
                  AND sb.payload IS NOT NULL AND NOT p.halted
                  AND COALESCE(ts.halted, 0)=0 AND COALESCE(ts.backoff_until, 0)<=?
                  AND sb.next_retry_at<=? AND sb.lease_until<=?
                  AND EXISTS (
                      SELECT 1 FROM sample_backfill_speakers sbs
                      WHERE sbs.push_url_key=sb.push_url_key
                        AND sbs.endpoint_id=sb.endpoint_id
                        AND sbs.external_uid=sb.external_uid
                        AND sbs.status='pending' AND sbs.next_retry_at<=?
                  )
            """
            params = [url_key, self.endpoint_id, now, now, now, now_int]
            if not has_ffmpeg:
                sql += " AND sb.needs_ffmpeg=0"
            sql += " ORDER BY sb.needs_ffmpeg ASC, sb.rowid ASC LIMIT 1"
            row = db.execute(sql, params).fetchone()
            if row is None:
                return None
            spk_rows = db.execute("""
                SELECT speaker_id FROM sample_backfill_speakers
                WHERE push_url_key=? AND endpoint_id=? AND external_uid=?
                  AND status='pending' AND next_retry_at<=?
                ORDER BY speaker_id ASC
            """, (url_key, self.endpoint_id, row["external_uid"], now_int)).fetchall()
        return {
            "external_uid": row["external_uid"],
            "payload": json.loads(row["payload"]),
            "audio_file": row["audio_file"],
            "fingerprint": row["fingerprint"],
            "raw_speakers": row["raw_speakers"],
            "needs_ffmpeg": bool(row["needs_ffmpeg"]),
            "target_speakers": [r[0] for r in spk_rows],
        }


def _stat_or_none(path):
    try:
        return os.stat(path)
    except FileNotFoundError:
        return None


def _lstat_or_none(path):
    try:
        return os.lstat(path)
    except FileNotFoundError:
        return None


def _read_header_bytes(path, size):
    try:
        with path.open("rb") as f:
            return f.read(size)
    except FileNotFoundError:
        return None


def _read_link_sig(path):
    lst = _lstat_or_none(path)
    if lst is None:
        return None
    if stat.S_ISLNK(lst.st_mode):
        try:
            return (True, lst.st_ino, os.readlink(path))
        except FileNotFoundError:
            return None
    return (False, lst.st_ino, None)


def _sidecar_signature(path, include_wal_salt=False):
    st = _stat_or_none(path)
    if st is None:
        return None
    salt = None
    if include_wal_salt:
        hdr = _read_header_bytes(path, 24)
        if hdr is None:
            return "changed"
        salt = hdr[16:24] if len(hdr) >= 24 else hdr
    return (st.st_ino, st.st_size, st.st_mtime_ns, salt)


def _snapshot_signature(source_path):
    link_sig = _read_link_sig(source_path)
    if link_sig is None:
        return None
    try:
        real_path = source_path.resolve(strict=True)
    except FileNotFoundError:
        return None
    main_st = _stat_or_none(real_path)
    if main_st is None:
        return None
    main_hdr = _read_header_bytes(real_path, 28)
    if main_hdr is None:
        return None
    if len(main_hdr) < 28 or main_hdr[:16] != b"SQLite format 3\x00":
        raise sqlite3.DatabaseError("队列文件头无效")
    mode_and_counter = (main_hdr[18:20], main_hdr[24:28])
    wal_path = real_path.with_name(real_path.name + "-wal")
    journal_path = real_path.with_name(real_path.name + "-journal")
    wal_sig = _sidecar_signature(wal_path, include_wal_salt=True)
    if wal_sig == "changed":
        return "changed"
    journal_sig = _sidecar_signature(journal_path, include_wal_salt=False)
    main_sig = (main_st.st_ino, main_st.st_size, main_st.st_mtime_ns, mode_and_counter)
    return (link_sig, real_path, main_sig, wal_sig, journal_sig)


def _with_queue_snapshot(archive_root, reader):
    """统一快照至隔离临时目录再只读查询，绝不直开源库或创建辅助文件。"""
    path = Path(archive_root) / "push_state" / "queue.sqlite3"
    if _stat_or_none(path) is None:
        return None

    for _ in range(_WAL_SNAPSHOT_ATTEMPTS):
        before = _snapshot_signature(path)
        if before is None or before == "changed":
            continue
        _, real_path, _, wal_sig, journal_sig = before
        wal_path = real_path.with_name(real_path.name + "-wal")
        journal_path = real_path.with_name(real_path.name + "-journal")
        with tempfile.TemporaryDirectory(prefix="office-asr-q-ro-") as tmp:
            snap = Path(tmp) / "queue.sqlite3"
            try:
                shutil.copyfile(real_path, snap)
                if wal_sig is not None:
                    shutil.copyfile(wal_path, snap.with_name("queue.sqlite3-wal"))
                if journal_sig is not None:
                    shutil.copyfile(journal_path, snap.with_name("queue.sqlite3-journal"))
            except FileNotFoundError:
                continue
            after = _snapshot_signature(path)
            if after != before:
                continue
            return reader(snap)
    raise sqlite3.OperationalError(
        "队列只读快照在 %d 次重试后仍未取得一致视图" % _WAL_SNAPSHOT_ATTEMPTS
    ) from None


def _table_exists(db, name):
    return db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
    ).fetchone() is not None


def _query_target_halted(db, endpoint_id, url_key):
    row = db.execute("SELECT halted FROM points WHERE endpoint_id=?", (endpoint_id,)).fetchone()
    halted = bool(row[0]) if row is not None else False
    if not halted and _table_exists(db, "schema_meta") and _has_legacy_halt_in_tx(db, endpoint_id):
        halted = True
    eff_uk = url_key
    if not halted and not eff_uk and _table_exists(db, "items"):
        cols = {r[1] for r in db.execute("PRAGMA table_info(items)").fetchall()}
        if "push_url_key" in cols:
            bound = db.execute(
                "SELECT DISTINCT push_url_key FROM items WHERE endpoint_id=? AND push_url_key!=''",
                (endpoint_id,),
            ).fetchall()
            if len(bound) == 1:
                eff_uk = bound[0][0]
    if not halted and eff_uk and _table_exists(db, "target_state"):
        trow = db.execute(
            "SELECT halted FROM target_state WHERE push_url_key=? AND endpoint_id=?",
            (eff_uk, endpoint_id),
        ).fetchone()
        halted = bool(trow[0]) if trow is not None else False
    return halted


def _query_queue_counts(db_path, endpoint_id, url_key=""):
    uri = db_path.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        halted = _query_target_halted(db, endpoint_id, url_key)
        cols = {r[1] for r in db.execute("PRAGMA table_info(items)").fetchall()}
        if url_key and "push_url_key" in cols:
            rows = db.execute(
                "SELECT status, COUNT(*) FROM items WHERE push_url_key=? AND endpoint_id=? GROUP BY status",
                (url_key, endpoint_id),
            ).fetchall()
            unbound = db.execute(
                "SELECT COUNT(*) FROM items WHERE push_url_key='' AND endpoint_id=? AND status='pending'",
                (endpoint_id,),
            ).fetchone()[0]
        else:
            rows = db.execute(
                "SELECT status, COUNT(*) FROM items WHERE endpoint_id=? GROUP BY status",
                (endpoint_id,),
            ).fetchall()
            unbound = 0
    counts = {status: count for status, count in rows}
    out = {
        "exists": True,
        "pending": counts.get("pending", 0),
        "pending_review": counts.get("pending_review", 0),
        "halted": halted,
    }
    if unbound:
        out["unbound_pending"] = unbound
    return out


def _query_push_diagnostics(db_path, endpoint_id, url_key):
    uri = db_path.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        halted = _query_target_halted(db, endpoint_id, url_key)
        cols = {r[1] for r in db.execute("PRAGMA table_info(items)").fetchall()}
        has_uk = "push_url_key" in cols
        has_prio = "priority" in cols
        has_orig = "origin" in cols

        # M5：与 read_queue_status 共用严格目标过滤口径；未绑定存量单独统计展示
        if url_key and has_uk:
            where = "push_url_key=? AND endpoint_id=?"
            params = (url_key, endpoint_id)
            unbound_pending = db.execute(
                "SELECT COUNT(*) FROM items WHERE push_url_key='' AND endpoint_id=? AND status='pending'",
                (endpoint_id,),
            ).fetchone()[0]
        else:
            where = "endpoint_id=?"
            params = (endpoint_id,)
            unbound_pending = 0

        sel = "status, COUNT(*)" + (", priority" if has_prio else ", 0")
        rows = db.execute("SELECT " + sel + " FROM items WHERE " + where + " GROUP BY status" + (", priority" if has_prio else ""), params).fetchall()
        realtime_pending = 0
        backfill_pending = 0
        pending_review = 0
        failed = 0
        for st, cnt, prio in rows:
            if st == "pending":
                if prio and prio >= PRIORITY_BACKFILL:
                    backfill_pending += cnt
                else:
                    realtime_pending += cnt
            elif st == "pending_review":
                pending_review += cnt
            elif st == "failed":
                failed += cnt
        backfill_acked = 0
        if has_orig:
            backfill_acked = db.execute(
                "SELECT COUNT(*) FROM items WHERE " + where + " AND status='acked' AND origin=?",
                (*params, ORIGIN_BACKFILL),
            ).fetchone()[0]
        backfill_files = 0
        if url_key and _table_exists(db, "backfill_progress"):
            backfill_files = db.execute(
                "SELECT COUNT(*) FROM backfill_progress WHERE push_url_key=? AND endpoint_id=?",
                (url_key, endpoint_id),
            ).fetchone()[0]
        sample_speakers = 0
        sample_total = 0
        if url_key and _table_exists(db, "speaker_sample_state"):
            for eff, srv, loc in db.execute(
                "SELECT effective_count, server_count, local_count FROM speaker_sample_state "
                "WHERE push_url_key=? AND endpoint_id=?",
                (url_key, endpoint_id),
            ).fetchall():
                val = eff if eff > 0 else (srv if srv is not None else loc)
                if val > 0:
                    sample_speakers += 1
                    sample_total += val
        sample_backfill_pending = 0
        if url_key and _table_exists(db, "sample_backfill_speakers"):
            sample_backfill_pending = db.execute(
                "SELECT COUNT(DISTINCT external_uid) FROM sample_backfill_speakers "
                "WHERE push_url_key=? AND endpoint_id=? AND status='pending'",
                (url_key, endpoint_id),
            ).fetchone()[0]

    out = {
        "exists": True,
        "pending": realtime_pending + backfill_pending,
        "pending_review": pending_review,
        "failed": failed,
        "halted": halted,
        "realtime_pending": realtime_pending,
        "backfill_pending": backfill_pending,
        "backfill_acked": backfill_acked,
        "backfill_files": backfill_files,
        "sample_speakers": sample_speakers,
        "sample_total": sample_total,
        "sample_backfill_pending": sample_backfill_pending,
    }
    if unbound_pending:
        out["unbound_pending"] = unbound_pending
    return out


def read_queue_status(archive_root, endpoint_id, push_url=""):
    """L5：只读查看统一队列状态；传 push_url 时严格按目标隔离，留空时统计该接入点全部记录。"""
    url_key = push_target_key(push_url)
    result = _with_queue_snapshot(archive_root, lambda snap: _query_queue_counts(snap, endpoint_id, url_key))
    if result is None:
        return {"exists": False, "pending": 0, "pending_review": 0, "halted": False}
    return result


def read_push_diagnostics(archive_root, endpoint_id, push_url=""):
    """只读查看队列、历史自动补推与声纹样片摘要（零副作用，复用统一快照）。"""
    url_key = push_target_key(push_url)
    result = _with_queue_snapshot(
        archive_root,
        lambda snap: _query_push_diagnostics(snap, endpoint_id, url_key),
    )
    if result is None:
        return {
            "exists": False, "pending": 0, "pending_review": 0, "failed": 0, "halted": False,
            "realtime_pending": 0, "backfill_pending": 0, "backfill_acked": 0,
            "backfill_files": 0, "sample_speakers": 0, "sample_total": 0, "sample_backfill_pending": 0,
        }
    return result


def probe_push(settings):
    """零副作用探测推送地址与鉴权：POST {} + Bearer token，不跟随重定向，不读环境代理。"""
    try:
        cfg = resolve_push_config(settings)
    except ValueError as e:
        return {"ok": False, "status": None, "summary": "推送配置无效：%s" % e}
    timeout = settings.push_timeout_sec
    if not math.isfinite(timeout) or timeout <= 0:
        return {"ok": False, "status": None, "summary": "push_timeout_sec 必须是正数"}
    try:
        import requests
    except ImportError:
        return {"ok": False, "status": None, "summary": "缺少依赖 requests，无法执行推送探针"}
    try:
        with requests.Session() as session:
            session.trust_env = False
            resp = session.post(
                cfg.url, json={},
                headers={"Authorization": "Bearer " + cfg.token},
                timeout=timeout, allow_redirects=False,
            )
    except requests.exceptions.SSLError:
        return {"ok": False, "status": None, "summary": "不可达（TLS/证书异常：SSLError）"}
    except requests.exceptions.Timeout as e:
        return {"ok": False, "status": None, "summary": "不可达（超时：%s）" % type(e).__name__}
    except requests.exceptions.ConnectionError as e:
        return {"ok": False, "status": None, "summary": "不可达（连接失败：%s）" % type(e).__name__}
    except ValueError:
        return {"ok": False, "status": None, "summary": "不可达（响应头或重定向 URL 畸形：ValueError）"}
    except requests.RequestException as e:
        return {"ok": False, "status": None, "summary": "不可达（%s）" % type(e).__name__}

    code = resp.status_code
    if code == 400:
        return {
            "ok": True, "status": code,
            "summary": "连通且返回 HTTP 400（仅限先鉴权再拒绝空正文的约定接收端时代表鉴权通过且零写入）",
        }
    if code in (401, 403):
        return {"ok": False, "status": code, "summary": "密钥无效或接入点停用（HTTP %d）" % code}
    if 300 <= code < 400:
        location = redact_location(resp.headers.get("Location", ""), secret=cfg.token)
        return {
            "ok": False, "status": code,
            "summary": (
                "反向代理重定向拦截（HTTP %d -> %s）；"
                "请为 POST .../local-audio-archive/push/* 放行并透传 Authorization"
                % (code, location)
            ),
        }
    if code in (404, 405):
        return {"ok": False, "status": code, "summary": "路径或方法未放行（HTTP %d）" % code}
    return {"ok": False, "status": code, "summary": "探针返回非预期状态（HTTP %d）" % code}


def _recover_raw_speakers_from_ledger(archive_root, payload, expected_fp,
                                      endpoint_id, tz_name, default_room_id, audio_file=""):
    """K7/M8：按日期从可信台账成对复原与 audio_file 同行的未过滤原始说话人区间。"""
    uid = payload.get("external_uid") or ""
    start_time = payload.get("start_time") or ""
    if not uid or not isinstance(start_time, str) or len(start_time) < 10:
        return "", False
    date_str = start_time[:10]
    if not _DATE_DIR_RE.match(date_str):
        return "", False
    ledger_path = Path(archive_root) / date_str / "transcripts.jsonl"
    try:
        if not ledger_path.is_file():
            return "", False
        rel_path = "%s/transcripts.jsonl" % date_str
        fallback = None
        seen_raw_by_key = {}
        conflicted_keys = set()
        with ledger_path.open("rb") as f:
            for _, _, _, kind, data in _iter_normalized_ledger_lines_from_handle(
                f, rel_path, endpoint_id, tz_name, default_room_id
            ):
                if kind != "record":
                    continue
                p_row, fp_row, af_row, raw_spk_json, raw_trusted = data
                if p_row["external_uid"] == uid:
                    if expected_fp and fp_row != expected_fp:
                        return "__CONFLICT__", False
                    pair_key = (uid, af_row)
                    # Q6：同 UID 同音频存在矛盾原始区间 -> 直接判不可信防串音
                    if pair_key in seen_raw_by_key and seen_raw_by_key[pair_key] != raw_spk_json:
                        conflicted_keys.add(pair_key)
                    seen_raw_by_key[pair_key] = raw_spk_json
                    if audio_file and af_row == audio_file:
                        if pair_key in conflicted_keys or not raw_trusted:
                            return "", False
                        fallback = (raw_spk_json, True)
                    elif not audio_file and af_row and pair_key not in conflicted_keys and fallback is None:
                        fallback = (raw_spk_json, bool(raw_trusted))
        if fallback is not None:
            return fallback
    except OSError:
        return "", False
    return "", False


class Pusher:
    def __init__(self, settings):
        self.s = settings
        for name in ("push_timeout_sec", "push_retry_sec"):
            value = getattr(settings, name)
            if not math.isfinite(value) or value <= 0:
                raise ValueError("%s 必须是正数" % name)
        backfill_interval = getattr(settings, "backfill_interval_sec", 0.5)
        if (isinstance(backfill_interval, bool) or not isinstance(backfill_interval, (int, float))
                or not math.isfinite(backfill_interval) or backfill_interval < 0
                or backfill_interval > _MAX_BACKFILL_INTERVAL_SEC):
            raise ValueError("backfill_interval_sec 必须是 0..%g 之间的有限数值" % _MAX_BACKFILL_INTERVAL_SEC)
        ZoneInfo(settings.push_timezone)
        if (settings.push_url or "").strip() and (settings.push_token or "").strip():
            cfg = resolve_push_config(settings)
            endpoint_id = cfg.endpoint_id
            push_url = cfg.url
        else:
            endpoint_id = resolve_push_endpoint_id(settings.push_url, settings.push_endpoint_id)
            push_url = settings.push_url or ""
        self.queue = PushQueue(settings.path("archive_root"), endpoint_id, push_url=push_url)
        self.stop_event = threading.Event()
        self.wake = threading.Event()
        self._rescan_event = threading.Event()
        self.thread = None
        self._backfill_thread = None
        self.replay_digest = None
        self.replay_index = 0
        self._backoff_failures = 0
        self._next_retry_delay = settings.push_retry_sec
        self._endpoint_backoff_until = 0.0
        self._next_backfill_at = 0.0
        self._rescan_interval_sec = _RESCAN_INTERVAL_SEC
        self._last_priority = PRIORITY_REALTIME
        self._sample_scan_cache = {}
        self._sample_scan_generation = 0
        self._item_backed_off = False
        self.sync = None
        self._sync_binding = None
        self._sync_retry_at = 0.0

    def speaker_sync_for_capture(self):
        """Bind only at a live ASR request, never while draining history."""
        from .feedback import SpeakerSync

        try:
            cfg = resolve_push_config(self.s)
        except ValueError:
            self.sync = None
            return None
        binding = (self.s.path("bank_path"), push_target_key(cfg.url), cfg.endpoint_id,
                   self.s.endpoint, self.s.room_id)
        if self.sync is None or binding != self._sync_binding:
            self.sync = None
            self._sync_retry_at = 0.0
            self.sync = SpeakerSync(*binding)
            self._sync_binding = binding
        return self.sync

    def _lease_ttl(self, is_backfill=False):
        """M7：动态租期覆盖准备预算 + 完整请求超时 + 安全缓冲。"""
        prep = _SAMPLE_BACKFILL_BUDGET_SEC if is_backfill else _SAMPLE_REALTIME_BUDGET_SEC
        return max(_LEASE_TTL_SEC, float(self.s.push_timeout_sec) + prep + 30.0)

    def _current_url_key(self):
        try:
            return push_target_key(resolve_push_config(self.s).url)
        except ValueError:
            return push_target_key(self.s.push_url)

    def _consume_speaker_sync(self, url_key, ticket, retried_legacy, body):
        if retried_legacy:
            self._sync_retry_at = time.monotonic() + 600
        sync = self.sync
        if ticket and sync and self._current_url_key() == url_key:
            try:
                sync.accept(ticket, body.get("speaker_sync"))
            except OSError:
                log.warning("声纹反馈暂不可写，随下一次实时分段重试")

    def _wake_rescan(self):
        self._rescan_event.set()

    def replay_id(self, path, frames):
        if self.replay_digest is None:
            digest = hashlib.sha256()
            with path.open("rb") as source:
                for block in iter(lambda: source.read(1024 * 1024), b""):
                    digest.update(block)
            self.replay_digest = digest.hexdigest()
        self.replay_index += 1
        key = "%s:%s:%s" % (self.replay_digest, self.replay_index, hashlib.sha256(frames).hexdigest())
        return self.queue.replay_id(key)

    def archive_record(self, ledger, record, start_dt, end_dt):
        if not record["full_text"].strip():
            return False
        stamp_record(record, start_dt, end_dt, self.s, endpoint_id=self.queue.endpoint_id)
        if not self.queue.archive(ledger, record, url_key=self._current_url_key()):
            return False
        self.wake.set()
        return True

    def enqueue_record(self, record):
        """已落盘记录的显式重放入口，统一走双向去重与原始说话人区间可信标记（K6/K7/M8）。"""
        if (not (record.get("full_text") or "").strip() or not record.get("segment_id")
                or record.get("endpoint_id") != self.queue.endpoint_id
                or type(record.get("start_ms")) is not int or not record.get("start_time")):
            return False
        raw_spks = _extract_raw_speakers(record.get("utterances"))
        raw_spk_json = json.dumps(raw_spks, ensure_ascii=False)
        # M8：若 record 来自 normalize_legacy_record 等已过滤产物，绝不标为可信原始证据！
        if record.get("_raw_speakers_trusted") is False:
            raw_trusted = False
        else:
            raw_trusted = has_trusted_raw_speakers(raw_spks)
        added = self.queue.enqueue(
            build_payload(record),
            priority=PRIORITY_REALTIME,
            audio_file=record.get("audio_file") or "",
            raw_speakers_json=raw_spk_json,
            raw_speakers_trusted=raw_trusted,
            url_key=self._current_url_key(),
        )
        if added:
            self.wake.set()
        return added

    def scan_backfill_once(self):
        """按日期目录升序单遍流式增量扫描历史台账（纳入 ctime_ns 防同 mtime 改写，L1）。"""
        url_key = self._current_url_key()
        if not url_key:
            return 0
        secret = (self.s.push_token or "").strip()
        archive_root = self.s.path("archive_root")
        ledgers = _list_archive_ledgers(archive_root)
        total_enqueued = 0
        batch_size = 50
        for rel_path, ledger_path in ledgers:
            if self.stop_event.is_set():
                break
            try:
                f = ledger_path.open("rb")
            except OSError:
                continue
            with f:
                try:
                    st = os.fstat(f.fileno())
                except OSError:
                    continue
                prog = self.queue.get_backfill_progress(url_key, rel_path)
                saved_offset = 0
                line_count = 0
                enqueued_count = 0
                hasher = hashlib.sha256()
                if prog is not None:
                    identity_ok = (
                        prog.get("file_ino") == st.st_ino
                        and prog.get("file_dev") == st.st_dev
                        and st.st_size >= prog["byte_offset"]
                    )
                    if identity_ok:
                        if (prog["byte_offset"] == st.st_size
                                and prog["file_mtime_ns"] == st.st_mtime_ns
                                and prog.get("file_ctime_ns") == st.st_ctime_ns):
                            continue
                        if prog["byte_offset"] > 0 and st.st_size > prog["byte_offset"]:
                            try:
                                prefix_hasher = _stream_hash_prefix(f, prog["byte_offset"])
                            except OSError:
                                log.warning("历史归档文件前缀校验失败（%s），稍后重试", rel_path)
                                continue
                            if bool(prog.get("prefix_sig")) and prefix_hasher.hexdigest() == prog["prefix_sig"]:
                                hasher = prefix_hasher
                                saved_offset = prog["byte_offset"]
                                line_count = prog["line_count"]
                                enqueued_count = prog["enqueued_count"]
                            else:
                                f.seek(0)
                        else:
                            f.seek(0)

                entries = []
                committed_offset = saved_offset
                committed_lines = line_count
                committed_prefix_sig = hasher.copy().hexdigest()
                pending_offset = saved_offset
                pending_lines = line_count
                stopped_early = False
                deferred_unbound = []
                file_added = 0
                try:
                    for raw_line, line_end, lno, kind, data in _iter_normalized_ledger_lines_from_handle(
                        f, rel_path,
                        endpoint_id=self.queue.endpoint_id,
                        tz_name=self.s.push_timezone,
                        default_room_id=self.s.room_id,
                    ):
                        if self.stop_event.is_set():
                            stopped_early = True
                            break
                        hasher.update(raw_line)
                        pending_offset = line_end
                        pending_lines = line_count + lno
                        if kind == "record":
                            entries.append(data)
                            if len(entries) >= batch_size:
                                batch_deferred = []
                                added = self.queue.enqueue_backfill_batch(
                                    url_key, entries, secret=secret, deferred_out=batch_deferred
                                )
                                enqueued_count += added
                                total_enqueued += added
                                file_added += added
                                entries.clear()
                                if batch_deferred:
                                    # U6/S4：一旦存在暂缓行，本文件后续所有批次均不得把检查点游标/前缀哈希越过该行！
                                    deferred_unbound.extend(batch_deferred)
                                elif not deferred_unbound:
                                    committed_offset = pending_offset
                                    committed_lines = pending_lines
                                    committed_prefix_sig = hasher.copy().hexdigest()
                                    self.queue.set_backfill_progress(
                                        url_key, rel_path, st.st_ino, st.st_dev, st.st_size,
                                        st.st_mtime_ns, st.st_ctime_ns, committed_offset,
                                        committed_prefix_sig, committed_lines, enqueued_count,
                                    )
                        else:
                            if not deferred_unbound:
                                committed_offset = pending_offset
                                committed_lines = pending_lines
                                committed_prefix_sig = hasher.copy().hexdigest()
                except OSError:
                    log.warning("历史归档文件读取失败（%s），稍后重试", rel_path)
                    continue
                except sqlite3.Error as e:
                    # N3：数据库写入异常直接中止本文件扫描，不推进失败行之后的检查点！
                    log.warning("历史归档入队数据库异常（%s，%s），保留原检查点稍后重试", rel_path, type(e).__name__)
                    continue

                if entries:
                    try:
                        batch_deferred = []
                        added = self.queue.enqueue_backfill_batch(
                            url_key, entries, secret=secret, deferred_out=batch_deferred
                        )
                    except sqlite3.Error as e:
                        log.warning("历史归档入队数据库异常（%s，%s），保留原检查点稍后重试", rel_path, type(e).__name__)
                        continue
                    enqueued_count += added
                    total_enqueued += added
                    file_added += added
                    entries.clear()
                    if batch_deferred:
                        deferred_unbound.extend(batch_deferred)
                    elif not deferred_unbound:
                        committed_offset = pending_offset
                        committed_lines = pending_lines
                        committed_prefix_sig = hasher.copy().hexdigest()

                saved_mtime_ns = st.st_mtime_ns
                saved_ctime_ns = st.st_ctime_ns
                if stopped_early or deferred_unbound:
                    saved_mtime_ns = 0
                    saved_ctime_ns = 0
                else:
                    try:
                        st_after = os.fstat(f.fileno())
                        if (st_after.st_size != st.st_size
                                or st_after.st_mtime_ns != st.st_mtime_ns
                                or st_after.st_ctime_ns != st.st_ctime_ns):
                            saved_mtime_ns = 0
                            saved_ctime_ns = 0
                    except OSError:
                        saved_mtime_ns = 0
                        saved_ctime_ns = 0
                try:
                    self.queue.set_backfill_progress(
                        url_key, rel_path, st.st_ino, st.st_dev, st.st_size,
                        saved_mtime_ns, saved_ctime_ns, committed_offset,
                        committed_prefix_sig, committed_lines, enqueued_count,
                    )
                except OSError:
                    log.warning("历史归档检查点写入失败（%s），稍后重试", rel_path)
                    continue
                # U8：等当前文件全部行证据汇总落库后再唤醒发送线程，杜绝末行矛盾未入库前提前发出混音！
                if file_added:
                    self.wake.set()
        if total_enqueued:
            log.info("📦 历史归档自动补推已入队 %d 段", total_enqueued)
            self._sample_scan_generation += 1
            self.wake.set()
        return total_enqueued

    def scan_sample_backfill_once(self):
        """S6/S7/S9/S11/U8/U11/U12/T5/T6/T7：双阶段流式扫描——先汇总全量 audio_evidence 再重开与入队候选。"""
        url_key = self._current_url_key()
        if not url_key:
            return 0
        secret = (self.s.push_token or "").strip()
        archive_root = self.s.path("archive_root")
        added = 0
        ledgers = _list_archive_ledgers(archive_root)
        if not ledgers:
            reopened = self.queue.reopen_audio_missing_candidates(url_key, archive_root)
            if reopened:
                self.wake.set()
            return reopened

        ff_bin = resolve_ffmpeg()
        has_ff = bool(ff_bin)
        reset_epoch = self.queue.sample_reset_epoch(url_key)
        known_counts = self.queue.speaker_sample_counts(url_key)
        active_queued = self.queue.active_sample_candidate_counts(url_key, has_ffmpeg=has_ff)
        batch_limit = 100

        def _cache_hit(cached, file_sig):
            if not isinstance(cached, dict) or cached.get("file_sig") != file_sig:
                return False
            # T5：纯无音频台账只依赖文件元数据，绝不因任何 ACK / 计数 / 重置而重读！
            if not cached.get("has_audio"):
                return True
            if cached.get("missing_audio"):
                return False
            if cached.get("has_ffmpeg") != has_ff:
                return False
            if cached.get("reset_epoch") != reset_epoch:
                return False
            spks = cached.get("file_speakers") or ()
            if cached.get("counts_sig") != tuple((s, known_counts.get(s, 0)) for s in spks):
                return False
            if cached.get("active_sig") != tuple((s, active_queued.get(s, 0)) for s in spks):
                return False
            # T6：按该文件实际引用的带音频 UID 查询已 ACK 水位（不要求队列行自身带 audio_file）
            audio_uids = cached.get("audio_uids") or ()
            if cached.get("uid_acked_sig") != self.queue.acked_watermark_for_uids(url_key, audio_uids):
                return False
            return True

        # 阶段 1：找出元数据变化或依赖失效的文件，流式写入持久 audio_evidence（固定内存，T7）
        dirty_files = []
        for rel_path, ledger_path in ledgers:
            if self.stop_event.is_set():
                break
            try:
                st = ledger_path.stat()
            except OSError:
                continue
            file_sig = (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)
            ckey = (url_key, rel_path)
            cached = self._sample_scan_cache.get(ckey)
            if _cache_hit(cached, file_sig):
                continue
            ev_batch = []
            audio_uids_set = set()
            file_speakers_set = set()
            stopped_early = False
            need_evidence_write = not (isinstance(cached, dict) and cached.get("file_sig") == file_sig)
            try:
                with ledger_path.open("rb") as f:
                    for _, _, _, kind, data in _iter_normalized_ledger_lines_from_handle(
                        f, rel_path,
                        endpoint_id=self.queue.endpoint_id,
                        tz_name=self.s.push_timezone,
                        default_room_id=self.s.room_id,
                    ):
                        if self.stop_event.is_set():
                            stopped_early = True
                            break
                        if kind != "record":
                            continue
                        payload, fp, audio_file, raw_spk_json, raw_trusted = data
                        if not audio_file:
                            continue
                        uid = payload["external_uid"]
                        audio_uids_set.add(uid)
                        for spk in _extract_speaker_ids_from_payload(payload):
                            file_speakers_set.add(spk)
                        if need_evidence_write:
                            ak = normalize_audio_key(audio_file, archive_root)
                            if ak:
                                ev_batch.append((ak, uid, raw_spk_json, bool(raw_trusted)))
                                if len(ev_batch) >= batch_limit:
                                    self.queue.record_audio_evidence_batch(ev_batch)
                                    ev_batch.clear()
                if ev_batch:
                    self.queue.record_audio_evidence_batch(ev_batch)
                    ev_batch.clear()
            except OSError:
                log.warning("声纹样片扫描读取失败（%s），稍后重试", rel_path)
                continue
            if stopped_early:
                break
            audio_uids = tuple(sorted(audio_uids_set))
            file_speakers = tuple(sorted(file_speakers_set))
            if not audio_uids:
                self._sample_scan_cache[ckey] = {"file_sig": file_sig, "has_audio": False}
                continue
            dirty_files.append((rel_path, ledger_path, file_sig, audio_uids, file_speakers))

        # U8：先完成全部新/变文件 audio_evidence 汇总，再允许重开 audio_missing 候选（防重开时新矛盾未登记）
        reopened = self.queue.reopen_audio_missing_candidates(url_key, archive_root)
        if reopened:
            self.wake.set()

        # 阶段 2：所有新/变文件证据均已落库后，再按批次核对已 ACK 指纹 + audio_evidence 开放候选（S7/U11/U12）
        def _process_candidate_batch(batch, missing_audio_flag):
            nonlocal added
            if not batch:
                return missing_audio_flag
            uids = [row[0]["external_uid"] for row in batch]
            delivered_fps = self.queue.delivered_fingerprints_for_uids(url_key, uids)
            if not delivered_fps:
                return missing_audio_flag
            uploaded_pairs, tracked_pairs = self.queue.existing_sample_candidates_for_uids(url_key, list(delivered_fps))
            ev_pairs = []
            for payload, _, audio_file, _, _ in batch:
                uid = payload["external_uid"]
                if uid in delivered_fps:
                    ak = normalize_audio_key(audio_file, archive_root)
                    if ak:
                        ev_pairs.append((ak, uid))
            ev_map = self.queue.check_audio_evidence_batch(ev_pairs) if ev_pairs else {}
            for payload, fp, audio_file, raw_spk_json, raw_trusted in batch:
                uid = payload["external_uid"]
                saved_fp = delivered_fps.get(uid)
                if saved_fp is None:
                    continue
                if not saved_fp:
                    log.error("声纹样片扫描缺少可信历史指纹（%s），已暂停补样片", redact_uid(uid, secret))
                    continue
                if saved_fp != fp:
                    log.error("声纹样片扫描发现同号异稿冲突（%s），拒绝用篡改稿件补样片", redact_uid(uid, secret))
                    continue
                if not raw_trusted:
                    continue
                ak = normalize_audio_key(audio_file, archive_root)
                ev_state, ev_ish, ev_raw = ev_map.get((ak, uid), ("none", "", "")) if ak else ("none", "", "")
                if ev_state != "trusted":
                    continue
                # U12：比对第二遍实际读到的区间摘要与库内持久证据，发现两遍间改稿立即标冲突并阻断！
                try:
                    row_raw_list = json.loads(raw_spk_json) if raw_spk_json else []
                    row_ish = compute_intervals_sha256(row_raw_list) if isinstance(row_raw_list, list) else ""
                except Exception:
                    row_ish = ""
                if not row_ish or (ev_ish and row_ish != ev_ish):
                    if ak:
                        self.queue.record_audio_evidence_batch([(ak, uid, raw_spk_json, False)])
                    continue
                use_raw = ev_raw or raw_spk_json
                speakers = _extract_speaker_ids_from_payload(payload)
                if not speakers:
                    continue
                needy = []
                for spk in speakers:
                    have = known_counts.get(spk, 0) + active_queued.get(spk, 0)
                    if have >= MAX_SAMPLES_PER_SPEAKER:
                        continue
                    if (spk, uid) in uploaded_pairs or (spk, uid) in tracked_pairs:
                        continue
                    needy.append(spk)
                if not needy:
                    continue
                audio_path = resolve_safe_audio_path(audio_file, archive_root)
                if audio_path is None or not is_valid_ogg_file(audio_path):
                    missing_audio_flag = True
                    continue
                try:
                    raw_spks_list = json.loads(use_raw) if use_raw else []
                    if not isinstance(raw_spks_list, list):
                        continue
                except Exception:
                    continue
                direct_ok = can_direct_read_single_speaker(audio_path, raw_spks_list, payload)
                if not ff_bin and not direct_ok:
                    continue
                if self.queue.enqueue_sample_backfill(
                    url_key, payload, audio_file, needy, fingerprint=fp,
                    raw_speakers_json=use_raw, needs_ffmpeg=(not direct_ok),
                    expected_intervals_sha256=row_ish,
                ):
                    added += 1
                    for spk in needy:
                        active_queued[spk] = active_queued.get(spk, 0) + 1
                        tracked_pairs.add((spk, uid))
            return missing_audio_flag

        for rel_path, ledger_path, file_sig, audio_uids, file_speakers in dirty_files:
            if self.stop_event.is_set():
                break
            ckey = (url_key, rel_path)
            batch = []
            stopped_early = False
            missing_audio_flag = False
            # U11：在调用 delivered_fingerprints_for_uids 之前先采样本文件 ACK 水位快照！
            pre_uid_acked_sig = self.queue.acked_watermark_for_uids(url_key, audio_uids)
            try:
                with ledger_path.open("rb") as f:
                    for _, _, _, kind, data in _iter_normalized_ledger_lines_from_handle(
                        f, rel_path,
                        endpoint_id=self.queue.endpoint_id,
                        tz_name=self.s.push_timezone,
                        default_room_id=self.s.room_id,
                    ):
                        if self.stop_event.is_set():
                            stopped_early = True
                            break
                        if kind != "record":
                            continue
                        payload, fp, audio_file, raw_spk_json, raw_trusted = data
                        if not audio_file:
                            continue
                        batch.append((payload, fp, audio_file, raw_spk_json, raw_trusted))
                        if len(batch) >= batch_limit:
                            missing_audio_flag = _process_candidate_batch(batch, missing_audio_flag)
                            batch.clear()
                missing_audio_flag = _process_candidate_batch(batch, missing_audio_flag)
                post_uid_acked_sig = self.queue.acked_watermark_for_uids(url_key, audio_uids)
                post_reset_epoch = self.queue.sample_reset_epoch(url_key)
                # U11：仅当扫描期间该文件 ACK 水位与 reset_epoch 均未变化时才写入缓存，防漏补并发 ACK！
                if (not stopped_early
                        and post_uid_acked_sig == pre_uid_acked_sig
                        and post_reset_epoch == reset_epoch):
                    self._sample_scan_cache[ckey] = {
                        "file_sig": file_sig,
                        "has_audio": True,
                        "missing_audio": missing_audio_flag,
                        "has_ffmpeg": has_ff,
                        "reset_epoch": reset_epoch,
                        "file_speakers": file_speakers,
                        "counts_sig": tuple((s, known_counts.get(s, 0)) for s in file_speakers),
                        "active_sig": tuple((s, active_queued.get(s, 0)) for s in file_speakers),
                        "audio_uids": audio_uids,
                        "uid_acked_sig": pre_uid_acked_sig,
                    }
            except OSError:
                log.warning("声纹样片扫描读取失败（%s），稍后重试", rel_path)
                continue

        if added:
            self.wake.set()
        return added + reopened

    def _compute_backoff_delay(self, status_code, headers):
        """R5：纯计算退避时长，不在条件事务成功前提前修改本实例退避状态！"""
        next_failures = self._backoff_failures + 1
        exp_delay = min(_MAX_BACKOFF_SEC, self.s.push_retry_sec * (2 ** min(next_failures - 1, 6)))
        retry_after = None
        if status_code in (429, 503) and headers is not None:
            retry_after = parse_retry_after(headers.get("Retry-After"))
        delay = retry_after if retry_after is not None else exp_delay
        return max(0.1, min(_MAX_RETRY_AFTER_SEC, delay))

    def _apply_local_backoff(self, delay):
        self._backoff_failures += 1
        self._next_retry_delay = delay
        self._endpoint_backoff_until = time.monotonic() + delay

    def _persist_backoff_if_rate_limited(self, status_code, headers, url_key, uid, lease_version, delay, source="items"):
        """R5/N8：仅当条件写事务返回 True（租约仍有效）时才返回 True 并应用本地冷却。"""
        has_retry_after = headers is not None and bool(headers.get("Retry-After"))
        if status_code == 429 or has_retry_after:
            return self.queue.set_target_backoff_atomic(url_key, uid, lease_version, delay, source=source)
        if source == "sample_backfill":
            return self.queue.release_sample_backfill_lease(url_key, uid, lease_version)
        return self.queue.release_item_lease(url_key, uid, lease_version)

    def _reset_backoff(self):
        self._backoff_failures = 0
        self._next_retry_delay = self.s.push_retry_sec
        self._endpoint_backoff_until = 0.0

    def _attach_speaker_samples(self, url_key, payload, audio_file, target_speakers=None,
                                is_backfill=False, raw_speakers_json="", raw_speakers_trusted=False,
                                source="items", lease_version=None, expected_fp="",
                                missing_audio_out=None, evidence_out=None):
        """S6/S7/S8/S11/K7/M8/M9/N5：严格校验持久 audio_evidence；冲突一律禁用音频；无音频无暂存直接跳过。"""
        empty = ([], set(), set(), set())
        if not url_key:
            return empty
        needy = set()
        try:
            uid = payload["external_uid"]
            candidates = target_speakers if target_speakers is not None else _extract_speaker_ids_from_payload(payload)
            if not candidates:
                return empty
            needy = self.queue.speakers_needing_samples(url_key, set(candidates))
            if not needy:
                return empty

            staged = self.queue.load_staged_samples(url_key, uid)
            # N5：无本地音频且无暂存时直接发纯文字，绝不逐条从头回读台账！
            if not audio_file and not staged:
                return [], set(), set(), set(needy)

            archive_root = self.s.path("archive_root")
            # S6/S7：发送前强制核对持久 audio_evidence，若已冲突则彻底禁用音频（含直读、暂存与裁剪）！
            ev_state, ev_ish, ev_raw = ("none", "", "")
            if audio_file:
                ev_state, ev_ish, ev_raw = self.queue.check_audio_evidence(audio_file, uid)
                if ev_state == "conflict":
                    return [], set(), set(), set(needy)

            raw_src = (ev_raw if (ev_state == "trusted" and ev_raw) else raw_speakers_json)
            raw_src = raw_src if isinstance(raw_src, str) else ""
            raw_speakers = None
            if (ev_state == "trusted" or raw_speakers_trusted) and raw_src.strip():
                try:
                    parsed_raw = json.loads(raw_src)
                    if has_trusted_raw_speakers(parsed_raw):
                        raw_speakers = parsed_raw
                except Exception:
                    raw_speakers = None

            if raw_speakers is None:
                fp = expected_fp or _payload_fingerprint(payload)
                recovered, rec_trusted = _recover_raw_speakers_from_ledger(
                    archive_root, payload, fp,
                    self.queue.endpoint_id, self.s.push_timezone, self.s.room_id,
                    audio_file=audio_file,
                )
                if recovered == "__CONFLICT__":
                    log.error("声纹样片准备检测到原稿指纹冲突，跳过音频仅发文字")
                    return [], set(), set(), set(needy)
                if rec_trusted and recovered:
                    try:
                        parsed_rec = json.loads(recovered)
                        if has_trusted_raw_speakers(parsed_rec):
                            raw_speakers = parsed_rec
                    except Exception:
                        raw_speakers = None

            if raw_speakers is None:
                # M8：缺乏可信未过滤原始区间证据，一律禁用音频（含直读、暂存与裁剪）！
                return [], set(), set(), set(needy)

            intervals_sha = compute_intervals_sha256(raw_speakers)
            # S8：若 item 自带 raw_speakers 与台账更新后不一致且持久证据未冲突，以当前已验证区间摘要为准
            if ev_state == "trusted" and ev_ish and intervals_sha != ev_ish:
                return [], set(), set(), set(needy)

            if evidence_out is not None and audio_file:
                ak_out = normalize_audio_key(audio_file, archive_root)
                if ak_out:
                    evidence_out["audio_key"] = ak_out
                    evidence_out["intervals_sha256"] = intervals_sha

            budget = _SAMPLE_BACKFILL_BUDGET_SEC if is_backfill else _SAMPLE_REALTIME_BUDGET_SEC
            deadline = time.monotonic() + budget
            should_abort = (lambda: self.queue.has_realtime_pending(url_key=url_key)) if is_backfill else None

            def _on_stage(spk, clip_window, data, probed_ms, quote_text, occurred_at,
                          validator_version, ish=""):
                return self.queue.stage_and_get_sample(
                    url_key, uid, spk, clip_window, data, probed_ms, quote_text, occurred_at,
                    validator_version=validator_version,
                    intervals_sha256=ish or intervals_sha,
                    source=source, lease_version=lease_version,
                    require_owner=(lease_version is not None),
                )

            return extract_speaker_samples_ex(
                payload, audio_file, archive_root, needy,
                staged_samples=staged, on_stage=_on_stage,
                deadline_monotonic=deadline, should_abort=should_abort,
                raw_speakers=raw_speakers,
                intervals_sha256=intervals_sha,
                missing_audio_out=missing_audio_out,
            )
        except Exception as e:
            # M9：异常分支将所有未分类待处理说话人归入 transient_failed，保证有限退避而非忙循环
            log.warning("声纹样片准备失败（%s），记为临时失败退避", type(e).__name__)
            fallback = needy if needy else set(target_speakers or _extract_speaker_ids_from_payload(payload))
            return [], set(), fallback, set()

    def _send_wire_bytes(self, cfg, body_bytes):
        """S1/U2/V1：非 200 响应头到达即关流保留状态与头；200 响应执行总墙钟限时 read1，底层协议错误统一转 RequestException。"""
        import requests
        import urllib3.exceptions
        timeout = float(self.s.push_timeout_sec)
        deadline = time.monotonic() + timeout
        timed_out = threading.Event()
        with requests.Session() as session:
            session.trust_env = False
            resp = session.post(
                cfg.url,
                data=body_bytes,
                headers={
                    "Content-Type": "application/json; charset=utf-8",
                    "Authorization": "Bearer " + cfg.token,
                },
                timeout=(min(timeout, 10.0), timeout),
                allow_redirects=False,
                stream=True,
            )
            timer = None
            try:
                if not isinstance(resp, requests.Response):
                    return resp
                status_code = resp.status_code
                headers_copy = resp.headers.copy()
                # U2：非 200（401/429/400/404/405/413/502/503/3xx 等）立即保留状态与响应头并关流，
                # 绝不因大体积 HTML 错误正文（>256 KiB）或截断短包丢失 401 暂停 / 429 冷却！
                if status_code != 200:
                    return _BoundedResponse(status_code, headers_copy, b"")

                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    _close_response_socket(resp)
                    raise requests.exceptions.Timeout("响应读取超出总时限")

                def _abort_slow_read():
                    timed_out.set()
                    _close_response_socket(resp)

                timer = threading.Timer(max(0.01, remaining), _abort_slow_read)
                timer.daemon = True
                timer.start()

                chunks = []
                total = 0
                raw = getattr(resp, "raw", None)
                sock = _get_response_socket(resp)
                read_fn = getattr(raw, "read1", None)
                try:
                    while True:
                        rem = deadline - time.monotonic()
                        if timed_out.is_set() or rem <= 0:
                            timed_out.set()
                            raise requests.exceptions.Timeout("响应读取超出总时限")
                        if sock is not None:
                            try:
                                sock.settimeout(max(0.01, rem))
                            except OSError:
                                pass
                        if callable(read_fn):
                            chunk = read_fn(8192, decode_content=True)
                        else:
                            chunk = resp.raw.read(1, decode_content=True)
                        if timed_out.is_set() or time.monotonic() >= deadline:
                            timed_out.set()
                            raise requests.exceptions.Timeout("响应读取超出总时限")
                        if not chunk:
                            break
                        total += len(chunk)
                        if total > _MAX_HTTP_RESPONSE_BYTES:
                            raise requests.exceptions.ContentDecodingError("响应体超出大小上限")
                        chunks.append(chunk)
                except requests.RequestException:
                    raise
                except (urllib3.exceptions.HTTPError, OSError, EOFError) as e:
                    # V1：底层 read1 抛出的 ProtocolError/IncompleteRead/OSError 统一转 RequestException，
                    # 保证泵循环正常释放租约并按常规可重试异常处理，绝不逸出卡死租约！
                    if timed_out.is_set() or time.monotonic() >= deadline:
                        raise requests.exceptions.Timeout("响应读取超出总时限") from None
                    raise requests.exceptions.ConnectionError("响应流中断：%s" % type(e).__name__) from None
                except Exception as e:
                    if timed_out.is_set() or time.monotonic() >= deadline:
                        raise requests.exceptions.Timeout("响应读取超出总时限") from None
                    raise requests.exceptions.ConnectionError("响应读取异常：%s" % type(e).__name__) from None
                if timed_out.is_set() or time.monotonic() >= deadline:
                    raise requests.exceptions.Timeout("响应读取超出总时限")
                return _BoundedResponse(status_code, headers_copy, b"".join(chunks))
            finally:
                if timer is not None:
                    timer.cancel()
                resp.close()

    def _advance_backfill_throttle(self):
        if self.s.backfill_interval_sec > 0:
            self._next_backfill_at = time.monotonic() + self.s.backfill_interval_sec

    def _pump_sample_backfill_once(self, cfg, url_key):
        ff_bin = resolve_ffmpeg()
        sb = self.queue.claim_next_sample_backfill(
            url_key, has_ffmpeg=bool(ff_bin), lease_ttl=self._lease_ttl(is_backfill=True)
        )
        if sb is None:
            return None
        uid = sb["external_uid"]
        lease_version = sb["lease_version"]
        payload = sb["payload"]
        target_speakers = sb["target_speakers"]
        needy = self.queue.speakers_needing_samples(url_key, target_speakers)
        already_full = [s for s in target_speakers if s not in needy]
        if not needy:
            self.queue.commit_zero_samples_atomic(
                url_key, uid, target_speakers, lease_version,
                already_full_speakers=already_full,
            )
            self._last_priority = PRIORITY_REALTIME
            return True

        audio_missing = set()
        samples, deferred, transient_failed, unavailable = self._attach_speaker_samples(
            url_key, payload, sb["audio_file"], target_speakers=needy,
            is_backfill=True, raw_speakers_json=sb.get("raw_speakers") or "",
            raw_speakers_trusted=True,
            source="sample_backfill", lease_version=lease_version,
            expected_fp=sb.get("fingerprint") or "",
            missing_audio_out=audio_missing,
        )
        if self.queue.has_realtime_pending(url_key=url_key):
            self.queue.release_sample_backfill_lease(url_key, uid, lease_version, deferred_speakers=deferred)
            self._last_priority = PRIORITY_REALTIME
            return True

        samples, body_bytes, too_large, pack_deferred = _partition_samples_by_wire_budget(
            payload, samples, hard_bytes=_MAX_HARD_WIRE_BYTES
        )
        unavailable = set(unavailable) | {s["speaker"] for s in too_large}
        deferred = set(deferred) | {s["speaker"] for s in pack_deferred}
        kept_spks = {s["speaker"] for s in samples}

        if not samples:
            self.queue.commit_zero_samples_atomic(
                url_key, uid, target_speakers, lease_version,
                deferred_speakers=deferred,
                transient_failed_speakers=transient_failed,
                unavailable_speakers=unavailable,
                already_full_speakers=already_full,
                audio_missing_speakers=audio_missing,
            )
            if unavailable:
                self._wake_rescan()
            self._last_priority = PRIORITY_REALTIME
            return True

        # S2/M7/N9：低优最终 POST 前取得写锁采时，原子校验租约+实时抢占并续租覆盖总请求时限！
        send_ttl = max(_LEASE_TTL_SEC, float(self.s.push_timeout_sec) + 30.0)
        if not self.queue.verify_sample_backfill_lease(
            url_key, uid, lease_version, check_realtime_preempt=True, lease_ttl=send_ttl
        ):
            self.queue.release_sample_backfill_lease(url_key, uid, lease_version, deferred_speakers=deferred)
            self._last_priority = PRIORITY_REALTIME
            return True

        self._last_priority = PRIORITY_BACKFILL
        try:
            import requests
        except ImportError:
            log.error("缺少依赖 requests，无法发送推送")
            self.queue.release_sample_backfill_lease(url_key, uid, lease_version)
            return False
        try:
            try:
                resp = self._send_wire_bytes(cfg, body_bytes)
            finally:
                self._advance_backfill_throttle()
        except ValueError:
            log.warning("声纹样片补传收到畸形响应头，保留重试（ValueError）")
            self.queue.release_sample_backfill_lease(url_key, uid, lease_version)
            return False
        except requests.RequestException as e:
            log.warning("声纹样片补传未送达，稍后重试：%s", type(e).__name__)
            self.queue.release_sample_backfill_lease(url_key, uid, lease_version)
            return False
        if resp.status_code in (401, 403):
            if self.queue.set_target_halted_atomic(url_key, uid, lease_version, source="sample_backfill"):
                log.error("推送鉴权失败或接入点已停用，已暂停该目标发送")
            return False
        if resp.status_code in _BACKOFF_HTTP_CODES:
            delay = self._compute_backoff_delay(resp.status_code, resp.headers)
            if self._persist_backoff_if_rate_limited(
                resp.status_code, resp.headers, url_key, uid, lease_version, delay, source="sample_backfill"
            ):
                self._apply_local_backoff(delay)
                log.warning("声纹样片补传收到 HTTP %d，退避 %.1fs 后重试（不丢段）", resp.status_code, delay)
            return False
        if resp.status_code in (400, 409, 413):
            ok, _ = self.queue.commit_sample_backfill_atomic(
                url_key, uid, target_speakers, samples, None,
                set(_extract_speaker_ids_from_payload(payload)), None, outcome="rejected",
                deferred_speakers=deferred, transient_failed_speakers=transient_failed,
                unavailable_speakers=unavailable, already_full_speakers=already_full,
                audio_missing_speakers=audio_missing,
                lease_version=lease_version, require_owner=True,
            )
            if ok:
                log.warning(
                    "声纹样片补传返回 HTTP %d（分段 %s），仅隔离本包已发说话人候选",
                    resp.status_code, redact_uid(uid, cfg.token),
                )
                self._wake_rescan()
            return ok
        if resp.status_code in _REDIRECT_CODES:
            location = redact_location(resp.headers.get("Location", ""), secret=cfg.token)
            self.queue.release_sample_backfill_lease(url_key, uid, lease_version)
            log.warning("声纹样片补传收到 HTTP %s 重定向至 %s，稍后重试", resp.status_code, location)
            return False
        if resp.status_code != 200:
            self.queue.release_sample_backfill_lease(url_key, uid, lease_version)
            log.warning("声纹样片补传回执 HTTP %s，稍后重试", resp.status_code)
            return False
        try:
            body = resp.json(object_pairs_hook=_receipt_object)
        except (ValueError, RecursionError):
            attempts, exhausted, _ = self.queue.record_sample_receipt_failure_atomic(
                url_key, uid, target_speakers, samples, lease_version,
                deferred_speakers=deferred, transient_failed_speakers=transient_failed,
                unavailable_speakers=unavailable,
            )
            log.warning("声纹样片补传回执无法解析，独立退避重试")
            if attempts:
                self._item_backed_off = True
            if exhausted:
                self._wake_rescan()
            return False
        matched = receipt_matches(body, self.queue.endpoint_id, uid, sent_sample_count=len(samples))
        if matched == "pending_review":
            ok, _ = self.queue.commit_sample_backfill_atomic(
                url_key, uid, target_speakers, samples, None, set(), None,
                outcome="pending_review", deferred_speakers=deferred,
                transient_failed_speakers=transient_failed, unavailable_speakers=unavailable,
                already_full_speakers=already_full, audio_missing_speakers=audio_missing,
                lease_version=lease_version, require_owner=True,
            )
            return ok
        if matched is not True:
            attempts, exhausted, _ = self.queue.record_sample_receipt_failure_atomic(
                url_key, uid, target_speakers, samples, lease_version,
                deferred_speakers=deferred, transient_failed_speakers=transient_failed,
                unavailable_speakers=unavailable,
            )
            log.warning("声纹样片补传未获相符确认（%s）", _describe_receipt_shape(body))
            if attempts:
                self._item_backed_off = True
            if exhausted:
                self._wake_rescan()
            return False
        self._reset_backoff()
        expected_spks = set(_extract_speaker_ids_from_payload(payload)) | kept_spks
        ok, reset_speakers = self.queue.commit_sample_backfill_atomic(
            url_key, uid, target_speakers, samples,
            body.get("speaker_sample_counts"), expected_spks, body.get("samples_stored"),
            deferred_speakers=deferred, transient_failed_speakers=transient_failed,
            unavailable_speakers=unavailable, already_full_speakers=already_full,
            audio_missing_speakers=audio_missing,
            lease_version=lease_version, require_owner=True,
        )
        if ok:
            self._sample_scan_generation += 1
            if reset_speakers or deferred or transient_failed or unavailable:
                self._wake_rescan()
            log.info("🎙️ 已补传分段 %s 声纹样片（%d 段）", redact_uid(uid, cfg.token), len(samples))
        return ok

    def pump_once(self):
        self._next_retry_delay = self.s.push_retry_sec
        self._item_backed_off = False
        try:
            cfg = resolve_push_config(self.s)
        except ValueError:
            return False
        if cfg.endpoint_id != self.queue.endpoint_id:
            return False
        url_key = push_target_key(cfg.url)
        now_mono = time.monotonic()

        if now_mono < self._endpoint_backoff_until:
            self._next_retry_delay = max(0.05, self._endpoint_backoff_until - now_mono)
            return False

        item = self.queue.claim_next_sendable(
            url_key=url_key, max_priority=PRIORITY_REALTIME, lease_ttl=self._lease_ttl(is_backfill=False)
        )
        if item is None:
            if self.stop_event.is_set():
                return None
            if now_mono < self._next_backfill_at:
                return None
            item = self.queue.claim_next_sendable(
                url_key=url_key, lease_ttl=self._lease_ttl(is_backfill=True)
            )
            if item is None:
                return self._pump_sample_backfill_once(cfg, url_key)

        item_prio = int(item.get("priority") or PRIORITY_REALTIME)
        origin = ORIGIN_BACKFILL if item_prio >= PRIORITY_BACKFILL else ORIGIN_REALTIME
        lease_version = item["lease_version"]
        downgraded_plain = bool(item.get("downgraded_plain"))
        payload = item["payload"]
        uid = item["external_uid"]
        fp = item.get("fingerprint") or _payload_fingerprint(payload)
        self._last_priority = item_prio

        item_evidence = {}
        if downgraded_plain:
            samples = []
        else:
            samples, _, _, _ = self._attach_speaker_samples(
                url_key, payload, item.get("audio_file") or "",
                is_backfill=(origin == ORIGIN_BACKFILL),
                raw_speakers_json=item.get("raw_speakers") or "",
                raw_speakers_trusted=bool(item.get("raw_speakers_trusted")),
                source="items", lease_version=lease_version, expected_fp=fp,
                evidence_out=item_evidence,
            )
            if origin == ORIGIN_BACKFILL and self.queue.has_realtime_pending(url_key=url_key):
                self.queue.release_item_lease(url_key, uid, lease_version)
                self._last_priority = PRIORITY_REALTIME
                return True

        samples, body_bytes, _, _ = _partition_samples_by_wire_budget(
            payload, samples, hard_bytes=_MAX_HARD_WIRE_BYTES
        )
        # Keep sample selection unchanged. Spend only spare bytes on extensions.
        ticket = None
        retried_legacy = False
        sync = self.sync
        if item_prio == PRIORITY_REALTIME and sync and now_mono >= self._sync_retry_at:
            ticket = sync.prepare(url_key, cfg.endpoint_id)
            if ticket:
                candidate = _serialize_wire_bytes(dict(payload, speaker_sync=ticket[1]), samples)
                if len(candidate) <= _MAX_HARD_WIRE_BYTES:
                    body_bytes = candidate
                else:
                    ticket = None
        if len(body_bytes) > _MAX_HARD_WIRE_BYTES:
            ok = self.queue.mark_failed(
                uid, "纯文字载荷超出 4 MiB 上限", url_key=url_key,
                lease_version=lease_version, require_owner=True,
            )
            if origin == ORIGIN_BACKFILL:
                self._advance_backfill_throttle()
            if ok:
                log.error("分段 %s 纯文字载荷超出 4 MiB 上限，已隔离", redact_uid(uid, cfg.token))
            return ok

        # S2/U9/M7/N9：最终 POST 前取得写锁采时，原子校验租约+抢占+音频证据仍可信且未变，并续租覆盖总请求时限！
        send_ttl = max(_LEASE_TTL_SEC, float(self.s.push_timeout_sec) + 30.0)
        verify_ak = item_evidence.get("audio_key", "") if samples else ""
        verify_ish = item_evidence.get("intervals_sha256", "") if samples else ""
        if not self.queue.verify_item_lease(
            url_key, uid, lease_version,
            check_realtime_preempt=(origin == ORIGIN_BACKFILL),
            lease_ttl=send_ttl,
            expected_audio_key=verify_ak,
            expected_intervals_sha256=verify_ish,
        ):
            self.queue.release_item_lease(url_key, uid, lease_version)
            if origin == ORIGIN_BACKFILL:
                self._last_priority = PRIORITY_REALTIME
                return True
            return False

        try:
            import requests
        except ImportError:
            log.error("缺少依赖 requests，无法发送推送")
            self.queue.release_item_lease(url_key, uid, lease_version)
            return False
        try:
            try:
                resp = self._send_wire_bytes(cfg, body_bytes)
                if ticket and resp.status_code == 400:
                    # Legacy strict field allowlist. Repeat the same facts and samples.
                    ticket = None
                    retried_legacy = True
                    if not self.queue.verify_item_lease(
                        url_key, uid, lease_version, lease_ttl=send_ttl,
                        check_realtime_preempt=(origin == ORIGIN_BACKFILL),
                        expected_audio_key=verify_ak, expected_intervals_sha256=verify_ish,
                    ):
                        self.queue.release_item_lease(url_key, uid, lease_version)
                        return False
                    resp = self._send_wire_bytes(cfg, _serialize_wire_bytes(payload, samples))
                if samples and resp.status_code in (400, 413):
                    # A rejection without speaker_sync implicates the samples
                    # or text. Success without samples cannot prove legacy UM.
                    retried_legacy = False
                    log.warning(
                        "分段 %s 带样片返回 HTTP %d，降级为纯文字重试",
                        redact_uid(uid, cfg.token), resp.status_code,
                    )
                    self.queue.mark_downgraded_plain(url_key, uid, lease_version)
                    if origin == ORIGIN_BACKFILL:
                        self.queue.release_item_lease(url_key, uid, lease_version)
                        return True
                    samples = []
                    ticket = None
                    body_bytes = _serialize_wire_bytes(payload, [])
                    if len(body_bytes) > _MAX_HARD_WIRE_BYTES:
                        return self.queue.mark_failed(
                            uid, "纯文字载荷超出 4 MiB 上限", url_key=url_key,
                            lease_version=lease_version, require_owner=True,
                        )
                    # 纯文本 POST 前再续租，包括已去掉同步字段重试过的分段。
                    renew_ttl = max(_LEASE_TTL_SEC, float(self.s.push_timeout_sec) + 30.0)
                    if not self.queue.renew_item_lease(url_key, uid, lease_version, lease_ttl=renew_ttl):
                        return False
                    resp = self._send_wire_bytes(cfg, body_bytes)
                if resp.status_code in (400, 413):
                    rejected = "原载荷" if retried_legacy else "纯文字"
                    ok = self.queue.mark_failed(
                        uid, f"HTTP {resp.status_code} {rejected}拒收",
                        url_key=url_key, lease_version=lease_version, require_owner=True,
                    )
                    if ok:
                        log.error("分段 %s %s返回 HTTP %d，已隔离避免堵死队首",
                                  redact_uid(uid, cfg.token), rejected, resp.status_code)
                    return ok
            finally:
                if origin == ORIGIN_BACKFILL:
                    self._advance_backfill_throttle()
        except ValueError:
            self.queue.release_item_lease(url_key, uid, lease_version)
            log.warning("推送收到畸形响应头或重定向 URL，保留队首重试（ValueError）")
            return False
        except requests.RequestException as e:
            self.queue.release_item_lease(url_key, uid, lease_version)
            log.warning("推送未送达，保留原编号重试：%s", type(e).__name__)
            return False

        if resp.status_code in (401, 403):
            if self.queue.set_target_halted_atomic(url_key, uid, lease_version, source="items"):
                log.error("推送鉴权失败或接入点已停用，已暂停该目标发送")
            return False
        if resp.status_code in _BACKOFF_HTTP_CODES:
            delay = self._compute_backoff_delay(resp.status_code, resp.headers)
            if self._persist_backoff_if_rate_limited(
                resp.status_code, resp.headers, url_key, uid, lease_version, delay, source="items"
            ):
                self._apply_local_backoff(delay)
                log.warning("推送收到 HTTP %d，退避 %.1fs 后重试（不暂停队列、不丢段）", resp.status_code, delay)
            return False
        if resp.status_code == 409:
            self.queue.release_item_lease(url_key, uid, lease_version)
            log.error(
                "推送发生 HTTP 409 同号异稿冲突（分段 %s），保留队首不推进游标，需人工排查",
                redact_uid(uid, cfg.token),
            )
            return False
        if resp.status_code in _REDIRECT_CODES:
            location = redact_location(resp.headers.get("Location", ""), secret=cfg.token)
            self.queue.release_item_lease(url_key, uid, lease_version)
            log.warning(
                "推送收到 HTTP %s 重定向至 %s，疑似反向代理登录门拦截；"
                "请为 POST .../local-audio-archive/push/* 放行并透传 Authorization",
                resp.status_code, location,
            )
            return False
        if resp.status_code != 200:
            self.queue.release_item_lease(url_key, uid, lease_version)
            log.warning("推送回执 HTTP %s，保留原编号重试", resp.status_code)
            return False
        try:
            body = resp.json(object_pairs_hook=_receipt_object)
        except (ValueError, RecursionError):
            attempts, _, _ = self.queue.record_item_receipt_failure_atomic(url_key, uid, lease_version)
            if attempts:
                self._item_backed_off = True
            log.warning("推送未获相符确认，不推进游标（type=NoneType）")
            return False
        matched = receipt_matches(body, self.queue.endpoint_id, uid, sent_sample_count=len(samples))
        if matched == "pending_review":
            self._reset_backoff()
            marked = self.queue.mark_pending_review(
                uid, "归属待核", url_key=url_key,
                lease_version=lease_version, require_owner=True,
            )
            if marked:
                self._consume_speaker_sync(url_key, ticket, retried_legacy, body)
            return marked
        if matched is not True:
            attempts, _, _ = self.queue.record_item_receipt_failure_atomic(url_key, uid, lease_version)
            if attempts:
                self._item_backed_off = True
            log.warning("推送未获相符确认，不推进游标（%s）", _describe_receipt_shape(body))
            return False
        self._reset_backoff()
        inserted = body["inserted"]
        expected_spks = set(_extract_speaker_ids_from_payload(payload)) | {s["speaker"] for s in samples}
        acked, reset_speakers = self.queue.commit_ack_atomic(
            url_key, uid, uploaded_samples=samples,
            server_counts=body.get("speaker_sample_counts"),
            expected_speakers=expected_spks,
            samples_stored=body.get("samples_stored"),
            lease_version=lease_version, require_owner=True,
        )
        if acked:
            self._consume_speaker_sync(url_key, ticket, retried_legacy, body)
            self._sample_scan_generation += 1
            if reset_speakers:
                self._wake_rescan()
            log.info(
                "📤 已推送分段 %s（inserted=%d，cursor=%d）",
                redact_uid(uid, cfg.token), inserted, self.queue.cursor_seq,
            )
        return acked

    def _backfill_loop(self):
        while not self.stop_event.is_set():
            try:
                self.scan_backfill_once()
                if not self.stop_event.is_set():
                    self.scan_sample_backfill_once()
            except Exception as e:
                log.error("历史补推扫描异常：%s", type(e).__name__)
            self._rescan_event.wait(timeout=self._rescan_interval_sec)
            self._rescan_event.clear()

    def _loop(self):
        while True:
            self.wake.clear()
            stopping = self.stop_event.is_set()
            try:
                result = self.pump_once()
                if result or self._item_backed_off:
                    continue
            except Exception as e:
                log.error("推送循环异常：%s", type(e).__name__)
                result = False
            if stopping and result is None:
                return
            if self.stop_event.is_set() and result is False:
                return
            now_mono = time.monotonic()
            wait_sec = self.s.push_retry_sec if result is None else self._next_retry_delay
            if self._endpoint_backoff_until > now_mono:
                wait_sec = min(wait_sec, max(0.05, self._endpoint_backoff_until - now_mono))
            if self._next_backfill_at > now_mono:
                wait_sec = min(wait_sec, max(0.05, self._next_backfill_at - now_mono))
            self.wake.wait(max(0.01, wait_sec))

    def start(self):
        if self.thread is None:
            can_backfill = False
            try:
                cfg = resolve_push_config(self.s)
                target = redact_push_url(cfg.url, secret=cfg.token)
                shown_ep = redact_endpoint_id(self.queue.endpoint_id, secret=cfg.token)
                can_backfill = True
            except ValueError:
                target = redact_push_url(self.s.push_url, secret=self.s.push_token)
                shown_ep = redact_endpoint_id(self.queue.endpoint_id, secret=self.s.push_token)
            log.info(
                "📤 已启动文字稿推送：目标=%s，endpoint_id=%s，pending=%d，halted=%s",
                target, shown_ep,
                self.queue.combined_pending_count(self._current_url_key()),
                self.queue.halted,
            )
            self.thread = threading.Thread(target=self._loop, name="office-asr-push", daemon=True)
            self.thread.start()
            if can_backfill and self._backfill_thread is None:
                self._backfill_thread = threading.Thread(
                    target=self._backfill_loop, name="office-asr-backfill", daemon=True
                )
                self._backfill_thread.start()

    def stop(self):
        self.stop_event.set()
        self.wake.set()
        self._rescan_event.set()
        if self._backfill_thread is not None:
            self._backfill_thread.join(timeout=self.s.push_timeout_sec)
        if self.thread is not None:
            self.thread.join(timeout=self.s.push_timeout_sec)
