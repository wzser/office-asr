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
import sqlite3
import stat
import tempfile
import threading
from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID, uuid4, uuid5
from zoneinfo import ZoneInfo

from .archive import append_ledger

log = logging.getLogger(__name__)
DEFAULT_TIMEZONE = "Asia/Shanghai"
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_PUSH_PATH_MARKER = "/local-audio-archive/push/"
_PUSH_PATH_NO_SLASH = "/local-audio-archive/push"
_MISSING_ENDPOINT_MSG = "push_endpoint_id 留空时，推送 URL 路径须以 /local-audio-archive/push/<id> 结尾"
_ENDPOINT_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_REDIRECT_CODES = (301, 302, 303, 307, 308)
_CONTRACT_RECEIPT_KEYS = ("endpoint_id", "external_uid", "inserted", "status")
_SAFE_STATIC_REDIRECT_SEGMENTS = frozenset({
    "login", "signin", "sign-in", "logout", "auth", "sso", "oauth", "oauth2", "authorize", "callback",
})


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


def receipt_matches(body, endpoint_id, external_uid):
    """回执须关联到本次请求。仅有 inserted 时无法区分同内容重复与同号冲突。"""
    if (not isinstance(endpoint_id, str) or not endpoint_id
            or not isinstance(external_uid, str) or not external_uid
            or not isinstance(body, dict) or body.get("endpoint_id") != endpoint_id
            or body.get("external_uid") != external_uid):
        return False
    if (body.get("status") == "pending_review"
            and body.keys() == {"endpoint_id", "external_uid", "status"}):
        return "pending_review"
    inserted = body.get("inserted")
    return (body.keys() == {"endpoint_id", "external_uid", "inserted"}
            and type(inserted) is int and inserted in (0, 1))


def _receipt_object(pairs):
    # JSON 的重名键会被普通解码器悄悄覆盖，不能作为明确确认。
    body = dict(pairs)
    if len(body) != len(pairs):
        raise ValueError("回执含重复字段")
    return body


class PushQueue:
    """同一归档根目录共享写入断点。各点的序号、防重和确认状态独立。"""

    def __init__(self, archive_root, endpoint_id):
        if not endpoint_id:
            raise ValueError("缺少推送接入点")
        self.root = Path(archive_root)
        self.endpoint_id = endpoint_id
        self.path = self.root / "push_state" / "queue.sqlite3"
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with self._db() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS points (
                    endpoint_id TEXT PRIMARY KEY, replay_namespace TEXT NOT NULL, targets TEXT DEFAULT '[]',
                    send_after_ms INTEGER, halted INTEGER DEFAULT 0);
                CREATE TABLE IF NOT EXISTS items (
                    endpoint_id TEXT NOT NULL, seq INTEGER NOT NULL, external_uid TEXT NOT NULL, payload TEXT,
                    fingerprint TEXT NOT NULL, status TEXT NOT NULL, reason TEXT DEFAULT '',
                    PRIMARY KEY(endpoint_id, seq), UNIQUE(endpoint_id, external_uid));
                CREATE INDEX IF NOT EXISTS pending ON items(endpoint_id, status, seq);
                CREATE INDEX IF NOT EXISTS gaps ON items(endpoint_id, seq) WHERE status != 'acked';
                CREATE TABLE IF NOT EXISTS writing (
                    slot INTEGER PRIMARY KEY CHECK(slot=1), ledger TEXT, pos INTEGER, record TEXT);
            """)
            db.execute("INSERT OR IGNORE INTO points(endpoint_id,replay_namespace) VALUES (?,?)",
                       (endpoint_id, uuid4().hex))
        self.recover()

    @contextmanager
    def _db(self, write=False):
        # 每次独立连接，SQLite 在归档线程、后台线程和回放进程之间串行化本地写入。
        with closing(sqlite3.connect(self.path)) as db, db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA synchronous=EXTRA")
            if write:
                db.execute("BEGIN IMMEDIATE")
            yield db

    def _point(self):
        with self._db() as db:
            return db.execute("SELECT * FROM points WHERE endpoint_id=?", (self.endpoint_id,)).fetchone()

    @property
    def targets(self):
        return json.loads(self._point()["targets"])

    def replay_id(self, fingerprint):
        return uuid5(UUID(self._point()["replay_namespace"]), fingerprint).hex

    def set_targets(self, targets):
        # D1 复用同一个队列。只存线路名称与地址，凭证不入库。
        routes = [{"name": t["name"], "url": t["url"]} for t in targets]
        with self._db(write=True) as db:
            db.execute("UPDATE points SET targets=? WHERE endpoint_id=?",
                       (json.dumps(routes), self.endpoint_id))

    @property
    def send_after_ms(self):
        return self._point()["send_after_ms"]

    def set_send_after_ms(self, start_ms):
        with self._db(write=True) as db:
            db.execute("UPDATE points SET send_after_ms=? WHERE endpoint_id=?",
                       (start_ms, self.endpoint_id))

    @property
    def halted(self):
        return bool(self._point()["halted"])

    def set_halted(self, halted):
        with self._db(write=True) as db:
            db.execute("UPDATE points SET halted=? WHERE endpoint_id=?", (halted, self.endpoint_id))

    @property
    def cursor_seq(self):
        # 每次随确认事务持久化的逐段状态就是游标真源，待核缺口也必须计入。
        with self._db() as db:
            return db.execute("""
                SELECT COALESCE(
                    (SELECT MIN(seq)-1 FROM items WHERE endpoint_id=? AND status!='acked'),
                    (SELECT MAX(seq) FROM items WHERE endpoint_id=?), 0)
            """, (self.endpoint_id, self.endpoint_id)).fetchone()[0]

    @staticmethod
    def _enqueue(db, payload):
        ep, uid = payload["endpoint_id"], payload["external_uid"]
        if (not isinstance(uid, str) or not uid.strip() or not payload["full_text"].strip()
                or type(payload["start_ms"]) is not int or not payload.get("start_time")):
            return False
        after = db.execute("SELECT send_after_ms FROM points WHERE endpoint_id=?", (ep,)).fetchone()[0]
        if after is not None and payload["start_ms"] < after:
            return False
        data = json.dumps(payload, ensure_ascii=False, sort_keys=True, allow_nan=False)
        fingerprint = hashlib.sha256(data.encode("utf-8")).hexdigest()
        prior = db.execute("SELECT fingerprint FROM items WHERE endpoint_id=? AND external_uid=?",
                           (ep, uid)).fetchone()
        if prior:
            if prior[0] != fingerprint:
                log.error("同一接入点分段编号冲突，保留原稿")
                return False
            return True
        db.execute("""
            INSERT INTO items(endpoint_id,seq,external_uid,payload,fingerprint,status)
            SELECT ?, COALESCE(MAX(seq),0)+1, ?, ?, ?, 'pending' FROM items WHERE endpoint_id=?
        """, (ep, uid, data, fingerprint, ep))
        return True

    def enqueue(self, payload):
        if payload["endpoint_id"] != self.endpoint_id:
            return False
        with self._db(write=True) as db:
            return self._enqueue(db, payload)

    def archive(self, ledger, record):
        """先持久化待追加的一行。只有台账已 fsync 后，发送线程才看得到对应队项。"""
        if record["endpoint_id"] != self.endpoint_id:
            raise ValueError("接入点不匹配")
        with self._db(write=True) as db:
            self._finish_write(db)
            # 同一文件并发回放时，另一个进程可能刚写完同一段。
            if db.execute("SELECT 1 FROM items WHERE endpoint_id=? AND external_uid=?",
                          (self.endpoint_id, record["segment_id"])).fetchone():
                self._enqueue(db, build_payload(record))  # 核对旧稿，不再追加第二行
                return False
            pos = ledger.stat().st_size if ledger.exists() else 0
            db.execute("INSERT INTO writing VALUES (1,?,?,?)",
                       (str(ledger.relative_to(self.root)), pos, json.dumps(record, ensure_ascii=False)))
        self.recover()
        return True

    def _finish_write(self, db):
        pending = db.execute("SELECT * FROM writing").fetchone()
        if pending:
            record = json.loads(pending["record"])
            append_ledger(self.root / pending["ledger"], record, offset=pending["pos"])
            self._enqueue(db, build_payload(record))
            db.execute("DELETE FROM writing")

    def recover(self):
        # 掉电只重放一次未完成的追加。不会读旧目录，也不会重置损坏的队列。
        with self._db(write=True) as db:
            self._finish_write(db)

    @staticmethod
    def _item(row):
        if row is not None:
            item = dict(row)
            if item["payload"]:
                item["payload"] = json.loads(item["payload"])
            return item

    def item(self, external_uid):
        with self._db() as db:
            return self._item(db.execute("SELECT * FROM items WHERE endpoint_id=? AND external_uid=?",
                                         (self.endpoint_id, external_uid)).fetchone())

    def pending_in_order(self):
        with self._db() as db:
            return [self._item(r) for r in db.execute(
                "SELECT * FROM items WHERE endpoint_id=? AND status='pending' ORDER BY seq",
                (self.endpoint_id,))]

    def pending_count(self):
        with self._db() as db:
            return db.execute(
                "SELECT COUNT(*) FROM items WHERE endpoint_id=? AND status='pending'",
                (self.endpoint_id,),
            ).fetchone()[0]

    def next_sendable(self):
        with self._db() as db:
            return self._item(db.execute("""
                SELECT items.* FROM items JOIN points USING(endpoint_id)
                WHERE endpoint_id=? AND status='pending' AND NOT halted ORDER BY seq LIMIT 1
            """, (self.endpoint_id,)).fetchone())

    def ack(self, external_uid):
        with self._db(write=True) as db:
            # 已确认只需保留防重指纹和原编号，不长期复制全文。
            return bool(db.execute("""
                UPDATE items SET status='acked', payload=NULL, reason=''
                WHERE endpoint_id=? AND external_uid=?
            """, (self.endpoint_id, external_uid)).rowcount)

    def mark_pending_review(self, external_uid, reason):
        with self._db(write=True) as db:
            return bool(db.execute("""
                UPDATE items SET status='pending_review', reason=?
                WHERE endpoint_id=? AND external_uid=? AND status='pending'
            """, (reason, self.endpoint_id, external_uid)).rowcount)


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


def _query_queue_counts(db_path, endpoint_id):
    uri = db_path.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        row = db.execute("SELECT halted FROM points WHERE endpoint_id=?", (endpoint_id,)).fetchone()
        halted = bool(row[0]) if row is not None else False
        rows = db.execute(
            "SELECT status, COUNT(*) FROM items WHERE endpoint_id=? GROUP BY status",
            (endpoint_id,),
        ).fetchall()
    counts = {status: count for status, count in rows}
    return {
        "exists": True,
        "pending": counts.get("pending", 0),
        "pending_review": counts.get("pending_review", 0),
        "halted": halted,
    }


def read_queue_status(archive_root, endpoint_id):
    """只读查看队列状态：统一快照至隔离临时目录再查询，绝不直开源库或创建辅助文件。"""
    path = Path(archive_root) / "push_state" / "queue.sqlite3"
    if _stat_or_none(path) is None:
        return {"exists": False, "pending": 0, "pending_review": 0, "halted": False}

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
            return _query_queue_counts(snap, endpoint_id)
    raise sqlite3.OperationalError(
        "队列只读快照在 %d 次重试后仍未取得一致视图" % _WAL_SNAPSHOT_ATTEMPTS
    ) from None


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
            "ok": True,
            "status": code,
            "summary": "连通且返回 HTTP 400（仅限先鉴权再拒绝空正文的约定接收端时代表鉴权通过且零写入）",
        }
    if code in (401, 403):
        return {"ok": False, "status": code, "summary": "密钥无效或接入点停用（HTTP %d）" % code}
    if 300 <= code < 400:
        location = redact_location(resp.headers.get("Location", ""), secret=cfg.token)
        return {
            "ok": False,
            "status": code,
            "summary": (
                "反向代理重定向拦截（HTTP %d -> %s）；"
                "请为 POST .../local-audio-archive/push/* 放行并透传 Authorization"
                % (code, location)
            ),
        }
    if code in (404, 405):
        return {"ok": False, "status": code, "summary": "路径或方法未放行（HTTP %d）" % code}
    return {"ok": False, "status": code, "summary": "探针返回非预期状态（HTTP %d）" % code}


class Pusher:
    def __init__(self, settings):
        self.s = settings
        for name in ("push_timeout_sec", "push_retry_sec"):
            value = getattr(settings, name)
            if not math.isfinite(value) or value <= 0:
                raise ValueError("%s 必须是正数" % name)
        ZoneInfo(settings.push_timezone)
        if (settings.push_url or "").strip() and (settings.push_token or "").strip():
            endpoint_id = resolve_push_config(settings).endpoint_id
        else:
            endpoint_id = resolve_push_endpoint_id(settings.push_url, settings.push_endpoint_id)
        self.queue = PushQueue(settings.path("archive_root"), endpoint_id)
        self.stop_event = threading.Event()
        self.wake = threading.Event()
        self.thread = None
        self.replay_digest = None
        self.replay_index = 0

    def replay_id(self, path, frames):
        """同点、同文件和同一切片再次回放时复用原号。音频指纹仅在本地参与计算。"""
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
        if not self.queue.archive(ledger, record):
            return False
        self.wake.set()
        return True

    def enqueue_record(self, record):
        """已落盘记录的显式重放入口，保留原编号和原时间。"""
        if (not (record.get("full_text") or "").strip() or not record.get("segment_id")
                or record.get("endpoint_id") != self.queue.endpoint_id
                or type(record.get("start_ms")) is not int or not record.get("start_time")):
            return False
        added = self.queue.enqueue(build_payload(record))
        if added:
            self.wake.set()
        return added

    def pump_once(self):
        try:
            cfg = resolve_push_config(self.s)
        except ValueError:
            return False
        if cfg.endpoint_id != self.queue.endpoint_id:
            return False
        item = self.queue.next_sendable()
        if item is None:
            return None
        payload = item["payload"]
        uid = item["external_uid"]
        try:
            import requests
        except ImportError:
            log.error("缺少依赖 requests，无法发送推送")
            return False
        try:
            with requests.Session() as session:
                session.trust_env = False
                resp = session.post(
                    cfg.url, json=payload,
                    headers={"Authorization": "Bearer " + cfg.token},
                    timeout=self.s.push_timeout_sec, allow_redirects=False,
                )
        except ValueError:
            log.warning("推送收到畸形响应头或重定向 URL，保留队首重试（ValueError）")
            return False
        except requests.RequestException as e:
            log.warning("推送未送达，保留原编号重试：%s", type(e).__name__)
            return False
        if resp.status_code in (401, 403):
            self.queue.set_halted(True)
            log.error("推送鉴权失败或接入点已停用，已暂停该点发送")
            return False
        if resp.status_code == 409:
            log.error(
                "推送发生 HTTP 409 同号异稿冲突（分段 %s），保留队首不推进游标，需人工排查",
                uid[:8],
            )
            return False
        if resp.status_code in _REDIRECT_CODES:
            location = redact_location(resp.headers.get("Location", ""), secret=cfg.token)
            log.warning(
                "推送收到 HTTP %s 重定向至 %s，疑似反向代理登录门拦截；"
                "请为 POST .../local-audio-archive/push/* 放行并透传 Authorization",
                resp.status_code, location,
            )
            return False
        if resp.status_code != 200:
            log.warning("推送回执 HTTP %s，保留原编号重试", resp.status_code)
            return False
        try:
            body = resp.json(object_pairs_hook=_receipt_object)
        except ValueError:
            log.warning("推送回执无法解析，保留原编号重试")
            return False
        matched = receipt_matches(body, self.queue.endpoint_id, uid)
        if matched == "pending_review":
            return self.queue.mark_pending_review(uid, "归属待核")
        if matched is not True:
            log.warning("推送未获相符确认，不推进游标（%s）", _describe_receipt_shape(body))
            return False
        inserted = body["inserted"]
        acked = self.queue.ack(uid)
        if acked:
            log.info("📤 已推送分段 %s（inserted=%d，cursor=%d）", uid[:8], inserted, self.queue.cursor_seq)
        return acked

    def _loop(self):
        while True:
            self.wake.clear()
            stopping = self.stop_event.is_set()
            try:
                result = self.pump_once()
                if result:
                    continue
            except Exception as e:
                log.error("推送循环异常：%s", type(e).__name__)
                result = False
            if result is None:  # 空闲时，新归档可以立即唤醒发送线程。
                if stopping:
                    return
                self.wake.wait(self.s.push_retry_sec)
            elif self.stop_event.wait(self.s.push_retry_sec):
                # 失败后按重试间隔等待。退出时保留队首，不能因新归档反复重试。
                return

    def start(self):
        if self.thread is None:
            try:
                cfg = resolve_push_config(self.s)
                target = redact_push_url(cfg.url, secret=cfg.token)
                shown_ep = redact_endpoint_id(self.queue.endpoint_id, secret=cfg.token)
            except ValueError:
                target = redact_push_url(self.s.push_url, secret=self.s.push_token)
                shown_ep = redact_endpoint_id(self.queue.endpoint_id, secret=self.s.push_token)
            log.info(
                "📤 已启动文字稿推送：目标=%s，endpoint_id=%s，pending=%d，halted=%s",
                target,
                shown_ep,
                self.queue.pending_count(),
                self.queue.halted,
            )
            self.thread = threading.Thread(target=self._loop, name="office-asr-push", daemon=True)
            self.thread.start()

    def stop(self):
        # 回放 EOF 也交给同一个发送线程收尾，避免主线程并发重发在途段。
        self.stop_event.set()
        self.wake.set()
        if self.thread is not None:
            self.thread.join(timeout=self.s.push_timeout_sec)
