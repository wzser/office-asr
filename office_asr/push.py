# 有效转写落盘后异步送稿。所有网络调用均在台账与队列事务外执行。
from __future__ import annotations

import hashlib
import json
import logging
import math
import sqlite3
import threading
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID, uuid4, uuid5
from zoneinfo import ZoneInfo

from .archive import append_ledger

log = logging.getLogger(__name__)
DEFAULT_TIMEZONE = "Asia/Shanghai"
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def to_epoch_ms(dt, tz_name=DEFAULT_TIMEZONE):
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=ZoneInfo(tz_name))
    delta = dt.astimezone(timezone.utc) - EPOCH
    return (delta.days * 86400 + delta.seconds) * 1000 + delta.microseconds // 1000


def push_configured(settings):
    return all(x.strip() for x in (settings.push_url, settings.push_token, settings.push_endpoint_id))


def stamp_record(record, start_dt, end_dt, settings, endpoint_id=None):
    """原段编号在追加前生成一次。发送顺序另由每点的入队序号决定。"""
    zone = ZoneInfo(settings.push_timezone)
    record.setdefault("segment_id", uuid4().hex)
    record["endpoint_id"] = endpoint_id if endpoint_id is not None else settings.push_endpoint_id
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


class Pusher:
    def __init__(self, settings):
        self.s = settings
        for name in ("push_timeout_sec", "push_retry_sec"):
            value = getattr(settings, name)
            if not math.isfinite(value) or value <= 0:
                raise ValueError("%s 必须是正数" % name)
        ZoneInfo(settings.push_timezone)
        self.queue = PushQueue(settings.path("archive_root"), settings.push_endpoint_id)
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
        stamp_record(record, start_dt, end_dt, self.s)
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
        if not push_configured(self.s) or self.s.push_endpoint_id != self.queue.endpoint_id:
            return False
        item = self.queue.next_sendable()
        if item is None:
            return None
        payload = item["payload"]
        import requests
        try:
            with requests.Session() as session:
                session.trust_env = False
                resp = session.post(
                    self.s.push_url, json=payload,
                    headers={"Authorization": "Bearer " + self.s.push_token},
                    timeout=self.s.push_timeout_sec, allow_redirects=False,
                )
        except requests.RequestException as e:
            log.warning("推送未送达，保留原编号重试：%s", type(e).__name__)
            return False
        if resp.status_code in (401, 403):
            self.queue.set_halted(True)
            log.error("推送鉴权失败或接入点已停用，已暂停该点发送")
            return False
        if resp.status_code != 200:
            log.warning("推送回执 HTTP %s，保留原编号重试", resp.status_code)
            return False
        try:
            body = resp.json(object_pairs_hook=_receipt_object)
        except ValueError:
            log.warning("推送回执无法解析，保留原编号重试")
            return False
        uid = item["external_uid"]
        matched = receipt_matches(body, self.queue.endpoint_id, uid)
        if matched == "pending_review":
            return self.queue.mark_pending_review(uid, "归属待核")
        if matched is not True:
            log.warning("推送未获相符确认，不推进游标")
            return False
        return self.queue.ack(uid)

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
            self.thread = threading.Thread(target=self._loop, name="office-asr-push", daemon=True)
            self.thread.start()

    def stop(self):
        # 回放 EOF 也交给同一个发送线程收尾，避免主线程并发重发在途段。
        self.stop_event.set()
        self.wake.set()
        if self.thread is not None:
            self.thread.join(timeout=self.s.push_timeout_sec)
