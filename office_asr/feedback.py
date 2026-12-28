"""Local hand-off from the authenticated uploader to the ASR process.

Both containers mount the bank directory. The server never accepts group
assignments from a /transcribe client. No token or recording goes in this file.
"""

import hashlib
import json
import os
import re
import tempfile
import threading
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

_GENERATION = re.compile(r"[a-f0-9]{32}")
_DECIMAL = re.compile(r"[0-9]+")
_local_lock = threading.RLock()


@contextmanager
def exclusive(path):
    """Serialize snapshot transactions, including separate server processes."""
    with _local_lock:
        if not path:
            yield
            return
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        with open(str(path) + ".lock", "a+b") as lock:
            if os.name == "posix":
                import fcntl

                fcntl.flock(lock, fcntl.LOCK_EX)
            yield


def atomic_json(path, value):
    directory = Path(path).parent
    fd, temp = tempfile.mkstemp(dir=directory, suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as output:
            json.dump(value, output, allow_nan=False, ensure_ascii=False)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temp, path)
        if os.name == "posix":
            fd = os.open(directory, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
    finally:
        Path(temp).unlink(missing_ok=True)


def _opaque(value):
    # Legacy IDs are opaque text, not necessarily numeric or device-generated.
    # Retain the exact key, including spaces. Reject invalid UTF-8 surrogates.
    if not isinstance(value, str) or not value.strip() or "\0" in value:
        return False
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def _revision(value):
    if isinstance(value, str) and _DECIMAL.fullmatch(value):
        return value.lstrip("0") or "0"
    return None


def _valid_groups(groups):
    return (
        isinstance(groups, dict)
        and len(groups) <= 2000
        and all(_opaque(k) and _opaque(v) for k, v in groups.items())
    )


def _load(path):
    try:
        with open(path, encoding="utf-8") as src:
            data = json.load(src)
        if (
            isinstance(data, dict)
            and set(data)
            == {"schema", "scope", "session", "generation", "enabled", "revision", "groups"}
            and data.get("schema") == 2
            and isinstance(data.get("scope"), str)
            and re.fullmatch("[a-f0-9]{64}", data["scope"])
            and isinstance(data.get("session"), str)
            and _GENERATION.fullmatch(data["session"])
            and (
                data.get("generation") is None
                or (
                    isinstance(data["generation"], str)
                    and _GENERATION.fullmatch(data["generation"])
                )
            )
            and type(data.get("enabled")) is bool
            and _valid_groups(data.get("groups"))
            and (data["enabled"] or not data["groups"])
            and (
                (data.get("generation") and _revision(data.get("revision")) is not None)
                or (not data["enabled"] and data.get("revision") is None)
            )
        ):
            data["revision"] = _revision(data["revision"])
            return data
    except (OSError, ValueError, RecursionError):
        pass
    return {}


def bank_view(bank_path, generation, session):
    """A legacy request must not evict claimed rows or use another session's groups."""
    if not bank_path:
        return {}, set()
    data = _load(str(bank_path) + ".feedback")
    if data.get("generation") != generation or not data.get("enabled"):
        return {}, set()
    active = bool(session and data.get("session") == session)
    return data["groups"] if active else {}, set(data["groups"])


def feedback_for(bank_path, generation, session):
    return bank_view(bank_path, generation, session)[0]


def invalidate_feedback(bank_path, generation):
    if not bank_path:
        return
    path = str(bank_path) + ".feedback"
    if Path(path).exists():
        with exclusive(path):
            data = _load(path)
            if data:
                data.update(generation=generation, revision=None, enabled=False, groups={})
                atomic_json(path, data)


class SpeakerSync:
    """Only the capture that owns the current binding may install a snapshot."""

    def __init__(self, bank_path, url_key, endpoint, asr_url, room):
        self.path = str(bank_path) + ".feedback"
        self.session = uuid4().hex
        self.scope = hashlib.sha256(
            json.dumps([url_key, endpoint, asr_url, room]).encode()
        ).hexdigest()
        self.target = (url_key, endpoint)
        self.generation = None
        with exclusive(self.path):
            data = _load(self.path)
            if data.get("scope") != self.scope:
                data = self._empty(None)
            data["session"] = self.session
            atomic_json(self.path, data)

    def _empty(self, generation):
        return {
            "schema": 2,
            "scope": self.scope,
            "session": self.session,
            "generation": generation,
            "revision": None,
            "enabled": False,
            "groups": {},
        }

    def observe(self, generation):
        """Learn the current generation only from a live ASR response."""
        if not isinstance(generation, str) or not _GENERATION.fullmatch(generation):
            self.generation = None
            return
        with exclusive(self.path):
            data = _load(self.path)
            if data and data.get("session") != self.session:
                return
            if data.get("generation") != generation or data.get("scope") != self.scope:
                self.generation = None
                atomic_json(self.path, self._empty(generation))
            self.generation = generation

    def prepare(self, url_key, endpoint):
        if self.target != (url_key, endpoint) or not self.generation:
            return None
        data = _load(self.path)
        if data and (
            data.get("session") != self.session
            or data.get("generation") != self.generation
            or data.get("scope") != self.scope
        ):
            return None
        request = {"v": 1}
        if data.get("enabled"):
            request["known_revision"] = data["revision"]
        return self.generation, request, self.session

    def accept(self, ticket, reply):
        if not ticket or not isinstance(reply, dict):
            return False
        gen, request, session = ticket
        if session != self.session:
            return False
        rev = _revision(reply.get("revision"))
        enabled, same = reply.get("enabled"), reply.get("unchanged")
        groups = reply.get("groups")
        keys = {"v", "endpoint_id", "revision", "enabled", "unchanged"}
        if (
            type(reply.get("v")) is not int
            or reply["v"] != 1
            or reply.get("endpoint_id") != self.target[1]
            or rev is None
            or type(enabled) is not bool
            or type(same) is not bool
        ):
            return False
        if same:
            if set(reply) != keys or not enabled or request.get("known_revision") != rev:
                return False
        elif (
            set(reply) != keys | {"groups"} or not _valid_groups(groups) or (not enabled and groups)
        ):
            return False
        with exclusive(self.path):
            data = _load(self.path)
            if not data and self.generation == gen and not same:
                data = self._empty(gen)
            if (
                data.get("session") != self.session
                or gen != data.get("generation")
                or data.get("scope") != self.scope
                or self.generation != gen
            ):
                return False
            current = data["revision"]
            if same:
                return data["enabled"] and rev == current
            if current is not None:
                if (len(rev), rev) < (len(current), current):
                    return False
                if rev == current and not data["enabled"] and enabled:
                    return False
            data.update(enabled=enabled, revision=rev, groups=groups)
            atomic_json(self.path, data)
            return True
