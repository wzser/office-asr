"""Stable raw voiceprints. Identity is a revocable view, never a centroid."""

import hashlib
import json
import logging
import math
import os
import re
import secrets
import time
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

import numpy as np

from .feedback import atomic_json, bank_view, exclusive, invalidate_feedback

log = logging.getLogger(__name__)


def _norm(x):
    return x / np.maximum(np.linalg.norm(x, axis=-1, keepdims=True), 1e-9)


def _now():
    return time.strftime("%Y-%m-%d %H:%M:%S")


def raw_id(number):
    return f"spk_{number}"


def _person(number, groups):
    group = groups.get(raw_id(number))
    return ("group", group) if group else ("raw", number)


class SpeakerBank:
    def __init__(
        self,
        path=None,
        match_thr=0.60,
        max_speakers=64,
        max_weight=300.0,
        legacy_sha256="",
    ):
        self.path = Path(path).expanduser() if path else None
        self.match_thr = float(match_thr)
        self.capacity = max(0, min(64, int(max_speakers)))
        self.max_weight = max(1.0, float(max_weight))
        self.legacy_sha256 = legacy_sha256
        self.allocations = 0
        self._next_id = 0
        with exclusive(self.path):
            self.generation = None
            self.previous = None
            if not self.path:
                self._fresh()
            self._load()

    def _watermark(self):
        if not self.path:
            return self._next_id
        try:
            value = json.loads(Path(str(self.path) + ".watermark").read_bytes())
        except FileNotFoundError:
            return self._next_id
        if type(value) is not int or value < 0:
            raise ValueError("声纹编号高水位无效")
        return max(value, self._next_id)

    def _fresh(self):
        self.generation = uuid4().hex
        self.speakers = []
        # Keep a separate high water across bank loss or restoration. Only a
        # new generation takes a random jump. Normal allocations are sequential.
        self._next_id = self._watermark() + 10000 + secrets.randbelow(990000)
        self.previous = None

    def _load(self):
        if not self.path:
            return
        try:
            blob = self.path.read_bytes()
        except FileNotFoundError:
            self._replace_generation()
            return
        try:
            data = json.loads(blob)
            if not isinstance(data, dict) or not isinstance(data.get("speakers"), list):
                raise TypeError
            legacy = "generation" not in data
            if legacy:
                if hashlib.sha256(blob).hexdigest() != self.legacy_sha256:
                    raise ValueError
                generation = uuid4().hex
            else:
                generation = data["generation"]
                if data.get("schema") != 2 or not re.fullmatch("[0-9a-f]{32}", generation):
                    raise ValueError
            rows, ids = [], set()
            for s in data["speakers"]:
                sid = s["id"]
                center = np.asarray(s["center"], dtype=np.float64)
                weight = float(s["weight"])
                if (
                    type(sid) is not int
                    or sid < 0
                    or sid in ids
                    or center.ndim != 1
                    or not 1e-9 <= np.linalg.norm(center) < math.inf
                    or not 0 < weight < math.inf
                    or not all(
                        s.get(key) is None or isinstance(s[key], str)
                        for key in ("first_seen", "last_seen")
                    )
                    or (rows and rows[0]["center"].shape != center.shape)
                ):
                    raise ValueError
                ids.add(sid)
                rows.append(
                    {
                        "id": sid,
                        "center": _norm(center),
                        "weight": weight,
                        "hits": int(s.get("hits", 0)),
                        "first_seen": s.get("first_seen"),
                        "last_seen": s.get("last_seen"),
                    }
                )
            next_id = data["next_id"]
            if type(next_id) is not int or next_id <= max(ids, default=-1):
                raise ValueError
        except (ValueError, TypeError, KeyError, AttributeError, RecursionError, OverflowError):
            # Preserve unverified input for recovery, never inherit spk_0 etc.
            os.replace(self.path, str(self.path) + ".isolated-" + uuid4().hex)
            log.error("声纹库损坏或未确认旧库摘要，已隔离原件并启用独立编号")
            self._replace_generation()
            return
        if generation != self.generation:
            self.previous = None
        self.generation, self.speakers = generation, rows
        self._next_id = max(next_id, self._watermark())
        if legacy or self._next_id != next_id:
            self._save()

    def _save(self):
        if self.path:
            # Reserve before publishing a snapshot, including on reset. A
            # crash between writes can skip numbers but cannot reissue one.
            atomic_json(str(self.path) + ".watermark", self._next_id)
            atomic_json(
                self.path,
                {
                    "schema": 2,
                    "generation": self.generation,
                    "next_id": self._next_id,
                    "speakers": [dict(s, center=s["center"].tolist()) for s in self.speakers],
                },
            )

    def _replace_generation(self):
        self._fresh()
        self._save()
        try:
            invalidate_feedback(self.path, self.generation)
        except OSError:
            # The server still rejects the old generation on every read.
            log.warning("无法清理旧反馈文件，旧代际已失效")

    def reset(self):
        with exclusive(self.path):
            self._replace_generation()

    def summary(self):
        with exclusive(self.path):
            self._load()
            return [
                {
                    "id": s["id"],
                    "speech_sec": round(s["weight"], 1),
                    "hits": s["hits"],
                    "first_seen": s["first_seen"],
                    "last_seen": s["last_seen"],
                }
                for s in sorted(self.speakers, key=lambda s: s["id"])
            ]

    def _add(self, center, weight):
        now = _now()
        sid = self._next_id
        self._next_id = sid + 1
        self.allocations += 1
        self.speakers.append(
            {
                "id": sid,
                "center": center.copy(),
                "hits": 1,
                "weight": min(weight, self.max_weight),
                "first_seen": now,
                "last_seen": now,
            }
        )
        return sid

    def _learn(self, row, center, seconds):
        w = min(row["weight"], self.max_weight)
        step = min(seconds, 8.0, w * 0.2)
        row.update(
            center=_norm(_norm(row["center"]) * w + _norm(center) * step),
            hits=row["hits"] + 1,
            last_seen=_now(),
            weight=min(self.max_weight, w + seconds),
        )

    def _make_room(self, protected, touched, reserve=0):
        """Evict only unclaimed, untouched rows, with a stable tie break."""
        pool = [s for s in self.speakers if raw_id(s["id"]) not in protected]
        excess = len(pool) + reserve - self.capacity
        if excess <= 0:
            return True
        eligible = sorted(
            (s for s in pool if s["id"] not in touched),
            key=lambda s: (s["weight"], s["last_seen"] or "", s["id"]),
        )
        drop = {s["id"] for s in eligible[:excess]}
        self.speakers = [s for s in self.speakers if s["id"] not in drop]
        return len(drop) == excess

    def assign(self, centers, weights=None):
        """Compatibility for callers without pickup or continuity evidence."""
        return self.resolve(centers, weights, [], set(), set(), {})[0]

    def evidence(self, centers):
        """Protect independent raw matches before FunASR assigns sentences."""
        with exclusive(self.path):
            self._load()
            if not self.speakers or self.speakers[0]["center"].shape != centers[0].shape:
                return {}, set()
            matrix = _norm(np.stack([s["center"] for s in self.speakers]))
            scores = centers @ matrix.T
            best = np.max(scores, axis=1)
            matches = {k: int(np.argmax(scores[k])) for k in np.flatnonzero(best >= self.match_thr)}
            return matches, set(np.flatnonzero(best < min(0.48, self.match_thr - 0.12)))

    def _prior(self, context):
        previous, self.previous = self.previous, None
        if (
            previous
            and context.get("stream") == previous["stream"]
            and context.get("session") == previous["session"]
            and time.monotonic() - previous["clock"] <= 15
        ):
            return previous
        return None

    def _choose(self, scores, rows, groups, prior, center, weak):
        """Return the acoustic winner unless direct evidence supports continuity."""
        ranking = np.argsort(-scores, kind="stable")
        top = ranking[0]
        best = float(scores[top])
        margin = best - float(scores[ranking[1]]) if len(rows) > 1 else 2.0
        sid = rows[top]["id"]
        if prior:
            prev = prior["id"]
            prev_idx = next((j for j in ranking if rows[j]["id"] == prev), None)
            if prev_idx is not None and prev != sid:
                same = _person(prev, groups) == _person(sid, groups)
                direct = float(center @ prior["center"])
                gap = best - scores[prev_idx]
                # Never bridge a different confirmed identity or a decisive
                # acoustic switch. No vector is ever moved between members.
                confirmed = raw_id(sid) in groups
                previous_confirmed = raw_id(prev) in groups
                conflict = not same and (
                    (confirmed and previous_confirmed)
                    or best >= max(0.73, self.match_thr + 0.08)
                    or ((confirmed or previous_confirmed) and best >= self.match_thr)
                )
                # A second prototype of the very same confirmed person is
                # not a competing identity. Prefer the active raw ID when it
                # also matches directly and the other center is not definitive.
                supported = scores[prev_idx] >= self.match_thr - 0.12 and direct >= 0.35
                sibling = (
                    same
                    and (supported or direct >= 0.60)
                    and (weak or margin < 0.065 or best < 0.73)
                )
                near_tie = (
                    not conflict
                    and (weak or best < max(0.73, self.match_thr + 0.08))
                    and direct >= 0.58
                    and gap < 0.045
                    and scores[prev_idx] >= 0.40
                )
                if sibling or near_tie:
                    sid = prev
        return sid, rows[top], best, margin

    @contextmanager
    def _transaction(self):
        # Lock order is bank then feedback, also during reset. Do not race an
        # incoming claim between reading the protected set and evicting a row.
        with exclusive(self.path):
            self._load()
            with exclusive(str(self.path) + ".feedback" if self.path else None):
                yield

    def resolve(
        self,
        centers,
        seconds,
        sentences,
        good,
        blocked,
        context,
        learnable=None,
        learning_centers=None,
    ):
        """Assign from a frozen bank. Only strong, unique winners may learn."""
        x = np.asarray(centers, dtype=np.float64)
        if x.ndim != 2 or not len(x):
            return [], [], None
        good = set(good) - set(blocked)
        learnable = good if learnable is None else good.intersection(learnable)
        seconds = np.zeros(len(x)) if seconds is None else np.asarray(seconds)
        x = _norm(x)
        train = x.copy() if learning_centers else x
        for k, center in (learning_centers or {}).items():
            train[k] = _norm(center)
        with self._transaction():
            session = context.get("session")
            groups, protected = bank_view(self.path, self.generation, session)
            existing = list(self.speakers)
            ids = [None] * len(x)
            allow_bank_update = [False] * len(x)
            if existing and existing[0]["center"].shape != x[0].shape:
                self.previous = None
                return ids, allow_bank_update, self.generation
            matrix = (
                np.stack([r["center"] for r in existing]) if existing else np.empty((0, x.shape[1]))
            )
            sim = matrix @ x.T
            row_by_id = {row["id"]: i for i, row in enumerate(existing)}
            novel_limit = min(0.48, self.match_thr)
            confirmed = [i for i, r in enumerate(existing) if raw_id(r["id"]) in groups]
            gray = set()
            previous = self._prior(context)
            start = context.get("start_ms", 0)
            spans = {}
            preceding = {}
            for i, s in enumerate(sentences):
                k = s.get("spk", -1)
                if not 0 <= k < len(x) or k in spans:
                    continue
                spans[k] = s.get("start", 0)
                if i and 0 <= spans[k] - sentences[i - 1].get("end", 0) <= 1500:
                    preceding[k] = sentences[i - 1].get("spk", -1)
            order = list(spans) if sentences else list(range(len(x)))
            updates, novel = [], []
            for k in order:
                if not np.isfinite(x[k]).all() or np.linalg.norm(x[k]) < 0.99:
                    continue
                prior = None
                j = preceding.get(k, -1)
                if k not in blocked:
                    if 0 <= j < len(ids) and j not in blocked and ids[j] is not None:
                        prior = {"id": ids[j], "center": x[j]}
                    elif (
                        previous
                        and sentences
                        and sentences[0].get("spk") == k
                        and 0 <= start + spans[k] - previous["end"] <= 15000
                    ):
                        prior = previous
                weak = k not in good or seconds[k] < 1.5
                if existing:
                    sid, winner, best, margin = self._choose(
                        sim[:, k], existing, groups, prior, x[k], weak
                    )
                    ids[k] = sid
                else:
                    winner, best, margin = None, -1.0, 2.0
                if (
                    weak
                    or k not in learnable
                    or not np.isfinite(train[k]).all()
                    or np.linalg.norm(train[k]) < 0.99
                    or not np.isfinite(seconds[k])
                ):
                    continue
                # Compare the clean core independently. Never train another
                # raw ID on the strength of a continuity or group decision.
                clean_best, clean_margin = best, margin
                if existing and learning_centers and k in learning_centers:
                    clean_id, _, clean_best, clean_margin = self._choose(
                        matrix @ train[k], existing, groups, None, train[k], False
                    )
                    if clean_id != winner["id"] and max(best, clean_best) >= novel_limit:
                        continue
                # The top-two margin is meaningful only for updating an
                # existing center. Two poor matches do not veto a new voice.
                if seconds[k] >= 2.4 and max(best, clean_best) < novel_limit:
                    novel.append(k)
                    continue
                if not winner or ids[k] != winner["id"]:
                    continue
                if (
                    seconds[k] >= 2.0
                    and min(best, clean_best) >= max(0.73, self.match_thr + 0.08)
                    and min(margin, clean_margin) >= 0.045
                ):
                    updates.append((k, winner))
                elif (
                    seconds[k] >= 2.4
                    and max(best, clean_best) < self.match_thr
                    and not any(sim[i, k] >= novel_limit for i in confirmed)
                ):
                    # A single gray match is read-only. A second independent
                    # packet with a strong direct match can establish a visitor.
                    gray.add(k)
                    if (
                        prior is previous
                        and previous
                        and previous.get("gray")
                        and train[k] @ previous["center"] >= 0.73
                    ):
                        novel.append(k)

            touched = {sid for k, sid in enumerate(ids) if sid is not None and k not in novel}
            for k, row in updates:
                self._learn(row, train[k], seconds[k])
                allow_bank_update[k] = True

            # Promotion/demotion changes only pool membership. An elevated
            # unclaimed count after revocation is trimmed on the next request.
            self._make_room(protected, touched)
            added = []
            for k in novel:
                close = next((j for j in added if train[k] @ train[j] >= 0.60), None)
                if close is not None:
                    ids[k] = ids[close]
                elif self._make_room(protected, touched, reserve=1):
                    while raw_id(self._next_id) in protected:
                        self._next_id += 1
                    ids[k] = self._add(train[k], float(seconds[k]))
                    allow_bank_update[k] = True
                    added.append(k)
                if ids[k] is not None:
                    touched.add(ids[k])
            # A previously empty bank may now have a real, strong same-packet
            # match for a short answer. Such assignments remain read-only.
            if not existing and added:
                for k in order:
                    if ids[k] is not None or k in blocked:
                        continue
                    scores = x[added] @ x[k]
                    if scores.max() >= self.match_thr:
                        ids[k] = ids[added[int(np.argmax(scores))]]
            if updates or added or len(self.speakers) != len(existing):
                self._save()

            if context.get("stream") and sentences:
                k = sentences[-1].get("spk", -1)
                if (
                    k in spans
                    and k not in blocked
                    and ids[k] is not None
                    and (
                        k in good
                        or (
                            raw_id(ids[k]) in groups
                            and ids[k] in row_by_id
                            and sim[row_by_id[ids[k]], k] >= self.match_thr
                        )
                    )
                ):
                    self.previous = {
                        "id": ids[k],
                        "center": train[k].copy(),
                        "gray": k in gray and k not in novel,
                        "clock": time.monotonic(),
                        "session": session,
                        "stream": context["stream"],
                        "end": start + sentences[-1]["end"],
                    }
            return ids, allow_bank_update, self.generation
