import concurrent.futures
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

import numpy as np

from office_asr.bank import SpeakerBank
from office_asr.capture import Capture
from office_asr.config import Settings
from office_asr.diar import ThresholdCluster
from office_asr.feedback import SpeakerSync
from office_asr.quality import inspect_audio, levels


def sentence(k, start=0, end=3000):
    return {"spk": k, "start": start, "end": end, "text": "x"}


CTX = {"stream": "a" * 32, "start_ms": 1000}
A = [1.0, 0.0, 0.0]
B = [0.0, 1.0, 0.0]
C = [0.0, 0.0, 1.0]


class VoiceTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "bank.json"
        self.bank = self.legacy([A, B])

    def legacy(self, vectors, **options):
        self.path.write_text(
            json.dumps(
                {
                    "next_id": len(vectors),
                    "speakers": [
                        {"id": i, "weight": 30, "hits": 2, "center": c}
                        for i, c in enumerate(vectors)
                    ],
                }
            )
        )
        return SpeakerBank(
            self.path, legacy_sha256=hashlib.sha256(self.path.read_bytes()).hexdigest(), **options
        )

    def resolve(self, xs, good=None, blocked=(), rows=None, context=CTX, seconds=3):
        n = len(xs)
        if rows is None:
            rows = [sentence(i, i * 3000, (i + 1) * 3000) for i in range(n)]
        if good is None:
            good = set(range(n))
        return self.bank.resolve(xs, [seconds] * n, rows, good, blocked, context)[0]

    def test_many_to_one_and_zero_gap_interruption(self):
        self.assertEqual(self.resolve([A, [0.99, 0, 0.05], B]), [0, 0, 1])
        self.assertEqual(self.resolve([A, A], blocked={0, 1}), [0, 0])
        self.assertEqual(self.resolve([A, B], blocked={0, 1}), [0, 1])
        self.assertEqual(self.resolve([A, [0.8, 0.6, 0]]), [0, 0])
        # A second-best eligible raw center cannot receive this cluster.
        self.assertEqual(self.resolve([[0.8, 0, 0.6], [0.8, 0, -0.6]]), [0, 0])

    def test_source_time_and_competing_evidence(self):
        first = [0.86, 0.51, 0]
        close = [0.7, 0.72, 0]
        self.assertEqual(self.resolve([first], good=set()), [0])
        self.assertEqual(self.resolve([close], context=dict(CTX, start_ms=4200)), [1])
        self.resolve([first], seconds=1.75)
        self.assertEqual(self.resolve([close], context=dict(CTX, start_ms=4200)), [0])
        for ctx in (
            dict(CTX, start_ms=19001),
            dict(CTX, start_ms=3999),
            dict(CTX, start_ms=4200, stream="b" * 32),
        ):
            self.resolve([first], seconds=1.75)
            self.assertEqual(self.resolve([close], context=ctx), [1])
        self.resolve([first], seconds=1.75)
        self.assertEqual(self.resolve([B], context=dict(CTX, start_ms=4200)), [1])
        self.assertEqual(self.resolve([[0.707, 0.707, 0]]), [0])

    def confirm(self, groups):
        sync = SpeakerSync(self.path, "key", "ep", "svc", "room")
        sync.observe(self.bank.generation)
        self.assertTrue(
            sync.accept(
                sync.prepare("key", "ep"),
                {
                    "v": 1,
                    "endpoint_id": "ep",
                    "revision": "1",
                    "enabled": True,
                    "unchanged": False,
                    "groups": groups,
                },
            )
        )
        return dict(CTX, session=sync.session)

    def test_low_top_two_scores_do_not_starve_a_real_visitor(self):
        visitor = [0.42, 0.40, np.sqrt(1 - 0.42**2 - 0.40**2)]
        ctx = self.confirm({"spk_0": "a", "spk_1": "b"})
        ids, learned, _ = self.bank.resolve([visitor], [4], [sentence(0, 0, 4000)], {0}, set(), ctx)
        self.assertEqual(ids, [2])
        self.assertEqual(learned, [True])
        self.assertEqual(self.bank.allocations, 1)
        self.assertEqual(self.resolve([visitor], context=dict(ctx, start_ms=5200)), [2])
        self.assertEqual([r["hits"] for r in self.bank.summary()], [2, 2, 2])
        # Equivalent duration with poor audio or insufficient core evidence still freezes.
        for sec, good, learnable in ((1.4, {0}, {0}), (4, set(), {0}), (4, {0}, set())):
            _, updated, _ = self.bank.resolve(
                [[-1, 0, 0]], [sec], [sentence(0)], good, set(), ctx, learnable
            )
            self.assertFalse(updated[0])
        self.assertEqual(self.bank.allocations, 1)

    def test_low_margin_visitor_enters_a_full_unclaimed_pool(self):
        basis = np.eye(66)
        self.bank = self.legacy(basis[:65].tolist())
        ctx = self.confirm({"spk_0": "claimed"})
        visitor = 0.42 * basis[1] + 0.40 * basis[2] + np.sqrt(1 - 0.42**2 - 0.40**2) * basis[65]
        # Row 0 is confirmed, row 1 just spoke. Evict an untouched row.
        self.assertEqual(self.resolve([basis[1], visitor], context=ctx, seconds=4), [1, 65])
        active = {row["id"] for row in self.bank.summary()}
        self.assertEqual(len(active), 65)
        self.assertTrue({0, 1, 65} <= active)
        self.assertNotIn(2, active)

    def test_a_clear_single_center_can_learn_at_the_new_margin(self):
        a, b = [0.8, 0.6, 0], [0.75, 0, np.sqrt(1 - 0.75**2)]
        self.bank = self.legacy([a, b])
        ctx = self.confirm({"spk_0": "a", "spk_1": "a"})
        ids, updated, _ = self.bank.resolve([A], [3], [sentence(0)], {0}, set(), ctx)
        self.assertEqual(ids, [0])
        self.assertEqual(updated, [True])
        self.assertEqual([r["hits"] for r in self.bank.summary()], [3, 2])
        np.testing.assert_allclose(self.bank.speakers[1]["center"], b)

    def test_gray_match_requires_independent_support_and_no_confirmed_competitor(self):
        probe = [0.54, 0.1, np.sqrt(1 - 0.54**2 - 0.1**2)]
        ctx = self.confirm({"spk_0": "a"})
        self.assertEqual(self.resolve([probe], context=ctx), [0])
        self.assertEqual(self.resolve([probe], context=dict(ctx, start_ms=4100)), [0])
        ctx = self.confirm({})
        self.assertEqual(self.resolve([probe], context=ctx), [0])
        self.assertEqual(self.resolve([probe], context=dict(ctx, start_ms=20000)), [0])
        self.assertEqual(self.resolve([probe], context=dict(ctx, start_ms=23200)), [2])
        self.assertEqual(self.bank.allocations, 1)

    def test_strong_unclaimed_interruption_cannot_be_pulled_back_by_a_near_tie(self):
        # Direct continuity .76, competing scores .80 vs .76. No raw center
        # may learn from this close call, however long the interruption is.
        a, b = [0.76, np.sqrt(1 - 0.76**2), 0], [0.80, 0, 0.60]
        self.bank = self.legacy([a, b])
        for groups in ({"spk_0": "a"}, {}, {"spk_1": "b"}, {"spk_0": "a", "spk_1": "b"}):
            ctx = self.confirm(groups)
            self.assertEqual(self.resolve([a], context=ctx, seconds=1.8), [0])
            before = self.path.read_bytes()
            ids, updated, _ = self.bank.resolve(
                [A], [10], [sentence(0, 0, 10000)], {0}, set(), dict(ctx, start_ms=4100)
            )
            self.assertEqual(ids, [1])
            self.assertFalse(updated[0])
            self.assertEqual(self.path.read_bytes(), before)
            self.assertEqual(self.resolve([a, A], context=ctx, seconds=1.8), [0, 1])
        # Even a weak utterance cannot bridge a claimed-to-unclaimed match
        # above the match threshold but below the high confidence threshold.
        a, b = [0.64, np.sqrt(1 - 0.64**2), 0], [0.68, 0, np.sqrt(1 - 0.68**2)]
        self.bank = self.legacy([a, b])
        ctx = self.confirm({"spk_0": "a"})
        self.assertEqual(self.resolve([a], context=ctx, seconds=1.8), [0])
        self.assertEqual(self.resolve([A], context=dict(ctx, start_ms=4100), seconds=0.5), [1])

    def test_continuity_checks_score_of_id_actually_selected(self):
        a, b = [0.52, np.sqrt(1 - 0.52**2), 0], [0.68, 0, np.sqrt(1 - 0.68**2)]
        self.bank = self.legacy([a, b])
        ctx = self.confirm({"spk_0": "g", "spk_1": "g"})
        self.assertEqual(self.resolve([a], seconds=1.8, context=ctx), [0])
        self.assertEqual(self.resolve([A], good=set(), context=dict(ctx, start_ms=4100)), [0])
        self.assertIsNone(self.bank.previous)

    def test_center_norm_is_independent_of_legacy_scale(self):
        self.bank = self.legacy([[20.0, 0.0, 0.0], [0.0, 0.04, 0.0]])
        np.testing.assert_allclose([r["center"] for r in self.bank.speakers], [A, B])
        row = self.bank.speakers[0]
        row["center"] *= 20
        self.bank._learn(row, np.array([8.0, 0.0, 6.0]), 3.0)
        expected = np.array([32.4, 0.0, 1.8])
        np.testing.assert_allclose(row["center"], expected / np.linalg.norm(expected))

    def test_noise_short_overlap_do_not_learn_or_allocate(self):
        before = self.path.read_bytes()
        for kw in ({"seconds": 0.2}, {"good": set()}, {"blocked": {0, 1}}):
            self.assertEqual(self.resolve([A, C], **kw), [0, 0])
            self.assertEqual(self.path.read_bytes(), before)
        self.assertEqual(self.resolve([[0, 0, 0]]), [None])
        self.assertEqual(self.resolve([[np.nan, 0, 0]]), [None])
        self.resolve([[0.99, 0, 0.12]])
        reloaded = SpeakerBank(self.path)
        self.assertEqual(reloaded.speakers[0]["hits"], 3)
        self.assertEqual(reloaded.speakers[1]["hits"], 2)
        self.assertGreater(reloaded.speakers[0]["center"][2], 0)

    def test_dual_pool_concurrency_reset_and_promotion(self):
        # All legacy rows unconfirmed until the first current full snapshot.
        self.bank = self.legacy(np.eye(66)[:64].tolist())
        sync = SpeakerSync(self.path, "key", "ep", "svc", "room")
        sync.observe(self.bank.generation)

        def confirm(groups, rev):
            self.assertTrue(
                sync.accept(
                    sync.prepare("key", "ep"),
                    {
                        "v": 1,
                        "revision": rev,
                        "endpoint_id": "ep",
                        "enabled": True,
                        "unchanged": False,
                        "groups": groups,
                    },
                )
            )

        confirm({"spk_0": "group"}, "1")
        other = SpeakerBank(self.path)
        ctx = dict(CTX, session=sync.session)
        first = np.eye(66)[64] + 0.22 * np.eye(66)[3]
        second = np.eye(66)[65] + 0.23 * np.eye(66)[4]

        def add(bank):
            return bank.resolve([first], [4], [sentence(0)], {0}, set(), ctx)[0][0]

        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            one, two = pool.map(add, [self.bank, other])
        self.assertEqual(one, two)
        self.assertEqual(one, 64)
        self.assertEqual(len(self.bank.summary()), 65)
        # No capture context on an older client. Still protect the claimed row.
        self.bank.assign([first])
        self.assertEqual(len(self.bank.summary()), 65)
        self.assertIn(0, {r["id"] for r in self.bank.summary()})
        # A tiny incumbent weight is protected when touched. The first
        # unclaimed, untouched minimum weight is the only valid victim.
        another = self.resolve([first, second], context=ctx)[1]
        kept = {r["id"] for r in self.bank.summary()}
        self.assertEqual(len(kept), 65)
        self.assertTrue({0, one, another} <= kept)
        self.assertNotIn(1, kept)
        confirm({}, "2")
        self.resolve([first], context=ctx)
        self.assertEqual(len(self.bank.summary()), 64)
        generation = self.bank.generation
        old = sync.prepare("key", "ep")
        other.reset()
        self.assertFalse(
            sync.accept(
                old,
                {
                    "v": 1,
                    "revision": "3",
                    "endpoint_id": "ep",
                    "enabled": True,
                    "unchanged": False,
                    "groups": {"spk_0": "g"},
                },
            )
        )
        self.assertNotEqual(add(self.bank), one)
        self.assertNotEqual(self.bank.generation, generation)
        self.assertEqual(len(other.summary()), 1)

    def test_frozen_assignment_and_group_members_never_cross_train(self):
        sync = SpeakerSync(self.path, "key", "ep", "svc", "room")
        sync.observe(self.bank.generation)
        self.assertTrue(
            sync.accept(
                sync.prepare("key", "ep"),
                {
                    "v": 1,
                    "revision": "1",
                    "endpoint_id": "ep",
                    "enabled": True,
                    "unchanged": False,
                    "groups": {"spk_0": "g", "spk_1": "g"},
                },
            )
        )
        ctx = dict(CTX, session=sync.session)
        before = self.path.read_bytes()
        for x, seconds, good in (
            ([0.7, 0.705, 0], 4, {0}),
            ([0.5, 0.5, 0.70], 3, {0}),
            ([0.8, 0.3, 0], 1.4, {0}),
            ([0.95, 0.1, 0], 6, set()),
        ):
            ids, updated, _ = self.bank.resolve([x], [seconds], [sentence(0)], good, set(), ctx)
            self.assertIn(ids[0], (0, 1))
            self.assertEqual(updated, [False])
        self.assertEqual(before, self.path.read_bytes())
        self.resolve([[0.05, 0.98, 0.1]], context=ctx)
        self.assertEqual(self.bank.speakers[0]["hits"], 2)
        self.assertTrue(np.array_equal(self.bank.speakers[0]["center"], A))
        self.assertEqual(self.bank.speakers[1]["hits"], 3)

    def test_lost_or_invalid_bank_never_restarts_at_zero(self):
        ids = set()
        for value in (
            b"{}",
            b"{broken",
            None,
            json.dumps({"next_id": 1, "speakers": [{"id": 0, "center": A}]}).encode(),
        ):
            if value is None:
                self.path.unlink()
            else:
                self.path.write_bytes(value)
            sid = self.resolve([A])[0]
            self.assertTrue(10000 <= sid <= (len(ids) + 1) * 1000002)
            self.assertNotIn(sid, ids)
            ids.add(sid)
        self.assertEqual(len(list(self.path.parent.glob("bank.json.isolated-*"))), 3)

    def test_daily_increments_and_high_water_survive_restore_and_reset(self):
        snapshot = self.path.read_bytes()
        self.assertEqual(self.resolve([C]), [2])
        self.assertEqual(self.resolve([[-1, 0, 0]]), [3])
        self.path.write_bytes(snapshot)
        self.bank = SpeakerBank(self.path)
        self.assertEqual(self.resolve([C]), [4])
        self.bank.reset()
        sid = self.resolve([A])[0]
        self.assertTrue(10005 <= sid <= 1000004)
        self.assertEqual(self.resolve([B]), [sid + 1])
        self.path.unlink()
        self.bank = SpeakerBank(self.path)
        self.assertGreaterEqual(self.resolve([C])[0], sid + 2 + 10000)

    def test_no_transitive_clustering_or_small_speaker_absorption(self):
        cluster = ThresholdCluster(max_num_spks=1)
        self.assertEqual(len(set(cluster(np.array([A, B])))), 2)
        self.assertEqual(cluster.unstable, {0, 1})
        self.assertEqual(len(set(cluster(np.array([A, A, A, A, B])))), 2)

    def test_small_adjacent_window_respects_distinct_strong_evidence(self):
        cluster = ThresholdCluster(evidence=self.bank.evidence)
        # Isolate the post-clustering step, with a strong match to a second person.
        labels = np.array([0, 0, 0, 1])
        windows = np.array([A, A, A, [0.50, 0.866, 0.0]])
        self.assertTrue(np.array_equal(cluster._absorb_small(windows, labels), labels))
        # A weak trailing window with no clear independent match may be assigned
        # to a neighbour but the mixed cluster is never a learning candidate.
        windows[-1] = [0.34, 0.0, 0.94]
        self.assertEqual(len(set(cluster(windows))), 1)
        self.assertEqual(cluster.unstable, {0})

    def test_isolated_transition_is_excluded_from_the_training_vector(self):
        cluster = ThresholdCluster(evidence=self.bank.evidence)
        windows = np.array([A] * 12 + [[0.34, 0.0, 0.94]])
        self.assertEqual(len(set(cluster(windows))), 1)
        self.assertFalse(cluster.unstable)
        ids, updated, _ = self.bank.resolve(
            [windows.mean(0)],
            [20],
            [sentence(0)],
            {0},
            set(),
            CTX,
            learning_centers=cluster.learning_centers,
        )
        self.assertEqual(ids, [0])
        self.assertTrue(updated[0])
        np.testing.assert_allclose(self.bank.speakers[0]["center"], A)
        # A clean core that disagrees on the winning raw ID cannot train either sibling.
        _, updated, _ = self.bank.resolve(
            [A], [20], [sentence(0)], {0}, set(), CTX, learning_centers={0: np.asarray(B)}
        )
        self.assertFalse(updated[0])

    def test_explicit_migration_and_stale_high_water(self):
        old = {"next_id": 211, "speakers": [{"id": i, "center": A, "weight": 5} for i in range(60)]}
        self.path.write_text(json.dumps(old))
        bank = SpeakerBank(
            self.path, legacy_sha256=hashlib.sha256(self.path.read_bytes()).hexdigest()
        )
        self.assertEqual(bank._next_id, 211)
        self.assertEqual(len(bank.summary()), 60)
        self.assertEqual(SpeakerBank(self.path).generation, bank.generation)
        state = json.loads(self.path.read_text())
        self.path.write_text(json.dumps(dict(state, next_id=59)))
        isolated = SpeakerBank(self.path)
        self.assertNotEqual(isolated.generation, bank.generation)
        self.assertEqual(isolated.summary(), [])
        self.path.write_text(json.dumps(old))
        self.assertEqual(SpeakerBank(self.path).summary(), [])
        self.assertEqual(len(list(self.path.parent.glob("bank.json.isolated-*"))), 2)

    def test_short_reply_uses_same_packet_enrollment_without_training(self):
        self.bank.reset()
        ids, changed, _ = self.bank.resolve(
            [A, A, B],
            [3, 0.5, 0.4],
            [sentence(0), sentence(1, 3000, 3500), sentence(2, 3500, 3900)],
            {0, 1, 2},
            set(),
            CTX,
        )
        self.assertEqual(ids, [ids[0], ids[0], None])
        self.assertEqual(changed, [True, False, False])
        self.assertEqual(self.bank.summary()[0]["hits"], 1)


class PickupTests(unittest.TestCase):
    def test_levels_and_overlap(self):
        import soundfile as sf

        x = np.zeros(64000, dtype=np.float32)
        x[4000:52000] = np.random.default_rng(4).normal(0, 0.08, 48000)
        self.assertTrue(levels(x)["usable"])
        self.assertFalse(levels(x * 0.0001)["usable"])
        x[:200] = 1.0
        self.assertFalse(levels(x)["usable"])
        x[:200] = 0
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "clip.wav"
            sf.write(str(path), x, 16000)
            seconds, blocked, good, _ = inspect_audio(
                path, [sentence(0, 300, 2100), sentence(1, 1900, 3000)], 2
            )
            np.testing.assert_allclose(seconds, [1.6, 0.9])
            self.assertFalse(blocked)
            self.assertEqual(good, {0, 1})
            seconds, blocked, good, _ = inspect_audio(path, [sentence(0), sentence(1)], 2)
            self.assertEqual(blocked, {0, 1})
            self.assertFalse(good)
            self.assertFalse(seconds.any())

    def test_quiet_answer_clipping_and_ten_ms_overlap_only_cost_the_bad_time(self):
        import soundfile as sf

        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "clip.wav"
            x = np.zeros(26 * 16000)
            x[: 21 * 16000] = np.random.default_rng(8).normal(0, 0.06, 21 * 16000)
            x[22 * 16000 : 23 * 16000] = 1
            sf.write(path, x, 16000)
            rows = [
                sentence(0, 0, 20000),
                sentence(1, 19990, 21000),
                sentence(0, 21000, 22000),
                sentence(0, 22000, 23000),
            ]
            seconds, blocked, good, learnable = inspect_audio(path, rows, 2)
            np.testing.assert_allclose(seconds, [19.99, 1.0])
            self.assertFalse(blocked)
            self.assertEqual(good, {0, 1})
            self.assertIn(0, learnable)

    def test_hard_cut_tail_and_frame_clock(self):
        cap = Capture(
            Settings(
                transcribe=False,
                pre_roll_chunks=2,
                min_speech_sec=0.2,
                max_segment_sec=0.32,
                silence_limit_sec=0.16,
            )
        )
        cap.vad = Mock()
        cap._speech_prob = lambda f: 0.98 if f[0] > 1 else 0.0
        frames = [np.full(512, v, dtype=np.float32) for v in [0, 1, *range(2, 13), 0, 0, 0, 0, 0]]
        for f in frames:
            cap._process_chunk(f)
        first = cap.worker_q.get_nowait()
        second = cap.worker_q.get_nowait()
        self.assertEqual(first[2], second[1])
        self.assertEqual([id(f) for f in first[0] + second[0]], [id(f) for f in frames[:-3]])
        for batch, start, end, _ in (first, second):
            self.assertAlmostEqual((end - start).total_seconds(), len(batch) * 0.032)
        self.assertEqual(cap.vad.reset_states.call_count, 1)
        self.assertEqual(len(cap.pre_roll), 2)

    def test_no_threshold_increase_for_speech_at_calibration(self):
        cap = Capture(Settings(transcribe=False, calibrate_sec=0.32))
        cap.vad = Mock()
        cap._speech_prob = lambda f: float(f[0] > 0.1)
        cap._calibrate([np.full(512, 0.001)] * 9 + [np.full(512, 0.5)])
        self.assertEqual(cap.s.vad_threshold, 0.5)
        self.assertTrue(cap.is_recording)
