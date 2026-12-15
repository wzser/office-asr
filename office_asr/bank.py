"""说话人声纹库：让说话人 ID 跨片段保持一致。

线上每个 <=180s 的片段各自聚类，片段内的 spk_0 只在片段内有意义——同一个人
在第 1 段是 spk_0、在第 2 段可能变成 spk_2。这里把每个簇的质心存下来，
下一片段聚类完先和已有声纹比对：匹配上就沿用原编号，匹配不上才新建编号。

匹配用匈牙利算法做全局最优配对，再按阈值过滤；被过滤掉的簇会和剩下的声纹
再贪心补配一次，避免匈牙利为了凑总和而漏掉本可以匹配的声纹。

匹配上的声纹按"累计语音时长"加权更新，并给累计权重设上限，
这样同一个人说话越多声纹越稳，但也不会因为早期一段噪声录音而永久定型。

用法：
    bank = SpeakerBank("speaker_bank.json")
    ids = bank.assign(centers, weights)     # centers: (K, D) 簇质心
    # ids[i] 就是第 i 个簇对应的稳定说话人编号
"""
import json
import os
import tempfile
import threading
import time

import numpy as np
from scipy.optimize import linear_sum_assignment


def _norm(x):
    return x / (np.linalg.norm(x, axis=-1, keepdims=True) + 1e-9)


def _now():
    return time.strftime("%Y-%m-%d %H:%M:%S")


class SpeakerBank:
    def __init__(self, path=None, match_thr=0.60, max_speakers=60, max_weight=300.0):
        self.path = path
        self.match_thr = float(match_thr)
        self.max_speakers = int(max_speakers)
        self.max_weight = float(max_weight)
        self._lock = threading.Lock()
        self.speakers = []
        self._next_id = 0
        self.load()

    # ------------------------------------------------------------ 持久化
    def load(self):
        if not self.path or not os.path.exists(self.path):
            return
        try:
            with open(self.path) as f:
                data = json.load(f)
        except Exception as e:  # 文件损坏时不要拖垮服务，按空库启动
            print("[SpeakerBank] 读取 %s 失败（%s），按空库启动" % (self.path, e))
            return
        self.speakers = [{
            "id": int(s["id"]),
            "center": np.asarray(s["center"], dtype=np.float64),
            "weight": float(s.get("weight", 1.0)),
            "hits": int(s.get("hits", 0)),
            "first_seen": s.get("first_seen"),
            "last_seen": s.get("last_seen"),
        } for s in data.get("speakers", [])]
        self._next_id = int(data.get(
            "next_id", max([s["id"] for s in self.speakers], default=-1) + 1))

    def save(self):
        if not self.path:
            return
        d = os.path.dirname(os.path.abspath(self.path))
        os.makedirs(d, exist_ok=True)
        data = {
            "next_id": self._next_id,
            "speakers": [{
                "id": s["id"],
                "center": [round(float(x), 6) for x in s["center"]],
                "weight": round(float(s["weight"]), 3),
                "hits": s["hits"],
                "first_seen": s["first_seen"],
                "last_seen": s["last_seen"],
            } for s in self.speakers],
        }
        fd, tmp = tempfile.mkstemp(dir=d, suffix=".tmp")
        with os.fdopen(fd, "w") as f:
            json.dump(data, f, ensure_ascii=False)
        os.replace(tmp, self.path)   # 原子替换，写一半也不会留下坏文件

    # ------------------------------------------------------------ 核心
    def assign(self, centers, weights=None):
        """把本片段的簇质心映射到稳定说话人编号。

        centers: (K, D) 各簇质心；weights: (K,) 各簇的语音时长（秒），用于加权更新。
        返回长度 K 的稳定编号列表。
        """
        centers = np.asarray(centers, dtype=np.float64)
        if centers.ndim != 2 or centers.shape[0] == 0:
            return []
        K = centers.shape[0]
        weights = (np.ones(K) if weights is None
                   else np.asarray(weights, dtype=np.float64))
        cn = _norm(centers)

        with self._lock:
            matched = {}          # 簇下标 -> 声纹库下标
            if self.speakers:
                bank = _norm(np.stack([s["center"] for s in self.speakers]))
                sim = bank @ cn.T                      # B × K
                r, c = linear_sum_assignment(-sim)
                for bi, ki in zip(r, c):
                    if sim[bi, ki] >= self.match_thr:
                        matched[int(ki)] = int(bi)
                # 补配：匈牙利可能把某个簇配给了相似度不达标的声纹，
                # 这里让剩下的簇和剩下的声纹再按相似度从高到低配一次
                left_k = [k for k in range(K) if k not in matched]
                left_b = [b for b in range(len(self.speakers))
                          if b not in set(matched.values())]
                if left_k and left_b:
                    pairs = sorted(((float(sim[b, k]), b, k)
                                    for b in left_b for k in left_k), reverse=True)
                    for s, b, k in pairs:
                        if s < self.match_thr:
                            break
                        if b in set(matched.values()) or k in matched:
                            continue
                        matched[k] = b

            for k, b in matched.items():
                self._update(b, cn[k], float(weights[k]))

            ids = [None] * K
            for k, b in matched.items():
                ids[k] = self.speakers[b]["id"]

            now = _now()
            for k in range(K):
                if ids[k] is None:
                    sid = self._next_id
                    self._next_id += 1
                    self.speakers.append({
                        "id": sid, "center": cn[k].copy(),
                        "weight": float(weights[k]), "hits": 1,
                        "first_seen": now, "last_seen": now,
                    })
                    ids[k] = sid

            self._evict(set(matched.values()))
            self.save()
        return ids

    def _update(self, idx, center, weight):
        s = self.speakers[idx]
        w = min(s["weight"], self.max_weight)
        s["center"] = _norm(s["center"] * w + center * max(weight, 1e-6))
        s["weight"] = w + weight
        s["hits"] += 1
        s["last_seen"] = _now()

    def _evict(self, touched):
        """超过人数上限时，淘汰累计权重最小的（本次刚更新过的不淘汰）。"""
        if len(self.speakers) <= self.max_speakers:
            return
        order = sorted(range(len(self.speakers)),
                       key=lambda i: (i in touched, self.speakers[i]["weight"]))
        drop = set(order[:len(self.speakers) - self.max_speakers])
        self.speakers = [s for i, s in enumerate(self.speakers) if i not in drop]

    # ------------------------------------------------------------ 辅助
    def reset(self):
        with self._lock:
            self.speakers = []
            self._next_id = 0
            self.save()

    def summary(self):
        return [{
            "id": s["id"],
            "speech_sec": round(float(s["weight"]), 1),
            "hits": s["hits"],
            "first_seen": s["first_seen"],
            "last_seen": s["last_seen"],
        } for s in sorted(self.speakers, key=lambda s: s["id"])]
