"""说话人聚类后端：替换 FunASR 默认的谱聚类。

为什么不用默认实现（funasr/models/campplus/cluster_backend.py）：

1. 嵌入数 < 20 时直接返回全 0，也就是**整段全部标成同一个人**。
   线上每个片段各自聚类，短片段（实测 13 秒双人对话）等于完全没有说话人分离。
2. 用拉普拉斯特征值间隙自动猜人数，短片段上不稳：
   实测 64 秒 5 人对话被拆成 6 人，其中一个说话人只有 45% 的帧被判对。
3. merge_thr / max_num_spks 这两个旋钮在实测里几乎不起作用
   （0.70 / 0.88 / 上限 6 的结果与默认完全相同）。

这里改成：余弦距离阈值层次聚类 + 质心合并 + 小簇吸收。
带真值评测（eval_gt.py）结论：距离阈值取 0.60~0.70 时，
1/2/3/4/5 人共 7 个测试音频的人数全部判对，片段级准确率 0.993~1.000；
0.50 会过度拆分（4 人拆成 7 人），0.75 起会合并（5 人并成 3~4 人）。
默认取区间中点 0.65。

用法（替换 FunASR 的 model.cb_model）：

    model = AutoModel(..., spk_model="cam++")
    model.cb_model = build_backend()

可用环境变量覆盖：OFFICE_ASR_DIAR_DIST_THR / OFFICE_ASR_DIAR_MERGE_COS / OFFICE_ASR_DIAR_MIN_SIZE / OFFICE_ASR_DIAR_MAX_SPKS
"""

import numpy as np


class ThresholdCluster:
    """余弦距离阈值层次聚类。

    与 FunASR 默认谱聚类的区别：
    - 不再用特征值间隙猜人数，改用固定的余弦距离阈值决定何时停止合并；
    - 嵌入数 < 20 时照常聚类（默认实现会直接放弃）；
    - 明显不同的短插话保留，窗口不稳定的簇不能参与学习。
    """

    def __init__(self, dist_thr=0.65, merge_cos=0.80, min_size=3, max_num_spks=15, evidence=None):
        self.dist_thr = float(dist_thr)
        self.merge_cos = float(merge_cos)
        self.min_size = int(min_size)
        self.max_num_spks = int(max_num_spks)
        self.evidence = evidence
        self.unstable = set()
        self.learning_centers = {}

    def __call__(self, X, oracle_num=None, **params):
        from sklearn.cluster import AgglomerativeClustering

        # 线上流程传进来的是 torch.Tensor，这里统一转成 numpy
        if hasattr(X, "detach"):
            X = X.detach().cpu().numpy()
        X = np.asarray(X, dtype=np.float64)
        n = X.shape[0]
        self.unstable = set()
        self.learning_centers = {}
        if n == 0:
            return np.zeros(0, dtype=int)
        Xn = X / (np.linalg.norm(X, axis=1, keepdims=True) + 1e-9)
        if n == 1:
            self.unstable.add(0)
            return np.zeros(1, dtype=int)

        def fit(**kw):
            try:
                return AgglomerativeClustering(metric="cosine", **kw)
            except TypeError:  # 老版本 sklearn 用 affinity
                return AgglomerativeClustering(affinity="cosine", **kw)

        if oracle_num is not None and int(oracle_num) >= 1:
            k = min(int(oracle_num), n)
            labels = fit(n_clusters=k, linkage="average").fit_predict(Xn)
        else:
            labels = fit(
                n_clusters=None, linkage="average", distance_threshold=self.dist_thr
            ).fit_predict(Xn)

        original = labels.copy()
        labels = self._absorb_small(Xn, labels)
        labels = self._merge_centers(Xn, labels)
        # FunASR correct_labels reindexes by first appearance.
        for k, label in enumerate(dict.fromkeys(labels.tolist())):
            mask = labels == label
            # An absorbed boundary window can help attribute a sentence but
            # must never enter the training vector of another raw center.
            source, sizes = np.unique(original[mask], return_counts=True)
            dominant = source[np.argmax(sizes)]
            members = Xn[mask & (original == dominant)]
            mean = members.mean(axis=0)
            scores = members @ mean / max(np.linalg.norm(mean), 1e-9)
            core = scores >= 0.50
            if core.sum() < max(2, 0.8 * mask.sum()) or scores[core].mean() < 0.70:
                self.unstable.add(k)
            elif core.sum() < mask.sum():
                self.learning_centers[k] = members[core].mean(axis=0)
        return labels

    @staticmethod
    def _centers(Xn, labels):
        ids = sorted(set(labels.tolist()))
        return ids, np.stack([Xn[labels == i].mean(0) for i in ids])

    def _absorb_small(self, Xn, labels):
        """短插话不能只因窗口少而被最近的大簇吞掉。"""
        labels = labels.copy()
        ids, centers = self._centers(Xn, labels)
        sizes = np.array([int((labels == i).sum()) for i in ids])
        anchors = np.flatnonzero(sizes >= self.min_size)
        if not len(anchors) or len(anchors) == len(ids):
            return labels
        cn = centers / (np.linalg.norm(centers, axis=1, keepdims=True) + 1e-9)
        # Compare with the original neighbours only. A chain of small clusters
        # cannot become a bridge between two speakers.
        initial = labels.copy()
        matches, weak = self.evidence(cn) if self.evidence else ({}, set())
        for k in np.flatnonzero(sizes < self.min_size):
            sim = cn[anchors] @ cn[k]
            top = np.argmax(sim)
            target = ids[anchors[top]]
            if k in matches and matches[k] != matches.get(anchors[top]):
                continue
            second = np.max(np.delete(sim, top), initial=-1.0)
            pos = np.flatnonzero(initial == ids[k])
            adjacent = np.clip(np.r_[pos - 1, pos + 1], 0, len(labels) - 1)
            threshold = 0.40 if sizes[k] == 1 else 0.50
            if k in weak and len(anchors) == 1:
                threshold = 0.32
            if target in initial[adjacent] and sim[top] >= threshold and sim[top] - second >= 0.075:
                labels[pos] = target
        return self._renumber(labels)

    def _merge_centers(self, Xn, labels):
        """人员较多时仍要求直接的声学证据，人数上限为软约束。"""
        labels = labels.copy()
        while True:
            ids, centers = self._centers(Xn, labels)
            if len(ids) < 2:
                return labels
            cn = centers / (np.linalg.norm(centers, axis=1, keepdims=True) + 1e-9)
            sim = cn @ cn.T
            np.fill_diagonal(sim, -np.inf)
            thr = (
                max(0.72, self.merge_cos - 0.05) if len(ids) > self.max_num_spks else self.merge_cos
            )
            r, c = np.unravel_index(np.argmax(sim), sim.shape)
            if sim[r, c] < thr:
                return labels
            labels[labels == ids[c]] = ids[r]
            labels = self._renumber(labels)

    @staticmethod
    def _renumber(labels):
        ids = sorted(set(labels.tolist()))
        m = {v: i for i, v in enumerate(ids)}
        return np.array([m[v] for v in labels.tolist()], dtype=int)


def build_backend(**overrides):
    """按默认参数 + 显式覆盖构造后端（命令行与配置文件通过 office_asr.config 传参）。"""
    kw = {"dist_thr": 0.65, "merge_cos": 0.80, "min_size": 3, "max_num_spks": 15}
    kw.update(overrides)
    return ThresholdCluster(**kw)
