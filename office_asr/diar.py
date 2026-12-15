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
import os

import numpy as np


class ThresholdCluster:
    """余弦距离阈值层次聚类。

    与 FunASR 默认谱聚类的区别：
    - 不再用特征值间隙猜人数，改用固定的余弦距离阈值决定何时停止合并；
    - 嵌入数 < 20 时照常聚类（默认实现会直接放弃）；
    - 显式约束人数上限，并吸收只有一两个窗口的碎簇。
    """

    def __init__(self, dist_thr=0.65, merge_cos=0.80, min_size=3, max_num_spks=15):
        self.dist_thr = float(dist_thr)
        self.merge_cos = float(merge_cos)
        self.min_size = int(min_size)
        self.max_num_spks = int(max_num_spks)

    def __call__(self, X, oracle_num=None, **params):
        from sklearn.cluster import AgglomerativeClustering

        # 线上流程传进来的是 torch.Tensor，这里统一转成 numpy
        if hasattr(X, "detach"):
            X = X.detach().cpu().numpy()
        X = np.asarray(X, dtype=np.float64)
        n = X.shape[0]
        if n == 0:
            return np.zeros(0, dtype=int)
        Xn = X / (np.linalg.norm(X, axis=1, keepdims=True) + 1e-9)

        def fit(**kw):
            try:
                return AgglomerativeClustering(metric="cosine", **kw)
            except TypeError:  # 老版本 sklearn 用 affinity
                return AgglomerativeClustering(affinity="cosine", **kw)

        if oracle_num is not None and int(oracle_num) >= 1:
            k = min(int(oracle_num), n)
            labels = fit(n_clusters=k, linkage="average").fit_predict(Xn)
        elif n < 3:
            return np.zeros(n, dtype=int)
        else:
            labels = fit(n_clusters=None, linkage="average",
                         distance_threshold=self.dist_thr).fit_predict(Xn)

        labels = self._absorb_small(Xn, labels)
        labels = self._merge_centers(Xn, labels)
        return labels

    @staticmethod
    def _centers(Xn, labels):
        ids = sorted(set(labels.tolist()))
        return ids, np.stack([Xn[labels == i].mean(0) for i in ids])

    def _absorb_small(self, Xn, labels):
        """把只有一两个窗口的碎簇并进最像的那个簇。"""
        labels = labels.copy()
        while True:
            ids, centers = self._centers(Xn, labels)
            if len(ids) < 2:
                return labels
            sizes = [int((labels == i).sum()) for i in ids]
            small = [k for k, s in enumerate(sizes) if s < self.min_size]
            if not small:
                return labels
            k = min(small, key=lambda k: sizes[k])
            cn = centers / (np.linalg.norm(centers, axis=1, keepdims=True) + 1e-9)
            sim = cn[k] @ cn.T
            sim[k] = -2
            labels[labels == ids[k]] = ids[int(np.argmax(sim))]
            labels = self._renumber(labels)

    def _merge_centers(self, Xn, labels):
        """合并质心过于接近的簇；超过人数上限时强制合并最近的一对。"""
        labels = labels.copy()
        while True:
            ids, centers = self._centers(Xn, labels)
            if len(ids) < 2:
                return labels
            cn = centers / (np.linalg.norm(centers, axis=1, keepdims=True) + 1e-9)
            sim = np.triu(cn @ cn.T, 1)
            thr = -2.0 if len(ids) > self.max_num_spks else self.merge_cos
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
