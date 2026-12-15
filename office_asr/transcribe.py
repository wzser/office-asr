# 转写管线：FunASR（VAD + ASR + 标点 + 声纹）+ 阈值聚类 + 声纹库。
import logging
import platform
from pathlib import Path

import numpy as np

from .normalize import TextNormalizer, load_terms

log = logging.getLogger(__name__)


def pick_compute_device(override=""):
    """Apple Silicon 用 mps，NVIDIA 用 cuda，其余走 cpu。

    Intel Mac 上 torch.backends.mps.is_available() 也可能返回 True，但 MPS 面向
    Apple Silicon，Intel 核显上跑 FunASR 容易算子回退或结果异常，所以只有 arm64 才启用。
    """
    if override:
        return override
    import torch
    if platform.machine() == "arm64" and torch.backends.mps.is_available():
        return "mps"
    if torch.cuda.is_available():
        return "cuda"
    return "cpu"


class Transcriber:
    """把一个音频文件转成带稳定说话人编号的句子列表。"""

    def __init__(self, settings):
        from funasr import AutoModel
        from .diar import ThresholdCluster
        from .bank import SpeakerBank

        self.settings = settings
        device = pick_compute_device(settings.compute_device)
        log.info("加载 FunASR 管线（计算设备：%s）...", device)
        self.model = AutoModel(
            model="paraformer-zh",
            device=device,
            vad_model="fsmn-vad",
            vad_kwargs={"device": "cpu"},
            punc_model="ct-punc",
            punc_kwargs={"device": "cpu"},
            spk_model="cam++",
            spk_kwargs={"device": "cpu"},
            disable_update=True,
        )
        # 用自带的阈值聚类替换 FunASR 默认谱聚类（原因见 diar.py 顶部说明）
        self.model.cb_model = ThresholdCluster(
            dist_thr=settings.diar_dist_thr,
            merge_cos=settings.diar_merge_cos,
            min_size=settings.diar_min_size,
            max_num_spks=settings.diar_max_spks,
        )
        self.bank = (SpeakerBank(
            settings.bank_path,
            match_thr=settings.bank_match_thr,
            max_speakers=settings.bank_max_speakers,
            max_weight=settings.bank_max_weight,
        ) if settings.bank_path else None)
        log.info("声纹库：%s，已有 %d 个说话人",
                 settings.bank_path or "已关闭",
                 len(self.bank.speakers) if self.bank else 0)
        self.hotwords = self._load_hotwords(settings)
        self.normalizer = (TextNormalizer(load_terms(settings.terms_file))
                           if settings.normalize else None)
        log.info("热词：%s", self.hotwords or "未设置")
        log.info("文本规整：%s", "已关闭" if self.normalizer is None else "已开启")

    @staticmethod
    def _load_hotwords(settings):
        """把内联热词和热词文件合成 FunASR 要的空格分隔字符串（必须传字符串，传列表会报错）。"""
        words = []
        if settings.hotwords:
            words.extend(settings.hotwords.split())
        if settings.hotwords_file:
            p = Path(settings.hotwords_file).expanduser()
            if p.is_file():
                for line in p.read_text(encoding="utf-8").splitlines():
                    line = line.split("#", 1)[0].strip()
                    if line:
                        words.extend(line.split())
            else:
                log.warning("热词文件 %s 不存在，已忽略", p)
        seen, out = set(), []
        for w in words:
            if w not in seen:
                seen.add(w)
                out.append(w)
        s = " ".join(out)
        if not s:
            return ""
        # FunASR 用“字符串是否以 .txt 结尾”判断是不是文件路径；热词恰好以 .txt 结尾时
        # 会被整个当成路径而直接放弃，补一个尾空格避开这个分支。
        return s + " " if s.endswith(".txt") else s

    def _stable_ids(self, sentences, centers):
        """把片段内的簇编号映射成跨片段稳定的说话人编号。"""
        if self.bank is None or centers is None:
            return {}
        centers = np.asarray(centers, dtype=np.float64)
        if centers.ndim != 2 or centers.shape[0] == 0:
            return {}
        K = centers.shape[0]
        # 用各簇的语音时长做权重：说得多的人声纹更新得多
        weights = np.full(K, 0.5)
        for s in sentences:
            k = s.get("spk", 0)
            if 0 <= k < K:
                weights[k] += max(0.0, (s.get("end", 0) - s.get("start", 0)) / 1000.0)
        ids = self.bank.assign(centers, weights)
        return {i: ids[i] for i in range(len(ids))}

    def transcribe(self, path):
        kwargs = dict(input=str(path), batch_size_s=300,
                      return_spk_res=True, return_spk_center=True, disable_pbar=True)
        if self.hotwords:
            kwargs["hotword"] = self.hotwords
        res = self.model.generate(**kwargs)
        if not res:
            return {"text": "", "sentences": []}
        item = res[0]
        raw = item.get("sentence_info", [])
        local2stable = self._stable_ids(raw, item.get("spk_embedding_center"))
        sentences = [{
            "speaker": "spk_%d" % local2stable.get(s.get("spk", 0), s.get("spk", 0)),
            "start_ms": s.get("start", 0),
            "end_ms": s.get("end", 0),
            "text": s.get("text", ""),
        } for s in raw]
        text = item.get("text", "")
        if self.normalizer is not None:
            text = self.normalizer(text)
            for s in sentences:
                s["text"] = self.normalizer(s["text"])
        return {"text": text, "sentences": sentences}
