# 文本规整：写入台账前把识别结果里的中英混排、缩写大小写、术语写法统一掉。
#
# 两类规整：
#   1. 术语映射：来自术语表文件，每行 “原词 => 目标词”。原词只含英文/数字时按整词
#      匹配且不区分大小写（ok 不会命中 book）；原词含中文时按子串匹配。
#   2. 中英之间补空格：只在汉字和英文字母之间补，不动数字，避免把 “2026年” 变成 “2026 年”。
import logging
import re
from pathlib import Path

log = logging.getLogger(__name__)

_CJK = "\u4e00-\u9fff"
_CJK_RE = re.compile("[%s]" % _CJK)
_SPACE_AFTER_CJK = re.compile("(?<=[%s])(?=[A-Za-z])" % _CJK)
_SPACE_BEFORE_CJK = re.compile("(?<=[A-Za-z])(?=[%s])" % _CJK)
_MULTI_SPACE = re.compile(r"[ \t]{2,}")


def parse_terms(text):
    """解析术语表：每行 “原词 => 目标词”，# 之后是注释。返回 [(原词, 目标词)]。"""
    out = []
    for line in text.splitlines():
        line = line.split("#", 1)[0].strip()
        if not line or "=>" not in line:
            continue
        src, dst = line.split("=>", 1)
        src, dst = src.strip(), dst.strip()
        if src and dst and src != dst:
            out.append((src, dst))
    return out


def load_terms(path):
    """读术语表文件；文件不存在或读失败时返回空表，只保留中英空格规整。"""
    if not path:
        return []
    p = Path(path).expanduser()
    if not p.is_file():
        log.info("术语表 %s 不存在，只做中英空格规整", p)
        return []
    try:
        terms = parse_terms(p.read_text(encoding="utf-8"))
    except Exception as e:
        log.warning("术语表 %s 读取失败（%s），跳过术语规整", p, e)
        return []
    log.info("术语表 %s：%d 条", p, len(terms))
    return terms


class TextNormalizer:
    """把一段识别文本规整成统一写法。规则按原词长度从长到短生效，避免短词抢在长词前面。"""

    def __init__(self, terms=None, spacing=True):
        self.spacing = spacing
        self._rules = []
        for src, dst in sorted(terms or [], key=lambda p: -len(p[0])):
            if _CJK_RE.search(src):
                self._rules.append((src, dst, None))
            else:
                pat = re.compile(r"(?<![A-Za-z0-9])%s(?![A-Za-z0-9])" % re.escape(src),
                                 re.IGNORECASE)
                self._rules.append((src, dst, pat))

    def __call__(self, text):
        if not text:
            return text
        for src, dst, pat in self._rules:
            text = (text.replace(src, dst) if pat is None
                    else pat.sub(lambda m, d=dst: d, text))
        if self.spacing:
            text = _SPACE_AFTER_CJK.sub(" ", text)
            text = _SPACE_BEFORE_CJK.sub(" ", text)
        return _MULTI_SPACE.sub(" ", text).strip()