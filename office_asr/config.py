# 配置：默认值 -> 配置文件 -> 环境变量 -> 命令行，四层依次覆盖。
#
# 换机器时只需要改配置文件或环境变量，不用动代码：
#   1. 命令行 --config 指定的文件
#   2. 当前目录的 office_asr.json
#   3. ~/.config/office_asr/config.json
#   4. 环境变量 OFFICE_ASR_<字段名大写>
#   5. 命令行同名参数
import json
import os
from dataclasses import dataclass, field, fields
from pathlib import Path

ENV_PREFIX = "OFFICE_ASR_"


def config_candidates(explicit=None):
    out = []
    if explicit:
        out.append(Path(explicit).expanduser())
    out.append(Path.cwd() / "office_asr.json")
    out.append(Path.home() / ".config" / "office_asr" / "config.json")
    return out


@dataclass
class Settings:
    # ---- 采集
    device: str = ""              # 设备关键字或编号；留空则交互式选择
    sample_rate: int = 16000       # Silero VAD 固定 16kHz
    chunk_samples: int = 512       # VAD 每帧采样点数（16k 下 32ms）
    stream_timeout_sec: float = 5.0      # 连续无帧多久判定断流（秒）
    reconnect_interval_sec: float = 2.0  # 断流后重新枚举设备的间隔（秒）
    vad_threshold: float = 0.5     # 人声置信度阈值，底噪大可调到 0.6
    calibrate: bool = True         # 启动自检：测底噪，噪声会误触发时自动抬阈值
    calibrate_sec: float = 3.0     # 自检采样时长（秒）
    pre_roll_chunks: int = 16      # 开口前保留约 0.5s，防吞字
    # 这两个默认值按 AMI 会议语料（12 场、6.89 小时）实测定的：8 秒静音 + 180 秒强切时
    # 有 54.5% 的切点落在人声中间（把话劈开），改成 3 秒 + 600 秒后降到 0.5%。
    # AMI 的静音中位数 1.19s、P90 4.06s，3 秒仍远高于正常话轮间隔
    # （Stivers 等 2009，PNAS：跨 10 种语言约 200ms）。
    silence_limit_sec: float = 3.0  # 连续静音超过这么久就封包
    min_speech_sec: float = 1.5    # 短于这么久的杂音直接丢弃
    max_segment_sec: float = 600.0  # 单段最长时长，到点强制切片
    # ---- 归档
    archive_root: str = field(default="archive_data", repr=False)
    room_id: str = "office"
    opus_bitrate: str = "24k"
    # ---- 转写
    endpoint: str = field(default="http://127.0.0.1:8005/transcribe", repr=False)
    asr_timeout_sec: int = 600
    transcribe: bool = True        # False = 只归档音频，不请求转写
    # ---- 落盘后推送（默认关闭，配齐地址、凭证和接入点后才发送）
    push_url: str = field(default="", repr=False)  # 单一推送目标；隐去 repr 防误填凭据泄露
    push_token: str = field(default="", repr=False)  # 仅采集端读取，不写入日志
    push_endpoint_id: str = field(default="", repr=False)  # 接入点标识；隐去 repr 防误填凭据泄露
    push_timezone: str = "Asia/Shanghai"  # 录制开始时间换算时区
    push_timeout_sec: float = 5.0  # 单次推送超时（秒）
    push_retry_sec: float = 2.0    # 失败后重试间隔（秒）
    backfill_interval_sec: float = 0.5  # 历史归档自动补推温和节流间隔（秒，约 2 req/s）
    # ---- 服务端
    host: str = "127.0.0.1"
    port: int = 8005
    compute_device: str = ""       # cpu / mps / cuda；留空自动判断
    # ---- 声纹库
    bank_path: str = field(default="speaker_bank.json", repr=False)   # 留空则关闭跨片段 ID
    bank_match_thr: float = 0.60
    bank_max_speakers: int = 64   # 只限制未认领中心，已确认中心独立保护
    bank_legacy_sha256: str = field(default="", repr=False)
    bank_max_weight: float = 300.0
    # ---- 说话人聚类
    diar_dist_thr: float = 0.65
    diar_merge_cos: float = 0.80
    diar_min_size: int = 3
    diar_max_spks: int = 15
    # ---- 热词与文本规整
    hotwords: str = ""             # 空格分隔的热词（公司名、产品名、术语）
    hotwords_file: str = field(default="", repr=False)        # 热词文件：每行一个热词（# 之后是注释）
    normalize: bool = True         # 写入前做文本规整（中英补空格 + 术语表）
    terms_file: str = field(default="office_asr_terms.txt", repr=False)   # 术语规整表：每行 “原词 => 目标词”
    # ---- 日志
    log_level: str = "INFO"
    log_file: str = field(default="", repr=False)

    def path(self, name):
        return Path(getattr(self, name)).expanduser()


def _coerce(value, typ):
    if typ is bool:
        if isinstance(value, bool):
            return value
        return str(value).strip().lower() in ("1", "true", "yes", "on")
    if typ is int:
        return int(value)
    if typ is float:
        return float(value)
    return str(value)


def load(explicit_config=None, overrides=None):
    """返回 (Settings, 来源说明)。来源说明用于 `office-asr config` 展示每项从哪来。"""
    types = {f.name: f.type for f in fields(Settings)}
    values = {f.name: getattr(Settings(), f.name) for f in fields(Settings)}
    sources = {f.name: "默认" for f in fields(Settings)}

    for cand in config_candidates(explicit_config):
        if cand.is_file():
            try:
                with open(cand) as f:
                    data = json.load(f)
            except Exception as e:
                raise SystemExit("配置文件 %s 解析失败：%s" % (cand, e))
            for k, v in data.items():
                if k in values:
                    values[k] = _coerce(v, types[k])
                    sources[k] = "配置文件 %s" % cand
            break

    for name in values:
        env = os.environ.get(ENV_PREFIX + name.upper())
        if env is not None and env != "":
            values[name] = _coerce(env, types[name])
            sources[name] = "环境变量 %s%s" % (ENV_PREFIX, name.upper())

    for k, v in (overrides or {}).items():
        if k in values and v is not None:
            values[k] = _coerce(v, types[k])
            sources[k] = "命令行"

    return Settings(**values), sources
