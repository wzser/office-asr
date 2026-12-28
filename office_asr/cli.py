# 命令行入口。
import argparse
import json
import logging
import sys
from dataclasses import fields
from pathlib import Path
from urllib.parse import urlparse

from . import __version__
from .config import Settings, load

# 暴露到命令行的配置项（其余项只能用配置文件或环境变量改）
SETTING_FLAGS = [
    ("device", str, "录音设备：名称关键字或编号（留空则交互式选择）"),
    ("stream_timeout_sec", float, "麦克风连续无帧多久判定断流（秒）"),
    ("reconnect_interval_sec", float, "麦克风断流后重试间隔（秒）"),
    ("archive_root", str, "归档根目录"),
    ("room_id", str, "房间标识，写进归档文件名和台账"),
    ("endpoint", str, "转写服务端地址"),
    ("push_url", str, "落盘后文字稿推送地址（留空关闭）"),
    ("push_endpoint_id", str, "推送接入点标识（标准 URL 可自动解析，显式填写须一致）"),
    ("push_timezone", str, "录制开始时间换算时区"),
    ("push_timeout_sec", float, "单次推送超时（秒）"),
    ("push_retry_sec", float, "推送失败重试间隔（秒）"),
    ("backfill_interval_sec", float, "历史归档自动补推节流间隔（秒，默认 0.5）"),
    ("asr_timeout_sec", int, "单次转写超时（秒）"),
    ("host", str, "服务端监听地址"),
    ("port", int, "服务端监听端口"),
    ("compute_device", str, "计算设备：cpu / mps / cuda（留空自动判断）"),
    ("bank_path", str, "声纹库文件路径（留空关闭跨片段 ID）"),
    ("bank_match_thr", float, "声纹匹配阈值"),
    ("diar_dist_thr", float, "说话人聚类距离阈值"),
    ("max_segment_sec", float, "单段最长时长（秒）"),
    ("silence_limit_sec", float, "连续静音多久封包（秒）"),
    ("min_speech_sec", float, "短于多久的杂音丢弃（秒）"),
    ("vad_threshold", float, "人声置信度阈值"),
    ("calibrate_sec", float, "启动自检的采样时长（秒）"),
    ("hotwords", str, "热词列表，空格分隔（公司名、产品名、术语）"),
    ("hotwords_file", str, "热词文件，每行一个热词"),
    ("terms_file", str, "术语规整表文件（每行“原词 => 目标词”）"),
    ("log_level", str, "日志级别：DEBUG / INFO / WARNING"),
    ("log_file", str, "日志文件路径（留空只输出到终端）"),
]


def _add_common(p):
    p.add_argument("--config", help="配置文件路径（默认找 ./office_asr.json 和 ~/.config/office_asr/config.json）")
    for name, typ, help_text in SETTING_FLAGS:
        p.add_argument("--" + name.replace("_", "-"), dest=name, type=typ,
                         default=None, help=help_text)
    p.add_argument("--no-transcribe", dest="transcribe", action="store_false",
                   default=None, help="只归档音频，不请求转写（弱机器或离线录音用）")
    p.add_argument("--no-normalize", dest="normalize", action="store_false",
                   default=None, help="关闭写入前的文本规整（保留模型原始输出）")
    p.add_argument("--no-calibrate", dest="calibrate", action="store_false",
                   default=None, help="跳过启动自检，直接用配置的 VAD 阈值")


def _settings(args):
    overrides = {f.name: getattr(args, f.name, None) for f in fields(Settings)
                 if hasattr(args, f.name)}
    overrides = {k: v for k, v in overrides.items() if v is not None}
    return load(getattr(args, "config", None), overrides)


def _setup_logging(settings, status=None):
    from .status import StatusAwareHandler
    effective_level = getattr(logging, settings.log_level.upper(), logging.INFO)
    handlers = [StatusAwareHandler(sys.stdout, status=status)]
    if settings.log_file:
        Path(settings.log_file).expanduser().parent.mkdir(parents=True, exist_ok=True)
        handlers.append(logging.FileHandler(settings.log_file, encoding="utf-8"))
    logging.basicConfig(
        level=effective_level,
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%H:%M:%S", handlers=handlers, force=True)
    # 阻断 HTTP 客户端在 WARNING/DEBUG 级别写出含完整请求路径、重叠凭据或畸形响应头查询串的日志。
    http_level = max(effective_level, logging.ERROR)
    for name in ("urllib3", "urllib3.connection", "urllib3.connectionpool", "requests"):
        logging.getLogger(name).setLevel(http_level)


def _base_url(endpoint):
    u = urlparse(endpoint)
    return "%s://%s:%s" % (u.scheme or "http", u.hostname or "127.0.0.1", u.port or 8005)


# ---------------------------------------------------------------- 子命令
def cmd_run(args):
    settings, _ = _settings(args)
    from .status import StatusLine
    status = StatusLine()
    # 回放模式不需要实时状态行（文件是瞬间喂完的）
    _setup_logging(settings, status=None if args.file else status)
    from .capture import Capture
    capture = Capture(settings, replay_file=args.file,
                      auto_server=not args.no_auto_server, status=status)
    if args.resume_push:
        if capture.pusher is None:
            raise SystemExit("恢复推送需要启用转写并配齐推送地址及凭证（接入点可由 URL 解析或显式配置）")
        capture.pusher.queue.set_halted(False, clear_point=True)
    capture.run()


def cmd_serve(args):
    settings, _ = _settings(args)
    _setup_logging(settings)
    from .server import serve
    serve(settings)


def cmd_transcribe(args):
    settings, _ = _settings(args)
    _setup_logging(settings)
    if args.no_bank:
        settings.bank_path = ""
    from .transcribe import Transcriber
    res = Transcriber(settings).transcribe(args.file)
    if args.json:
        print(json.dumps(res, ensure_ascii=False, indent=1))
        return
    print(res["text"])
    for s in res["sentences"]:
        print("  [%s] %6.1fs %s" % (s["speaker"], s["start_ms"] / 1000.0, s["text"]))


def cmd_devices(args):
    from .devices import list_input_devices
    devs = list_input_devices()
    if not devs:
        print("没有检测到音频输入设备")
        return
    for d in devs:
        print("[%d] %s（%d 通道，%dHz）" % (
            d["index"], d["name"], d["channels"], d["sample_rate"]))


def cmd_speakers(args):
    import requests
    settings, _ = _settings(args)
    base = _base_url(settings.endpoint)
    try:
        if args.reset:
            requests.delete(base + "/speakers", timeout=30)
            print("已清空声纹库")
            return
        r = requests.get(base + "/speakers", timeout=30).json()
    except Exception as e:
        raise SystemExit("连不上服务端 %s：%s" % (base, e))
    if not r.get("enabled"):
        print("服务端没有启用声纹库")
        return
    print("声纹库：%s，匹配阈值 %s，共 %d 个说话人" % (
        r["path"], r["match_thr"], len(r["speakers"])))
    for sp in r["speakers"]:
        print("  spk_%-3d 累计 %6.1fs  命中 %3d 次  首次 %s  最近 %s" % (
            sp["id"], sp["speech_sec"], sp["hits"], sp["first_seen"], sp["last_seen"]))


def cmd_config(args):
    from .push import redact_endpoint_id, redact_push_url
    settings, sources = _settings(args)
    print("%-20s %-30s %s" % ("配置项", "当前值", "来源"))
    for f in fields(Settings):
        value = getattr(settings, f.name)
        if f.name in ("push_token", "bank_legacy_sha256") and value:
            value = "***"
        elif f.name == "push_url" and value:
            value = redact_push_url(value, secret=settings.push_token)
        elif f.name == "push_endpoint_id" and value:
            value = redact_endpoint_id(value, secret=settings.push_token)
        print("%-20s %-30s %s" % (f.name, value, sources[f.name]))


def _doctor_push(settings):
    import sqlite3
    from .push import (
        probe_push,
        read_push_diagnostics,
        redact_endpoint_id,
        redact_push_url,
        resolve_push_config,
        resolve_push_endpoint_id,
    )

    print("\n文字稿推送：")
    has_url = bool((settings.push_url or "").strip())
    has_token = bool((settings.push_token or "").strip())
    has_ep = bool((settings.push_endpoint_id or "").strip())
    if not (has_url or has_token or has_ep):
        print("  未启用")
        return True
    if not (has_url and has_token):
        if has_url and has_ep:
            try:
                resolve_push_endpoint_id(settings.push_url, settings.push_endpoint_id)
            except ValueError as e:
                print("  ❌ 推送配置无效：%s" % e)
                return False
        print("  ❌ 配置不全（需提供 push_url 和 push_token；接入点可由标准 URL 自动解析或显式配置）")
        return False
    try:
        cfg = resolve_push_config(settings)
    except ValueError as e:
        print("  ❌ 推送配置无效：%s" % e)
        return False

    print("  目标：%s" % redact_push_url(cfg.url, secret=cfg.token))
    print("  接入点：%s" % redact_endpoint_id(cfg.endpoint_id, secret=cfg.token))

    ok = True
    try:
        state = read_push_diagnostics(settings.path("archive_root"), cfg.endpoint_id, cfg.url)
    except (sqlite3.Error, OSError) as e:
        print("  ❌ 队列读取失败：%s" % type(e).__name__)
        ok = False
    else:
        if not state["exists"]:
            print("  队列：尚未创建（pending=0，pending_review=0，halted=False）")
        else:
            print("  队列：pending=%d，pending_review=%d，halted=%s" % (
                state["pending"], state["pending_review"], state["halted"]))
            if state.get("unbound_pending", 0) > 0:
                print("  ⚠️ 存在未绑定目标的历史存量：unbound_pending=%d" % state["unbound_pending"])
            if state.get("failed", 0) > 0:
                print("  ⚠️ 存在异常隔离分段：failed=%d（需排查原因后重入）" % state["failed"])
            print("  历史补推：已送达 %d 段，待补推 %d 段（实时待推 %d 段），已扫描文件 %d 个" % (
                state["backfill_acked"],
                state["backfill_pending"],
                state["realtime_pending"],
                state["backfill_files"],
            ))
            print("  声纹样片：已上传 %d 个说话人 / 共 %d 段样片（待补传 %d 段）" % (
                state["sample_speakers"],
                state["sample_total"],
                state["sample_backfill_pending"],
            ))
            if state["halted"]:
                print("  ⚠️ 队列处于 halted 状态，确认连通后可执行 `office-asr run --resume-push` 恢复")

    probe = probe_push(settings)
    print("  探针：%s %s" % ("✅" if probe["ok"] else "❌", probe["summary"]))
    if not probe["ok"]:
        ok = False
    return ok


def cmd_doctor(args):
    import importlib
    settings, _ = _settings(args)
    ok = True
    print("office-asr %s   Python %s" % (__version__, sys.version.split()[0]))

    print("\n依赖：")
    for mod in ("torch", "torchaudio", "funasr", "sounddevice", "soundfile",
                "silero_vad", "scipy", "sklearn", "fastapi", "uvicorn",
                "requests", "imageio_ffmpeg"):
        try:
            m = importlib.import_module(mod)
            print("  ✅ %-16s %s" % (mod, getattr(m, "__version__", "")))
        except Exception as e:
            print("  ❌ %-16s %s（请检查 Python 环境依赖）" % (mod, type(e).__name__))
            ok = False

    from .transcribe import pick_compute_device
    from .archive import resolve_ffmpeg
    from .capture import port_open
    print("\n运行环境：")
    print("  计算设备：%s" % pick_compute_device(settings.compute_device))
    ff = resolve_ffmpeg()
    print("  ffmpeg：%s" % ("可用" if ff else "❌ 未安装（pip install imageio-ffmpeg）"))
    if not ff:
        ok = False
    try:
        from .devices import list_input_devices
        devs = list_input_devices()
        print("  输入设备 %d 个：%s" % (
            len(devs), ", ".join("[%d] %s" % (d["index"], d["name"]) for d in devs) or "无"))
    except Exception as e:
        print("  ❌ 无法枚举音频设备：%s" % type(e).__name__)
        print("     Linux 上需要系统 portaudio：apt install portaudio19-dev 或 libportaudio2")
        ok = False

    cache = Path.home() / ".cache" / "modelscope"
    if cache.exists():
        size = sum(f.stat().st_size for f in cache.rglob("*") if f.is_file())
        print("  模型缓存：已缓存（%.1f GB）" % (size / 1e9))
    else:
        print("  模型缓存：未下载，首次运行会从 ModelScope 拉约 2GB")

    # N10：urlparse / hostname / port 读取共用统一 try/except ValueError（兼容 http://[::1 等畸形地址）
    ep_invalid = False
    try:
        u = urlparse(settings.endpoint)
        host = u.hostname or "127.0.0.1"
        scheme = u.scheme if u.scheme in ("http", "https") else "http"
        explicit_port = u.port
        path_val = u.path or ""
    except ValueError:
        ep_invalid = True
    if ep_invalid:
        print("  转写端点：无效端点配置")
        ok = False
    else:
        default_port = 443 if scheme == "https" else 80
        port = explicit_port if explicit_port is not None else default_port
        fmt_host = "[%s]" % host if (":" in host and not host.startswith("[")) else host
        netloc = "%s:%d" % (fmt_host, explicit_port) if explicit_port is not None else fmt_host
        suffix = "/transcribe" if path_val.rstrip("/").endswith("/transcribe") else ""
        safe_ep = "%s://%s%s" % (scheme, netloc, suffix)
        print("  转写端点：%s（%s）" % (
            safe_ep, "端口已开" if port_open(host, port) else "未启动，run 会自动拉起"))
    if settings.bank_path:
        p = Path(settings.bank_path).expanduser()
        print("  声纹库：已配置（%s）" % ("存在" if p.exists() else "尚未创建"))
    else:
        print("  声纹库：已关闭")

    if not _doctor_push(settings):
        ok = False

    print("\n结论：%s" % ("环境可用" if ok else "有缺失项，见上面 ❌"))
    return 0 if ok else 1


# ---------------------------------------------------------------- 解析器
def build_parser():
    p = argparse.ArgumentParser(
        prog="office-asr",
        description="办公室持续录音 + 自动切片归档 + 说话人分离",
        epilog="配置优先级：命令行 > 环境变量 OFFICE_ASR_* > 配置文件 > 默认值。"
                "换机器时改配置文件或环境变量即可，不用动代码。")
    p.add_argument("--version", action="version", version="office-asr " + __version__)
    sub = p.add_subparsers(dest="command")

    r = sub.add_parser("run", help="持续录音并归档（主命令）", parents=[])
    r.add_argument("device_pos", nargs="?", help="录音设备：名称关键字或编号")
    r.add_argument("--file", help="回放模式：用音频文件代替麦克风（不占设备）")
    r.add_argument("--resume-push", action="store_true", help="修正鉴权配置后恢复该接入点的待送队列")
    r.add_argument("--no-auto-server", action="store_true",
                   help="本机没有转写服务时不自动拉起")
    _add_common(r)
    r.set_defaults(func=cmd_run)

    s = sub.add_parser("serve", help="只启动 ASR 服务端")
    _add_common(s)
    s.set_defaults(func=cmd_serve)

    t = sub.add_parser("transcribe", help="转写单个音频文件")
    t.add_argument("file")
    t.add_argument("--json", action="store_true", help="输出 JSON")
    t.add_argument("--no-bank", action="store_true", help="不读写声纹库")
    _add_common(t)
    t.set_defaults(func=cmd_transcribe)

    d = sub.add_parser("devices", help="列出音频输入设备")
    d.set_defaults(func=cmd_devices)

    sp = sub.add_parser("speakers", help="查看或清空声纹库")
    sp.add_argument("--reset", action="store_true", help="清空声纹库")
    _add_common(sp)
    sp.set_defaults(func=cmd_speakers)

    c = sub.add_parser("config", help="显示当前生效的配置及来源")
    _add_common(c)
    c.set_defaults(func=cmd_config)

    dr = sub.add_parser("doctor", help="环境自检")
    _add_common(dr)
    dr.set_defaults(func=cmd_doctor)
    return p


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    if not getattr(args, "command", None):
        parser.print_help()
        return 1
    if getattr(args, "device_pos", None) and getattr(args, "device", None) is None:
        args.device = args.device_pos
    return args.func(args) or 0
