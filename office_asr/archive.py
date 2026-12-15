# 归档：ffmpeg 解析、Opus 压缩、JSONL 台账写入。
import json
import logging
import shutil
import subprocess

log = logging.getLogger(__name__)


def resolve_ffmpeg():
    """优先用系统 ffmpeg，找不到就用 pip 包 imageio-ffmpeg 自带的静态二进制。

    这样在没装 Homebrew / apt 的机器上也能跑。
    """
    exe = shutil.which("ffmpeg")
    if exe:
        return exe
    try:
        import imageio_ffmpeg
        return imageio_ffmpeg.get_ffmpeg_exe()
    except Exception:
        return None


def compress_to_opus(ffmpeg_bin, wav_path, opus_path, bitrate="24k"):
    if not ffmpeg_bin:
        raise RuntimeError("找不到可用的 ffmpeg：pip install imageio-ffmpeg，或安装系统 ffmpeg")
    subprocess.run(
        [ffmpeg_bin, "-y", "-loglevel", "error", "-i", str(wav_path),
         "-c:a", "libopus", "-b:a", bitrate, str(opus_path)],
        check=True)


def append_ledger(ledger_file, record):
    with open(ledger_file, "a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")
