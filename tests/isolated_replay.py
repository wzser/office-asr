"""隔离联验候选。只生成合成 WAV，禁用声纹、模型和麦克风。"""
import json
import os
import sys
import tempfile
import wave
from pathlib import Path
from unittest.mock import Mock, patch

import numpy as np

from office_asr import capture, cli
from office_asr.config import Settings
from office_asr.push import Pusher

SAMPLES = json.loads((Path(__file__).parent / "fixtures/synthetic_segments.json").read_text("utf-8"))


def write_fixture(path, variant):
    # 0.32 秒短杂音、有效短答、空转写、有效对话。A/B 的帧值不同，重播同一组字节不变。
    with wave.open(str(path), "wb") as wav:
        wav.setparams((1, 2, 16000, 0, "NONE", "not compressed"))
        for marker, chunks in enumerate((10, 60, 60, 266), 1):
            level = marker * 1024 + ord(variant)
            wav.writeframes(np.full(chunks * 512, level, dtype="<i2").tobytes())
            wav.writeframes(bytes(100 * 512 * 2))


class FixtureTranscriber:
    """只在联验镜像内替换模型。复用原 /transcribe 路由及请求上传代码。"""
    def __init__(self, settings):
        self.bank = None

    def transcribe(self, path, context=None):
        with wave.open(str(path), "rb") as wav:
            samples = np.frombuffer(wav.readframes(wav.getnframes()), dtype="<i2")
        marker = int(samples.max()) // 1024
        sample = SAMPLES[{2: "valid_short_answer", 3: "empty_discard", 4: "valid_dialogue"}[marker]]
        return {"text": sample["full_text"], "sentences": sample["utterances"]}


def replay(variant, root):
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "synthetic.wav"
        config = Path(directory) / "fixture.json"
        config.write_text('{"bank_path":""}', encoding="utf-8")
        write_fixture(path, variant)
        with patch.object(capture, "load_vad_model", return_value=Mock()), \
             patch.object(capture.Capture, "_speech_prob", lambda _, frame: float(np.any(frame))):
            cli.main(["run", "--file", str(path), "--config", str(config), "--no-auto-server",
                      "--endpoint", "http://office-asr-server:8005/transcribe",
                      "--archive-root", str(root), "--log-level", "WARNING"])


def main(action):
    if action == "serve":
        from office_asr import server
        with patch("office_asr.transcribe.Transcriber", FixtureTranscriber):
            server.serve(Settings(host="0.0.0.0", bank_path=""))
        return
    root = Path("/data")
    settings = Settings(archive_root=str(root), bank_path="",
                        push_endpoint_id=os.environ["OFFICE_ASR_PUSH_ENDPOINT_ID"],
                        push_url=os.environ["OFFICE_ASR_PUSH_URL"],
                        push_token=os.environ["OFFICE_ASR_PUSH_TOKEN"])
    if action in ("A", "B"):
        replay(action, root)
    elif action != "drain":
        raise SystemExit("指定 serve、A、B 或 drain")
    pusher = Pusher(settings)
    if action == "drain":
        while pusher.pump_once():
            pass
    queue = pusher.queue
    print(json.dumps({"cursor_seq": queue.cursor_seq, "halted": queue.halted,
                      "pending": [row["external_uid"] for row in queue.pending_in_order()]}))


if __name__ == "__main__":
    main(sys.argv[1])
