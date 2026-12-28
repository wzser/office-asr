# 本地 ASR 服务端（HTTP）：转写 + 说话人分离 + 声纹库。
import json
import logging
import os
import re
import shutil
import tempfile

log = logging.getLogger(__name__)


def create_app(settings):
    from fastapi import FastAPI, File, Form, UploadFile

    from .transcribe import Transcriber

    transcriber = Transcriber(settings)
    app = FastAPI(title="Office ASR Node")
    upload = File(...)

    @app.post("/transcribe")
    async def transcribe(file: UploadFile = upload, context: str = Form("")):
        suffix = os.path.splitext(file.filename)[1] or ".wav"
        with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as tmp:
            shutil.copyfileobj(file.file, tmp)
            tmp_path = tmp.name
        try:
            ctx = parse_context(context)
            if ctx:
                return transcriber.transcribe(tmp_path, context=ctx)
            return transcriber.transcribe(tmp_path)
        finally:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)

    @app.get("/speakers")
    async def speakers():
        bank = transcriber.bank
        return {
            "enabled": bank is not None,
            "path": settings.bank_path,
            "match_thr": settings.bank_match_thr,
            "speakers": bank.summary() if bank else [],
        }

    @app.delete("/speakers")
    async def reset_speakers():
        if transcriber.bank is not None:
            transcriber.bank.reset()
        return {"ok": True}

    return app


def parse_context(value):
    try:
        data = json.loads(value) if value and len(value) <= 512 else None
        if (
            isinstance(data, dict)
            and set(data) <= {"v", "stream", "session", "start_ms"}
            and type(data.get("v")) is int
            and data["v"] == 1
            and type(data.get("start_ms")) is int
            and 0 <= data["start_ms"] < 2**63
            and re.fullmatch("[0-9a-f]{32}", data["stream"])
            and ("session" not in data or re.fullmatch("[0-9a-f]{32}", data["session"]))
        ):
            return data
    except (TypeError, ValueError, KeyError):
        pass
    return {}


def serve(settings):
    import uvicorn

    uvicorn.run(create_app(settings), host=settings.host, port=settings.port)
