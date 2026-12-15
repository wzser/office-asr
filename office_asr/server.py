# 本地 ASR 服务端（HTTP）：转写 + 说话人分离 + 声纹库。
import logging
import os
import shutil
import tempfile

log = logging.getLogger(__name__)


def create_app(settings):
    from fastapi import FastAPI, UploadFile, File
    from .transcribe import Transcriber

    transcriber = Transcriber(settings)
    app = FastAPI(title="Office ASR Node")

    @app.post("/transcribe")
    async def transcribe(file: UploadFile = File(...)):
        suffix = os.path.splitext(file.filename)[1] or ".wav"
        with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as tmp:
            shutil.copyfileobj(file.file, tmp)
            tmp_path = tmp.name
        try:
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


def serve(settings):
    import uvicorn
    uvicorn.run(create_app(settings), host=settings.host, port=settings.port)
