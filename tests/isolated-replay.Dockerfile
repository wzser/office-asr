# 仅供批准后的隔离回放。构建上下文由 git archive 和已核验的离线 wheelhouse 组成。
ARG BASE_IMAGE
FROM ${BASE_IMAGE}
WORKDIR /app
COPY wheelhouse/ /wheels/
RUN python -m pip install --no-cache-dir --no-index --only-binary=:all: --find-links=/wheels \
        numpy==1.26.4 soundfile==0.13.1 imageio-ffmpeg==0.6.0 requests tzdata \
        fastapi uvicorn python-multipart \
    && python -m pip check && python -m pip freeze > /app/installed.txt \
    && mkdir -p /data && chown 65532:65532 /data
COPY office_asr/ office_asr/
COPY tests/isolated_replay.py tests/
COPY tests/fixtures/synthetic_segments.json tests/fixtures/
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 HOME=/tmp TZ=Asia/Shanghai \
    OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
USER 65532:65532
ENTRYPOINT ["python", "-m", "tests.isolated_replay"]
