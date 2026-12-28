# Offline upgrade from the locally verified Linux amd64 capture runtime.
# Do not use the ambiguous mutable tag shared by old containers.
ARG DEVICE_RUNTIME
FROM ${DEVICE_RUNTIME}
ARG REVISION
LABEL org.opencontainers.image.revision="${REVISION}"
WORKDIR /opt/candidate
COPY pyproject.toml LICENSE ./
COPY office_asr/ ./office_asr/
RUN test -n "$REVISION" && python -m pip install --no-index --no-deps --no-build-isolation --force-reinstall .
WORKDIR /data
RUN python -c 'import pathlib,office_asr,office_asr.feedback,torch,torchaudio,numpy,funasr,silero_vad,sounddevice,fastapi,multipart,soundfile,requests; from importlib.metadata import version; assert version("funasr")=="1.4.29" and torch.__version__=="2.6.0+cpu" and torchaudio.__version__=="2.6.0+cpu" and numpy.__version__=="1.26.4"; root=pathlib.Path(office_asr.__file__).parent; assert all((root/f.name).read_bytes()==f.read_bytes() for f in pathlib.Path("/opt/candidate/office_asr").glob("*.py"))' \
    && ffmpeg -version >/dev/null && office-asr --help >/dev/null
ENTRYPOINT ["office-asr"]
