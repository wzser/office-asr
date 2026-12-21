# NAS 隔离联验候选清单

适用范围为 UM-REQ-053 AC-04 的设备推送。以下是供管理员与独立验收复核的执行计划。未构建镜像、未在 NAS 上运行、未实测容器峰值，尚未接通真实 UM 隔离口。以授权窗口、隔离设备口和测试点就绪为执行前提。

## 镜像与资源

用本分支通过审查的完整提交导出源码。`tests/isolated-replay.Dockerfile` 面向 Linux x86_64，使用预装、已核验摘要的 CPython 3.12 Debian slim 基础镜像。只带入 `office_asr/`、`tests/isolated_replay.py` 和合成 JSON。两容器使用同一候选镜像，分别启动 `serve` 和手动回放。无生产镜像覆盖，无真实数据卷、模型目录、声卡、声纹库或 Docker 套接字挂载。

| 角色 | 实际调用与替身 | 预算上限 | 预计短样本峰值 |
| --- | --- | --- | --- |
| office-asr-server | 原 FastAPI、Uvicorn、python-multipart 和 `/transcribe`，用合成帧标记查表替换 FunASR，关闭声纹 | 1 核，1 GiB | ≤512 MiB |
| office-asr-capture | 原 `run --file --no-auto-server`、切片、归档、HTTP、SQLite 队列。用标记帧替换 Silero 判分 | 1 核，2 GiB | ≤768 MiB，含短时 ffmpeg 子进程 |

合计限制 2 核 3 GiB。峰值栏是容量规划估算，依据是每轮约 26 秒的 16 kHz 单声道合成文件，PCM16 不足 1 MiB，float32 帧约 1.7 MiB，按一个转写请求和一个压缩子进程留出 Python、NumPy、HTTP 与文件缓存余量。实际峰值和 CPU 需逐容器取证。基线 README 记录 Intel Mac 上完整服务约 2.9 GB，加采集端共约 3.5–4 GB，已超出 3 GiB，不在本预算内启动完整模型。轻量联验不涵盖麦克风、真实识别质量、声纹及长音频性能。

依赖取自 `pyproject.toml`、`requirements.txt` 和当前代码。使用 NumPy 1.26.4、SoundFile 0.13.1（含 libsndfile）、imageio-ffmpeg 0.6.0（需带 libopus 的静态程序）、requests、tzdata、FastAPI、Uvicorn、python-multipart 及传递依赖，SQLite、wave、zoneinfo 来自 Python。生成 WAV 与采样率相同，不走 SciPy 重采样。无需 Torch、Silero、FunASR、ModelScope、PortAudio 或模型下载。

### 构建交接

由管理员在离线构建机预放基础镜像和单一版本的 CPython 3.12 Linux amd64 wheel 集合，核对来源、架构和摘要后执行。以下变量均为当次隔离值。`BASE_IMAGE` 含不可变摘要，`REV` 为完整提交，`WHEELS` 为经核验的离线 wheel 目录，`CTX` 为新建空目录。不要把工作区或归档根目录作为镜像上下文。

```sh
git archive "$REV" office_asr tests/isolated-replay.Dockerfile tests/isolated_replay.py tests/fixtures/synthetic_segments.json | tar -x -C "$CTX"
cp -R "$WHEELS" "$CTX/wheelhouse"
docker image inspect "$BASE_IMAGE" --format '{{.Os}}/{{.Architecture}} {{.Id}}'
docker build --network=none --pull=false --platform=linux/amd64 --build-arg BASE_IMAGE="$BASE_IMAGE" \
  -f "$CTX/tests/isolated-replay.Dockerfile" -t "office-asr-ac04:$REV" "$CTX"
docker image inspect "office-asr-ac04:$REV" --format '{{.Os}}/{{.Architecture}} {{.Id}}'
```

记录提交、基础镜像和候选镜像 ID、wheel 清单与 SHA-256、镜内 `/app/installed.txt`。未备齐的包不联网补装。只把核验过的候选带到测试窗口。

## 两容器与空卷

1. 管理员为本轮分配唯一项目名，检查同名容器、网络和卷均不存在。创建全新本地空卷保存 `/data`，保留台账和队列跨 capture 重启。server 只有独立临时目录，无持久数据或共享归档卷。确认 UID 65532 可写测试卷，目录为空。只用内部桥接网络，无端口发布、默认外连、宿主网络或生产路由。验证仅有这两容器和获准的隔离 UM 测试端，没有代理或生产出口。
2. 隔离 UM 由接收方单独准备，须符合[逐段确认规则](device-push.md)。使用当次合成点、该点的隔离地址和一次性测试授权，禁止管理地址和真实点。由管理员只向 capture 注入三个 `OFFICE_ASR_PUSH_*` 变量，避免在命令、日志、证据中写明值。服务端和设备端使用不同的临时目录。
3. 以下命令示例使用 Bash。`RUN_ID` 为已确认未占用的本轮唯一标识，`REV` 同上。由管理员将隔离接收端接入该内部网络，单独核准它的隔离方式和资源。网络不可达时保持隔离，不能改连生产。

```bash
image="office-asr-ac04:$REV"
net="ac04-$RUN_ID"
vol="ac04-data-$RUN_ID"
docker network create --internal "$net"
docker volume create "$vol"
docker network inspect "$net" --format '{{.Internal}}'
common=(--pull=never --network "$net" --read-only --tmpfs /tmp:rw,nosuid,size=64m
        --cap-drop=ALL --security-opt no-new-privileges --cpus=1 --restart=no)
docker run -d --name "$net-server" "${common[@]}" --network-alias office-asr-server \
  --memory=1g --memory-swap=1g "$image" serve
replay_ac04() {
  docker run --name "$net-capture-$1" "${common[@]}" --memory=2g --memory-swap=2g \
    --mount "type=volume,src=$vol,dst=/data" \
    --env OFFICE_ASR_PUSH_URL --env OFFICE_ASR_PUSH_ENDPOINT_ID --env OFFICE_ASR_PUSH_TOKEN \
    "$image" "$2"
}
```

## 回放与对账

确认 server 就绪再运行下列步骤，每次只运行一个 capture。每个命令都创建新进程并复用该次空卷。每轮 WAV 含短杂音、单句“好”、空转写及一句完整对话。每轮应只归档两段文字，空转写仅留本地 discarded 音频。脚本输出连续游标、暂停状态和待传编号，须另从隔离接收端对账，不能只看进程退出码。

| 操作 | 本地和接收端应见结果 |
| --- | --- |
| `replay_ac04 online A` | 两个有效段按序送达，游标 2，UM 新增 2，第一段为“好” |
| 只断开隔离 UM 接收端，保持转写服务可用。执行 `replay_ac04 offline B` | 台账总计 4 条，游标 2，待传 2 个原号。UM 无新增。核对第二段落盘没有等待第一条 HTTP 返回 |
| 重启隔离 UM，使首条补推提交后丢一次回执。执行 `replay_ac04 lost drain` | 首段已入库，游标仍 2，原队首不变 |
| 恢复回执，执行 `replay_ac04 resumed drain`、`replay_ac04 repeated B` | 原号收到相符的同内容重复确认，再送下一段。游标 4，待传 0，净增共 4，重放 B 无新增 |
| 独立临时点与新卷重做拒绝、错号和待核用例 | 401/403 暂停该点，错号、缺确认及同号异稿不推进。待核留队，后续成功不跨缺口 |

记录隔离点代号、台账条数、按序段号、游标、每次请求结果、唯一键计数、压测时容器 CPU、内存峰值和 OOM 状态。检查载荷只含白名单且 UM 收到音频和路径均为 0。若缺省接收端仍只回 `inserted`，须记为未通过。若不能注入提交后丢回执，单列未测。结束后停止本轮测试服务并隔离保存脱敏证据，管理员按测试清单清理本轮资产。该计划不涉及上线、切流、中转或接入真实设备。
