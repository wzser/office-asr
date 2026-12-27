# office-asr

放一台旧笔记本，配一个 **80 块钱** 的全向麦，就能给办公室搭一套**全天候本地自动录音 + 语音转文字 + 声纹区分**系统。

有人说话自动开始录，安静下来自动切段、转成带标点和说话人编号的文字台账，原始音频压成很小的 Opus 文件按天存好——**全程本地跑，不传第三方云端，不花 API 钱**。

---

## 实测硬件与收音效果

我们自己在办公室长期稳定跑这套工具，用的麦克风是：

> **联想 thinkplus 全向麦克风智能视频会议室便携无线蓝牙音箱 MCP01**（约人民币 80 元）

**真实环境实测表现：**
- **覆盖空间**：约 **40 平方米**的办公室，**半径 5 米**范围内都能清晰收音。
- **持续运行**：全天挂着自动监听，有人开口就录、说完自动转写并持续更新声纹库，不用手动按开始/停止。
- **开箱即用的调校参数**：仓库里的默认参数（VAD 触发、静音封包、说话人聚类阈值、跨片段声纹匹配阈值）已经针对 MCP01 和办公室远场环境调校好。用这套默认参数搭配 MCP01，日常多人讨论的人声区分效果已经很稳，不用自己从头摸索调参。

---

## 资源占用与最低设备要求

这套工具特别适合**翻出一台闲置旧笔记本、老 Mac mini 或旧办公电脑**，插上电源关掉休眠、连上全向麦，放在办公室角落 **24 小时挂着**。

**我们自己在 2017 年老款 Intel 笔记本（i7-7700HQ 4 核、16GB 内存、纯 CPU 无独显加速）上的实测占用：**
- **内存**：转写服务端加载全部 4 个模型（识别 + VAD + 标点 + 声纹）后常驻约 **2.9 GB**；加上录音端，本机一体运行共占约 **3.5～4 GB** 内存。
- **CPU**：平时没人说话监听时，服务端几乎 **0.1%**，录音端 Silero VAD 开销很低；只在一段对话结束切段转写时短暂拉高 CPU。在这台 2017 年老 CPU 上，转写 130 秒音频约需 23 秒（RTF 约 `0.07`），远快于实时说话速度，不会积压。
- **硬盘**：
  - 首次拉取 ModelScope 模型缓存约 **2.1 GB**（加上 Python 依赖，整套环境预留 **6 GB** 空间足够）。
  - 归档音频默认压缩成 `24kbps` Opus，**每小时有效人声仅约 10.8 MB**。按每天有效沟通 2～4 小时算，一个月大概只占 **0.6～1.3 GB**，挂一整年也不用焦虑硬盘满。

**最低设备要求：**
- **单机一体跑（推荐，省事）**：任意 **4 核 CPU**（无需独立显卡；有 Apple Silicon `mps` 或 NVIDIA `cuda` 会更快）、**8 GB 内存**（推荐 16 GB 更宽裕）、**6 GB 以上空闲硬盘**，macOS / Linux / Windows 均可。
- **录算分离（极低配闲置机也能用）**：办公室挂麦的机器只需要 **2 GB 内存 + 双核 CPU**（如老旧小主机或树莓派）跑录音端，把 `office-asr serve` 放在局域网另一台有 8 GB+ 内存的机器上即可。

> **24 小时挂机小建议**：记得把系统电源设置成「插电永不休眠 / 不断网」（例如 macOS 可用 `pmset -c sleep 0 disksleep 0`），避免电脑休眠导致录音中断。

---

## 它能干什么

- **开口就录、安静就切，不吞字也不轻易把话劈成两半**
  用 Silero VAD 每 32ms 实时检测有没有人声，开口前自动保留约 0.5 秒缓冲（防止第一个字被切掉）；连续安静 **3 秒**自动封包，长讨论到 **600 秒（10 分钟）**才强制分段；短于 1.5 秒的咳嗽、关门、敲键盘等杂音直接过滤。这套 3 秒 / 600 秒默认值基于 AMI 会议语料（12 场、6.89 小时）实测定出，把「切点落进人声中间」的概率从 8 秒 / 180 秒时的 54.5% 降到了 **0.5%**。
- **启动自动测底噪自检，换环境也不用瞎猜阈值**
  `office-asr run` 每次开机监听前默认先测 3 秒环境音（`--no-calibrate` 可跳过）：统计逐帧底噪、峰值与 VAD 误触发概率。策略刻意保守——安静环境下（如接 MCP01）原样保留默认阈值、不改系统音量也不加软件增益；只在环境噪声确实会误触发 VAD 时才自动「只升不降」抬高阈值（上限 0.9）；同时能立刻提示麦克风静音/无权限、电平过低或接近削波，且自检期间录到的帧会照常送进切片状态机，不会丢音频。
- **麦克风拔掉再插回，自动恢复监听**
  麦克风停流或连续 5 秒收不到音频帧时，会先把正在录的片段单独归档（被截断的短句也保留），再每 2 秒刷新设备列表。插回后沿用启动时的 VAD 阈值，下一句话另起一段。房间里没人说话时仍有静音帧，不会触发重连。
- **热词加权 + 自动文本规整，专有名词和排版更顺眼**
  支持通过 `--hotwords` 或 `--hotwords-file` 给识别模型喂公司名、产品名、行业术语，提高专有词识别率；写入台账前默认开启文本规整（`office_asr/normalize.py`）：按 `office_asr_terms.txt`（每行 `原词 => 目标词`）统一常见缩写和术语写法（如 `api => API`、`okr => OKR`），并自动在中英文之间补空格（不动数字，不把 `2026年` 拆开）。想保留模型原始输出可加 `--no-normalize`。
- **人声区分比默认 FunASR 更稳（尤其是短对话）**
  FunASR 自带的谱聚类有个硬伤：语音嵌入少于 20 个（比如十几秒的双人对话）会直接放弃聚类，把整段全标成同一个人；多人短片段也容易猜错人数。
  `office-asr` 把聚类后端换成了**余弦距离阈值层次聚类 + 碎簇吸收 + 质心合并**（见 `office_asr/diar.py`）。在 1～5 人真值测试里，说话人数量全部判对，片段级准确率 **99.3%～100%**。
- **跨片段持久声纹库：同一个人换个时间说，编号还是同一个**
  只靠单段聚类的话，张三在上午是 `spk_0`，下午可能就变成 `spk_2`。
  本项目内置持久化声纹库（`speaker_bank.json`），每段转写完用**匈牙利算法全局配对 + 贪心补配**和历史声纹对齐：认出来的直接沿用旧编号，并按说话时长加权更新声纹（设上限 300 秒，越说越稳又不会被早期噪声锁死）；认不出来的才分配新编号。文件写入走原子替换，断电也不损坏声纹库。
- **省硬盘、不丢录音**
  转写完把 WAV 压成 `24kbps` 的 Opus 音频按天归档；如果 VAD 误触发了纯环境噪声（转出空文本），音频不会直接删掉，而是挪到 `discarded/` 方便排查；如果转写服务偶发异常，原始 WAV 会完整留着，事后随时能补转。
- **一条命令开跑，也能「录音机 + 算力机」分开部署**
  直接跑 `office-asr run`，本机没起转写服务时会自动在后台拉起来；如果办公室放的是一台弱机器，也可以把 `office-asr serve` 跑在局域网里带 GPU 或 Apple Silicon 的机器上，录音端只负责收音、切片和上传。
- **跨平台省心细节**
  - 自动选计算设备：Apple Silicon 用 `mps`，NVIDIA 显卡用 `cuda`，其余走 `cpu`（主动避开 Intel Mac 核显开 MPS 的坑）。
  - 兼容挑剔的声卡：优先 16kHz 开流，设备不支持时（常见于 Linux ALSA）自动按原生采样率开流并实时多相重采样到 16kHz。
  - 自带 `ffmpeg` 兜底：没装系统 `ffmpeg` 时，自动调用 `imageio-ffmpeg` 内置二进制，不用折腾 Homebrew / apt。
  - 实时终端电平条：直接跑能看到录音状态、电平和已归档段数；重定向日志或挂后台服务时自动静默，不把日志刷乱。

---

## 配合 Ultra Matrix 沉淀公司知识库

`office-asr` 每天按日期输出的 `transcripts.jsonl` 是干净的结构化对话记录（含时间、说话人编号和完整标点文本）。如果你也在用 **Ultra Matrix**，可以直接把这些日常沟通和会议转写接入进去，让团队每天的口头讨论自动变成可检索、可沉淀的素材，持续建立和维护整个公司的知识库。

想了解 Ultra Matrix 的完整用法，可以查看：[Ultra Matrix 产品指南](https://jxs9pwkdvwn.feishu.cn/wiki/XOBmwhiC3ipQqMkhTAfcFeYrnOc)

---

## 快速开始

### 1. 环境准备

需要 **Python >= 3.9**。首次运行会自动从 ModelScope 下载语音识别、标点和声纹模型（约 2GB），请确保磁盘空间充足。

```bash
git clone https://github.com/wzser/office-asr.git
cd office-asr

python3 -m venv .venv
source .venv/bin/activate

# 通用安装（按你的平台自动选合适版本）
pip install -e .
```

> **提示**：
> - 如果你是 **macOS x86_64 + Python 3.9**，仓库里的 `requirements.txt` 记录了实测跑通的精确版本组合（`numpy < 2`、`torch==2.2.2`、`cryptography==48.0.1`），可以直接 `pip install -r requirements.txt && pip install --no-deps -e .`。
> - **Linux** 用户若提示枚举不到音频设备，请先装系统 PortAudio：`sudo apt install portaudio19-dev`（或 `libportaudio2`）。
> - **macOS** 首次运行记得在「系统设置 → 隐私与安全性 → 麦克风」给终端放行权限。

### 2. 环境自检与查看麦克风

```bash
# 检查依赖、计算设备、ffmpeg、模型缓存与可用麦克风
office-asr doctor

# 列出当前所有音频输入设备
office-asr devices
```

### 3. 开始持续录音

```bash
# 交互式选择麦克风，自动拉起本地转写服务并开始监听
office-asr run

# 也可以直接按设备名关键字或编号指定麦克风（比如蓝牙连上 MCP01 后）
office-asr run MCP01
```

按 `Ctrl+C` 停止时，程序会先把缓冲里正在录的那一段封口并完成归档再退出，不会把最后一句话截断丢掉。

长期挂机建议用名称关键字（如 `MCP01`），重连时只找名称匹配的麦克风。用编号启动时，重连会认首次设备名，Linux 下声卡号从 `(hw:1,0)` 变成 `(hw:2,0)` 也能找回。只有留空启动且原设备找不到时，才会改用系统默认或唯一的输入设备。首次启动找不到指定设备仍会报错退出。

若驱动卡死导致旧流 5 秒内无法关闭，程序会等归档完成后以非零状态退出。用 Docker 或系统服务挂机时，建议配置失败自动重启。

---

## 常用命令速查

| 命令 | 用途 |
|---|---|
| `office-asr run [设备名或编号]` | 主命令：持续监听、自动切片、转写并归档 |
| `office-asr run --file demo.wav` | 回放模式：用音频文件代替麦克风走完整流程，方便调试参数 |
| `office-asr run --resume-push` | 修正接入点或推送凭证后，恢复该点因 401/403 暂停的队列 |
| `office-asr run --no-transcribe` | 只录音切片并压成 Opus 归档，不做转写（离线/弱机适用） |
| `office-asr serve --host 0.0.0.0 --port 8005` | 单独启动 HTTP 转写与声纹服务（可加 `--hotwords` / `--hotwords-file` / `--terms-file` / `--no-normalize`） |
| `office-asr transcribe audio.wav` | 单次转写一个音频文件（加 `--json` 输出 JSON，加 `--no-bank` 不读写声纹库） |
| `office-asr devices` | 列出所有可用音频输入设备 |
| `office-asr speakers` | 查看当前声纹库里记录了哪些说话人、累计时长和命中次数（加 `--reset` 清空） |
| `office-asr config` | 打印当前生效的所有配置项及来源 |
| `office-asr doctor` | 一键排查运行环境、依赖与文字稿推送连通/鉴权 |

**录音机与算力机分开跑示例：**

```bash
# 机器 A（带 GPU / Apple Silicon）：只跑转写服务
office-asr serve --host 0.0.0.0 --port 8005

# 机器 B（办公室接 MCP01 麦克风）：只负责监听、切片和上传
office-asr run MCP01 --endpoint http://192.168.1.10:8005/transcribe
```

---

## 可选的录音库文字推送

默认仅本机归档。需要送稿时，只需在录音端设置 `push_url` 和 `push_token`（或 `OFFICE_ASR_PUSH_URL` 和 `OFFICE_ASR_PUSH_TOKEN`）两项即可；当 `push_url` 符合 `.../local-audio-archive/push/<id>`（支持任意子路径前缀，如 `/um11/local-audio-archive/push/<id>`）时，程序会自动解析 `endpoint_id`。`endpoint_id` 须为 1～128 位，以字母或数字开头，仅允许 `[A-Za-z0-9._-]` 且不含 `..`。仍兼容显式提供合法 `push_endpoint_id`（`OFFICE_ASR_PUSH_ENDPOINT_ID`）的三项配置；标准路径下若显式值与 URL 末尾不一致或标准前缀缺少末段 `<id>`，启动会直接报错中止。非标准自定义路由（如本地测试的 `/push`）仅在显式提供合规 `push_endpoint_id` 时保留兼容，不作末尾段比对。URL 拒绝 userinfo（用户名/密码）、显式空端口与无效端口（须为 `1..65535`）、查询串、锚点、路径穿越 `..`、百分号编码、非 ASCII、空白、控制字符、反斜杠或 `<`/`>`；外层空白在解析、探测与实发前统一规范化。`push_token` 仅通过私有配置文件或环境变量提供（不暴露命令行参数）；`push_url` 同时支持私有配置文件、环境变量与 `--push-url` 参数。`office-asr config` 会遮盖凭证并脱敏 URL。配置不全或启用 `--no-transcribe` 时不会发稿。

每段有效转写落盘后按原序异步送出。启用推送并启动后，后台会自动按日期升序低优扫描历史 `archive_data/YYYY-MM-DD/transcripts.jsonl`（跳过 `push_state` 等非日期目录与损坏行），兼容旧格式缺失 `segment_id` / `endpoint_id` / 时区偏移的历史记录（按 `TZ` 或 `push_timezone` 默认 `Asia/Shanghai` 规范化，并以稳定 SHA-256 生成确定性 32 位 hex `segment_id`）。实时新录分段（`priority=0`）严格优先于历史补推（`priority=1`），历史补推默认温和节流（`backfill_interval_sec=0.5` 秒，约 2 req/s），遇 `429`（尊重 `Retry-After`）/ `502` / `503` 自动指数退避且不暂停队列、不丢段。单句短答保留，空转写与原有短杂音过滤不变。断网或接收端重启期间录音继续，重启同一归档目录和接入点后续送未确认项并断点续推。请将 `push_state/` 与台账放在同一持久卷上，勿单独删除或替换队列。

推送仍复用唯一入口 `POST .../local-audio-archive/push/<id>`（接收端回执须回显 `endpoint_id`、`external_uid`、`inserted`，可选返回 `cursor`、`samples_stored`、`speaker_sample_counts`），并会为尚不满 3 段代表样片的说话人自动随附最多 1 段纯人声 Ogg Opus 样片（单说话人仅在真实 Ogg Opus 时长 `1.5s..15s` 且 `<= 192 KiB`、无其他说话人或无归属语音时直读零转码；多说话人分段严格扣除所有异说话人时间区间并集后用 `ffmpeg` 裁剪为单声道 `24k` Ogg Opus，并复核真实时长；缺失或 `ffmpeg` 不可用时优雅降级，不阻塞文字稿推送）。根据服务端 `200` 回执中的 `speaker_sample_counts`（值域 `0..3`）与请求前有效计数双向校准，满 3 段即停传，服务端清库重来时按单说话人隔离自动补齐；整包按实际 UTF-8 JSON 字节严格 `< 4 MiB`，遇 `413` / 不兼容 `400` 同段降级纯文字重试一次。

接收端须逐段返回匹配的接入点、原编号以及明确的首次写入或同内容重复结果。仅返回 `inserted` 的旧接口不会推进游标。遇到 HTTP `409`（同号异稿冲突）会输出 `ERROR` 日志并保留队首不推进游标，需人工排查；遇到 `301/302/303/307/308` 重定向会输出脱敏 `Location`（仅保留 `scheme://host[:port]` 与极简静态首段）并提示反向代理为 `POST .../local-audio-archive/push/*` 放行并透传 `Authorization`。配置完成后可运行 `office-asr doctor` 只读查看队列、历史补推与声纹样片摘要（WAL 模式下使用临时目录快照，不改动原 `push_state/`）并执行零副作用探针（`POST {}`；**400 判定基于接收端先鉴权再拒绝空正文的契约约定**，HTTP 状态码本身不证明服务端内部顺序）。详见[报文与重试规则](docs/device-push.md)和[双容器隔离回放计划](docs/isolated-replay.md)。

## 归档长什么样

默认按天存放在 `archive_data/` 下：

```text
archive_data/
├── push_state/                    # 启用文字推送时的持久队列和写入断点
└── 2026-12-15/
    ├── transcripts.jsonl          # 当天全部转写台账（每行一个 JSON 片段）
    ├── audio/
    │   └── office_101502_101734.opus
    └── discarded/                 # VAD 误触发但转写为空的噪声音频（留底排查用）
```

`transcripts.jsonl` 中每一行是一段对话。以下示例开启了推送。关闭时不添加 `segment_id`、`endpoint_id`、`timezone`、`start_ms` 和 `end_ms`，起止时间沿用本地格式。

```json
{
  "room_id": "office",
  "segment_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "endpoint_id": "11111111-1111-4111-8111-111111111111",
  "timezone": "Asia/Shanghai",
  "start_time": "2026-12-15T10:15:02.123+08:00",
  "end_time": "2026-12-15T10:17:34.654+08:00",
  "start_ms": 1797300902123,
  "end_ms": 1797301054654,
  "duration_sec": 152.53,
  "audio_file": "archive_data/2026-12-15/audio/office_101502_101734.opus",
  "full_text": "这个需求我们今天下午先把方案定下来，没问题明天就开始做。",
  "utterances": [
    {"speaker": "spk_0", "start_ms": 420, "end_ms": 3890, "text": "这个需求我们今天下午先把方案定下来，"},
    {"speaker": "spk_1", "start_ms": 4120, "end_ms": 6210, "text": "没问题明天就开始做。"}
  ]
}
```

---

## 配置与调校参数

换机器或调参数都不用改代码，配置按以下优先级覆盖：

> **命令行参数 > 环境变量（`OFFICE_ASR_<字段名大写>`） > 配置文件（`--config` / `./office_asr.json` / `~/.config/office_asr/config.json`） > 默认值**

以下是已经针对 **thinkplus MCP01** 在 40㎡ 办公室调校好的核心默认值：

| 参数 | 默认值 | 说明 |
|---|---:|---|
| `stream_timeout_sec` | `5.0` | 麦克风连续无音频帧的超时秒数（`--stream-timeout-sec` / `OFFICE_ASR_STREAM_TIMEOUT_SEC`） |
| `reconnect_interval_sec` | `2.0` | 断流后重试间隔秒数（`--reconnect-interval-sec` / `OFFICE_ASR_RECONNECT_INTERVAL_SEC`） |
| `vad_threshold` | `0.5` | Silero VAD 人声置信度阈值（底噪大会触发启动自检自动抬高，也可手动设到 `0.6`） |
| `calibrate` / `calibrate_sec` | `true` / `3.0` | 启动前测 3 秒环境底噪，仅在噪声会误触发 VAD 时保守抬高阈值（加 `--no-calibrate` 跳过） |
| `pre_roll_chunks` | `16` | 开口前保留约 `0.5s` 缓冲，防止开头吞字 |
| `silence_limit_sec` | `3.0` | 连续静音超过 3 秒自动封包（基于 AMI 会议语料实测，大幅减少把话说一半切开） |
| `min_speech_sec` | `1.5` | 短于 1.5 秒的瞬间杂音直接丢弃 |
| `max_segment_sec` | `600.0` | 单段最长 10 分钟，避免正常讨论还没停顿就被硬截断 |
| `diar_dist_thr` | `0.65` | 单段说话人层次聚类余弦距离阈值（实测 `0.60~0.70` 区间最稳） |
| `diar_merge_cos` | `0.80` | 质心余弦相似度超过该值自动合并 |
| `diar_min_size` | `3` | 少于 3 个窗口的碎簇自动并入最相似的说话人 |
| `diar_max_spks` | `15` | 单段最大说话人数上限 |
| `bank_match_thr` | `0.60` | 跨片段声纹库匹配相似度阈值 |
| `bank_max_speakers` | `60` | 声纹库最多保留的说话人数（超限时淘汰累计时长最少的） |
| `bank_max_weight` | `300.0` | 单个声纹累计时长权重上限（秒） |
| `hotwords` / `hotwords_file` | `""` | 识别热词（空格分隔或每行一词的文本文件，支持 `#` 注释） |
| `normalize` | `true` | 写入前开启中英补空格 + 术语表规整（加 `--no-normalize` 关闭） |
| `terms_file` | `office_asr_terms.txt` | 术语规整表路径（每行 `原词 => 目标词`，仓库已自带通用缩写表） |
| `opus_bitrate` | `24k` | 归档音频码率，清晰人声兼顾极小体积 |
| `push_url` / `push_token` / `push_endpoint_id` | 空 | 落盘后把有效文字稿（及缺额说话人最多 3 段纯人声 Ogg Opus 样片）推到录音库接入点；配置 `push_url` + `push_token` 两项即可（自动从标准路径解析 `endpoint_id`），兼容显式填写合法 `push_endpoint_id`。推送不含本地路径 |
| `push_timezone` | `Asia/Shanghai` | 把录制开始/结束时间换成带时区的毫秒时间戳 |
| `push_timeout_sec` / `push_retry_sec` | `5.0` / `2.0` | 单次推送超时与失败重试间隔。断网时录音落盘不停，恢复后按原编号顺序补推 |
| `backfill_interval_sec` | `0.5` | 历史归档自动补推温和节流间隔（秒，约 2 req/s；可通过 `OFFICE_ASR_BACKFILL_INTERVAL_SEC` 或 `--backfill-interval-sec` 调整，实时新语音不受其阻塞） |

如果你改了配置文件，随时跑 `office-asr config` 核对最终生效值和来源。

---

## 用到的开源项目

本项目站在以下优秀开源项目与模型的肩膀上，在此一并致谢：

| 项目 / 模型 | 用途 |
|---|---|
| [FunASR](https://github.com/modelscope/FunASR)（`paraformer-zh` / `fsmn-vad` / `ct-punc` / `cam++`） | 中文语音识别、端点检测、标点恢复与 CAM++ 声纹特征提取 |
| [Silero VAD](https://github.com/snakers4/silero-vad) | 录音端低延迟实时人声检测与自动切片 |
| [ModelScope](https://github.com/modelscope/modelscope) | 开源语音模型托管与自动拉取缓存 |
| [PyTorch](https://github.com/pytorch/pytorch) & [torchaudio](https://github.com/pytorch/audio) | 深度学习推理后端（支持 CPU / MPS / CUDA） |
| [scikit-learn](https://github.com/scikit-learn/scikit-learn) | 说话人层次聚类（`AgglomerativeClustering`） |
| [SciPy](https://github.com/scipy/scipy) | 跨片段声纹匈牙利算法全局配对（`linear_sum_assignment`）与音频多相重采样（`resample_poly`） |
| [NumPy](https://github.com/numpy/numpy) | 音频帧缓冲与声纹向量计算 |
| [python-sounddevice](https://github.com/spatialaudio/python-sounddevice)（[PortAudio](https://www.portaudio.com/)） | 跨平台实时麦克风音频流采集 |
| [python-soundfile](https://github.com/bastibe/python-soundfile)（[libsndfile](https://github.com/libsndfile/libsndfile)） | WAV 音频文件读写 |
| [FFmpeg](https://ffmpeg.org/) & [imageio-ffmpeg](https://github.com/imageio/imageio-ffmpeg) | Opus 音频压缩归档及跨平台静态二进制兜底 |
| [FastAPI](https://github.com/fastapi/fastapi) & [Uvicorn](https://github.com/encode/uvicorn) & [Requests](https://github.com/psf/requests) | 本地 / 局域网 HTTP 转写与声纹管理服务 |

---

## 隐私提醒

默认生成的 `archive_data/`（录音与转写文字）和 `speaker_bank.json`（声纹特征）均保存在本地目录，**请勿将它们提交到公开仓库**。在办公环境部署时，请提前告知团队成员并遵守当地隐私与合规要求。

## License

MIT
