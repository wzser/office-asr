# 录音库文字稿接口对照（253 D0 → 199）

对应 UM-REQ-053 AC-04 和 UM-REQ-055 rev5 的设备接口、去重与补传设计。样例全部合成，适用于隔离测试。设备只使用配置的 `push_url`，不会拼接管理员地址。单次 POST 一段，不跟随重定向。

## 推送配置与接入点解析

现在只需配置 `OFFICE_ASR_PUSH_URL` 与 `OFFICE_ASR_PUSH_TOKEN`（或配置文件中的 `push_url` 与 `push_token`）两项即可；`push_endpoint_id` 留空时，设备会从标准路径 `.../local-audio-archive/push/<id>`（支持任意子路径前缀，例如 `/um11/local-audio-archive/push/<id>`）自动解析 `<id>`。

- **ID 字符集与长度**：须为 1～128 位，以字母或数字开头，仅允许 `[A-Za-z0-9._-]`，且不允许出现 `..`。早期非标准路由（如 `/push`）若曾使用 `_` 开头等不满足新规则的 ID，需先迁移为合规 ID。
- **URL 与 Token 校验**：`push_token`（`OFFICE_ASR_PUSH_TOKEN`）仅经私有配置文件或环境变量提供，`push_url` 同时支持 `--push-url` 参数。拒绝 userinfo（用户名/密码）、显式空端口（如 `https://host:/...`）与无效端口（须为 `1..65535` 整数）、查询串、锚点、路径穿越（`.` / `..`）、百分号编码、非 ASCII、内部空白、控制字符、反斜杠或 `<`/`>`；外层空白由 `resolve_push_config` 在启动、探测与实发前统一规范化。
- **旧配置兼容边界**：兼容显式配置合规 `OFFICE_ASR_PUSH_ENDPOINT_ID` 的三项写法；标准前缀 `/local-audio-archive/push` 缺少末段 `<id>` 一律拒收，显式值与标准路径末尾不一致时启动直接报错中止。非标准自定义路由（不包含 `/local-audio-archive/push`）仅在显式提供合规 `push_endpoint_id` 时保留兼容，不作末尾段比对。
- **配置与异常脱敏**：`Settings` 与 `PushConfig` 的 `push_url`、`push_token`、`push_endpoint_id` 均已关闭 `repr`，`office-asr config` 遮盖凭证并脱敏 URL（且若 `endpoint_id` 与凭证相同或包含凭证则显示 `***`），`urllib3` / `urllib3.connection` / `urllib3.connectionpool` / `requests` logger 固定不低于 `ERROR`（防止 `WARNING`/`DEBUG` 写出完整 POST 路径或畸形响应头查询串），校验错误统一使用不含原始输入值的固定文本并抑制原异常链。

## 与接收端的差异

核对 UM `9db5f8a39fa3351329bef7bc92eb3a17a8e5316f` 下 `ops/audio-archive-plugin/index.js` 和 `audio-ingest.js`。现有路径为 `/local-audio-archive/push/<endpoint_id>`，路由和正文中的点必须一致。`pushFtt` 现行 HTTP 200 只回 `{"inserted":1}` 或 `{"inserted":0}`。其唯一键冲突只做 `DO NOTHING`，无法区分同内容重送与同号异稿。**这种回执不能推进 D0 游标。** 055 的设备专口需在同一份报文上按点、段核实结果。下列带关联字段的回执取自 D0 夹具，尚无 UM 联验结论。专口地址、端口和体积参数由 199 确认。

另已对照 199 的 S1 候选 `ingestFtt`。它按下列 10 个顶层字段和 4 个句内字段读取，校验时间一致性，处理同号冲突和待核。合成数据库替身下，本页请求依次得到待核、首次写入和同内容重复三种匹配回执，同号异稿返回 409。此为函数级核对，未覆盖路由、实际数据库或双容器。下面的 HTTP 路径只用于说明 053 基线。

## 请求样例

```http
POST /local-audio-archive/push/11111111-1111-4111-8111-111111111111 HTTP/1.1
Content-Type: application/json
Authorization: Bearer <仅作占位>
```

```json
{
  "endpoint_id": "11111111-1111-4111-8111-111111111111",
  "external_uid": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "room_id": "office",
  "start_time": "2026-12-15T10:15:02.123+08:00",
  "end_time": "2026-12-15T10:15:04.000+08:00",
  "start_ms": 1797300902123,
  "end_ms": 1797300904000,
  "duration_sec": 1.88,
  "full_text": "好",
  "utterances": [{"speaker":"spk_0","start_ms":120,"end_ms":860,"text":"好"}]
}
```

- `external_uid` 原样取自台账 `segment_id`，是不可拆解的字符串。设备按点维护本地入队顺序，不按段号排序。`room_id` 仅描述房间。**基线文字稿载荷（053/055）**不含音频、本地路径、凭证、人员、权限、归属或标签；**UM-REQ-073 扩展**在发送时仅对仍缺样片（`< 3`）的说话人按需附带可选字段 `speaker_samples`（见下文专节），仍严禁包含任何本地路径或凭证。
- `start_time` 和 `end_time` 为带 UTC 偏移的 ISO 8601 毫秒。顶层 `start_ms` 和 `end_ms` 是相同瞬间的 Unix 毫秒整数。实录用采集端开始和封段时钟，显式按 `push_timezone` 显示，默认 `Asia/Shanghai`。历史规范化时若原始记录已带显式时区偏移则保留原偏移不随 `TZ` 改写；若为 naive 时间则按 `TZ` / `push_timezone`（默认 `Asia/Shanghai`）附加偏移，遇夏令时回拨歧义时结合已有毫秒、顺序与 `duration_sec` 消歧，仍歧义则跳过待核。音频帧数除采样率得到 `duration_sec`，保留两位小数，受预录、裁静音或回放速度影响，可与墙钟差不同。
- 句内 `start_ms`、`end_ms` 是相对该段音频起点的毫秒，`speaker` 是原声纹编号。基线 `segment()` 读取顶层 ISO，`parseTurn()` 只读取句内 `start`/`end` 或 `start_time`/`end_time`，未消费 D0 句内毫秒字段。199 的 `ingestFtt` 候选已对齐此处，无需设备增发别名。
- 055 以首次成功绑定毫秒 B 和录制开始毫秒 S 判定新增（S ≥ B）。归属取覆盖 S 的左闭右开区间，默认标签取首次入库值。不可用送达时间补 S。一次绑定、目标身份核验和自动选路属于 055，D0 仅提供共用队列、可替换目标及增量起点。

## 逐段应答

以下三个样例为 **053/055 基线** HTTP 200 JSON 应答，每行对应一次请求。前两种分别确认首次写入和同内容重复，第三种保留归属待核项。**UM-REQ-073 扩展**在此基础上允许可选返回 `cursor`、`samples_stored`、`speaker_sample_counts`（完整样例见下文）。

```jsonl
{"endpoint_id":"11111111-1111-4111-8111-111111111111","external_uid":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","inserted":1}
{"endpoint_id":"11111111-1111-4111-8111-111111111111","external_uid":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","inserted":0}
{"endpoint_id":"11111111-1111-4111-8111-111111111111","external_uid":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","status":"pending_review"}
```

**接收端须保证的事实**

1. 在读取正文前核验接入点和专用凭证，在入库事务内重验绑定、启用和授权。只允许接收对应点的文字及分段事实，不回传正文或人员信息。
2. 以 `(ftt, endpoint_id, external_uid)` 为唯一键。只在事务提交后返回相同点号和段号。仅首次写入可回整数 1，必须核对原段时间、房间、时长、正文及逐句内容一致才可回整数 0。重送不重计、不改原归属和标签。设备不能从数字 0 自行判定内容一致。
3. 同号异稿、时间缺失或矛盾、夹带禁传字段均拒收，不返回上述成功形状。归属不明时不入库，按原点和段回 `pending_review`。失败可沿用非 200 错误响应，如停用时 HTTP 401 和 `{"error":"推送鉴权失败"}`。

**设备如何处理**

- 点号、段号逐字相等，且成功对象包含必选三项（`endpoint_id`、`external_uid`、整数 `inserted` 1 或 0）以及可选扩展项（`cursor`、`samples_stored`、`speaker_sample_counts`，须满足类型与 `0..3` 值域约束）才确认；拒绝任意未知键。**注**：UM-REQ-073 规格文档中的简化回执示例省略了 `endpoint_id`/`external_uid`，设备端仍强制要求关联字段回显一致，未回显关联标识的应答一律拒收确认。空正文、只有 `inserted`、缺字段、错号、布尔值、越界计数值、未知状态、冲突、拒绝和非 200 均不确认。401/403 持久暂停该点，不影响另一点。
- **诊断日志（均脱敏，不输出 `push_token`、原始未知键名、动态跳转路径或转写正文）**：
  - 启动推送器时输出 1 条 `INFO` 摘要，包含脱敏目标 `scheme://host[:port]/path-prefix`、`endpoint_id`（与凭证重叠时遮盖为 `***`）、当前 `pending` 数与 `halted` 状态。
  - ack 成功时输出 1 条 `INFO`：`📤 已推送分段 <uid[:8]>（inserted=1|0，cursor=<seq>）`。
  - 收到 `301/302/303/307/308` 时输出 `WARNING`，仅记录脱敏 `Location` 的合法 `scheme://host[:port]` 与允许的极简静态首段（如 `/login`、`/signin`、`/sso`）；不合法主机（含 `;`、`%`、`\`、空白或无效/空端口）输出 `<invalid-host>`；剥离 `;params`、动态多段路径、查询串、锚点与百分号编码，提示疑似反向代理登录门拦截，并为 `POST .../local-audio-archive/push/*` 放行并透传 `Authorization`。畸形重定向头触发 `ValueError` 时输出固定脱敏警告并保留队首。
  - 回执形状或标识不匹配时输出 `WARNING`，仅输出命中的白名单契约键名集合与未知键数量（`known_keys=[...], unknown_keys=<n>`；非对象时记录类型名），严禁打印未知顶层键名。
  - 收到 HTTP `409` 时输出 `ERROR`，说明同号异稿冲突、保留队首不推进游标，需人工排查。
- 断网、服务重启、丢回执及其他未确认情况保留队首，按 `push_retry_sec` 重试原载荷，单次请求超时由 `push_timeout_sec` 控制。一次只发送一段，网络不占用台账或队列事务。换目标仍使用该点的同一队列。401/403 排障后用 `run --resume-push` 恢复，仍须接收方重新鉴权。
- **`office-asr doctor` 文字稿推送自检**：未配置时显示「未启用」。已配置时通过 `resolve_push_config` 统一校验 URL、Token 与 `endpoint_id`，只读读取 `pending` / `pending_review` / `halted` 以及历史自动补推进度（已送达、待补推、实时待推、已扫描文件数）与声纹样片摘要（已上传说话人数、样片总数、待补传数）（无论 DELETE 还是 WAL 模式，均先解析真实路径与符号链接，经前后双校验签名后把主库及已存在的 `-wal`/`-journal` 统一复制到 `0700` 临时目录快照再只读查询，绝不在源 `push_state/` 直开 SQLite、创建 `-wal`/`-shm` 或修改主库，也不对活动库使用 `immutable=1`），并发起零副作用探针（`POST {}` + `Authorization: Bearer <token>`，`allow_redirects=False`，`trust_env=False`，超时取 `push_timeout_sec`；缺 `requests` 或遇畸形 302 `Location` 时优雅返回失败结论而不抛栈）：
  - `400`：✅ 连通且返回 HTTP 400（**400 判定基于接收端先鉴权再拒绝空正文的契约约定**；仅凭 HTTP 状态码本身不能证明接收端内部处理顺序或持久化行为）
  - `401/403`：❌ 密钥无效或接入点停用
  - `3xx`：❌ 反向代理重定向拦截（打印脱敏跳转目标）
  - `404/405`：❌ 路径或方法未放行
  - 网络 / TLS / 畸形响应头异常：❌ 不可达（探针失败时 `doctor` 返回非零退出码）
- 待核固定为 HTTP 200，正文仅含原 `endpoint_id`、原 `external_uid` 和 `status: "pending_review"`，不含 `inserted`。本机保留原段并记固定脱敏原因，后续段仍可按序确认。连续游标等于首个未确认序号减一，无缺口时为末序号。重启后仍按逐段持久状态计算。待核处理由 055 接续，不自动转公域。
- 归档时先持久记录待追加行及字节位置，再写入并同步台账，最后同事务入队并清除写入断点。重启只核对这一处，已写完整则不再追加，半行只补相符的尾部，冲突停止且不覆盖。确认后清除队项中的正文，保留原号及防重指纹。台账和 `push_state/` 必须在同一持久归档卷上保全。

## 历史归档默认自动补推与代表声纹样片（UM-REQ-073）

启用推送（`OFFICE_ASR_PUSH_URL` + `OFFICE_ASR_PUSH_TOKEN`）并启动推送器后，后台线程 `office-asr-backfill` 会自动完成以下工作（零人工命令、不阻塞录音主线程，且仍复用唯一入口 `POST .../local-audio-archive/push/<id>`）：

- **旧格式无损规范化与幂等去重**：按日期目录升序扫描 `archive_data/YYYY-MM-DD/transcripts.jsonl`（严格跳过 `push_state` 等非日期目录、越界符号链接、损坏行与未换行半行）。缺失 `segment_id` 时按规范稳定键计算确定性 32 位小写 hex SHA-256；无时区偏移的 naive ISO `start_time`/`end_time` 附加本地时区（优先合法 `TZ`，其次 `push_timezone`，默认 `Asia/Shanghai`），生成带偏移 ISO、`timezone` 与精确整数 `start_ms`/`end_ms`（严禁误按 UTC 漂移 8 小时）；补全 `endpoint_id` 并规范化 `utterances` 中整数 `start_ms`/`end_ms`。
- **统一队列优先级、目标隔离与断点续推**：`schema_version = 2` 将实时与历史统一落在 `items` 表，按 `(sha256(push_url), endpoint_id)` 彻底隔离待推、已确认、待核、失败、`halted` 认证暂停与 `429 Retry-After` 冷却期限；实时新录分段为 `priority=0`，历史自动补推为 `priority=1`，出队严格先推实时分段，绝不被大量历史积压饿死。扫描检查点持久化于 `backfill_progress`（含 `dev/ino/size/mtime_ns/ctime_ns` 与单遍滚动 SHA-256），重启无缝断点续推。
- **温和限速与 `429 Retry-After` 退避**：历史补推默认每段间隔 `backfill_interval_sec=0.5` 秒（约 2 req/s，通过 `OFFICE_ASR_BACKFILL_INTERVAL_SEC` / `--backfill-interval-sec` 配置，合法范围 `0..300`；实时新录分段入队立即打断节流等待）。遇 HTTP `429`（解析并尊重 `Retry-After` 秒数或 HTTP-date，钳制上限 120s）/ `502` / `503` 自动指数退避重试（上限 60s），**绝不 `halt` 队列或丢段**。
- **纯人声代表样片（`speaker_samples`）**：沿用同一 `POST /push/<id>` 请求体，发送时仅对当前样片数 `< 3` 的说话人按需附带可选字段 `speaker_samples`（每请求每位缺额说话人最多 1 段，单次最多 10 条）：
  - 字段：`speaker`、`segment_id`、`sample_sha256`、`duration_ms`、`mime_type`（`audio/ogg`）、`audio_base64`、`quote_text`、`occurred_at`；
  - 严格限定 `audio_file` 解析在 `archive_root` 内（拒绝 `..` 与越界符号链接）；单说话人分段若满足 `OggS` 头、`1.5s..15s`、`<= 192 KiB` 直接读取零转码；多说话人或超长分段选取该说话人最长纯净连续句段（`>= 1.5s` 优先，上限 `15s`，前后留约 150ms 缓冲且严格钳制在相邻异说话人边界内）调用 `ffmpeg` 裁剪编码为单声道 `24k` Ogg Opus（校验 `OggS` 头且 `<= 192 KiB`）；
  - 任何音频缺失、损坏或 `ffmpeg` 不可用/超时均优雅降级，不阻塞文字稿推送、不修改本地音频或 `speaker_bank.json`、不泄露凭据或敏感路径。
- **回执扩展与服务端自愈同步**：UM-REQ-073 完整 HTTP 200 回执示例（设备端严格要求回显 `endpoint_id` 与 `external_uid`，并校验 `speaker_sample_counts` 值为 `0..3` 真整数且仅针对本次请求涉及的说话人更新状态）：

  ```json
  {
    "endpoint_id": "11111111-1111-4111-8111-111111111111",
    "external_uid": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "inserted": 1,
    "cursor": 12,
    "samples_stored": 1,
    "speaker_sample_counts": {"spk_0": 1}
  }
  ```

  - **重传确定性与原子事务**：首次准备发送的样片字节与 `sample_sha256` 会暂存至 `sample_staging`，丢回执重试或重启直接复用原字节与哈希，相符回执后在同一 SQLite 事务内原子提交稿件 ACK、送达记录、样片计数/去重并清理暂存字节。
  - **新旧服务端双向校准**：以请求前有效计数 `effective_count` 为基线；从旧服务端切到返回计数的服务端时若权威值下降，仅重置该说话人的去重与候选状态；从新服务端切回省略计数的旧服务端时，在最后权威值基础上按唯一本地上传累加并封顶 3。
  - **整包预算与降级隔离**：发送前按实际 UTF-8 JSON 字节严格控制在 `<= 4 MiB`（`4,194,304 B`），单条样片永久超限立即终结为 `unavailable` 并清理暂存，多条合包超限时按体积拆包延后；带样片请求遇 `413` / 不兼容 `400` 持久化 `downgraded_plain=1` 并降级为纯文字重试；纯文字仍超限或拒收则标 `failed` 隔离，绝不堵死队首或静默确认。
  - **补样片与候选递补**：文字稿已针对当前 `(push_url_key, endpoint_id)` 在 `items` 中标记 `acked` 但说话人样片仍 `< 3` 时，流式扫描挑选与 ACK 原稿指纹一致且携带可信原始说话人区间的代表分段写入 `sample_backfill` / `sample_backfill_speakers`；`pending_review` 与 `samples_stored=0` 无进展绝不误记 `confirmed`，候选不可用自动递补下一可用候选，终态清空正文与本地路径。

**给 055 D1 的本地接口**　`PushQueue(archive_root, endpoint_id, push_url=...)` 按 `(push_url_key, endpoint_id)` 定位（省略 `push_url` 时，`enqueue` / `archive` / `item` / `pending_in_order` / `pending_count` / `next_sendable` / `claim_next_sendable` / `ack` / `mark_pending_review` / `mark_failed` 在各自事务内共用唯一目标解析器：仅 1 个已绑定非空目标时直绑该目标，存在多目标时一律抛 `ValueError` 拒绝歧义）；`set_send_after_ms(B)` 对后续实时入队按开始毫秒筛选，`set_targets([{"name": ..., "url": ...}])` 仅保存白名单字段 `name`/`url`。D1 应在同一队列调用 `claim_next_sendable()` 领取排他租约，随后由原持有者在租期内调用 `commit_ack_atomic(url_key, uid, lease_version=...)` / `verify_item_lease(...)` / `mark_pending_review(uid, reason, url_key=..., lease_version=...)`（有版本调用一律在取得 `BEGIN IMMEDIATE` 写锁后采样 `now`，强制同时核验 `status='pending'`、持有者 `lease_owner`、版本号 `lease_version` 与 `lease_until > now`，发前验租同步条件续租）；无版本兼容 `ack(uid, url_key=...)` / `mark_pending_review(uid, reason, url_key=...)` 仅允许操作无活跃租约的未领项（`ack` 亦支持复核 `pending_review`），连续进度读取 `cursor_seq`。

## UM-REQ-088 公域声纹反馈

沿用已鉴权的分段 POST。以下控制字段只在实发时添加，单独校验，不进队列正文、区间摘要、幂等冲突比较或服务端分段元数据。接收端仍按录制时间归档正文和试听样片，按接入点当前的有效归属反馈公域映射。连续发言由接收端根据原句实时组织。设备不发人员资料、向量、质量诊断、流上下文或声纹库代际。

- 实时录制分段（`priority == 0`）在识别服务确认当前代际后附带 `"speaker_sync":{"v":1}`。已有当前有效整表时附带 `"speaker_sync":{"v":1,"known_revision":"12"}`。不单独发起同步请求。历史补传、样片递补和文件回放均不请求或消费分组。正文和既有样片优先，控制字段装不进 4 MiB 时略去。
- 成功或归属待核回执可另含下述三种 `speaker_sync` 对象之一，点号和段号匹配、原有主回执校验及队列事务完成后才允许处理。重复送达的 `inserted:0` 同样有效。未知版本、结构异常、点号不符或回执缺失均不改变已存整表，也不阻塞合法主回执。

```json
[
  {"v":1,"endpoint_id":"demo","revision":"12","enabled":true,"unchanged":false,"groups":{"spk_1":"a","spk_2":"a","guest":"b"}},
  {"v":1,"endpoint_id":"demo","revision":"12","enabled":true,"unchanged":true},
  {"v":1,"endpoint_id":"demo","revision":"13","enabled":false,"unchanged":false,"groups":{}}
]
```

- `revision` 是非负十进制整数字符串，按数值比较，低于本地版本的回执作废。全量回执最多 2000 项，含单号认领，整表原子替换即可撤销旧关联。未变化回执仅在请求和本地整表版本都相符时沿用缓存。快照丢失后下次省略版本号。停用反馈的回执清空所有组并保留修订水位。
- 只有本次请求带控制字段且收到 HTTP 400 才去掉它，保持原段号、正文和样片重试一次。若这一步收到相符回执，约 600 秒不再尝试同步，重启或冷却结束后随下一实时段恢复探测。
- 去掉同步字段后，若仍带样片且收到 HTTP 400 或 413，则沿用样片降级流程。先持久化 `downgraded_plain=1`、续租，再用原段号重试纯文本。这条路径不触发同步冷却。纯文本仍被 400 或 413 拒收才隔离为失败。409 始终保留冲突项，不降级、不冷却、不确认。鉴权和限流处理不变。
- 采集端与识别服务须共享同一目录。详见[设备升级与回退](speaker-upgrade.md)。
