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

- `external_uid` 原样取自台账 `segment_id`，是不可拆解的字符串。设备按点维护本地入队顺序，不按段号排序。`room_id` 仅描述房间。音频、路径、凭证、人员、权限、归属、标签均不在正文里。
- `start_time` 和 `end_time` 为带 UTC 偏移的 ISO 8601 毫秒。顶层 `start_ms` 和 `end_ms` 是相同瞬间的 Unix 毫秒整数。实录用采集端开始和封段时钟，显式按 `push_timezone` 显示，默认 `Asia/Shanghai`。手动 `run --file` 沿用回放切片时钟，文件不提供原始发生时间，不能据此补录历史。音频帧数除采样率得到 `duration_sec`，保留两位小数，受预录、裁静音或回放速度影响，可与墙钟差不同。
- 句内 `start_ms`、`end_ms` 是相对该段音频起点的毫秒，`speaker` 是原声纹编号。基线 `segment()` 读取顶层 ISO，`parseTurn()` 只读取句内 `start`/`end` 或 `start_time`/`end_time`，未消费 D0 句内毫秒字段。199 的 `ingestFtt` 候选已对齐此处，无需设备增发别名。
- 055 以首次成功绑定毫秒 B 和录制开始毫秒 S 判定新增（S ≥ B）。归属取覆盖 S 的左闭右开区间，默认标签取首次入库值。不可用送达时间补 S。一次绑定、目标身份核验和自动选路属于 055，D0 仅提供共用队列、可替换目标及增量起点。

## 逐段应答

以下三个样例均为 HTTP 200 JSON，每行对应一次请求。前两种分别确认首次写入和同内容重复，第三种保留归属待核项。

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

- 点号、段号逐字相等，且成功对象只有这两项与整数 `inserted`（1 或 0）才确认。空正文、只有 `inserted`、缺字段、错号、布尔值、未知状态、冲突、拒绝和非 200 均不确认。401/403 持久暂停该点，不影响另一点。
- **诊断日志（均脱敏，不输出 `push_token`、原始未知键名、动态跳转路径或转写正文）**：
  - 启动推送器时输出 1 条 `INFO` 摘要，包含脱敏目标 `scheme://host[:port]/path-prefix`、`endpoint_id`（与凭证重叠时遮盖为 `***`）、当前 `pending` 数与 `halted` 状态。
  - ack 成功时输出 1 条 `INFO`：`📤 已推送分段 <uid[:8]>（inserted=1|0，cursor=<seq>）`。
  - 收到 `301/302/303/307/308` 时输出 `WARNING`，仅记录脱敏 `Location` 的合法 `scheme://host[:port]` 与允许的极简静态首段（如 `/login`、`/signin`、`/sso`）；不合法主机（含 `;`、`%`、`\`、空白或无效/空端口）输出 `<invalid-host>`；剥离 `;params`、动态多段路径、查询串、锚点与百分号编码，提示疑似反向代理登录门拦截，并为 `POST .../local-audio-archive/push/*` 放行并透传 `Authorization`。畸形重定向头触发 `ValueError` 时输出固定脱敏警告并保留队首。
  - 回执形状或标识不匹配时输出 `WARNING`，仅输出命中的白名单契约键名集合与未知键数量（`known_keys=[...], unknown_keys=<n>`；非对象时记录类型名），严禁打印未知顶层键名。
  - 收到 HTTP `409` 时输出 `ERROR`，说明同号异稿冲突、保留队首不推进游标，需人工排查。
- 断网、服务重启、丢回执及其他未确认情况保留队首，按 `push_retry_sec` 重试原载荷，单次请求超时由 `push_timeout_sec` 控制。一次只发送一段，网络不占用台账或队列事务。换目标仍使用该点的同一队列。401/403 排障后用 `run --resume-push` 恢复，仍须接收方重新鉴权。
- **`office-asr doctor` 文字稿推送自检**：未配置时显示「未启用」。已配置时通过 `resolve_push_config` 统一校验 URL、Token 与 `endpoint_id`，只读读取 `pending` / `pending_review` / `halted`（无论 DELETE 还是 WAL 模式，均先解析真实路径与符号链接，经前后双校验签名后把主库及已存在的 `-wal`/`-journal` 统一复制到 `0700` 临时目录快照再只读查询，绝不在源 `push_state/` 直开 SQLite、创建 `-wal`/`-shm` 或修改主库，也不对活动库使用 `immutable=1`），并发起零副作用探针（`POST {}` + `Authorization: Bearer <token>`，`allow_redirects=False`，`trust_env=False`，超时取 `push_timeout_sec`；缺 `requests` 或遇畸形 302 `Location` 时优雅返回失败结论而不抛栈）：
  - `400`：✅ 连通且返回 HTTP 400（**400 判定基于接收端先鉴权再拒绝空正文的契约约定**；仅凭 HTTP 状态码本身不能证明接收端内部处理顺序或持久化行为）
  - `401/403`：❌ 密钥无效或接入点停用
  - `3xx`：❌ 反向代理重定向拦截（打印脱敏跳转目标）
  - `404/405`：❌ 路径或方法未放行
  - 网络 / TLS / 畸形响应头异常：❌ 不可达（探针失败时 `doctor` 返回非零退出码）
- 待核固定为 HTTP 200，正文仅含原 `endpoint_id`、原 `external_uid` 和 `status: "pending_review"`，不含 `inserted`。本机保留原段并记固定脱敏原因，后续段仍可按序确认。连续游标等于首个未确认序号减一，无缺口时为末序号。重启后仍按逐段持久状态计算。待核处理由 055 接续，不自动转公域。
- 归档时先持久记录待追加行及字节位置，再写入并同步台账，最后同事务入队并清除写入断点。重启只核对这一处，已写完整则不再追加，半行只补相符的尾部，冲突停止且不覆盖。无旧档扫描。确认后清除队项中的正文，保留原号及防重指纹。台账和 `push_state/` 必须在同一持久归档卷上保全。

**给 055 D1 的本地接口**　`PushQueue(archive_root, endpoint_id)` 按点定位，`set_send_after_ms(B)` 对后续入队按开始毫秒筛选，`set_targets([{"name": ..., "url": ...}])` 记录线路信息。D0 只向配置的单个 `push_url` 发送。D1 应在同一队列读取 `next_sendable()`，根据核验后的结果调用 `ack(external_uid)` 或 `mark_pending_review(external_uid, reason)`，连续进度读取 `cursor_seq`。绑定请求、等待绑定回执期间的位置和复核后的重送由 D1 接续。
