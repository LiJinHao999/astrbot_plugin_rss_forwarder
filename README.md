# ☄️ 哈雷卫星简报 (`astrbot_plugin_halley_rss_brief`)

> 本插件为 [RhoninSeiei/astrbot_plugin_rss_forwarder](https://github.com/RhoninSeiei/astrbot_plugin_rss_forwarder) 的自用 Fork 版本（基于 `v0.11.0`，当前版本 `v0.11.0-halley.1`）。

## 相比上游的改动

1. **可选对接自定义 AstrBot T2I 服务**
   - `_conf_schema.json` 与 `config.py` 新增 `t2i_url`（默认 `""`）和 `t2i_timeout_seconds`（默认 `30`）。
   - 适配标准 `astrbot-t2i-service:latest` 接口：`POST /text2img/generate` 与 `GET /text2img/data/{id}`（兼容 `data/` 前缀去重）；留空时沿用 AstrBot 内置 `html_render`，请求失败自动回退本地 Pillow / 文本。
2. **「☄️ 哈雷卫星简报」早晚双主题渲染模板**（`dispatcher.py`）
   - 早报（`08:30` · 浅色晴空轨道）：浅蓝白底、柔色蓝紫渐变点评框、SVG 彗星/双星轨/远景行星/星座/卫星细节。
   - 晚报（`20:30` · 深空玫瑰绯红）：深蓝黑星空底 + 玫瑰绯红（`#fb7185`）重点色与星芒背景。
   - 支持按 `digest.theme`、标题关键词（`早报`/`晚报`）或 `window_end_text` 小时数（`< 14` 为早报，`>= 14` 为晚报）自动切换。
   - 右侧侧栏改为 **「🎁 福利雷达 · 额度/重置」**（优先读取 `perks` 字段，兼容 `tldr`），集中展示免费额度、用量重置与限时福利。
   - 普通 RSS 单条卡片同步升级为类报纸排版。
3. **默认中文简报 Prompt 升级**（`config.py`）
   - `DEFAULT_DAILY_DIGEST_PROMPT` 改为输出结构化 JSON（`brand` / `title` / `subtitle` / `quote` / `perks` / `sections[]`），自动翻译、跨源去重、主题分类并提炼福利雷达，不再输出“已合并重复报道”等元备注。
4. **推荐默认情报源与早晚双定时（各 12 小时）**
   - **Ailyre AI 速递**：`https://ailyre.com/news/rss.xml`
   - **AI Model DB / AI Frontiers**：`https://aimodeldb.com/news/rss.xml`
   - **Zolamir 模型与价格变动**：`https://zolamir.com/en/models/rss.xml`
   - 早报：`08:30`（`window_hours=12`，覆盖昨晚 20:30 – 今早 08:30）
   - 晚报：`20:30`（`window_hours=12`，覆盖今早 08:30 – 今晚 20:30）

## 渲染效果示例

<p align="center">
  <img src="./docs/assets/halley-morning-example.png" alt="哈雷卫星简报 早报浅色示例" width="46%">
  <img src="./docs/assets/halley-evening-example.png" alt="哈雷卫星简报 晚报深色示例" width="46%">
</p>

---

以下为上游 `astrbot_plugin_rss_forwarder` 原有说明文档：

<p align="center">
  <img src="./logo.png" alt="AstrBot RSS Forwarder Logo" width="128">
</p>

`astrbot_plugin_rss_forwarder` 是一个面向 AstrBot 的 RSS / RSSHub / Twitter 推送编排插件，用于从多个订阅源拉取内容，并将结果按可视化配置的路由规则主动推送到指定平台会话（群/频道/私聊）。

## 定位

本项目不是对 `https://github.com/Soulter/astrbot_plugin_rss` 的简单重复实现，当前定位更偏向“RSS 推送编排”：

- 支持 RSS 去重持久化，避免重启后历史内容全量重推。
- 支持在插件面板中图形化定义 feed、target、job 和推送方式。
- 支持首轮启动延迟、历史条目抑制、无效 target 抑制等实际部署问题修复。
- 后续将扩展自动翻译、自动总结、Agent 辅助网页读取与图片提取等能力。

## 功能

- 支持多 RSS / Twitter 源（每个源可单独启用/禁用）。
- 支持 Twitter/Nitter 源：按推主用户名采集时间线，并可分别控制是否附带图片、视频。
- 支持鉴权：
  - `none`：公开链接；
  - `query`：在 URL 上自动附加 `key`；
  - `header`：通过 `Authorization: Bearer <key>` 发送。
- 支持任务级路由：一个 Job 绑定多个 feed + 多个 target。
- 支持定时执行：`interval_seconds` 与 5 段 `cron` 表达式。
- 支持启动首轮延迟：默认在插件启动后等待 `45` 秒再执行第一次轮询，避免平台适配器尚未就绪时抢跑。
- 支持去重（KV + TTL）与 feed 状态（ETag/Last-Modified/last_success_time）。
- 支持任务级语义重复判定：同一轮询任务中多个源报道同一事件时，可通过模型判定后只推送首条代表新闻。
- `/rss help` 对所有用户开放。查看全局状态、手动推送、暂停、恢复、探测和翻译测试等管理操作仅限 AstrBot 管理员。`/rss reset` 只显示影响范围，`/rss reset confirm` 才会清空全插件去重记录。
- 支持日报汇总：`daily_digests[]`、`/rss digest run [digest_id]`。
- 优先使用 LLM 翻译，失败后尝试 Google 翻译；两者均不可用时保留原文。
- 支持 text / image 两种渲染模式；日报图片由本地 Pillow 生成，普通 RSS 图卡继续使用 `html_render`。

## 快速配置图示

### 订阅管理页面与自然语言订阅

支持 Plugin Page 的 AstrBot 版本可在插件详情中打开“订阅管理”，查看来源、轮询任务和日报，并切换启用状态。新建订阅时填写 RSS 或网页地址，选择已有推送目标，再设置间隔分钟或五字段 cron。普通网页需要声明 RSS 或 Atom 的 alternate 链接；暂不从任意网页正文生成 RSS。

聊天中可由支持工具调用的模型使用 `rss_manage_subscription`。当前仅允许 AstrBot 管理员操作，需在所用人格中开放该工具。例如：“订阅 https://example.com/feed，每两小时发送到本群”或“把这个来源每天上午九点发送到目标 news”。本群或当前私聊从消息事件读取；其他群聊和私聊必须事先在插件配置中建立目标，工具可列出目标供选择，不接受模型自行填写会话标识。

间隔与 cron 二选一，cron 使用 AstrBot 的全局时区。例如 `0 */2 * * *` 表示每个偶数小时整点，`15 8-22/2 * * *` 表示每天 08:15 至 22:15 每两小时一次。暂停和恢复可使用任务 ID；聚合、翻译、图片和语义去重等高级选项仍在标准插件配置中调整。

新建订阅会读取当前条目并预置新任务的历史缓存，之后才开始定时检查。读取或保存失败时拒绝创建，不以空缓存启动。页面与聊天共用订阅服务及修订号校验，已有配置、来源代理及其他任务的去重状态保持不变。

从 v0.8.2 起，标准配置中为现有任务增加目标，或新建任务复用已有来源，也会先初始化该任务、目标和来源组合的历史缓存。初始化需要成功读取完整来源快照，失败时延后重试；旧目标继续按原有游标和条数限制读取。首次升级会把当前配置作为已有订阅基线，保留原目标的正常更新，不清空历史缓存，也不撤回此前已经发送的消息。

`subscription_proxy_url` 用于网页发现，也作为新来源的代理默认值；留空直连，不会替换已有来源的代理。订阅发现只访问公网 HTTP(S) 标准端口，始终验证 TLS 证书，不支持带用户名和密码的 URL。需要鉴权、内网地址或特殊端口的来源继续通过标准配置管理。页面使用 AstrBot 自带认证与插件 API 权限，不另开服务端口。

本插件的核心配置由三类对象组成：源、目标和轮询任务。源负责提供内容，目标负责指定发送位置，轮询任务负责把一个或多个源发送到一个或多个目标。

```mermaid
flowchart LR
    A["RSS/Atom 源"] --> C["轮询任务 Job"]
    B["Twitter/Nitter 源"] --> C
    D["推送目标 Target"] --> C
    C --> E["精确去重"]
    E --> F["语义重复判定"]
    F --> G["翻译/摘要"]
    G --> H["群/频道/私聊"]
```

单次轮询时，插件会按任务配置读取源、过滤旧内容、执行去重，再把新内容发送到目标。

```mermaid
sequenceDiagram
    participant Job as 轮询任务
    participant Feed as RSS/Twitter 源
    participant Dedup as 去重与语义判定
    participant Target as 推送目标
    Job->>Feed: 按 interval_seconds 或 cron 拉取内容
    Feed-->>Job: 返回新条目
    Job->>Dedup: 检查链接、GUID 和语义候选
    Dedup-->>Job: 返回新内容或重复内容
    Job->>Target: 发送新内容
```

## 从零开始配置

建议按“先建源、再建目标、最后建任务”的顺序配置。以下截图均为脱敏示意图，`example.com`、`example_account`、`qq:group:example` 等值只表示填写位置，实际配置时需要替换为真实可用信息。

### 1. 配置 RSS 源

在插件面板的 `feeds[]` 中新增一项，类型选择 `RSS/Atom 源`。最少需要填写 `id` 与 `url`，公开 RSS 的 `auth_mode` 保持 `none` 即可。

RSS 源可按需设置 `send_images`、`send_videos` 与 `max_new_items`。其中 `max_new_items=0` 表示不按单个源限制每轮解析数量，实际推送数量仍受轮询任务的 `batch_size` 限制。

### 2. 配置 Twitter/Nitter 源

同样在 `feeds[]` 中新增一项，类型选择 `Twitter/Nitter 源`。最少需要填写 `id` 与 `username`；运行环境无法访问默认 Nitter 服务时，再填写 `nitter_url` 或 `proxy_url`。

RSS 类来源默认使用 `feed_format=auto`，按正文识别 RSS 0.9x、2.0、Atom、RSS 1.0/RDF 或 JSON Feed 1.0、1.1，不依赖链接后缀或 HTTP 内容类型。在插件配置的来源条目中可手动改为 `rss`、`atom`、`rdf` 或 `json_feed`。当响应不是指定格式，或无法解析时，来源诊断和轮询日志会提示原因，并保留游标。

可在 `nitter_fallback_urls` 中逐项填写备用实例的完整地址。实例返回 HTTP 429 时，时间线和详情请求按实例共享退避，重载后仍遵守 `Retry-After`；响应没有有效等待时间时，从 30 分钟开始逐步延长。退避期间不请求该实例，仍可使用既有配置中的其他实例，不会更新未成功读取的推文游标。备用实例需能实际返回目标账号的时间线和推文详情，HTTP 200 本身不足以判定可用。

![RSS/Twitter 源配置面板示意](./docs/assets/rss-forwarder-panel-feeds.svg)

Twitter 源首次启用时会记录当前最新游标，后续轮询才发送新推文，避免首次启用时发送大量历史内容。`max_new_items=1` 适合多数推送场景，可以减少请求并避免一次发送过多历史内容。

### 3. 配置推送目标

在插件面板的 `targets[]` 中新增一项。`unified_msg_origin` 是 AstrBot 用于识别会话的统一标识，实际值以 AstrBot 会话信息或平台适配器提供的信息为准。

![推送目标配置面板示意](./docs/assets/rss-forwarder-panel-targets.svg)

最少需要填写 `id`、`platform` 与 `unified_msg_origin`。`compact_mode` 默认为 `inherit`，表示继承轮询任务的简洁模式；需要按目标覆盖时可设为 `compact` 或 `normal`。截图中的 `qq:group:example` 仅表示格式占位，请勿照抄。

### 4. 配置轮询任务

在插件面板的 `jobs[]` 中新增一项，把已经创建的源和目标填入任务。

![轮询任务配置面板示意](./docs/assets/rss-forwarder-panel-job.svg)

最少需要填写 `id`、`feed_ids[]`、`target_ids[]`，并在 `interval_seconds` 或 `cron` 中选择一种触发方式。`target_ids[]` 留空不会阻止插件加载，只是该任务/日报不发送任何消息（日报会记录跳过原因 `no_targets`）。如果多个源经常报道同一事件，可以开启 `semantic_dedup_enabled`，并在 `semantic_dedup_provider_id` 中从 AstrBot 模型列表选择一个模型。

语义重复判定只在同一个轮询任务内生效。多个源报道同一事件时，模型会比较新条目和该任务近期候选内容，置信度达到阈值后保留首条代表新闻。`semantic_dedup_ttl_seconds` 控制候选保留时间，过期候选会自动移出判定输入。

如果某个轮询任务只需要标题提醒，可以开启 `compact_mode_enabled`。开启后该任务默认只推送标题，不显示来源、时间、摘要、网页链接和原文媒体。单个目标可通过 `targets[].compact_mode` 覆盖该默认值，例如群聊设为 `compact`，私聊设为 `normal`。需要在简洁模式下保留图片时，可开启 `compact_mode_send_images`。

### 5. 手动检查

配置保存后，可在会话中使用以下指令检查配置和执行状态。

```text
/rss list
/rss status
/rss run news_poll
```

`/rss run news_poll` 会立即执行一次指定任务，适合在正式等待排期前检查源、目标和模型配置是否正常。

轮询与聚合按目标分别确认投递。某个目标失败后，后续轮询会继续处理待投递条目，即使来源返回 HTTP 304、没有新内容，也不影响补发。插件重载会保留待投递记录；新增目标不会接收队列中其他目标的旧消息。平台已经收件但未返回确认时，重试仍可能产生重复消息。

订阅管理页的任务列表显示下次 cron 排期、最近一次读取失败的来源和待投递数量。待投递数量按“条目与目标”的组合计算；`/rss status` 可分别查看最后轮询、成功读取和确认投递的时间。

### QQ 官方主动消息

从 v0.10.0 起，`qq_official` 和 `qq_official_webhook` 需要核心提供 `Context.supports_proactive_send_receipt` 并为目标返回支持。原始 AstrBot 4.29.4 和 4.30.0 不提供该能力，使用这些核心时，QQ 官方主动发送会暂缓；轮询和聚合会保留待发记录与对应来源游标。其他适配器不受此限制。

文字加一张图片可以作为单段投递；需要拆成多个发送载荷的消息会暂缓，避免误判为全部受理。QQ API 受理也不等于收件人已收到。升级前请备份配置和插件数据；本版本不需要手工迁移。

## 来源级 TLS 校验与来源诊断

`verify_ssl` 位于 `feeds[]` 的每个来源设置中，`RSS/Atom 源` 与 `Twitter/Nitter 源` 两种模板均提供该字段。通常应保持开启，以校验来源服务器身份并防止内容在传输中被冒充。该设置只控制 RSS 文档、Nitter 时间线和 Nitter 推文详情请求；正文、图片、视频及其他媒体下载始终采用严格证书校验。

AstrBot v4.24.1 已支持 Plugin Pages。在该版本中，入口可能显示页面目录名 `source-diagnostics`；支持插件 i18n 的较新版本会显示本地化标题 `来源诊断`。可从 `插件详情` 中选择对应入口打开页面。早于 v4.24.1 的版本仍可使用轮询功能与 `/rss probe` 命令。诊断结果包含以下四种模式：

- `direct_strict`：使用默认网络并执行严格证书校验。
- `proxy_strict`：使用来源设置中的 `proxy_url` 并执行严格证书校验。
- `direct_relaxed`：使用默认网络并关闭证书校验，仅用于确认失败是否与证书有关。
- `proxy_relaxed`：使用来源代理并关闭证书校验，仅用于确认代理访问下的证书问题。

`relaxed` 模式成功表示关闭证书校验后可以访问，同时存在证书安全隐患。正常使用时仍建议保留严格校验，仅在确认来源证书链异常并接受相关安全影响后，才为该来源调整 `verify_ssl`。页面给出的建议不会自动保存，需要在来源设置中手动修改。

旧版 AstrBot 或移动端管理场景可在管理员会话中使用 `/rss probe <feed_id>` 检查已保存来源。聊天命令仅返回来源能否读取，不显示网络配置、错误详情或探测建议，也不会修改来源设置或轮询状态。各模式结果与建议仍在 AstrBot 的来源诊断页面上显示。

## 与 `astrbot_plugin_rss` 的主要区别

- 更强调“推送编排”而不是基础订阅。
- 已实现去重持久化与重启恢复。
- 已实现可视化 feed/target/job 配置。
- 已实现启动阶段的稳态保护，减少平台未就绪时的误推送和误重试。
- 为后续 LLM/Agent 增强保留了清晰的处理管线。

## Twitter/Nitter 功能参考与致谢

本插件的 Twitter/Nitter 源实现参考了 [`Ars1027/astrbot_plugin_twitter`](https://github.com/Ars1027/astrbot_plugin_twitter) 以及实际部署中维护的 [`RhoninSeiei/astrbot_plugin_twitter`](https://github.com/RhoninSeiei/astrbot_plugin_twitter)。其中 Nitter 时间线读取、`since_id` 游标、媒体缓存等思路对本插件的设计有重要帮助。

两者定位不同：`astrbot_plugin_twitter` 更适合只需要 Twitter/X 推送、会话内关注管理、链接识别与合并转发的场景；本插件把 Twitter/Nitter 作为 `feeds[]` 的一种来源，统一进入 feed、job、target、去重、翻译和日报管线。只需要 Twitter 功能的用户，仍可按实际需求优先考虑原插件。

## 配置（插件面板）

本插件使用 `_conf_schema.json`，可在 AstrBot 插件面板中直接可视化配置：

- `feeds[]`：面板中显示为 `RSS/Twitter 源配置`，新增条目时分为 `RSS/Atom 源` 与 `Twitter/Nitter 源`
- `RSS/Atom 源`：`id`、`url`、`auth_mode`、`key`、`proxy_url`、`send_images`、`send_videos`、`max_new_items`、`enabled`、`timeout`
- `Twitter/Nitter 源`：`id`、`username`、`nitter_url`、`nitter_fallback_urls`、`proxy_url`、`send_images`、`send_videos`、`send_link`、`max_new_items`、`enabled`、`timeout`
- `targets[]`
  - `id`（唯一）
  - `platform`
  - `unified_msg_origin`（建议优先）
  - `compact_mode`（`inherit`、`compact`、`normal`）
  - `enabled`
- `jobs[]`
  - `id`（唯一）
  - `feed_ids[]`
  - `target_ids[]`（留空则该任务不发送任何消息，插件照常加载）
  - `interval_seconds`（固定间隔轮询）
  - `cron`（5 段表达式：分 时 日 月 周）
  - `batch_size`
  - `dedup_ttl_seconds`（填 `0` 表示继承全局 TTL）
  - `compact_mode_enabled`（简洁模式，只推送标题）
  - `compact_mode_send_images`（简洁模式下附带图片）
  - `semantic_dedup_enabled`
  - `semantic_dedup_provider_id`（可从 AstrBot 模型列表选择）
  - `semantic_dedup_ttl_seconds`（语义候选保留时间，默认 `86400` 秒）
  - `semantic_dedup_max_candidates`（每条新内容最多比较的候选数量，默认 `20`）
  - `semantic_dedup_min_confidence`（判为重复所需置信度，默认 `0.82`）
  - `aggregate_enabled`（把本轮新条目汇总成一条聚合推送）
  - `aggregate_provider_id`（聚合总结模型，留空时继承全局 LLM 或目标会话模型）
  - `aggregate_render_mode`（`text` 或 `image`）
  - `aggregate_include_images`（聚合图卡中尽量渲染条目配图）
  - `aggregate_max_items`（每次聚合送入模型的条目上限，同时受 `batch_size` 限制）
  - `aggregate_llm_timeout_seconds`（聚合 LLM 超时，填 `0` 继承全局设置）
  - `enabled`
- `daily_digests[]`
  - `id`（唯一）
  - `title`
  - `feed_ids[]`
  - `target_ids[]`（留空则该日报不发送任何消息，跳过原因记为 `no_targets`）
  - `send_time`（`HH:MM`）
  - `window_hours`
  - `max_items`
  - `llm_timeout_seconds`（填 `0` 表示继承全局 LLM 超时）
  - `semantic_merge_enabled`
  - `semantic_merge_provider_id`（可从 AstrBot 模型列表选择）
  - `semantic_merge_max_candidates`
  - `semantic_merge_min_confidence`
  - `render_mode`（`text|image`）
  - `prompt_template`
  - `enabled`
- 翻译增强（`translation`）
  - `llm_enabled`：是否启用 LLM 摘要/翻译
  - `llm_provider_id`：LLM Provider（WebUI 可下拉选择）
  - `llm_timeout_seconds`：LLM 超时
  - `llm_retry_attempts`：LLM 失败重试次数（超时、异常、返回非 JSON 时额外重试，`0-5`，默认 `2`；日报与聚合生效）
  - `llm_profile`：LLM profile（高级）
  - `max_input_chars`：传给翻译器的最大输入字符数
  - `llm_proxy_mode` / `llm_proxy_url`：LLM 独立代理（尽力，是否生效取决于 Provider）
  - `google_translate_enabled`：是否启用 Google 翻译后备
  - `google_translate_api_key`：Google Cloud Translation API Key
  - `google_translate_target_lang`：目标语言（默认 `zh-CN`）
  - `google_translate_timeout_seconds`：Google 超时
  - `google_translate_proxy_mode` / `google_translate_proxy_url`：Google 独立代理
- 其他
  - `dedup_ttl_seconds`
  - `startup_delay_seconds`
  - `render_mode`（`text|image`）
  - `display_source`
  - `display_time`
  - `display_link`
  - `summary_max_chars`
  - `render_card_template`

说明：
- 去重记录会同时写入 AstrBot KV 与 `data/plugin_data/astrbot_plugin_rss_forwarder/state.json`
- `jobs[].dedup_ttl_seconds` 大于 `0` 时，会覆盖全局 `dedup_ttl_seconds`；填 `0` 时继续使用全局值
- `jobs[].semantic_dedup_enabled=true` 时，插件会在精确去重之后、翻译和推送之前做语义重复判定
- 语义判定只读取当前 `job` 的候选记录，不会跨轮询任务互相影响
- `jobs[].semantic_dedup_ttl_seconds` 用于控制候选新闻保留时间；过期候选会从模型输入中移除
- 模型判定超时、缺少 provider 或返回无效 JSON 时，该条内容会继续推送
- `jobs[].compact_mode_enabled=true` 时，该轮询任务只推送标题；全局 `render_mode=image` 下仍使用标题图卡，渲染失败时回退为标题文本
- `jobs[].compact_mode_send_images=true` 时，简洁模式会附带条目图片；文本模式为“标题 + 图片”同一条消息，图片模式为“标题图卡 + 原文图片”
- `jobs[].aggregate_enabled=true` 时，轮询任务会把本批次通过精确去重、目标级确认、历史过滤和语义重复判定的新条目汇总成一条消息；目标级缓存仍按单条内容记录，单个目标发送失败后只补发未确认目标
- `jobs[].aggregate_render_mode=image` 时，聚合消息使用本地 Pillow 生成图卡；`aggregate_include_images=true` 时会尝试把 RSS 条目图片缓存为本地文件后渲染进对应段落

### Cron 聚合推送

`jobs[].cron` 使用 5 段表达式：`分 时 日 月 周`，例如 `0 9,18 * * *` 表示每天 09:00 和 18:00 触发。同一个任务同时配置 `cron` 与 `interval_seconds` 时，调度循环按 `cron` 触发，`interval_seconds` 仅作为兼容字段保留。

开启 `aggregate_enabled` 后，任务会先按原有规则过滤历史内容、精确去重、目标级缓存和语义重复候选，再把剩余条目交给聚合模型生成动态标题与分段摘要。如果模型超时、缺少 provider 或返回无效 JSON，会回退为本地编号列表，避免任务中断。
- 普通 RSS 文本推送会把正文和原文图片放在同一条消息链内发送；远程图片会优先缓存为本地 JPEG 后再交给平台适配器
- `targets[].compact_mode` 可覆盖轮询任务的简洁模式；同一轮询任务内不同目标可分别使用简洁推送和正常推送
- 多目标任务的内容确认按 `job + target + item` 记录，单个目标发送失败时，后续轮询只补发未确认目标
- 若条目发布时间早于该 feed 的 `last_success_time`，插件会仅补记去重而不重复推送
- `startup_delay_seconds` 默认为 `45`，用于给平台适配器和主动消息通道预留启动时间
- `translation` 下的全部字段都可在 AstrBot 插件面板中配置，无需手动修改 JSON 文件
- `daily_digests` 与 `jobs` 相互独立；只配置日报时，不会自动生成即时推送任务
- 日报默认在窗口内无条目时跳过发送，并在状态中记录 `empty_window`
- `daily_digests[].semantic_merge_enabled=true` 时，插件会在生成日报前按日报任务独立合并同一事件条目；合并失败时保留原条目
- `source_type=twitter` 时，`url` 可留空；如需指定 Nitter 镜像站，优先填写 `nitter_url`
- `nitter_url` 支持填写自建 Nitter 服务地址，例如 `https://nitter.example.com`
- RSS 源也支持 `proxy_url`，适合源站按出口 IP 或请求网络限制访问的情况
- RSS 源可通过 `send_images=false` 和 `send_videos=false` 关闭原文媒体发送
- RSS 源的 `max_new_items` 默认值为 `0`，表示每轮解析源返回的全部条目；填入正整数时，只解析该源返回列表中靠前的对应数量条目
- `display_source`、`display_time`、`display_link` 同时作用于文本推送与图片图卡
- Twitter 源可通过 `send_link=false` 单独隐藏原推文链接；来源仍显示为推主用户名
- Twitter 源首次启用时会先记录当前最新推文游标，后续轮询才发送新推文，避免首次启用时刷屏
- Twitter 源默认 `max_new_items=1`，每轮只抓取最新 1 条新推文；填 `0` 时会抓取全部新推文
- Twitter 图片和视频会优先缓存到 `data/plugin_data/astrbot_plugin_rss_forwarder/twitter_media` 后以本地文件发送，便于代理环境使用
- Twitter 源暂不处理聊天中的 Twitter/X 链接，也不使用合并转发消息

## 示例配置

```json
{
  "feeds": [
    {
      "id": "vendor_blog_rss",
      "url": "https://example.com/feed.xml",
      "source_type": "rss",
      "auth_mode": "none",
      "key": "",
      "proxy_url": "",
      "send_images": true,
      "send_videos": true,
      "max_new_items": 0,
      "enabled": true,
      "timeout": 10
    },
    {
      "id": "vendor_status_twitter",
      "source_type": "twitter",
      "username": "example_account",
      "nitter_url": "https://nitter.example.com",
      "proxy_url": "",
      "send_images": true,
      "send_videos": true,
      "send_link": true,
      "max_new_items": 1,
      "enabled": true,
      "timeout": 15
    }
  ],
  "targets": [
    {
      "id": "notification_group",
      "platform": "qq",
      "unified_msg_origin": "qq:group:example",
      "compact_mode": "inherit",
      "enabled": true
    }
  ],
  "jobs": [
    {
      "id": "news_poll",
      "feed_ids": ["vendor_blog_rss", "vendor_status_twitter"],
      "target_ids": ["notification_group"],
      "interval_seconds": 300,
      "batch_size": 5,
      "dedup_ttl_seconds": 604800,
      "compact_mode_enabled": false,
      "compact_mode_send_images": false,
      "semantic_dedup_enabled": true,
      "semantic_dedup_provider_id": "",
      "semantic_dedup_ttl_seconds": 86400,
      "semantic_dedup_max_candidates": 20,
      "semantic_dedup_min_confidence": 0.82,
      "aggregate_enabled": false,
      "aggregate_provider_id": "",
      "aggregate_render_mode": "text",
      "aggregate_include_images": true,
      "aggregate_max_items": 12,
      "aggregate_llm_timeout_seconds": 0,
      "enabled": true
    }
  ],
  "daily_digests": [
    {
      "id": "daily_news_digest",
      "title": "每日新闻摘要",
      "feed_ids": ["vendor_blog_rss"],
      "target_ids": ["notification_group"],
      "send_time": "09:00",
      "window_hours": 24,
      "max_items": 20,
      "llm_timeout_seconds": 0,
      "semantic_merge_enabled": true,
      "semantic_merge_provider_id": "",
      "semantic_merge_max_candidates": 20,
      "semantic_merge_min_confidence": 0.82,
      "render_mode": "text",
      "prompt_template": "请根据以下 RSS 条目生成一份简体中文日报，严格只返回 JSON。\\n输出格式：{{\"title\":\"标题\",\"subtitle\":\"副标题\",\"quote\":\"一句话点评\",\"perks\":[\"福利/额度\"],\"sections\":[{{\"category\":\"分类\",\"source\":\"来源\",\"title\":\"短标题\",\"summary\":\"摘要\"}}]}}\\n要求：\\n1) 只输出一个 JSON 对象，禁止编号列表、Markdown 代码块或解释文字；\\n2) 全部内容翻译为简体中文；\\n3) 一条 bullet 只讲一个事件，不同事件禁止合并成一条（同公司、同主题也不行），仅同一事件的多源报道可合并；\\n4) title 不超过 20 字、只讲一件事，summary 不超过 60 字、只补充细节不复述 title；\\n5) 条目超过 {max_items} 条时按信息量取舍丢弃，禁止合并凑数。\\n\\n统计窗口：{window_start} 至 {window_end}\\n条目：\\n{items}",
      "enabled": true
    }
  ],
  "translation": {
    "llm_enabled": true,
    "llm_provider_id": "",
    "llm_timeout_seconds": 15,
    "llm_retry_attempts": 2,
    "llm_profile": "rss_enrich",
    "max_input_chars": 2000,
    "google_translate_enabled": true,
    "google_translate_api_key": "YOUR_GOOGLE_TRANSLATE_API_KEY",
    "google_translate_target_lang": "zh-CN",
    "google_translate_timeout_seconds": 15,
    "google_translate_proxy_mode": "system",
    "google_translate_proxy_url": ""
  },
  "render_mode": "text",
  "display_source": true,
  "display_time": true,
  "display_link": true
}
```


## 安装与环境依赖说明

### 1) 已修复的面板安装报错

若你遇到 `ModuleNotFoundError: No module named 'commands'`，这是由于旧版本插件使用了顶层导入方式（`from commands import ...`）导致的。

本仓库已修复为包内相对导入（`from .commands import ...`），可被 AstrBot 面板按 `astrbot_plugin_rss_forwarder.main` 正确加载。

### 2) 依赖对比（相对 AstrBot 默认环境）

本插件基础文本推送能力仅依赖：
- AstrBot 运行时（由 AstrBot 主程序提供）
- Python 标准库（`asyncio`、`urllib`、`xml`、`json` 等）

日报图片模式需要 `Pillow`，已通过 `requirements.txt` 声明。

### 3) 可选能力说明

- 普通 RSS 推送 `render_mode = image` 时，依赖 AstrBot 侧提供的 `html_render` 能力。
- 日报任务 `render_mode = image` 时，使用插件内置 Pillow 渲染器和本地预制素材生成图片。
- `llm_enabled = true` 时，依赖 AstrBot 已配置可用的大模型提供商。
- `google_translate_enabled = true` 时，依赖 Google Cloud Translation API Key。
- LLM 超时、返回无效内容或明显未译的外文时，尝试已启用的 Google 翻译。聚合部分漏译时仅补译相关段落；日报生成失败时批量翻译标题。翻译仍失败的条目保留原文。
- `source_type=twitter` 时，依赖可访问的 Nitter 镜像站；如运行环境访问受限，可在 feed 中配置 `proxy_url`。

若上述 AstrBot 能力未配置，本插件会记录日志并自动降级，不影响基础 RSS 文本推送。

## 翻译服务获取方式

### 1）AstrBot LLM Provider

在 AstrBot 主程序中先配置可用模型提供商，再进入插件面板的 `translation.llm_provider_id` 选择对应提供商。若留空，插件会尝试使用当前会话或默认模型。

### 2）Google Cloud Translation API Key

在 Google Cloud Console 创建项目，启用 `Cloud Translation API` 的 Basic v2，再在 `APIs & Services -> Credentials` 中创建 API Key。创建完成后，将 Key 填入插件面板的 `translation.google_translate_api_key`。

## 开发参考

默认开发分支为 `main`。发布新版本时，同步更新 `metadata.yaml` 的版本和 `main.py` 的注册版本，并在 `CHANGELOG.md` 添加对应的 `## vX.Y.Z` 段落。提交到 `main` 且 CI 通过后，GitHub Actions 发布同名标签、Release、安装 ZIP 和 SHA-256 校验文件。未变更版本的提交不会重复发布。

- Getting Started: https://docs.astrbot.app/dev/star/plugin-new.html
- Guides:
  - simple / listen-message-event / send-message / plugin-config
  - ai / storage / html-to-pic / session-control / other
- 文档索引：见 [docs/llm/README.md](./docs/llm/README.md)

## 路线图

见 [ROADMAP.md](./ROADMAP.md) 与 [docs/llm/roadmap.md](./docs/llm/roadmap.md)。

## 已知限制

- 主动消息依赖平台能力，若平台不支持会记录错误日志。

## 日报任务建议

`daily_digests[]` 适合用于每天定时汇总一个或多个 feed 的重点条目。常见配置方式如下：

- `send_time` 设为固定日报时间，例如 `09:00`
- `window_hours` 设为 `24` 或 `72`
- `render_mode=text` 适合链接较多的场景
- `render_mode=image` 适合群内阅读体验优先的场景
- 多个 RSS 源经常报道同一事件时，可以开启 `semantic_merge_enabled`，并在 `semantic_merge_provider_id` 中选择用于合并判断的模型
- `prompt_template` 保持默认值即可开箱使用，若希望偏重某类信息，可在 GUI 中按需调整
- 默认 `prompt_template` 要求“一条 bullet 只讲一个事件”，`title` 不超过 20 字、`summary` 不超过 60 字；渲染时超长 `title`（>26 字）改为标题独占一行、正文另起一行，`summary` 超过 110 字截断加 `…`，避免一条 bullet 撑满整屏
