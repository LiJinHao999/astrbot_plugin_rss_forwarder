# 当前状态

## 版本

- 仓库版本：`0.7.0`
- 市场版本：`v0.7.0`
- 插件元数据名称：`astrbot_plugin_rss_forwarder`
- 运行时注册名：`astrbot_plugin_rss_forwarder`

## 当前能力

- 多 feed、多 target、多 job 的 RSS 推送编排。
- Twitter/Nitter 源 `feeds[].source_type=twitter`，支持按推主用户名采集时间线。
- Twitter 源可通过 `feeds[].send_images` 与 `feeds[].send_videos` 分别控制图片和视频发送。
- Twitter 源可通过 `feeds[].max_new_items` 控制每轮抓取的新推文数量，默认只取最新 1 条。
- 即时推送可通过 `display_source`、`display_time`、`display_link` 控制来源、时间、链接展示。
- 轮询任务可通过 `jobs[].compact_mode_enabled` 开启简洁模式，只推送标题。
- 轮询任务可通过 `jobs[].compact_mode_send_images` 在简洁模式下附带条目图片。
- 轮询任务可通过 `jobs[].cron` 使用 5 段 cron 表达式触发，也可通过 `jobs[].aggregate_enabled` 发送 LLM 聚合消息。
- 推送目标可通过 `targets[].compact_mode` 覆盖轮询任务展示模式，支持同一任务内群聊简洁推送、私聊正常推送。
- 多目标轮询任务的内容确认按 `job + target + item` 记录，单个目标发送失败时，后续轮询只补发未确认目标。
- 持久化去重、启动延迟、历史条目抑制、失效 target 抑制。
- 中文翻译增强，顺序为 `LLM -> Google Translate -> 原文`。
- 日报任务 `daily_digests[]`，支持文本与图片两种发送形式。
- 日报任务可通过 `daily_digests[].semantic_merge_enabled` 在生成日报前合并多个来源报道的同一事件。
- 日报图片模式使用插件自身的 `Star.html_render`，并在渲染失败时回退文本日报。
- 发送前指纹查重，包含文本身份信息与图片 `sha256`。
- 任务级去重记录保留时间 `jobs[].dedup_ttl_seconds`。
- 任务级语义重复判定 `jobs[].semantic_dedup_enabled`，支持独立选择模型、候选保留时间、候选数量上限与置信度阈值。
- RSS 源可通过 `feeds[].proxy_url` 单独配置抓取代理。
- 日报任务可通过 `daily_digests[].llm_timeout_seconds` 单独配置 LLM 等待时间。
- 日报与聚合的 LLM 调用在超时、异常或返回非 JSON 时按 `llm_retry_attempts`（默认 `2`，间隔 1.5/3/4 秒）重试；语言不符（`untranslated`）不重试。
- 日报图片在模型未返回合规 JSON 时，由 `digest_sections_from_text` 把编号列表转成分类 + 加粗条目的版面，并用前几条标题填充右栏“速览”。
- 默认日报 prompt 规定“一条 bullet 只讲一个事件”（不同事件禁止合并，仅同一事件的多源报道可合并），`title` ≤ 20 字、`summary` ≤ 60 字；渲染侧对超长 `title`（> 26 字）改为标题独占一行、正文另起一行，`summary` 超过 110 字截断加 `…`。

## 线上活跃任务记录

### 1110001

- feeds：`101`、`104`、`105`
- 当前源：
  - `https://www.techpowerup.com/rss/news`
  - `https://videocardz.com/rss-feed`
  - `https://www.tomshardware.com/feeds.xml`
- 观察到的保留窗口约为 6 天多
- 当前任务级去重时效：`604800` 秒

### 2110002

- feeds：`102`、`103`
- 当前源：
  - `https://ngs.pso2-makapo.com/feed/`
  - `https://pso2roboarks.jp/ngs/feed`
- 观察到的保留窗口：
  - `102` 约 42 天
  - `103` 约 9 天多
- 当前任务级去重时效：`4320000` 秒

## 关键线上路径

- 宿主机：`wty1996@192.168.1.17`
- SSH 端口：`44012`
- 插件目录：`/volume1/docker/astrbot/data/plugins/astrbot_plugin_rss_forwarder`
- 配置文件：`/volume1/docker/astrbot/data/config/astrbot_plugin_rss_forwarder_config.json`
- 面板配置：`/volume1/docker/astrbot/data/cmd_config.json`
- 去重状态：`/volume1/docker/astrbot/data/plugin_data/astrbot_plugin_rss_forwarder/state.json`
- 旧状态兼容：首次使用新运行时注册名时，会从 `/volume1/docker/astrbot/data/plugin_data/astrbot_rss/state.json` 复制旧去重记录

## 运维约束

- 只允许重载单一插件。
- 只允许使用 AstrBot 仪表盘接口 `/api/plugin/reload`。
- 禁止重启容器。
- 禁止重载全部插件。
