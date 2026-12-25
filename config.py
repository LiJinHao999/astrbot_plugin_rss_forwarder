from dataclasses import dataclass, field
from urllib.parse import urlparse

from astrbot.api import logger

if __package__:
    from .cron_schedule import parse_cron
    from .feed_document import FEED_FORMATS
else:
    from cron_schedule import parse_cron
    from feed_document import FEED_FORMATS


class ConfigValidationError(ValueError):
    """配置校验失败。"""


DEFAULT_DAILY_DIGEST_PROMPT = (
    "请根据以下 RSS 条目生成一份简体中文「哈雷卫星简报」，严格只返回 JSON（不要 Markdown 代码块）。\n"
    "输出格式：{{\"brand\":\"☄️ 哈雷卫星简报\",\"title\":\"12小时AI生态简报\","
    "\"subtitle\":\"副标题\",\"quote\":\"一句话行业点评\","
    "\"perks\":[\"福利/额度重置条目\"],"
    "\"sections\":[{{\"category\":\"模型发布与开源\",\"source\":\"来源\","
    "\"title\":\"中文短标题\",\"summary\":\"中文核心摘要\"}}]}}\n"
    "要求：\n"
    "0) 只输出一个 JSON 对象：禁止输出编号列表、Markdown、代码块或任何解释文字；sections 至少 1 条；\n"
    "1) 全部内容翻译为简体中文（专有名词、模型名、价格可保留），严禁输出“已合并重复报道”等元备注；\n"
    "2) 一条 bullet 只讲一个事件：一条输入条目对应一条 bullet，不同事件严禁合并成同一条（即使同公司、同主题、同赛道）；\n"
    "3) 只有同一事件的多源报道才允许合并，合并后仍只讲这一个事件；\n"
    "4) title 不超过 20 字，只讲一件事，禁止用逗号或顿号并列两个主体、两件事；summary 不超过 60 字，1-2 句，只补充 title 未写到的细节，禁止复述 title；\n"
    "5) 优先把免费额度、用量重置、限时免费、Credit 领取等信息提炼到 perks（福利雷达），无则留空数组；\n"
    "6) sections 按合理主题分类（如模型发布与开源 / 产品与开发工具 / 服务可用性与生态 / 价格变动与套餐权益），保留价格变动具体数字；\n"
    "7) 条目数超过 {max_items} 条时，按信息量取舍、丢弃次要条目，禁止把多条合并成一条来凑数，不要截断关键数字或结论。\n\n"
    "统计窗口：{window_start} 至 {window_end}\n"
    "条目：\n{items}"
)


DEFAULT_AGGREGATE_PROMPT = (
    "请根据以下 RSS 条目生成一条适合主动推送的简体中文聚合新闻消息，严格只返回 JSON。\n"
    "输出格式：{{\"title\":\"动态标题\",\"sections\":[{{\"title\":\"段落标题\","
    "\"summary\":\"段落摘要\",\"item_indices\":[1],\"image_index\":1}}]}}\n"
    "要求：\n"
    "1) title 必须使用简体中文，只写用于卡片页眉的短主题标题，控制在 16 个中文字符左右；如果主题可以写成“主标题：副标题”，只输出冒号前的主标题，不要包含冒号和冒号后的内容；\n"
    "2) sections[].title 和 sections[].summary 必须使用简体中文，不要保留英文原文；\n"
    "3) sections 最多 {max_items} 段，每段概括一个主题或事件；\n"
    "4) 多个来源报道同一事件时合并成一段，并在 item_indices 中列出来源条目序号；\n"
    "5) image_index 选择最适合该段配图的条目序号，没有配图可省略或填 0；\n"
    "6) 不要输出 Markdown 代码块。\n\n"
    "任务 ID：{job_id}\n"
    "条目：\n{items}"
)


@dataclass(slots=True)
class FeedConfig:
    id: str
    url: str
    source_type: str = "rss"
    username: str = ""
    nitter_url: str = ""
    nitter_fallback_urls: list[str] = field(default_factory=list)
    proxy_url: str = ""
    send_images: bool = True
    send_videos: bool = True
    send_link: bool = True
    max_new_items: int = 1
    auth_mode: str = "none"
    key: str = ""
    enabled: bool = True
    timeout: int = 10
    verify_ssl: bool = True
    feed_format: str = "auto"


@dataclass(slots=True)
class TargetConfig:
    id: str
    platform: str
    unified_msg_origin: str = ""
    compact_mode: str = "inherit"
    enabled: bool = True


@dataclass(slots=True)
class JobConfig:
    id: str
    feed_ids: list[str]
    target_ids: list[str]
    cron: str = ""
    interval_seconds: int = 0
    batch_size: int = 10
    dedup_ttl_seconds: int = 0
    compact_mode_enabled: bool = False
    compact_mode_send_images: bool = False
    semantic_dedup_enabled: bool = False
    semantic_dedup_provider_id: str = ""
    semantic_dedup_ttl_seconds: int = 24 * 60 * 60
    semantic_dedup_max_candidates: int = 20
    semantic_dedup_min_confidence: float = 0.82
    aggregate_enabled: bool = False
    aggregate_provider_id: str = ""
    aggregate_render_mode: str = "text"
    aggregate_include_images: bool = True
    aggregate_max_items: int = 12
    aggregate_llm_timeout_seconds: int = 0
    aggregate_prompt_template: str = DEFAULT_AGGREGATE_PROMPT
    enabled: bool = True


@dataclass(slots=True)
class DailyDigestConfig:
    id: str
    title: str
    feed_ids: list[str]
    target_ids: list[str]
    send_time: str = "09:00"
    window_hours: int = 24
    max_items: int = 20
    render_mode: str = "text"
    llm_timeout_seconds: int = 0
    semantic_merge_enabled: bool = False
    semantic_merge_provider_id: str = ""
    semantic_merge_max_candidates: int = 20
    semantic_merge_min_confidence: float = 0.82
    prompt_template: str = DEFAULT_DAILY_DIGEST_PROMPT
    enabled: bool = False


@dataclass(slots=True)
class RenderCardTemplateConfig:
    title: str = "{title}"
    source: str = "{source}"
    published_at: str = "{published_at}"
    summary: str = "{summary}"
    link_text: str = "查看全文"


@dataclass(slots=True)
class RSSConfig:
    """插件运行配置。"""

    feeds: list[FeedConfig]
    targets: list[TargetConfig]
    jobs: list[JobConfig]
    daily_digests: list[DailyDigestConfig] = field(default_factory=list)
    timezone: str = "Asia/Shanghai"

    # 翻译增强
    llm_enabled: bool = False
    llm_provider_id: str = ""
    llm_profile: str = "rss_enrich"
    llm_timeout_seconds: int = 15
    llm_retry_attempts: int = 2
    max_input_chars: int = 2000
    llm_proxy_mode: str = "system"  # off|system|custom
    llm_proxy_url: str = ""

    google_translate_enabled: bool = False
    google_translate_api_key: str = ""
    google_translate_target_lang: str = "zh-CN"
    google_translate_timeout_seconds: int = 15
    google_translate_proxy_mode: str = "system"  # off|system|custom
    google_translate_proxy_url: str = ""

    dedup_ttl_seconds: int = 7 * 24 * 60 * 60
    startup_delay_seconds: int = 45
    render_mode: str = "text"
    display_source: bool = True
    t2i_url: str = ""
    t2i_timeout_seconds: int = 30
    display_time: bool = True
    display_link: bool = True
    summary_max_chars: int = 280
    render_card_template: RenderCardTemplateConfig = field(default_factory=RenderCardTemplateConfig)

    @property
    def timeout(self) -> int:
        """兼容旧代码字段名。"""
        return self.llm_timeout_seconds

    @property
    def poll_interval_seconds(self) -> int:
        """兼容当前调度器：取启用任务中的最小 interval。"""
        enabled_intervals = [
            job.interval_seconds
            for job in self.jobs
            if job.enabled and job.interval_seconds > 0
        ]
        return min(enabled_intervals, default=300)

    @classmethod
    def from_context(cls, context_or_config, *, validate: bool = True) -> "RSSConfig":
        """从 AstrBot 上下文或插件配置对象加载配置并进行完整性校验。

        validate=False 时跳过校验，供插件启动降级使用：配置有问题时插件照常加载，
        由 validate() 的警告与运行时跳过逻辑承担，而不是让整个插件加载失败。
        """
        if isinstance(context_or_config, dict):
            runtime_conf = context_or_config
        else:
            runtime_conf = getattr(context_or_config, "config", {}) or {}

        if cls._migrate_panel_template_keys(runtime_conf):
            save_config = getattr(runtime_conf, "save_config", None)
            if callable(save_config):
                try:
                    save_config()
                except Exception as exc:
                    logger.warning("failed to save migrated feed template keys: %s", exc)

        feeds_raw = cls._normalize_collection(runtime_conf.get("feeds", []))
        targets_raw = cls._normalize_collection(runtime_conf.get("targets", []))
        jobs_raw = cls._normalize_collection(runtime_conf.get("jobs", []))
        daily_digests_raw = cls._normalize_collection(runtime_conf.get("daily_digests", []))

        for item in feeds_raw:
            raw_verify_ssl = item.get("verify_ssl", True)
            if not isinstance(raw_verify_ssl, bool):
                feed_id = str(item.get("id", "")).strip()
                raise ConfigValidationError(
                    f"feeds[{feed_id}].verify_ssl 必须是 bool"
                )
            fallback_urls = item.get("nitter_fallback_urls", [])
            if not isinstance(fallback_urls, list) or any(
                not isinstance(url, str) for url in fallback_urls
            ):
                raise ConfigValidationError(
                    f"feeds[{item.get('id', '')}].nitter_fallback_urls 必须是 URL 列表"
                )

        feeds = [
            FeedConfig(
                id=str(item.get("id", "")).strip(),
                url=str(item.get("url", "")).strip(),
                source_type=str(item.get("source_type", "rss")).strip().lower()
                or "rss",
                feed_format=str(item.get("feed_format", "auto")).strip().lower(),
                username=str(item.get("username", "")).strip().lstrip("@"),
                nitter_url=str(item.get("nitter_url", "")).strip(),
                nitter_fallback_urls=[
                    url.strip() for url in item.get("nitter_fallback_urls", []) if url.strip()
                ],
                proxy_url=str(item.get("proxy_url", "")).strip(),
                send_images=bool(item.get("send_images", True)),
                send_videos=bool(item.get("send_videos", True)),
                send_link=bool(item.get("send_link", True)),
                max_new_items=cls._feed_max_new_items(item),
                auth_mode=str(item.get("auth_mode", "none")).strip() or "none",
                key=str(item.get("key", "")).strip(),
                enabled=bool(item.get("enabled", True)),
                timeout=int(item.get("timeout", 10)),
                verify_ssl=bool(item.get("verify_ssl", True)),
            )
            for item in feeds_raw
        ]
        targets = [
            TargetConfig(
                id=str(item.get("id", "")).strip(),
                platform=str(item.get("platform", "")).strip(),
                unified_msg_origin=str(item.get("unified_msg_origin", "")).strip(),
                compact_mode=str(item.get("compact_mode", "inherit")).strip().lower()
                or "inherit",
                enabled=bool(item.get("enabled", True)),
            )
            for item in targets_raw
        ]
        jobs = [
            JobConfig(
                id=str(item.get("id", "")).strip(),
                feed_ids=cls._normalize_id_list(item.get("feed_ids", [])),
                target_ids=cls._normalize_id_list(item.get("target_ids", [])),
                cron=str(item.get("cron", "")).strip(),
                interval_seconds=int(item.get("interval_seconds", 0) or 0),
                batch_size=int(item.get("batch_size", 10)),
                dedup_ttl_seconds=int(item.get("dedup_ttl_seconds", 0) or 0),
                compact_mode_enabled=bool(item.get("compact_mode_enabled", False)),
                compact_mode_send_images=bool(item.get("compact_mode_send_images", False)),
                semantic_dedup_enabled=bool(item.get("semantic_dedup_enabled", False)),
                semantic_dedup_provider_id=str(item.get("semantic_dedup_provider_id", "")).strip(),
                semantic_dedup_ttl_seconds=int(
                    item.get("semantic_dedup_ttl_seconds", 24 * 60 * 60) or 0
                ),
                semantic_dedup_max_candidates=int(item.get("semantic_dedup_max_candidates", 20) or 0),
                semantic_dedup_min_confidence=float(
                    item.get("semantic_dedup_min_confidence", 0.82) or 0
                ),
                aggregate_enabled=bool(item.get("aggregate_enabled", False)),
                aggregate_provider_id=str(item.get("aggregate_provider_id", "")).strip(),
                aggregate_render_mode=str(item.get("aggregate_render_mode", "text")).strip().lower()
                or "text",
                aggregate_include_images=bool(item.get("aggregate_include_images", True)),
                aggregate_max_items=int(item.get("aggregate_max_items", 12) or 0),
                aggregate_llm_timeout_seconds=int(item.get("aggregate_llm_timeout_seconds", 0) or 0),
                aggregate_prompt_template=str(
                    item.get("aggregate_prompt_template", DEFAULT_AGGREGATE_PROMPT)
                ).strip()
                or DEFAULT_AGGREGATE_PROMPT,
                enabled=bool(item.get("enabled", True)),
            )
            for item in jobs_raw
        ]
        daily_digests = [
            DailyDigestConfig(
                id=str(item.get("id", "")).strip(),
                title=(
                    str(item.get("title", "")).strip() or str(item.get("id", "")).strip()
                ),
                feed_ids=cls._normalize_id_list(item.get("feed_ids", [])),
                target_ids=cls._normalize_id_list(item.get("target_ids", [])),
                send_time=str(item.get("send_time", "09:00")).strip() or "09:00",
                window_hours=int(item.get("window_hours", 24) or 24),
                max_items=int(item.get("max_items", 20) or 20),
                render_mode=str(item.get("render_mode", "text")).strip() or "text",
                llm_timeout_seconds=int(item.get("llm_timeout_seconds", 0) or 0),
                semantic_merge_enabled=bool(item.get("semantic_merge_enabled", False)),
                semantic_merge_provider_id=str(item.get("semantic_merge_provider_id", "")).strip(),
                semantic_merge_max_candidates=int(item.get("semantic_merge_max_candidates", 20) or 0),
                semantic_merge_min_confidence=float(
                    item.get("semantic_merge_min_confidence", 0.82) or 0
                ),
                prompt_template=str(
                    item.get("prompt_template", DEFAULT_DAILY_DIGEST_PROMPT)
                ).strip()
                or DEFAULT_DAILY_DIGEST_PROMPT,
                enabled=bool(item.get("enabled", False)),
            )
            for item in daily_digests_raw
        ]

        jobs = cls._build_implicit_job_if_needed(feeds, targets, jobs, daily_digests)

        def conf_value(key: str, default, legacy_keys: list[str] | None = None):
            translation_conf = runtime_conf.get("translation", {})
            if isinstance(translation_conf, dict) and translation_conf.get(key) is not None:
                return translation_conf.get(key)

            if runtime_conf.get(key) is not None:
                return runtime_conf.get(key)

            for old_key in legacy_keys or []:
                if runtime_conf.get(old_key) is not None:
                    return runtime_conf.get(old_key)
            return default

        llm_timeout_seconds = int(conf_value("llm_timeout_seconds", 15, legacy_keys=["timeout"]))
        llm_retry_attempts = int(conf_value("llm_retry_attempts", 2))

        config = cls(
            feeds=feeds,
            targets=targets,
            jobs=jobs,
            daily_digests=daily_digests,
            timezone=str(runtime_conf.get("timezone", "Asia/Shanghai")).strip() or "Asia/Shanghai",
            llm_enabled=bool(conf_value("llm_enabled", False)),
            llm_provider_id=str(conf_value("llm_provider_id", "")).strip(),
            llm_profile=str(conf_value("llm_profile", "rss_enrich")).strip() or "rss_enrich",
            llm_timeout_seconds=llm_timeout_seconds,
            llm_retry_attempts=llm_retry_attempts,
            max_input_chars=int(conf_value("max_input_chars", 2000)),
            llm_proxy_mode=str(
                conf_value("llm_proxy_mode", "system")
            )
            .strip()
            .lower()
            or "system",
            llm_proxy_url=str(conf_value("llm_proxy_url", "")).strip(),
            google_translate_enabled=bool(
                conf_value("google_translate_enabled", False, legacy_keys=["google_enabled"])
            ),
            google_translate_api_key=str(
                conf_value("google_translate_api_key", "", legacy_keys=["google_api_key"])
            ).strip(),
            google_translate_target_lang=str(
                conf_value("google_translate_target_lang", "zh-CN", legacy_keys=["google_target_lang"])
            ).strip()
            or "zh-CN",
            google_translate_timeout_seconds=int(
                conf_value(
                    "google_translate_timeout_seconds",
                    llm_timeout_seconds,
                    legacy_keys=["google_timeout_seconds"],
                )
            ),
            google_translate_proxy_mode=str(
                conf_value("google_translate_proxy_mode", "system", legacy_keys=["google_proxy_mode"])
            )
            .strip()
            .lower()
            or "system",
            google_translate_proxy_url=str(
                conf_value("google_translate_proxy_url", "", legacy_keys=["google_proxy_url"])
            ).strip(),
            dedup_ttl_seconds=int(runtime_conf.get("dedup_ttl_seconds", 7 * 24 * 60 * 60)),
            startup_delay_seconds=int(runtime_conf.get("startup_delay_seconds", 45)),
            render_mode=str(runtime_conf.get("render_mode", "text")).strip() or "text",
            display_source=bool(runtime_conf.get("display_source", True)),
            t2i_url=str(runtime_conf.get("t2i_url", "") or "").strip(),
            t2i_timeout_seconds=int(runtime_conf.get("t2i_timeout_seconds", 30)),
            display_time=bool(runtime_conf.get("display_time", True)),
            display_link=bool(runtime_conf.get("display_link", True)),
            summary_max_chars=int(runtime_conf.get("summary_max_chars", 280)),
            render_card_template=RenderCardTemplateConfig(
                title=str(
                    (runtime_conf.get("render_card_template", {}) or {}).get("title", "{title}")
                ).strip()
                or "{title}",
                source=str(
                    (runtime_conf.get("render_card_template", {}) or {}).get("source", "{source}")
                ).strip()
                or "{source}",
                published_at=str(
                    (runtime_conf.get("render_card_template", {}) or {}).get(
                        "published_at", "{published_at}"
                    )
                ).strip()
                or "{published_at}",
                summary=str(
                    (runtime_conf.get("render_card_template", {}) or {}).get("summary", "{summary}")
                ).strip()
                or "{summary}",
                link_text=str(
                    (runtime_conf.get("render_card_template", {}) or {}).get("link_text", "查看全文")
                ).strip()
                or "查看全文",
            ),
        )
        if validate:
            config.validate()
        return config

    @staticmethod
    def _migrate_panel_template_keys(runtime_conf) -> bool:
        if not isinstance(runtime_conf, dict):
            return False
        feeds = runtime_conf.get("feeds", [])
        if not isinstance(feeds, list):
            return False
        changed = False
        for feed in feeds:
            if not isinstance(feed, dict):
                continue
            template_key = str(feed.get("__template_key", "") or "").strip()
            if template_key and template_key != "feed":
                continue
            source_type = str(feed.get("source_type", "rss") or "rss").strip().lower()
            feed["__template_key"] = (
                "twitter_feed" if source_type == "twitter" else "rss_feed"
            )
            changed = True
        return changed

    @staticmethod
    def _feed_source_type(item: dict) -> str:
        return str(item.get("source_type", "rss") or "rss").strip().lower() or "rss"

    @classmethod
    def _feed_max_new_items(cls, item: dict) -> int:
        default = 1 if cls._feed_source_type(item) == "twitter" else 0
        return int(item.get("max_new_items", default) or 0)

    @staticmethod
    def _normalize_collection(value) -> list[dict]:
        """兼容 AstrBot 配置面板与手工 JSON 的多种写法，统一为 list[dict]。"""
        if isinstance(value, list):
            return [item for item in value if isinstance(item, dict)]
        if isinstance(value, dict):
            # 兼容错误配置为对象映射的情况：{"id1": {...}, "id2": {...}}
            return [item for item in value.values() if isinstance(item, dict)]
        return []

    @staticmethod
    def _normalize_id_list(value) -> list[str]:
        """兼容 list 或逗号/换行分隔字符串。"""
        if isinstance(value, list):
            return [str(v).strip() for v in value if str(v).strip()]
        if isinstance(value, str):
            text = value.replace("\n", ",")
            return [part.strip() for part in text.split(",") if part.strip()]
        return []

    @staticmethod
    def _build_implicit_job_if_needed(
        feeds: list[FeedConfig],
        targets: list[TargetConfig],
        jobs: list[JobConfig],
        daily_digests: list[DailyDigestConfig],
    ) -> list[JobConfig]:
        """当仅配置了 feeds/targets 而未配置 jobs 时，自动生成一个默认任务。"""
        if jobs:
            return jobs
        if daily_digests:
            return jobs

        enabled_feeds = [feed.id for feed in feeds if feed.enabled and feed.id]
        enabled_targets = [target.id for target in targets if target.enabled and target.id]
        if not enabled_feeds or not enabled_targets:
            return jobs

        return [
            JobConfig(
                id="default",
                feed_ids=enabled_feeds,
                target_ids=enabled_targets,
                interval_seconds=300,
                batch_size=10,
                dedup_ttl_seconds=0,
                compact_mode_enabled=False,
                compact_mode_send_images=False,
                semantic_dedup_enabled=False,
                semantic_dedup_provider_id="",
                semantic_dedup_ttl_seconds=24 * 60 * 60,
                semantic_dedup_max_candidates=20,
                semantic_dedup_min_confidence=0.82,
                aggregate_enabled=False,
                aggregate_provider_id="",
                aggregate_render_mode="text",
                aggregate_include_images=True,
                aggregate_max_items=12,
                aggregate_llm_timeout_seconds=0,
                aggregate_prompt_template=DEFAULT_AGGREGATE_PROMPT,
                enabled=True,
            )
        ]

    def validate(self) -> None:
        self._validate_unique_ids("feed", [feed.id for feed in self.feeds])
        self._validate_unique_ids("target", [target.id for target in self.targets])
        self._validate_unique_ids("job", [job.id for job in self.jobs])
        self._validate_unique_ids("daily_digest", [digest.id for digest in self.daily_digests])

        feed_ids = {feed.id for feed in self.feeds}
        target_ids = {target.id for target in self.targets}

        for feed in self.feeds:
            if not feed.enabled:
                continue
            if not feed.id:
                raise ConfigValidationError("feeds.id 不能为空")
            if feed.source_type not in {"rss", "twitter"}:
                raise ConfigValidationError(
                    f"feeds[{feed.id}].source_type 必须是 rss 或 twitter"
                )
            if feed.source_type == "rss":
                if feed.feed_format not in FEED_FORMATS:
                    raise ConfigValidationError(f"feeds[{feed.id}].feed_format 非法")
                self._validate_url(feed.url, f"feeds[{feed.id}].url")
            else:
                if not feed.username:
                    raise ConfigValidationError(
                        f"feeds[{feed.id}].username 不能为空"
                    )
                if feed.url:
                    self._validate_url(feed.url, f"feeds[{feed.id}].url")
                if feed.nitter_url:
                    self._validate_url(feed.nitter_url, f"feeds[{feed.id}].nitter_url")
                for index, fallback_url in enumerate(feed.nitter_fallback_urls):
                    self._validate_url(
                        fallback_url,
                        f"feeds[{feed.id}].nitter_fallback_urls[{index}]",
                    )
                if feed.proxy_url:
                    self._validate_proxy_url(feed.proxy_url, f"feeds[{feed.id}].proxy_url")
                if feed.max_new_items < 0:
                    raise ConfigValidationError(
                        f"feeds[{feed.id}].max_new_items 必须 >= 0"
                    )
            if feed.auth_mode not in {"none", "query", "header"}:
                raise ConfigValidationError(
                    f"feeds[{feed.id}].auth_mode 非法: {feed.auth_mode}"
                )
            if feed.timeout <= 0:
                raise ConfigValidationError(f"feeds[{feed.id}].timeout 必须 > 0")

        for target in self.targets:
            if target.compact_mode not in {"inherit", "compact", "normal"}:
                raise ConfigValidationError(
                    f"targets[{target.id}].compact_mode 必须是 inherit/compact/normal"
                )
            if not target.enabled:
                continue
            if not target.id:
                raise ConfigValidationError("targets.id 不能为空")
            if not target.platform:
                raise ConfigValidationError(f"targets[{target.id}].platform 不能为空")
            if not target.unified_msg_origin:
                raise ConfigValidationError(
                    f"targets[{target.id}] 需要 unified_msg_origin 或平台会话标识"
                )

        if self.max_input_chars <= 0:
            raise ConfigValidationError("max_input_chars 必须 > 0")
        if self.llm_timeout_seconds <= 0:
            raise ConfigValidationError("llm_timeout_seconds 必须 > 0")
        if not 0 <= self.llm_retry_attempts <= 5:
            raise ConfigValidationError("llm_retry_attempts 必须在 0-5 之间")
        if self.google_translate_timeout_seconds <= 0:
            raise ConfigValidationError("google_translate_timeout_seconds 必须 > 0")
        if self.llm_proxy_mode not in {"off", "system", "custom"}:
            raise ConfigValidationError("llm_proxy_mode 必须是 off/system/custom")
        if self.google_translate_proxy_mode not in {"off", "system", "custom"}:
            raise ConfigValidationError("google_translate_proxy_mode 必须是 off/system/custom")

        if self.dedup_ttl_seconds <= 0:
            raise ConfigValidationError("dedup_ttl_seconds 必须 > 0")
        if self.startup_delay_seconds < 0:
            raise ConfigValidationError("startup_delay_seconds 必须 >= 0")
        if self.render_mode not in {"text", "image"}:
            raise ConfigValidationError("render_mode 必须是 text 或 image")
        if self.summary_max_chars <= 0:
            raise ConfigValidationError("summary_max_chars 必须 > 0")
        if self.t2i_timeout_seconds <= 0:
            raise ConfigValidationError("t2i_timeout_seconds 必须 > 0")
        if self.t2i_url and not (
            self.t2i_url.startswith("http://") or self.t2i_url.startswith("https://")
        ):
            raise ConfigValidationError("t2i_url 必须以 http:// 或 https:// 开头")
        if self.llm_enabled and not self.llm_profile:
            raise ConfigValidationError("llm_enabled=true 时 llm_profile 不能为空")
        if not self.timezone:
            raise ConfigValidationError("timezone 不能为空")

        if self.google_translate_enabled and not self.google_translate_api_key:
            logger.warning(
                "google_translate_enabled=true 但 google_translate_api_key 为空，Google 翻译将不可用"
            )

        if self.llm_proxy_mode == "custom" and not self.llm_proxy_url:
            logger.warning(
                "llm_proxy_mode=custom 但未配置 llm_proxy_url，将回退为默认 provider 网络配置"
            )

        if self.google_translate_proxy_mode == "custom" and not self.google_translate_proxy_url:
            logger.warning(
                "google_translate_proxy_mode=custom 但未配置 google_translate_proxy_url，将回退为直连"
            )

        for job in self.jobs:
            if not job.enabled:
                continue
            if not job.id:
                raise ConfigValidationError("jobs.id 不能为空")
            if not job.feed_ids:
                logger.warning("jobs[%s].feed_ids 为空，该任务不会抓取任何内容", job.id)
            if not job.target_ids:
                logger.warning("jobs[%s].target_ids 为空，该任务不会发送任何消息", job.id)
            if job.cron:
                try:
                    parse_cron(job.cron)
                except ValueError as exc:
                    raise ConfigValidationError(f"jobs[{job.id}].cron 无效：{exc}") from exc
            if not job.cron and job.interval_seconds <= 0:
                raise ConfigValidationError(
                    f"jobs[{job.id}] 必须提供 cron 或 interval_seconds"
                )
            if job.batch_size <= 0:
                raise ConfigValidationError(f"jobs[{job.id}].batch_size 必须 > 0")
            if job.dedup_ttl_seconds < 0:
                raise ConfigValidationError(
                    f"jobs[{job.id}].dedup_ttl_seconds 必须 >= 0"
                )
            if job.semantic_dedup_enabled:
                if job.semantic_dedup_ttl_seconds <= 0:
                    raise ConfigValidationError(
                        f"jobs[{job.id}].semantic_dedup_ttl_seconds 必须 > 0"
                    )
                if job.semantic_dedup_max_candidates <= 0:
                    raise ConfigValidationError(
                        f"jobs[{job.id}].semantic_dedup_max_candidates 必须 > 0"
                    )
                if not 0 < job.semantic_dedup_min_confidence <= 1:
                    raise ConfigValidationError(
                        f"jobs[{job.id}].semantic_dedup_min_confidence 必须在 0 到 1 之间"
                    )

            if job.aggregate_enabled:
                if job.aggregate_render_mode not in {"text", "image"}:
                    raise ConfigValidationError(
                        f"jobs[{job.id}].aggregate_render_mode 必须是 text 或 image"
                    )
                if job.aggregate_max_items <= 0:
                    raise ConfigValidationError(
                        f"jobs[{job.id}].aggregate_max_items 必须 > 0"
                    )
                if job.aggregate_llm_timeout_seconds < 0:
                    raise ConfigValidationError(
                        f"jobs[{job.id}].aggregate_llm_timeout_seconds 必须 >= 0"
                    )
                if not job.aggregate_prompt_template:
                    raise ConfigValidationError(
                        f"jobs[{job.id}].aggregate_prompt_template 不能为空"
                    )

            missing_feeds = [fid for fid in job.feed_ids if fid not in feed_ids]
            if missing_feeds:
                raise ConfigValidationError(
                    f"jobs[{job.id}] 引用了不存在的 feed_ids: {missing_feeds}"
                )
            missing_targets = [tid for tid in job.target_ids if tid not in target_ids]
            if missing_targets:
                raise ConfigValidationError(
                    f"jobs[{job.id}] 引用了不存在的 target_ids: {missing_targets}"
                )

        for digest in self.daily_digests:
            if not digest.enabled:
                continue
            if not digest.id:
                raise ConfigValidationError("daily_digests.id 不能为空")
            if not digest.title:
                raise ConfigValidationError(f"daily_digests[{digest.id}].title 不能为空")
            if not digest.feed_ids:
                logger.warning(
                    "daily_digests[%s].feed_ids 为空，该日报不会汇总任何内容", digest.id
                )
            if not digest.target_ids:
                logger.warning(
                    "daily_digests[%s].target_ids 为空，该日报不会发送任何消息", digest.id
                )
            self._validate_send_time(digest.send_time, f"daily_digests[{digest.id}].send_time")
            if digest.window_hours <= 0:
                raise ConfigValidationError(f"daily_digests[{digest.id}].window_hours 必须 > 0")
            if digest.max_items <= 0:
                raise ConfigValidationError(f"daily_digests[{digest.id}].max_items 必须 > 0")
            if digest.llm_timeout_seconds < 0:
                raise ConfigValidationError(
                    f"daily_digests[{digest.id}].llm_timeout_seconds 必须 >= 0"
                )
            if digest.semantic_merge_enabled:
                if digest.semantic_merge_max_candidates <= 0:
                    raise ConfigValidationError(
                        f"daily_digests[{digest.id}].semantic_merge_max_candidates 必须 > 0"
                    )
                if not 0 < digest.semantic_merge_min_confidence <= 1:
                    raise ConfigValidationError(
                        f"daily_digests[{digest.id}].semantic_merge_min_confidence 必须在 0 到 1 之间"
                    )
            if digest.render_mode not in {"text", "image"}:
                raise ConfigValidationError(
                    f"daily_digests[{digest.id}].render_mode 必须是 text 或 image"
                )
            if not digest.prompt_template:
                raise ConfigValidationError(
                    f"daily_digests[{digest.id}].prompt_template 不能为空"
                )

            missing_feeds = [fid for fid in digest.feed_ids if fid not in feed_ids]
            if missing_feeds:
                raise ConfigValidationError(
                    f"daily_digests[{digest.id}] 引用了不存在的 feed_ids: {missing_feeds}"
                )
            missing_targets = [tid for tid in digest.target_ids if tid not in target_ids]
            if missing_targets:
                raise ConfigValidationError(
                    f"daily_digests[{digest.id}] 引用了不存在的 target_ids: {missing_targets}"
                )

    @staticmethod
    def _validate_unique_ids(kind: str, ids: list[str]) -> None:
        seen: set[str] = set()
        duplicated: set[str] = set()
        for item_id in ids:
            if not item_id:
                continue
            if item_id in seen:
                duplicated.add(item_id)
            seen.add(item_id)
        if duplicated:
            dup_text = ", ".join(sorted(duplicated))
            raise ConfigValidationError(f"{kind} id 重复: {dup_text}")

    @staticmethod
    def _validate_url(url: str, field_name: str) -> None:
        parsed = urlparse(url)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ConfigValidationError(f"{field_name} 不是合法 URL: {url}")

    @staticmethod
    def _validate_proxy_url(url: str, field_name: str) -> None:
        parsed = urlparse(url)
        if parsed.scheme not in {"http", "https", "socks4", "socks5", "socks5h"} or not parsed.netloc:
            raise ConfigValidationError(f"{field_name} 不是合法代理 URL: {url}")

    @staticmethod
    def _validate_send_time(value: str, field_name: str) -> None:
        text = str(value or "").strip()
        parts = text.split(":")
        if len(parts) != 2 or not all(part.isdigit() for part in parts):
            raise ConfigValidationError(f"{field_name} 必须是 HH:MM 格式")
        hour = int(parts[0])
        minute = int(parts[1])
        if hour < 0 or hour > 23 or minute < 0 or minute > 59:
            raise ConfigValidationError(f"{field_name} 必须是合法的 HH:MM 时间")
