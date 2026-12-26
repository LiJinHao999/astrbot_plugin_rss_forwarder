import asyncio
import hashlib
import inspect
import re
import json
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from html import escape
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit, urlunsplit
from urllib.request import ProxyHandler, Request, build_opener, urlopen
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from astrbot.api import logger

from .proxy_observation import urllib_proxy_handlers

from .config import RSSConfig
from .pipeline import digest_sections_from_text
from .aggregate_card_image import AggregateCardImageRenderer
from .daily_digest_image import DailyDigestImageRenderer

_DIGEST_BULLET_INLINE_TITLE_MAX = 26

# 长图背景：主视觉固定在顶部，星野/彗尾/轨道按固定像素平铺，不随卡片高度拉伸。
_DIGEST_BG_CSS = (
    ".bg-art{position:absolute;left:0;top:0;width:100%;height:auto;display:block;pointer-events:none;z-index:0;}"
    ".bg-sky{position:absolute;left:0;top:0;width:100%;height:100%;pointer-events:none;z-index:0;}"
    ".bg-veil{position:absolute;inset:0;pointer-events:none;z-index:0;}"
    ".bg-bot{position:absolute;right:-130px;bottom:-40px;width:560px;height:420px;pointer-events:none;z-index:0;}"
    ".edge{position:absolute;top:16px;bottom:16px;width:0;border-left:1px dashed var(--rail);z-index:0;}"
    ".edge-l{left:11px;}"
    ".edge-r{right:11px;}"
)


@dataclass(slots=True)
class DispatchResult:
    success_count: int = 0
    permanent_failure_count: int = 0
    transient_failure_count: int = 0
    skipped_disabled_count: int = 0
    skipped_duplicate_count: int = 0
    success_origins: list[str] = field(default_factory=list)
    permanent_failure_origins: list[str] = field(default_factory=list)
    transient_failure_origins: list[str] = field(default_factory=list)
    skipped_disabled_origins: list[str] = field(default_factory=list)
    skipped_duplicate_origins: list[str] = field(default_factory=list)


class FeedDispatcher:
    """分发层：负责把新内容推送到目标会话/渠道。"""

    _PENDING_DISPATCH_TTL_SECONDS = 120
    _DISABLED_ORIGIN_TTL_SECONDS = 300
    _IMAGE_HASH_TIMEOUT_SECONDS = 8
    _IMAGE_HASH_MAX_BYTES = 8 * 1024 * 1024
    _INLINE_MEDIA_TIMEOUT_SECONDS = 15
    _INLINE_MEDIA_MAX_BYTES = 12 * 1024 * 1024
    _QQ_OFFICIAL = frozenset(("qq_official", "qq_official_webhook"))
    _QQ_SPLIT_MEDIA_TYPES = frozenset(("Image", "Video", "Record", "File"))

    def __init__(self, context, config: RSSConfig, storage=None, renderer=None) -> None:
        self.context = context
        self._renderer = renderer or context
        self._config = config
        self._storage = storage
        self._target_map = {
            target.id: target
            for target in config.targets
            if target.enabled and target.unified_msg_origin
        }
        self._target_compact_modes = {
            target.unified_msg_origin: str(getattr(target, "compact_mode", "inherit") or "inherit")
            .strip()
            .lower()
            for target in self._target_map.values()
        }
        self._configured_qq_origins = {
            target.unified_msg_origin for target in self._target_map.values()
            if str(target.platform or "").strip().lower() in self._QQ_OFFICIAL
        }
        self._receipt_warnings: dict[str, str] = {}
        self._job_target_origins = self._build_job_target_map(config)
        self._disabled_origins: dict[str, float] = {}
        self._daily_digest_image_renderer = DailyDigestImageRenderer()
        self._aggregate_image_renderer = AggregateCardImageRenderer()
        self._render_slots = asyncio.Semaphore(2)
        self._feed_send_images = {
            str(getattr(feed, "id", "") or "").strip(): bool(getattr(feed, "send_images", True))
            for feed in getattr(config, "feeds", [])
        }
        self._feed_send_videos = {
            str(getattr(feed, "id", "") or "").strip(): bool(getattr(feed, "send_videos", True))
            for feed in getattr(config, "feeds", [])
        }

    def _build_job_target_map(self, config: RSSConfig) -> dict[str, list[str]]:
        mapping: dict[str, list[str]] = {}
        for job in config.jobs:
            if not job.enabled:
                continue
            origins = [
                self._target_map[target_id].unified_msg_origin
                for target_id in job.target_ids
                if target_id in self._target_map
            ]
            if origins:
                mapping[job.id] = origins
        return mapping

    def _is_origin_temporarily_disabled(self, origin: str) -> bool:
        disabled_until = self._disabled_origins.get(origin)
        if not disabled_until:
            return False
        if disabled_until <= time.monotonic():
            self._disabled_origins.pop(origin, None)
            return False
        return True

    def _disable_origin_temporarily(self, origin: str) -> None:
        self._disabled_origins[origin] = time.monotonic() + self._DISABLED_ORIGIN_TTL_SECONDS

    @staticmethod
    def _scope_values(value: Any) -> list[str]:
        if isinstance(value, str):
            value = [value]
        if not isinstance(value, (list, tuple)):
            return []
        return [entry.strip() for entry in value if isinstance(entry, str) and entry.strip()]

    def _origins_for_job(self, job_id: Any) -> list[str]:
        if not isinstance(job_id, str) or not job_id.strip():
            return []
        return self._job_target_origins.get(job_id.strip(), [])

    def _restrict_to_requested_origins(
        self, payload: dict[str, Any], origins: set[str]
    ) -> list[str]:
        if "_target_origins" in payload:
            origins.intersection_update(self._scope_values(payload["_target_origins"]))
        return sorted(origins)

    def _resolve_origins(self, item: dict[str, Any]) -> list[str]:
        # Select by field presence so an empty explicit scope cannot fall back.
        if "job_id" in item:
            origins = set(self._origins_for_job(item["job_id"]))
        elif "job_ids" in item:
            origins = {
                origin
                for job_id in self._scope_values(item["job_ids"])
                for origin in self._origins_for_job(job_id)
            }
        elif "feed_id" in item:
            feed_id = item["feed_id"]
            if not isinstance(feed_id, str) or not feed_id.strip():
                return []
            feed_id = feed_id.strip()
            origins = {
                origin
                for job in self._config.jobs
                if job.enabled and feed_id in job.feed_ids
                for origin in self._origins_for_job(job.id)
            }
        elif "_target_origins" in item:
            origins = {origin for group in self._job_target_origins.values() for origin in group}
        else:
            return []

        if "target_ids" in item:
            origins.intersection_update(self._resolve_target_origins(item["target_ids"]))
        return self._restrict_to_requested_origins(item, origins)

    def _resolve_target_origins(self, target_ids: Any) -> list[str]:
        if not isinstance(target_ids, (list, tuple)):
            return []
        origins = {
            self._target_map[target_id].unified_msg_origin
            for target_id in target_ids
            if isinstance(target_id, str) and target_id in self._target_map
        }
        return sorted(origin for origin in origins if origin)

    def _format_time(self, item: dict[str, Any]) -> str:
        raw_time = (
            item.get("published")
            or item.get("published_at")
            or item.get("pub_date")
            or item.get("updated")
            or item.get("time")
            or ""
        )
        time_text = str(raw_time).strip()
        try:
            local_zone = ZoneInfo(self._config.timezone)
        except (ValueError, ZoneInfoNotFoundError):
            local_zone = timezone.utc
        if not time_text:
            return datetime.now(local_zone).strftime("%Y-%m-%d %H:%M")
        try:
            parsed = datetime.fromisoformat(time_text.replace("Z", "+00:00"))
        except ValueError:
            try:
                parsed = parsedate_to_datetime(time_text)
            except (TypeError, ValueError, OverflowError):
                return time_text
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=local_zone)
        return parsed.astimezone(local_zone).strftime("%Y-%m-%d %H:%M")

    def _truncate_summary(self, item: dict[str, Any]) -> tuple[str, bool]:
        summary = str(item.get("summary", "") or item.get("content", "")).strip()
        if not summary:
            return "", False

        max_chars = self._config.summary_max_chars
        if len(summary) <= max_chars:
            return summary, False

        truncated = summary[: max_chars - 1].rstrip()
        return f"{truncated}…", True

    def _build_render_data(self, item: dict[str, Any]) -> dict[str, str]:
        title = str(item.get("title", "")).strip() or "(无标题)"
        source = str(item.get("source", "") or item.get("feed_title", "")).strip() or "未知来源"
        published_at = self._format_time(item)
        summary, truncated = self._truncate_summary(item)
        link = str(item.get("link", "")).strip() if self._should_display_link(item) else ""

        return {
            "title": title,
            "source": source,
            "published_at": published_at,
            "summary": summary,
            "link": link,
            "truncated": "1" if truncated else "0",
        }

    @staticmethod
    def _normalize_text(value: Any) -> str:
        text = str(value or "").strip()
        return " ".join(text.split())

    def _should_display_source(self, item: dict[str, Any] | None = None) -> bool:
        return bool(getattr(self._config, "display_source", True))

    def _should_display_time(self, item: dict[str, Any] | None = None) -> bool:
        return bool(getattr(self._config, "display_time", True))

    def _should_display_link(self, item: dict[str, Any] | None = None) -> bool:
        if not bool(getattr(self._config, "display_link", True)):
            return False
        if item and str(item.get("source_type", "") or "").strip().lower() == "twitter":
            return bool(item.get("send_link", True))
        return True

    @staticmethod
    def _is_compact_item(item: dict[str, Any] | None = None) -> bool:
        return bool(item and item.get("compact_mode_enabled", False))

    @staticmethod
    def _should_send_compact_images(item: dict[str, Any] | None = None) -> bool:
        return bool(item and item.get("compact_mode_send_images", False))

    def _item_for_origin(self, item: dict[str, Any], origin: str) -> dict[str, Any]:
        target_item = dict(item)
        compact_mode = self._target_compact_modes.get(origin, "inherit")
        if compact_mode == "compact":
            target_item["compact_mode_enabled"] = True
        elif compact_mode == "normal":
            target_item["compact_mode_enabled"] = False
        else:
            target_item["compact_mode_enabled"] = self._is_compact_item(item)
        return target_item

    @staticmethod
    def _normalize_url(url: str) -> str:
        text = str(url or "").strip()
        if not text:
            return ""
        parsed = urlsplit(text)
        if not any((parsed.scheme, parsed.netloc, parsed.path, parsed.query, parsed.fragment)):
            return text
        return urlunsplit(
            (
                parsed.scheme.lower(),
                parsed.netloc.lower(),
                parsed.path,
                parsed.query,
                "",
            )
        )

    async def _build_dispatch_fingerprint(self, item: dict[str, Any], origin: str, hashes=None) -> str:
        hashes = {} if hashes is None else hashes
        source_title = item.get("_source_title", "")
        source_summary = item.get("_source_summary", "")
        title = self._normalize_text(source_title or item.get("title", ""))
        summary = self._normalize_text(source_summary or item.get("summary", "") or item.get("content", ""))
        payload = {
            "origin": str(origin or "").strip(),
            "guid": self._normalize_text(item.get("guid", "") or item.get("id", "")),
            "link": self._normalize_url(str(item.get("link", "") or "")),
            "title": title,
            "published_at": self._normalize_text(item.get("published_at", "") or item.get("published", "")),
            "summary_sha256": (
                hashlib.sha256(summary.encode("utf-8")).hexdigest() if summary else ""
            ),
            "render_mode": str(self._config.render_mode or "text").strip(),
            "compact_mode": bool(item.get("compact_mode_enabled", False)),
            "compact_mode_send_images": bool(item.get("compact_mode_send_images", False)),
        }
        image_paths = self._item_image_paths(item)
        if image_paths:
            local_hashes = []
            for image_path in image_paths:
                key = ("file", image_path)
                if key not in hashes:
                    hashes[key] = await self._hash_local_file(image_path)
                image_digest = hashes[key]
                if image_digest:
                    local_hashes.append(image_digest)
            if local_hashes:
                payload["image_file_sha256"] = local_hashes
        has_local_image_hash = bool(payload.get("image_file_sha256"))
        image_urls = [] if has_local_image_hash else self._item_image_urls(item)
        image_url = image_urls[0] if image_urls else ""
        if image_url:
            key = ("url", image_url)
            if key not in hashes:
                hashes[key] = await self._hash_image_bytes(image_url)
            image_digest = hashes[key]
            if image_digest:
                payload["image_sha256"] = image_digest
            else:
                payload["image_url"] = self._normalize_url(image_url)
        if image_urls:
            payload["image_urls"] = [self._normalize_url(url) for url in image_urls]
        video_paths = self._item_video_paths(item)
        if video_paths:
            payload["video_paths"] = [hashlib.sha256(path.encode("utf-8")).hexdigest() for path in video_paths]
        video_urls = [] if video_paths else self._item_video_urls(item)
        if video_urls:
            payload["video_urls"] = [self._normalize_url(url) for url in video_urls]
        encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False)
        return hashlib.sha256(encoded.encode("utf-8")).hexdigest()

    async def _build_daily_digest_fingerprint(self, digest: dict[str, Any], origin: str) -> str:
        content = self._normalize_text(digest.get("content", ""))
        payload = {
            "origin": str(origin or "").strip(),
            "digest_id": self._normalize_text(digest.get("id", "")),
            "title": self._normalize_text(digest.get("title", "")),
            "window_start": self._normalize_text(digest.get("window_start_text", "")),
            "window_end": self._normalize_text(digest.get("window_end_text", "")),
            "item_count": int(digest.get("item_count", 0) or 0),
            "content_sha256": hashlib.sha256(content.encode("utf-8")).hexdigest() if content else "",
            "render_mode": str(digest.get("render_mode", "text") or "text").strip(),
        }
        encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False)
        return hashlib.sha256(encoded.encode("utf-8")).hexdigest()

    async def _hash_image_bytes(self, image_url: str) -> str:
        normalized = self._normalize_url(image_url)
        if not normalized:
            return ""

        try:
            return await asyncio.to_thread(self._hash_image_bytes_sync, normalized)
        except (HTTPError, URLError, OSError, ValueError):
            return ""

    async def _hash_local_file(self, path: str) -> str:
        try:
            return await asyncio.to_thread(self._hash_local_file_sync, path)
        except (OSError, ValueError):
            return ""

    async def _prepare_inline_media_for_send(self, item: dict[str, Any]) -> dict[str, Any]:
        if self._item_image_paths(item) or not self._should_send_item_images(item):
            return item
        image_urls = self._item_image_urls(item)
        if not image_urls:
            return item

        cached_paths: list[str] = []
        for image_url in image_urls:
            cached_path = await self._cache_remote_image_for_send(image_url, item)
            if cached_path:
                cached_paths.append(cached_path)

        if not cached_paths:
            return item

        prepared = dict(item)
        prepared["image_paths"] = cached_paths
        return prepared

    async def _cache_remote_image_for_send(self, image_url: str, item: dict[str, Any]) -> str:
        cache_dir = self._source_media_cache_dir()
        if cache_dir is None:
            return ""
        try:
            return await asyncio.to_thread(
                self._cache_remote_image_for_send_sync,
                image_url,
                item,
                cache_dir,
            )
        except Exception as exc:
            logger.warning("cache source image failed url=%s: %s", self._normalize_url(image_url), exc)
            return ""

    def _source_media_cache_dir(self) -> Path | None:
        plugin_cache_dir = getattr(self._storage, "plugin_cache_dir", None)
        if not callable(plugin_cache_dir):
            return None
        try:
            return Path(plugin_cache_dir()) / "source_media"
        except Exception:
            return None

    def _cache_remote_image_for_send_sync(
        self,
        image_url: str,
        item: dict[str, Any],
        cache_dir: Path,
    ) -> str:
        normalized = self._normalize_url(image_url)
        if not normalized:
            return ""

        cache_dir.mkdir(parents=True, exist_ok=True)
        cache_key = hashlib.sha256(normalized.encode("utf-8")).hexdigest()
        jpeg_path = cache_dir / f"{cache_key}.jpg"
        if jpeg_path.exists() and jpeg_path.stat().st_size > 0:
            return str(jpeg_path)

        body, content_type = self._download_image_bytes(normalized, item)
        if not body:
            return ""

        if self._save_image_as_jpeg(body, jpeg_path):
            return str(jpeg_path)

        raw_path = cache_dir / f"{cache_key}{self._guess_image_extension(content_type, normalized)}"
        tmp_path = raw_path.with_suffix(f"{raw_path.suffix}.tmp")
        tmp_path.write_bytes(body)
        tmp_path.replace(raw_path)
        return str(raw_path)

    def _download_image_bytes(self, image_url: str, item: dict[str, Any]) -> tuple[bytes, str]:
        headers = {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/124.0 Safari/537.36"
            ),
            "Accept": "image/avif,image/webp,image/apng,image/svg+xml,image/*,*/*;q=0.8",
        }
        link = str(item.get("link", "") or "").strip()
        if link:
            headers["Referer"] = link
        request = Request(image_url, headers=headers)
        proxy_url = str(item.get("proxy_url", "") or "").strip()
        opener = (
            build_opener(
                ProxyHandler({"http": proxy_url, "https": proxy_url}),
                *urllib_proxy_handlers(self.context),
            )
            if proxy_url
            else build_opener()
        )
        with opener.open(request, timeout=self._INLINE_MEDIA_TIMEOUT_SECONDS) as response:  # noqa: S310
            body = response.read(self._INLINE_MEDIA_MAX_BYTES + 1)
            if len(body) > self._INLINE_MEDIA_MAX_BYTES:
                raise ValueError("source image too large")
            content_type = str(response.headers.get("Content-Type", "") or "").strip().lower()
            return body, content_type

    @staticmethod
    def _save_image_as_jpeg(body: bytes, output_path: Path) -> bool:
        try:
            from io import BytesIO

            from PIL import Image, ImageOps
        except Exception:
            return False

        try:
            with Image.open(BytesIO(body)) as image:
                image = ImageOps.exif_transpose(image)
                image.thumbnail((2000, 2000))
                if image.mode in {"RGBA", "LA"} or (
                    image.mode == "P" and "transparency" in image.info
                ):
                    alpha_source = image.convert("RGBA")
                    background = Image.new("RGB", alpha_source.size, (255, 255, 255))
                    background.paste(alpha_source, mask=alpha_source.getchannel("A"))
                    image = background
                else:
                    image = image.convert("RGB")
                tmp_path = output_path.with_suffix(".jpg.tmp")
                image.save(tmp_path, format="JPEG", quality=88, optimize=True)
                tmp_path.replace(output_path)
                return True
        except Exception:
            return False

    @staticmethod
    def _guess_image_extension(content_type: str, image_url: str) -> str:
        if "png" in content_type:
            return ".png"
        if "webp" in content_type:
            return ".webp"
        if "gif" in content_type:
            return ".gif"
        if "jpeg" in content_type or "jpg" in content_type:
            return ".jpg"
        path_suffix = Path(urlsplit(image_url).path).suffix.lower()
        if path_suffix in {".jpg", ".jpeg", ".png", ".gif", ".webp"}:
            return path_suffix
        return ".img"

    def _hash_local_file_sync(self, path: str) -> str:
        digest = hashlib.sha256()
        total = 0
        with open(path, "rb") as fp:
            while True:
                chunk = fp.read(65536)
                if not chunk:
                    break
                total += len(chunk)
                if total > self._IMAGE_HASH_MAX_BYTES:
                    raise ValueError("local_image_too_large_for_hash")
                digest.update(chunk)
        if total <= 0:
            return ""
        return digest.hexdigest()

    def _hash_image_bytes_sync(self, image_url: str) -> str:
        request = Request(
            image_url,
            headers={"User-Agent": "AstrBotRSSForwarder/0.5.0"},
        )
        digest = hashlib.sha256()
        total = 0
        with urlopen(request, timeout=self._IMAGE_HASH_TIMEOUT_SECONDS) as response:
            while True:
                chunk = response.read(65536)
                if not chunk:
                    break
                total += len(chunk)
                if total > self._IMAGE_HASH_MAX_BYTES:
                    raise ValueError("image_too_large_for_hash")
                digest.update(chunk)
        if total <= 0:
            return ""
        return digest.hexdigest()

    async def _claim_for_origin(self, fingerprint: str, origin: str, result: DispatchResult) -> bool:
        status_func = getattr(self._storage, "claim_dispatch_status", None)
        legacy_func = getattr(self._storage, "claim_dispatch", None)
        try:
            if callable(status_func):
                status = await status_func(fingerprint, ttl_seconds=self._PENDING_DISPATCH_TTL_SECONDS)
            elif callable(legacy_func):
                status = "claimed" if await legacy_func(
                    fingerprint, ttl_seconds=self._PENDING_DISPATCH_TTL_SECONDS,
                ) else "sent"
            else:
                return True
        except Exception as exc:
            logger.warning("claim dispatch fingerprint failed: %s", exc)
            status = "pending"
        if status == "claimed":
            return True
        if status == "sent":
            result.skipped_duplicate_count += 1
            result.skipped_duplicate_origins.append(origin)
        else:
            result.transient_failure_count += 1
            result.transient_failure_origins.append(origin)
        return False

    async def _confirm_dispatch(self, fingerprint: str) -> None:
        confirm = getattr(self._storage, "confirm_dispatch", None)
        if not callable(confirm):
            return
        try:
            await confirm(
                fingerprint,
                ttl_seconds=max(int(getattr(self._config, "dedup_ttl_seconds", 0) or 0), 1),
            )
        except Exception as exc:
            logger.warning("confirm dispatch fingerprint failed: %s", exc)

    async def _release_dispatch(self, fingerprint: str) -> None:
        release = getattr(self._storage, "release_dispatch", None)
        if not callable(release):
            return
        try:
            await release(fingerprint)
        except Exception as exc:
            logger.warning("release dispatch fingerprint failed: %s", exc)

    @staticmethod
    def _safe_format(template: str, values: dict[str, str]) -> str:
        try:
            return template.format(**values)
        except Exception:
            return template

    @staticmethod
    def _resolve_messagechain_cls():
        """优先使用 core MessageChain，避免 API re-export 差异。"""
        try:
            from astrbot.core.message.message_event_result import MessageChain

            return MessageChain
        except Exception:
            from astrbot.api.message_components import MessageChain

            return MessageChain

    @staticmethod
    def _resolve_plain_cls():
        try:
            from astrbot.api.message_components import Plain

            return Plain
        except Exception:
            from astrbot.core.message.message_components import Plain

            return Plain

    @staticmethod
    def _resolve_image_cls():
        try:
            from astrbot.api.message_components import Image

            return Image
        except Exception:
            from astrbot.core.message.components import Image

            return Image

    @staticmethod
    def _resolve_video_cls():
        try:
            from astrbot.api.message_components import Video

            return Video
        except Exception:
            from astrbot.core.message.components import Video

            return Video

    def _create_message_chain(
        self,
        text_lines: list[str],
        link_line: str | None = None,
        image_url: str | None = None,
        image_urls: list[str] | None = None,
        video_urls: list[str] | None = None,
        image_paths: list[str] | None = None,
        video_paths: list[str] | None = None,
    ):
        MessageChain = self._resolve_messagechain_cls()
        Plain = self._resolve_plain_cls()

        lines = [line for line in text_lines if line]
        if link_line:
            lines.append(link_line)
        plain_text = "\n".join(lines)

        components: list[Any] = [Plain(plain_text)]

        local_image_added = False
        for image_path in self._dedupe_urls(image_paths or []):
            try:
                Image = self._resolve_image_cls()
                components.append(Image.fromFileSystem(image_path))
                local_image_added = True
            except Exception as exc:
                logger.warning("build local image component failed, fallback to url if any: %s", exc)

        normalized_image_urls = self._dedupe_urls(
            []
            if local_image_added
            else list(image_urls or []) + ([image_url] if image_url else [])
        )
        for current_image_url in normalized_image_urls:
            try:
                Image = self._resolve_image_cls()
                components.append(Image.fromURL(current_image_url))
            except Exception as exc:
                logger.warning("build image component failed, keep text only: %s", exc)

        local_video_added = False
        for video_path in self._dedupe_urls(video_paths or []):
            try:
                Video = self._resolve_video_cls()
                components.append(Video.fromFileSystem(video_path))
                local_video_added = True
            except Exception as exc:
                logger.warning("build local video component failed, fallback to url if any: %s", exc)

        for video_url in self._dedupe_urls([] if local_video_added else video_urls or []):
            try:
                Video = self._resolve_video_cls()
                components.append(Video.fromURL(video_url))
            except Exception as exc:
                logger.warning("build video component failed, fallback to link: %s", exc)
                components.append(Plain(f"视频：{video_url}"))

        try:
            return MessageChain(chain=components)
        except TypeError:
            chain = MessageChain()
            if hasattr(chain, "message"):
                return chain.message(plain_text)
            if hasattr(chain, "chain"):
                chain.chain = components
                return chain
            raise

    def _build_text_message_chain(self, item: dict[str, Any], *, include_media: bool = True):
        data = self._build_render_data(item)
        if self._is_compact_item(item):
            if not include_media or not self._should_send_compact_images(item):
                return self._create_message_chain([data["title"]])
            return self._create_message_chain(
                [data["title"]],
                image_urls=self._item_image_urls(item),
                image_paths=self._item_image_paths(item),
            )

        template = self._config.render_card_template

        title = self._safe_format(template.title, data)
        source = self._safe_format(template.source, data)
        published_at = self._safe_format(template.published_at, data)
        summary = self._safe_format(template.summary, data)
        link_text = self._safe_format(template.link_text, data)
        link = data["link"]
        image_url = str(item.get("image_url", "") or "").strip()
        image_urls = self._item_image_urls(item) if include_media else []
        video_urls = self._item_video_urls(item) if include_media else []
        image_paths = self._item_image_paths(item) if include_media else []
        video_paths = self._item_video_paths(item) if include_media else []

        text_lines = [
            line
            for line in [
                title,
                f"来源：{source}" if source and self._should_display_source(item) else "",
                f"时间：{published_at}" if published_at and self._should_display_time(item) else "",
                summary,
            ]
            if line
        ]

        try:
            link_line = ""
            if link:
                link_line = f"{link_text}: {link}" if data["truncated"] == "1" else link
            return self._create_message_chain(
                text_lines,
                link_line or None,
                image_url if include_media and self._should_send_item_images(item) else None,
                image_urls=image_urls,
                video_urls=video_urls,
                image_paths=image_paths,
                video_paths=video_paths,
            )
        except Exception as exc:  # pragma: no cover - 依赖运行环境
            logger.error("build text MessageChain failed: %s", exc)
            raise

    def _build_card_html(self, item: dict[str, Any]) -> str:
        data = self._build_render_data(item)
        template = self._config.render_card_template
        title = escape(self._safe_format(template.title, data))
        source = escape(self._safe_format(template.source, data))
        published_at = escape(self._safe_format(template.published_at, data))

        masthead_source = source if (source and self._should_display_source(item)) else "RSS BRIEF"
        masthead_date = published_at if (published_at and self._should_display_time(item)) else ""
        base_style = (
            "*{box-sizing:border-box;margin:0;padding:0;}"
            "body{background:#ede8dc;padding:18px;font-family:'Songti SC','Noto Serif CJK SC','Source Han Serif SC',Georgia,'Times New Roman',serif;color:#1b1917;}"
            ".paper{background:#faf6ee;border:1px solid #d5ccb8;max-width:520px;margin:0 auto;padding:20px 22px 18px;"
            "box-shadow:0 4px 18px rgba(40,30,15,.12);position:relative;}"
            ".masthead{display:flex;justify-content:space-between;align-items:baseline;border-bottom:2px solid #1b1917;padding-bottom:6px;margin-bottom:3px;}"
            ".brand{font-size:12px;font-weight:700;letter-spacing:.14em;text-transform:uppercase;color:#1b1917;}"
            ".edition{font-size:11px;color:#6c6252;letter-spacing:.06em;}"
            ".double-rule{border-top:1px solid #1b1917;margin-bottom:14px;}"
            ".headline{font-size:24px;font-weight:800;line-height:1.32;color:#141210;margin-bottom:12px;letter-spacing:.01em;}"
            ".body-wrap::after{content:'';display:block;clear:both;}"
            ".rail{float:right;width:138px;margin:2px 0 10px 14px;padding:10px 10px 10px 12px;border-left:1px solid #cbbda2;background:#f2ece0;}"
            ".rail-label{font-size:10px;font-weight:700;letter-spacing:.12em;text-transform:uppercase;color:#8a7f6d;margin-bottom:4px;}"
            ".rail-val{font-size:12px;line-height:1.45;color:#2c2720;margin-bottom:8px;word-break:break-word;}"
            ".rail-val:last-child{margin-bottom:0;}"
            ".summary{font-size:15px;line-height:1.78;color:#292524;white-space:pre-wrap;text-align:justify;}"
            ".footer{border-top:1px solid #d5ccb8;margin-top:16px;padding-top:10px;display:flex;justify-content:space-between;align-items:center;font-size:11px;color:#6c6252;}"
            ".link{color:#7c2d12;text-decoration:none;font-weight:700;border-bottom:1px solid #c2a089;padding-bottom:1px;word-break:break-all;}"
        )
        masthead_html = (
            f"<div class='masthead'><span class='brand'>{masthead_source}</span>"
            f"<span class='edition'>{masthead_date}</span></div>"
            "<div class='double-rule'></div>"
        )

        if self._is_compact_item(item):
            return (
                f"<html><head><meta charset='utf-8' /><style>{base_style}</style></head><body>"
                f"<div class='paper'>{masthead_html}<div class='headline'>{title}</div></div></body></html>"
            )

        summary = escape(self._safe_format(template.summary, data))
        link = escape(data["link"])
        link_text = escape(self._safe_format(template.link_text, data) or "查看全文")

        rail_items = []
        if source and self._should_display_source(item):
            rail_items.append(f"<div class='rail-label'>来源</div><div class='rail-val'>{source}</div>")
        if published_at and self._should_display_time(item):
            rail_items.append(f"<div class='rail-label'>时间</div><div class='rail-val'>{published_at}</div>")
        rail_html = f"<div class='rail'>{''.join(rail_items)}</div>" if rail_items else ""

        footer_html = ""
        if link and self._should_display_link(item):
            footer_html = (
                f"<div class='footer'><span>RSS 简报</span>"
                f"<a class='link' href='{link}'>{link_text}</a></div>"
            )

        return (
            f"<html><head><meta charset='utf-8' /><style>{base_style}</style></head><body>"
            f"<div class='paper'>{masthead_html}"
            f"<div class='headline'>{title}</div>"
            f"<div class='body-wrap'>{rail_html}<div class='summary'>{summary}</div></div>"
            f"{footer_html}</div></body></html>"
        )

    async def _build_image_payload(self, item: dict[str, Any], rendered=None) -> tuple[Any, bool]:
        html = self._build_card_html(item)

        try:
            if rendered is not None and html in rendered:
                image_result = rendered[html]
            else:
                image_result = await self.html_render(html)
                if rendered is not None:
                    rendered[html] = image_result
            # 卡片渲染成功时，主 payload 不包含 RSS 原图。
            return self._as_image_result_if_possible(item, image_result), False
        except Exception as exc:  # pragma: no cover - 依赖运行环境
            logger.warning("image render failed, fallback to text mode: %s", exc)
            chain = self._build_text_message_chain(item)
            # 文本链路已包含 image_url，避免后续重复追加原图。
            return self._as_chain_result_if_possible(item, chain), True

    def _build_daily_digest_text_chain(self, digest: dict[str, Any]):
        title = str(digest.get("title", "")).strip() or "RSS 日报"
        window_start = str(digest.get("window_start_text", "")).strip()
        window_end = str(digest.get("window_end_text", "")).strip()
        item_count = int(digest.get("item_count", 0) or 0)
        content = str(digest.get("content", "")).strip()
        links = list(digest.get("links", []) or [])

        lines = [title]
        if window_start and window_end:
            lines.append(f"统计区间：{window_start} - {window_end}")
        lines.append(f"条目数：{item_count}")
        sections = [s for s in list(digest.get("sections", []) or []) if isinstance(s, dict)]
        if sections:
            grouped: dict[str, list[str]] = {}
            for section in sections:
                category = str(section.get("category", "") or "").strip() or "今日要点"
                heading = str(section.get("title", "") or "").strip()
                summary = str(section.get("summary", "") or "").strip()
                entry = f"{heading} — {summary}" if heading and summary else (heading or summary)
                if entry:
                    grouped.setdefault(category, []).append(entry)
            for category, entries in grouped.items():
                lines.extend(["", f"◆ {category}"])
                lines.extend(f"• {entry}" for entry in entries)
        elif content:
            lines.extend(["", content])
        if links:
            lines.append("")
            lines.append("链接：")
            for index, item in enumerate(links, start=1):
                link = str((item or {}).get("link", "")).strip()
                if not link:
                    continue
                source = str((item or {}).get("source", "")).strip()
                label = f"{index}. [{source}] {link}" if source else f"{index}. {link}"
                lines.append(label)
        return self._create_message_chain(lines)

    async def _render_file(self, renderer, digest):
        await self._render_slots.acquire()
        task = asyncio.create_task(asyncio.to_thread(renderer, digest))
        def finished(done):
            self._render_slots.release()
            if not done.cancelled():
                done.exception()
        task.add_done_callback(finished)
        return await asyncio.shield(task)

    async def _build_daily_digest_image_payload(self, digest: dict[str, Any]):
        if str(getattr(self._config, "t2i_url", "") or "").strip():
            try:
                html = self._build_digest_newspaper_html(digest)
                image_result = await self.html_render(html)
                return self._as_image_result_if_possible(digest, image_result)
            except Exception as exc:
                logger.warning("daily digest t2i render failed, fallback to local Pillow: %s", exc)
        image_path = await self._render_file(self._render_daily_digest_image_file, digest)
        chain = self._build_local_image_only_chain(image_path)
        return self._as_chain_result_if_possible(digest, chain)

    def _render_daily_digest_image_file(self, digest: dict[str, Any]) -> str:
        output_dir = self._daily_digest_image_output_dir()
        return self._daily_digest_image_renderer.render(digest, output_dir)

    def _daily_digest_image_output_dir(self) -> Path:
        plugin_cache_dir = getattr(self._storage, "plugin_cache_dir", None)
        if callable(plugin_cache_dir):
            try:
                return Path(plugin_cache_dir()) / "daily_digest_images"
            except Exception:
                pass
        return Path("data") / "plugin_data" / "astrbot_plugin_rss_forwarder" / "daily_digest_images"

    def _build_image_only_chain(self, image_url: str):
        MessageChain = self._resolve_messagechain_cls()
        Image = self._resolve_image_cls()

        try:
            return MessageChain(chain=[Image.fromURL(image_url)])
        except TypeError:
            chain = MessageChain()
            if hasattr(chain, "chain"):
                chain.chain = [Image.fromURL(image_url)]
                return chain
            raise

    def _build_local_image_only_chain(self, image_path: str):
        MessageChain = self._resolve_messagechain_cls()
        Image = self._resolve_image_cls()

        try:
            return MessageChain(chain=[Image.fromFileSystem(image_path)])
        except TypeError:
            chain = MessageChain()
            if hasattr(chain, "chain"):
                chain.chain = [Image.fromFileSystem(image_path)]
                return chain
            raise

    def _build_video_only_chain(self, video_url: str):
        MessageChain = self._resolve_messagechain_cls()
        Plain = self._resolve_plain_cls()

        try:
            Video = self._resolve_video_cls()
            component = Video.fromURL(video_url)
        except Exception as exc:
            logger.warning("build video component failed, fallback to link: %s", exc)
            component = Plain(f"视频：{video_url}")

        try:
            return MessageChain(chain=[component])
        except TypeError:
            chain = MessageChain()
            if hasattr(chain, "chain"):
                chain.chain = [component]
                return chain
            raise

    def _build_local_video_only_chain(self, video_path: str):
        MessageChain = self._resolve_messagechain_cls()
        Plain = self._resolve_plain_cls()

        try:
            Video = self._resolve_video_cls()
            component = Video.fromFileSystem(video_path)
        except Exception as exc:
            logger.warning("build local video component failed, fallback to text: %s", exc)
            component = Plain(f"视频文件：{video_path}")

        try:
            return MessageChain(chain=[component])
        except TypeError:
            chain = MessageChain()
            if hasattr(chain, "chain"):
                chain.chain = [component]
                return chain
            raise

    def _build_source_media_payloads(self, item: dict[str, Any]) -> list[Any]:
        payloads = self._build_source_image_payloads(item)
        video_paths = self._item_video_paths(item)
        local_video_added = False
        for video_path in video_paths:
            try:
                video_chain = self._build_local_video_only_chain(video_path)
                payloads.append(self._as_chain_result_if_possible(item, video_chain))
                local_video_added = True
            except Exception as exc:
                logger.warning("build local source video payload failed: %s", exc)
        for video_url in ([] if local_video_added else self._item_video_urls(item)):
            try:
                video_chain = self._build_video_only_chain(video_url)
                payloads.append(self._as_chain_result_if_possible(item, video_chain))
            except Exception as exc:
                logger.warning("build source video payload failed: %s", exc)
        return payloads

    def _build_source_image_payloads(self, item: dict[str, Any]) -> list[Any]:
        payloads: list[Any] = []
        image_paths = self._item_image_paths(item)
        local_image_added = False
        for image_path in image_paths:
            try:
                image_chain = self._build_local_image_only_chain(image_path)
                payloads.append(self._as_chain_result_if_possible(item, image_chain))
                local_image_added = True
            except Exception as exc:
                logger.warning("build local source image payload failed: %s", exc)
        for image_url in ([] if local_image_added else self._item_image_urls(item)):
            try:
                image_chain = self._build_image_only_chain(image_url)
                payloads.append(self._as_chain_result_if_possible(item, image_chain))
            except Exception as exc:
                logger.warning("build source image payload failed: %s", exc)
        return payloads

    def _item_image_urls(self, item: dict[str, Any]) -> list[str]:
        if not self._should_send_item_images(item):
            return []
        image_urls: list[str] = []
        urls = item.get("image_urls", [])
        if isinstance(urls, list):
            image_urls.extend(str(url).strip() for url in urls if str(url).strip())
        image_url = str(item.get("image_url", "") or "").strip()
        if image_url:
            image_urls.append(image_url)
        return self._dedupe_urls(image_urls)

    def _item_image_paths(self, item: dict[str, Any]) -> list[str]:
        if not self._should_send_item_images(item):
            return []
        paths = item.get("image_paths", [])
        if not isinstance(paths, list):
            return []
        return self._dedupe_urls([str(path).strip() for path in paths if str(path).strip()])

    def _item_video_urls(self, item: dict[str, Any]) -> list[str]:
        if not self._should_send_item_videos(item):
            return []
        urls = item.get("video_urls", [])
        if not isinstance(urls, list):
            return []
        return self._dedupe_urls([str(url).strip() for url in urls if str(url).strip()])

    def _item_video_paths(self, item: dict[str, Any]) -> list[str]:
        if not self._should_send_item_videos(item):
            return []
        paths = item.get("video_paths", [])
        if not isinstance(paths, list):
            return []
        return self._dedupe_urls([str(path).strip() for path in paths if str(path).strip()])

    def _should_send_item_images(self, item: dict[str, Any]) -> bool:
        return self._item_media_enabled(item, "send_images", self._feed_send_images)

    def _should_send_item_videos(self, item: dict[str, Any]) -> bool:
        return self._item_media_enabled(item, "send_videos", self._feed_send_videos)

    @staticmethod
    def _item_media_enabled(item: dict[str, Any], key: str, feed_flags: dict[str, bool]) -> bool:
        if key in item:
            return bool(item.get(key))
        feed_id = str(item.get("feed_id", "") or "").strip()
        if feed_id and feed_id in feed_flags:
            return bool(feed_flags[feed_id])
        return True

    @staticmethod
    def _dedupe_urls(urls: list[str]) -> list[str]:
        seen: set[str] = set()
        result: list[str] = []
        for url in urls:
            text = str(url or "").strip()
            if not text or text in seen:
                continue
            seen.add(text)
            result.append(text)
        return result

    async def html_render(self, html: str):
        custom_t2i_url = str(getattr(self._config, "t2i_url", "") or "").strip()
        if custom_t2i_url:
            return await self._render_with_custom_t2i(html, custom_t2i_url)

        render_func = getattr(self._renderer, "html_render", None)
        if not callable(render_func) and self._renderer is not self.context:
            render_func = getattr(self.context, "html_render", None)
        if callable(render_func):
            try:
                return await self._call_html_render(render_func, html)
            except Exception:
                if await self._refresh_html_render_endpoints(render_func):
                    return await self._call_html_render(render_func, html)
                raise
        raise RuntimeError("context.html_render is not available")

    async def _render_with_custom_t2i(self, html: str, t2i_url: str) -> str:
        endpoint = t2i_url.rstrip("/")
        if endpoint.endswith("/text2img/generate"):
            base_url = endpoint.rsplit("/text2img/generate", 1)[0]
        elif endpoint.endswith("/text2img"):
            base_url = endpoint.rsplit("/text2img", 1)[0]
            endpoint = f"{endpoint}/generate"
        else:
            base_url = endpoint
            endpoint = f"{endpoint}/text2img/generate"

        timeout_seconds = max(1, int(getattr(self._config, "t2i_timeout_seconds", 30) or 30))
        payload = {
            "tmpl": html,
            "data": {},
            "json": True,
            "options": {
                "full_page": True,
                "type": "png",
                "scale": "device",
                "device_scale_factor_level": "high",
            },
        }
        import aiohttp

        timeout = aiohttp.ClientTimeout(total=timeout_seconds)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(endpoint, json=payload) as resp:
                resp.raise_for_status()
                content_type = str(resp.headers.get("Content-Type", "")).lower()
                if "application/json" in content_type:
                    body = await resp.json()
                    image_id = (
                        (body.get("data") or {}).get("id")
                        if isinstance(body, dict) and isinstance(body.get("data"), dict)
                        else None
                    )
                    if image_id:
                        clean_id = str(image_id).lstrip("/")
                        if clean_id.startswith("data/"):
                            return f"{base_url}/text2img/{clean_id}"
                        return f"{base_url}/text2img/data/{clean_id}"
                    url = body.get("url") if isinstance(body, dict) else None
                    if url:
                        return str(url)
                    raise RuntimeError(f"unexpected custom t2i JSON response: {body}")

                image_bytes = await resp.read()
                if not image_bytes:
                    raise RuntimeError("custom t2i returned empty image body")
                import tempfile

                with tempfile.NamedTemporaryFile(prefix="rss_t2i_", suffix=".png", delete=False) as tmp:
                    tmp.write(image_bytes)
                    return tmp.name

    async def _call_html_render(self, render_func, html: str):
        if self._html_render_accepts_data_arg(render_func):
            return await render_func(html, {})
        return await render_func(html)

    @staticmethod
    async def _refresh_html_render_endpoints(render_func) -> bool:
        func = getattr(render_func, "__func__", render_func)
        func_globals = getattr(func, "__globals__", None)
        if not isinstance(func_globals, dict):
            return False

        html_renderer = func_globals.get("html_renderer")
        network_strategy = getattr(html_renderer, "network_strategy", None)
        refresh_func = getattr(network_strategy, "get_official_endpoints", None)
        if not callable(refresh_func):
            return False

        try:
            await refresh_func()
        except Exception as exc:  # pragma: no cover - 依赖 AstrBot 运行环境
            logger.warning("refresh t2i endpoints failed: %s", exc)
            return False
        return True

    @staticmethod
    def _html_render_accepts_data_arg(render_func) -> bool:
        try:
            signature = inspect.signature(render_func)
        except (TypeError, ValueError):
            return True
        positional_params = [
            param
            for param in signature.parameters.values()
            if param.kind
            in {
                inspect.Parameter.POSITIONAL_ONLY,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                inspect.Parameter.VAR_POSITIONAL,
            }
        ]
        if any(param.kind == inspect.Parameter.VAR_POSITIONAL for param in positional_params):
            return True
        return len(positional_params) >= 2

    @staticmethod
    def _as_chain_result_if_possible(item: dict[str, Any], message_chain):
        event = item.get("event")
        if event and hasattr(event, "chain_result"):
            try:
                return event.chain_result(message_chain)
            except Exception as exc:
                logger.warning("event.chain_result failed, fallback to message_chain: %s", exc)
        return message_chain

    def _as_image_result_if_possible(self, item: dict[str, Any], image_result):
        event = item.get("event")
        if event and hasattr(event, "image_result"):
            try:
                return event.image_result(image_result)
            except Exception as exc:
                logger.warning("event.image_result failed, fallback to image_result: %s", exc)
        if isinstance(image_result, str) and image_result.strip():
            try:
                return self._build_image_only_chain(image_result.strip())
            except Exception as exc:
                logger.warning("build rendered image chain failed, fallback to image_result: %s", exc)
        return image_result

    @staticmethod
    def _ensure_send_message_success(send_result: Any, unified_msg_origin: str) -> None:
        if send_result is False:
            raise RuntimeError(f"context.send_message returned False origin={unified_msg_origin}")

    def requires_proactive_receipt(self, origin: str) -> bool:
        get_platform = getattr(self.context, "get_platform_inst", None)
        if callable(get_platform):
            platform = get_platform(origin.partition(":")[0])
            if platform is not None:
                return platform.meta().name in self._QQ_OFFICIAL
        return origin in self._configured_qq_origins

    def _defer_receipt(self, origin: str, result: DispatchResult, reason: str) -> None:
        if self._receipt_warnings.get(origin) != reason:
            logger.warning("postpone QQ official delivery origin=%s reason=%s", origin, reason)
            self._receipt_warnings[origin] = reason
        result.transient_failure_count += 1
        result.transient_failure_origins.append(origin)

    def _has_receipt_support(self, origin: str, result: DispatchResult) -> bool:
        probe = getattr(self.context, "supports_proactive_send_receipt", None)
        if callable(probe) and probe(origin) is True:
            return True
        self._defer_receipt(origin, result, "receipt_unavailable")
        return False

    def _can_confirm_payload(self, origin: str, result: DispatchResult, payload: Any, *, extra: bool = False) -> bool:
        chain = getattr(payload, "chain", None)
        if (
            extra or not isinstance(chain, list) or not chain
            or sum(getattr(part, "type", None) in self._QQ_SPLIT_MEDIA_TYPES for part in chain) > 1
        ):
            self._defer_receipt(origin, result, "requires_segment_receipts")
            return False
        self._receipt_warnings.pop(origin, None)
        return True

    async def _send_primary(self, origin: str, payload: Any, require_receipt: bool) -> None:
        send_result = await self.context.send_message(origin, payload)
        self._ensure_send_message_success(send_result, origin)
        if require_receipt and send_result is not True:
            raise RuntimeError(f"QQ official send missing explicit receipt origin={origin}")

    @staticmethod
    def _payload_debug_label(payload: Any) -> str:
        chain = getattr(payload, "chain", None)
        if isinstance(chain, list):
            component_names = ",".join(type(component).__name__ for component in chain[:4])
            if len(chain) > 4:
                component_names += ",..."
            return f"{type(payload).__name__}[{component_names}]"
        return type(payload).__name__

    async def dispatch(self, item: dict) -> DispatchResult:
        origins = self._resolve_origins(item)
        if not origins:
            logger.warning("skip dispatch: no available targets for item=%s", item)
            return DispatchResult()

        result = DispatchResult()
        prepared_media = None
        hashes = {}
        rendered = {}
        for unified_msg_origin in origins:
            if self._is_origin_temporarily_disabled(unified_msg_origin):
                result.skipped_disabled_count += 1
                result.skipped_disabled_origins.append(unified_msg_origin)
                continue
            require_receipt = self.requires_proactive_receipt(unified_msg_origin)
            if require_receipt and not self._has_receipt_support(unified_msg_origin, result):
                continue
            target_item = self._item_for_origin(item, unified_msg_origin)
            if self._is_compact_item(target_item):
                target_item["send_videos"] = False
                if not self._should_send_compact_images(target_item):
                    target_item["send_images"] = False
            if self._should_send_item_images(target_item):
                if prepared_media is None:
                    prepared_media = await self._prepare_inline_media_for_send(target_item)
                if "image_paths" in prepared_media:
                    target_item["image_paths"] = prepared_media["image_paths"]
            extra_payloads: list[Any] = []
            if self._config.render_mode == "image":
                try:
                    payload, source_image_already_included = await self._build_image_payload(target_item, rendered)
                except Exception as exc:
                    result.transient_failure_count += 1
                    result.transient_failure_origins.append(unified_msg_origin)
                    logger.error(
                        "build image payload failed origin=%s item=%s: %s",
                        unified_msg_origin,
                        str(item.get("guid", "") or item.get("title", "")).strip(),
                        exc,
                    )
                    continue
                if not source_image_already_included:
                    if self._is_compact_item(target_item):
                        if self._should_send_compact_images(target_item):
                            extra_payloads.extend(self._build_source_image_payloads(target_item))
                    else:
                        extra_payloads.extend(self._build_source_media_payloads(target_item))
            else:
                try:
                    chain = self._build_text_message_chain(target_item, include_media=True)
                    payload = self._as_chain_result_if_possible(target_item, chain)
                except Exception:
                    result.transient_failure_count += 1
                    result.transient_failure_origins.append(unified_msg_origin)
                    continue

            if require_receipt and not self._can_confirm_payload(
                unified_msg_origin, result, payload, extra=bool(extra_payloads),
            ):
                continue
            fingerprint = await self._build_dispatch_fingerprint(target_item, unified_msg_origin, hashes)
            if not await self._claim_for_origin(fingerprint, unified_msg_origin, result):
                continue
            try:
                await self._send_primary(unified_msg_origin, payload, require_receipt)
                result.success_count += 1
                result.success_origins.append(unified_msg_origin)
                await self._confirm_dispatch(fingerprint)
                for extra_payload in extra_payloads:
                    try:
                        extra_send_result = await self.context.send_message(unified_msg_origin, extra_payload)
                        self._ensure_send_message_success(extra_send_result, unified_msg_origin)
                    except Exception as exc:
                        logger.warning(
                            "extra source media send failed origin=%s: %s",
                            unified_msg_origin,
                            exc,
                        )
            except Exception as exc:
                await self._release_dispatch(fingerprint)
                if self._is_permanent_target_error(exc):
                    self._disable_origin_temporarily(unified_msg_origin)
                    result.permanent_failure_count += 1
                    result.permanent_failure_origins.append(unified_msg_origin)
                    logger.error(
                        "主动消息发送失败 origin=%s: %s。已将该 target 短时间暂停重试。",
                        unified_msg_origin,
                        exc or "unknown error",
                    )
                    continue
                result.transient_failure_count += 1
                result.transient_failure_origins.append(unified_msg_origin)
                logger.error(
                    "主动消息发送失败 origin=%s: %s。若当前平台不支持主动消息，请在支持的会话渠道配置 target。",
                    unified_msg_origin,
                    exc,
                )
        return result


    async def _build_aggregate_digest_fingerprint(self, digest: dict[str, Any], origin: str) -> str:
        content = self._normalize_text(digest.get("content", ""))
        section_text = json.dumps(digest.get("sections", []) or [], ensure_ascii=False, sort_keys=True)
        payload = {
            "origin": self._normalize_text(origin),
            "aggregate_id": self._normalize_text(digest.get("id", "")),
            "job_id": self._normalize_text(digest.get("job_id", "")),
            "title": self._normalize_text(digest.get("title", "")),
            "item_count": int(digest.get("item_count", 0) or 0),
            "content_sha256": hashlib.sha256(content.encode("utf-8")).hexdigest() if content else "",
            "sections_sha256": hashlib.sha256(section_text.encode("utf-8")).hexdigest() if section_text else "",
            "render_mode": str(digest.get("render_mode", "text") or "text").strip(),
        }
        encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True)
        return hashlib.sha256(encoded.encode("utf-8")).hexdigest()

    def _resolve_aggregate_origins(self, digest: dict[str, Any]) -> list[str]:
        if "target_ids" in digest:
            origins = set(self._resolve_target_origins(digest["target_ids"]))
            if "job_id" in digest:
                origins.intersection_update(self._origins_for_job(digest["job_id"]))
        elif "job_id" in digest and "_target_origins" in digest:
            origins = set(self._origins_for_job(digest["job_id"]))
        else:
            return []
        return self._restrict_to_requested_origins(digest, origins)

    def _build_aggregate_digest_text_chain(self, digest: dict[str, Any]):
        title = str(digest.get("title", "") or "").strip() or "RSS 聚合"
        content = str(digest.get("content", "") or "").strip()
        links = list(digest.get("links", []) or [])
        lines = [title]
        if content:
            lines.extend(["", content])
        if links:
            lines.append("")
            for link in links[:5]:
                if not isinstance(link, dict):
                    continue
                source = str(link.get("source", "") or "来源").strip()
                url = str(link.get("link", "") or "").strip()
                if url:
                    lines.append(f"{source}: {url}")
        return self._create_message_chain(lines)

    async def _build_aggregate_digest_image_payload(self, digest: dict[str, Any]):
        if str(getattr(self._config, "t2i_url", "") or "").strip():
            try:
                html = self._build_digest_newspaper_html(digest)
                image_result = await self.html_render(html)
                return self._as_image_result_if_possible(digest, image_result)
            except Exception as exc:
                logger.warning("aggregate digest t2i render failed, fallback to local Pillow: %s", exc)
        prepared = await self._prepare_aggregate_digest_images(digest)
        image_path = await self._render_file(self._render_aggregate_digest_image_file, prepared)
        chain = self._build_local_image_only_chain(image_path)
        return self._as_chain_result_if_possible(prepared, chain)

    @staticmethod
    def _clean_digest_summary(title: str, raw: str) -> str:
        text = str(raw or "").strip()
        if not text:
            return ""
        text = re.sub(r"来源\s*[↗→]?\s*查看完整速递\s*[↗→]?", "", text)
        text = re.sub(r"查看完整速递\s*[↗→]?", "", text)
        text = re.sub(r"\s+", " ", text).strip()
        if title and text.startswith(title):
            text = text[len(title):].strip(" ·-—:：")
        if title:
            text = text.replace(title, "", 1).strip()
        return text

    def _digest_background_scaffold(self, *, is_morning: bool, hero: str) -> str:
        if is_morning:
            star = "#0369a1"
            star_soft = "#6366f1"
            streak = "#0ea5e9"
            orbit = "#0284c7"
            planet_fill = "#7dd3fc"
            planet_edge = "#0284c7"
            star_op = ".45"
            streak_op = ".26"
            veil = (
                "radial-gradient(circle at 86% 4%,rgba(14,165,233,.13) 0%,transparent 40%),"
                "radial-gradient(circle at 10% 96%,rgba(99,102,241,.10) 0%,transparent 38%),"
                "radial-gradient(circle at 90% 52%,rgba(56,189,248,.08) 0%,transparent 34%),"
                "radial-gradient(circle at 12% 30%,rgba(129,140,248,.07) 0%,transparent 32%)"
            )
        else:
            star = "#ffffff"
            star_soft = "#fda4af"
            streak = "#fb7185"
            orbit = "#fb7185"
            planet_fill = "#fda4af"
            planet_edge = "#fb7185"
            star_op = ".62"
            streak_op = ".34"
            veil = (
                "radial-gradient(circle at 86% 6%,rgba(251,113,133,.17) 0%,rgba(251,113,133,0) 38%),"
                "radial-gradient(circle at 12% 24%,rgba(129,140,248,.11) 0%,rgba(129,140,248,0) 36%),"
                "radial-gradient(circle at 8% 92%,rgba(251,113,133,.10) 0%,rgba(251,113,133,0) 34%),"
                "radial-gradient(circle at 84% 58%,rgba(56,189,248,.07) 0%,rgba(56,189,248,0) 32%)"
            )
        stars = (
            f"<g fill='{star}' fill-opacity='{star_op}'>"
            "<circle cx='18' cy='26' r='1.1'/><circle cx='62' cy='14' r='.8'/>"
            "<circle cx='104' cy='38' r='1.4'/><circle cx='148' cy='20' r='.9'/>"
            "<circle cx='196' cy='44' r='1.2'/><circle cx='228' cy='16' r='.7'/>"
            "<circle cx='34' cy='74' r='.9'/><circle cx='86' cy='92' r='1.3'/>"
            "<circle cx='132' cy='68' r='.8'/><circle cx='176' cy='110' r='1.1'/>"
            "<circle cx='214' cy='86' r='.9'/><circle cx='12' cy='132' r='1.2'/>"
            "<circle cx='58' cy='158' r='.8'/><circle cx='108' cy='140' r='1'/>"
            "<circle cx='154' cy='176' r='1.3'/><circle cx='202' cy='150' r='.9'/>"
            "<circle cx='232' cy='196' r='.8'/><circle cx='26' cy='204' r='1'/>"
            "<circle cx='74' cy='222' r='.9'/><circle cx='126' cy='206' r='1.2'/>"
            "<circle cx='170' cy='228' r='.8'/><circle cx='218' cy='232' r='1.1'/>"
            "<circle cx='96' cy='16' r='.7'/><circle cx='44' cy='116' r='.7'/>"
            "<path d='M180,58 l1.3,3.2 l3.2,1.3 l-3.2,1.3 l-1.3,3.2 l-1.3,-3.2 l-3.2,-1.3 l3.2,-1.3 z'"
            " fill-opacity='.55'/>"
            "</g>"
            f"<g fill='{star_soft}' fill-opacity='.5'>"
            "<circle cx='140' cy='118' r='1.6'/><circle cx='206' cy='30' r='1.4'/>"
            "<circle cx='30' cy='168' r='1.5'/><circle cx='118' cy='236' r='1.3'/>"
            "<circle cx='236' cy='120' r='1.2'/>"
            "<path d='M66,196 l1.1,2.7 l2.7,1.1 l-2.7,1.1 l-1.1,2.7 l-1.1,-2.7 l-2.7,-1.1 l2.7,-1.1 z'/>"
            "</g>"
        )
        return (
            "<svg class='bg-sky' xmlns='http://www.w3.org/2000/svg' width='100%' height='100%'>"
            "<defs>"
            "<pattern id='dg-stars' width='240' height='240' patternUnits='userSpaceOnUse'>"
            f"{stars}"
            "</pattern>"
            "<linearGradient id='dg-streak' x1='0%' y1='0%' x2='100%' y2='0%'>"
            f"<stop offset='0%' stop-color='{streak}' stop-opacity='0'/>"
            f"<stop offset='100%' stop-color='{streak}' stop-opacity='{streak_op}'/>"
            "</linearGradient>"
            "<pattern id='dg-streaks' width='620' height='780' patternUnits='userSpaceOnUse'>"
            "<path d='M30,262 L172,196 L172,202 Z' fill='url(#dg-streak)'/>"
            "<path d='M352,676 L486,612 L486,617 Z' fill='url(#dg-streak)'/>"
            "<path d='M150,58 L268,12 L268,16 Z' fill='url(#dg-streak)'/>"
            f"<g fill='{streak}' fill-opacity='{streak_op}'>"
            "<circle cx='172' cy='199' r='2.2'/><circle cx='486' cy='614' r='1.8'/>"
            "<circle cx='268' cy='14' r='1.6'/></g>"
            "</pattern>"
            "<pattern id='dg-orbits' width='600' height='900' patternUnits='userSpaceOnUse'>"
            f"<circle cx='620' cy='120' r='260' fill='none' stroke='{orbit}' stroke-opacity='.10'"
            " stroke-width='1' stroke-dasharray='4 9'/>"
            f"<circle cx='620' cy='120' r='190' fill='none' stroke='{orbit}' stroke-opacity='.07'"
            " stroke-width='1'/>"
            f"<circle cx='-40' cy='640' r='230' fill='none' stroke='{orbit}' stroke-opacity='.09'"
            " stroke-width='1' stroke-dasharray='3 8'/>"
            f"<circle cx='-40' cy='640' r='150' fill='none' stroke='{orbit}' stroke-opacity='.06'"
            " stroke-width='1'/>"
            "</pattern>"
            "</defs>"
            "<rect width='100%' height='100%' fill='url(#dg-orbits)'/>"
            "<rect width='100%' height='100%' fill='url(#dg-stars)'/>"
            "<rect width='100%' height='100%' fill='url(#dg-streaks)'/>"
            "</svg>"
            f"<div class='bg-veil' style='background:{veil};'></div>"
            f"{hero}"
            "<svg class='bg-bot' xmlns='http://www.w3.org/2000/svg' viewBox='0 0 560 420'>"
            "<defs><radialGradient id='dg-planet' cx='34%' cy='30%' r='72%'>"
            f"<stop offset='0%' stop-color='{planet_fill}' stop-opacity='.38'/>"
            f"<stop offset='58%' stop-color='{planet_fill}' stop-opacity='.13'/>"
            f"<stop offset='100%' stop-color='{planet_edge}' stop-opacity='.05'/>"
            "</radialGradient></defs>"
            "<circle cx='500' cy='400' r='190' fill='url(#dg-planet)'/>"
            f"<ellipse cx='500' cy='400' rx='236' ry='48' transform='rotate(-14 500 400)' fill='none'"
            f" stroke='{planet_edge}' stroke-opacity='.22' stroke-width='1.2'/>"
            f"<ellipse cx='500' cy='400' rx='276' ry='58' transform='rotate(-14 500 400)' fill='none'"
            f" stroke='{planet_edge}' stroke-opacity='.10' stroke-width='1' stroke-dasharray='4 7'/>"
            f"<g transform='translate(258,236) rotate(-16)' stroke='{planet_edge}' stroke-opacity='.42'"
            " fill='none' stroke-width='1'>"
            f"<rect x='-16' y='-4' width='11' height='8' fill='{planet_fill}' fill-opacity='.22'/>"
            f"<rect x='5' y='-4' width='11' height='8' fill='{planet_fill}' fill-opacity='.22'/>"
            f"<rect x='-4' y='-4.5' width='8' height='9' rx='2' fill='{planet_fill}' fill-opacity='.3'/>"
            "<line x1='-5' y1='0' x2='-4' y2='0'/><line x1='4' y1='0' x2='5' y2='0'/>"
            "</g>"
            "</svg>"
            "<div class='edge edge-l'></div><div class='edge edge-r'></div>"
        )

    def _build_digest_newspaper_html(self, digest: dict[str, Any]) -> str:
        if not digest.get("sections") and isinstance(digest.get("content"), str):
            raw_content_text = digest["content"].strip()
            if raw_content_text.startswith("```"):
                lines = raw_content_text.splitlines()
                if len(lines) >= 3 and lines[-1].strip().startswith("```"):
                    raw_content_text = "\n".join(lines[1:-1]).strip()
            if raw_content_text.startswith("{") and raw_content_text.endswith("}"):
                try:
                    import json as _json

                    parsed_content = _json.loads(raw_content_text)
                    if isinstance(parsed_content, dict) and any(
                        k in parsed_content for k in ("sections", "perks", "quote", "brand", "subtitle")
                    ):
                        merged = dict(digest)
                        for k in ("brand", "title", "subtitle", "quote", "perks", "sections"):
                            if parsed_content.get(k) and not merged.get(k):
                                merged[k] = parsed_content[k]
                        digest = merged
                except Exception:
                    pass
        raw_title = str(digest.get("title", "") or "").strip()
        window_end = str(digest.get("window_end_text", "") or "").strip()
        date_label = window_end.split(" ")[0] if window_end else ""
        explicit_theme = str(digest.get("theme", "") or "").strip().lower()
        if explicit_theme in {"morning", "light"}:
            is_morning = True
        elif explicit_theme in {"evening", "dark", "rose"}:
            is_morning = False
        elif "早报" in raw_title:
            is_morning = True
        elif "晚报" in raw_title:
            is_morning = False
        else:
            hour = 8
            if " " in window_end and ":" in window_end:
                try:
                    hour = int(window_end.split(" ", 1)[1].split(":", 1)[0])
                except ValueError:
                    hour = 8
            is_morning = hour < 14

        item_count = int(digest.get("item_count", 0) or 0)
        brand = escape(str(digest.get("brand", "") or "☄️ 哈雷卫星简报").strip())
        title = escape(raw_title or ("12小时AI生态早报" if is_morning else "12小时AI生态晚报"))
        subtitle = str(digest.get("subtitle", "") or "").strip()
        if not subtitle and item_count:
            subtitle = f"共 {item_count} 条动态"
        subtitle = escape(subtitle)
        quote = escape(str(digest.get("quote", "") or "").strip())
        perks = [str(x).strip() for x in list(digest.get("perks", []) or digest.get("tldr", []) or []) if str(x).strip()]

        sections = [s for s in list(digest.get("sections", []) or []) if isinstance(s, dict)]
        if not sections:
            sections = digest_sections_from_text(str(digest.get("content", "") or ""))
        links = [l for l in list(digest.get("links", []) or []) if isinstance(l, dict)]
        sources = []
        for s in sections:
            src = str(s.get("source", "") or "").strip()
            if src and src not in sources:
                sources.append(src)
        for l in links:
            src = str(l.get("source", "") or "").strip()
            if src and src not in sources:
                sources.append(src)

        grouped: dict[str, list[dict[str, Any]]] = {}
        order: list[str] = []
        for sec in sections:
            cat = str(sec.get("category", "") or "其他动态").strip()
            if cat not in grouped:
                grouped[cat] = []
                order.append(cat)
            grouped[cat].append(sec)

        if is_morning:
            bg_svg = (
                "<svg class='bg-art' viewBox='0 0 600 960' preserveAspectRatio='xMidYMin slice' xmlns='http://www.w3.org/2000/svg'>"
                "<defs>"
                "<linearGradient id='m-tail-1' x1='0%' y1='100%' x2='100%' y2='0%'>"
                "<stop offset='0%' stop-color='#38bdf8' stop-opacity='0'/>"
                "<stop offset='50%' stop-color='#0ea5e9' stop-opacity='0.34'/>"
                "<stop offset='100%' stop-color='#0284c7' stop-opacity='0.92'/></linearGradient>"
                "<linearGradient id='m-tail-2' x1='0%' y1='100%' x2='100%' y2='0%'>"
                "<stop offset='0%' stop-color='#818cf8' stop-opacity='0'/>"
                "<stop offset='100%' stop-color='#6366f1' stop-opacity='0.48'/></linearGradient>"
                "<linearGradient id='m-arc' x1='0%' y1='0%' x2='100%' y2='100%'>"
                "<stop offset='0%' stop-color='#0ea5e9' stop-opacity='0.18'/>"
                "<stop offset='100%' stop-color='#6366f1' stop-opacity='0.06'/></linearGradient>"
                "<radialGradient id='m-glow' cx='50%' cy='50%' r='50%'>"
                "<stop offset='0%' stop-color='#0ea5e9' stop-opacity='0.42'/>"
                "<stop offset='60%' stop-color='#38bdf8' stop-opacity='0.12'/>"
                "<stop offset='100%' stop-color='#0ea5e9' stop-opacity='0'/></radialGradient>"
                "<radialGradient id='m-planet' cx='35%' cy='35%' r='65%'>"
                "<stop offset='0%' stop-color='#e0f2fe' stop-opacity='0.75'/>"
                "<stop offset='60%' stop-color='#bae6fd' stop-opacity='0.35'/>"
                "<stop offset='100%' stop-color='#7dd3fc' stop-opacity='0.15'/></radialGradient>"
                "</defs>"
                "<ellipse cx='510' cy='58' rx='190' ry='78' transform='rotate(-18 510 58)' fill='none' stroke='#0284c7' stroke-opacity='0.11' stroke-width='1' stroke-dasharray='5 7'/>"
                "<ellipse cx='510' cy='58' rx='150' ry='62' transform='rotate(-18 510 58)' fill='none' stroke='#6366f1' stroke-opacity='0.13' stroke-width='1'/>"
                "<circle cx='510' cy='58' r='112' fill='none' stroke='#64748b' stroke-opacity='0.10' stroke-width='1'/>"
                "<circle cx='510' cy='58' r='70' fill='none' stroke='#0ea5e9' stroke-opacity='0.18' stroke-width='1'/>"
                "<circle cx='510' cy='58' r='34' fill='none' stroke='#6366f1' stroke-opacity='0.22' stroke-width='1' stroke-dasharray='2 3'/>"
                "<path d='M250,158 Q400,106 526,46' fill='none' stroke='url(#m-tail-1)' stroke-width='3.8' stroke-linecap='round'/>"
                "<path d='M315,146 Q425,102 526,46' fill='none' stroke='url(#m-tail-2)' stroke-width='1.7' stroke-linecap='round'/>"
                "<path d='M365,164 Q455,120 526,46' fill='none' stroke='url(#m-tail-2)' stroke-width='1.0' stroke-linecap='round' opacity='0.65'/>"
                "<circle cx='526' cy='46' r='26' fill='url(#m-glow)'/><circle cx='526' cy='46' r='5.2' fill='#0284c7'/><circle cx='526' cy='46' r='2.3' fill='#f0f9ff'/>"
                "<path d='M18,295 Q68,268 112,248' fill='none' stroke='url(#m-tail-1)' stroke-width='1.4' stroke-linecap='round' opacity='0.55'/>"
                "<circle cx='112' cy='248' r='2' fill='#0ea5e9' fill-opacity='0.7'/>"
                "<circle cx='34' cy='885' r='64' fill='url(#m-planet)' opacity='0.55'/>"
                "<ellipse cx='34' cy='885' rx='98' ry='22' transform='rotate(-16 34 885)' fill='none' stroke='#0284c7' stroke-opacity='0.14' stroke-width='1.2'/>"
                "<g stroke='#0284c7' stroke-opacity='0.12' stroke-width='0.9' fill='none'>"
                "<path d='M448,380 L512,420 L558,392 L542,472 L488,495 Z'/><path d='M512,420 L488,495'/>"
                "<path d='M42,540 L92,585 L68,648 L128,622'/></g>"
                "<g fill='#0284c7' fill-opacity='0.35'>"
                "<circle cx='448' cy='380' r='2'/><circle cx='512' cy='420' r='2.5'/><circle cx='558' cy='392' r='1.8'/>"
                "<circle cx='542' cy='472' r='2.2'/><circle cx='488' cy='495' r='1.8'/><circle cx='42' cy='540' r='2'/>"
                "<circle cx='92' cy='585' r='2.2'/><circle cx='68' cy='648' r='1.7'/><circle cx='128' cy='622' r='1.9'/></g>"
                "<g transform='translate(546,162) rotate(-28)' opacity='0.32' stroke='#0284c7' fill='none' stroke-width='1.2'>"
                "<rect x='-18' y='-4' width='12' height='8' fill='#bae6fd' fill-opacity='0.5'/>"
                "<rect x='6' y='-4' width='12' height='8' fill='#bae6fd' fill-opacity='0.5'/>"
                "<rect x='-4' y='-5' width='8' height='10' rx='1' fill='#0284c7' fill-opacity='0.4'/>"
                "<line x1='-6' y1='0' x2='-4' y2='0'/><line x1='4' y1='0' x2='6' y2='0'/></g>"
                "<circle cx='590' cy='920' r='160' fill='none' stroke='url(#m-arc)' stroke-width='1.2' stroke-dasharray='4 6'/>"
                "<circle cx='590' cy='920' r='110' fill='none' stroke='#6366f1' stroke-opacity='0.09' stroke-width='1'/>"
                "<path d='M436,18 l2,4.6 l4.6,2 l-4.6,2 l-2,4.6 l-2,-4.6 l-4.6,-2 l4.6,-2 z' fill='#0284c7' fill-opacity='0.48'/>"
                "<path d='M564,122 l1.5,3.5 l3.5,1.5 l-3.5,1.5 l-1.5,3.5 l-1.5,-3.5 l-3.5,-1.5 l3.5,-1.5 z' fill='#6366f1' fill-opacity='0.42'/>"
                "<path d='M36,148 l1.4,3.2 l3.2,1.4 l-3.2,1.4 l-1.4,3.2 l-1.4,-3.2 l-3.2,-1.4 l3.2,-1.4 z' fill='#0ea5e9' fill-opacity='0.38'/>"
                "<path d='M552,690 l1.8,4 l4,1.8 l-4,1.8 l-1.8,4 l-1.8,-4 l-4,-1.8 l4,-1.8 z' fill='#0284c7' fill-opacity='0.36'/>"
                "<path d='M26,760 l1.4,3.2 l3.2,1.4 l-3.2,1.4 l-1.4,3.2 l-1.4,-3.2 l-3.2,-1.4 l3.2,-1.4 z' fill='#6366f1' fill-opacity='0.32'/>"
                "<circle cx='448' cy='26' r='2' fill='#0ea5e9' fill-opacity='0.6'/>"
                "<circle cx='562' cy='98' r='2.4' fill='#6366f1' fill-opacity='0.45'/>"
                "<circle cx='402' cy='62' r='1.6' fill='#38bdf8' fill-opacity='0.65'/>"
                "<circle cx='468' cy='102' r='3' fill='none' stroke='#0284c7' stroke-opacity='0.35' stroke-width='1'/>"
                "<circle cx='520' cy='760' r='1.8' fill='#0ea5e9' fill-opacity='0.45'/>"
                "<circle cx='480' cy='812' r='2.2' fill='#6366f1' fill-opacity='0.35'/>"
                "</svg>"
            )
            style = (
                _DIGEST_BG_CSS
                + "*{box-sizing:border-box;margin:0;padding:0;}"
                "body{background:#e6eef8;padding:18px 12px;font-family:'PingFang SC','Noto Sans CJK SC','Microsoft YaHei',sans-serif;color:#1e293b;}"
                ".card{max-width:600px;margin:0 auto;padding:24px 26px 20px;position:relative;overflow:hidden;border-radius:16px;"
                "background:linear-gradient(180deg,#fbfdff 0%,#f4f9ff 58%,#eaf3fd 100%);"
                "border:1px solid #d5e2f0;box-shadow:0 12px 34px rgba(15,45,89,.09);--rail:rgba(2,132,199,.14);}"
                ".inner{position:relative;z-index:1;}"
                ".top-pill{display:inline-flex;align-items:center;gap:6px;font-family:Consolas,monospace;font-size:10px;font-weight:700;"
                "color:#0369a1;background:#e0f2fe;border:1px solid #bae6fd;padding:3px 10px;border-radius:99px;margin-bottom:10px;letter-spacing:.08em;}"
                ".masthead{display:flex;justify-content:space-between;align-items:center;padding-bottom:10px;border-bottom:1.5px solid #cbd5e1;margin-bottom:14px;}"
                ".brand{font-size:21px;font-weight:900;color:#0f2942;letter-spacing:.02em;}"
                ".date{font-family:Consolas,monospace;font-size:11px;color:#3730a3;font-weight:700;background:#eef2ff;border:1px solid #c7d2fe;padding:3px 10px;border-radius:99px;}"
                ".headline{font-size:31px;font-weight:900;color:#0f172a;line-height:1.18;margin-bottom:8px;letter-spacing:-.01em;}"
                ".subtitle{font-size:13.5px;color:#475569;font-weight:500;margin-bottom:16px;}"
                ".flow{border-top:1px solid #dce6f2;padding-top:16px;}"
                ".flow::after{content:'';display:block;clear:both;}"
                ".rail{float:right;width:194px;margin:0 0 14px 16px;}"
                ".tldr-box{background:linear-gradient(180deg,#f0f7ff 0%,#ffffff 100%);border:1px solid #bae6fd;border-top:3px solid #0284c7;"
                "border-radius:12px;padding:12px;margin-bottom:12px;box-shadow:0 4px 14px rgba(2,132,199,.07);}"
                ".tldr-title{font-size:12px;font-weight:800;color:#0369a1;letter-spacing:.03em;margin-bottom:8px;}"
                ".tldr-list{list-style:none;}"
                ".tldr-list li{font-size:11.3px;line-height:1.54;color:#334155;padding-left:11px;position:relative;margin-bottom:6px;}"
                ".tldr-list li:last-child{margin-bottom:0;}"
                ".tldr-list li::before{content:'✦';position:absolute;left:0;color:#0ea5e9;font-size:9px;top:2px;}"
                ".quote-box{background:linear-gradient(135deg,#eef6ff 0%,#f5f3ff 100%);color:#1e3a5f;border:1px solid #c7d9f0;"
                "border-left:3px solid #38bdf8;border-radius:12px;padding:13px;font-size:12.5px;font-weight:700;line-height:1.56;"
                "box-shadow:0 4px 12px rgba(14,165,233,.06);}"
                ".sec-block{margin-bottom:15px;}"
                ".sec-head{font-size:15px;font-weight:900;color:#0f2942;padding-bottom:4px;border-bottom:1.5px solid #dce6f2;margin-bottom:8px;overflow:hidden;}"
                ".sec-head::before{content:'◆ ';color:#0284c7;font-size:12px;}"
                ".bullet-list{list-style:none;}"
                ".bullet-list li{font-size:12.7px;line-height:1.65;color:#334155;padding-left:13px;position:relative;margin-bottom:7px;}"
                ".bullet-list li::before{content:'';position:absolute;left:0;top:7px;width:5px;height:5px;border-radius:50%;background:#0284c7;}"
                ".bullet-list li strong{color:#0f172a;font-weight:800;}"
                ".bullet-list li .bullet-body{display:block;margin-top:2px;}"
                ".footer{clear:both;border-top:1px solid #dce6f2;margin-top:16px;padding-top:10px;display:flex;justify-content:space-between;font-size:10.5px;color:#64748b;}"
                ".footer-dot{font-family:Consolas,monospace;font-weight:800;color:#0369a1;}"
                ".empty{font-size:13px;line-height:1.7;color:#64748b;}"
            )
            pill_text = "☀ MORNING ORBIT · 08:30"
            date_badge = f"{escape(date_label)} · 早报" if date_label else "早报"
        else:
            bg_svg = (
                "<svg class='bg-art' viewBox='0 0 600 960' preserveAspectRatio='xMidYMin slice' xmlns='http://www.w3.org/2000/svg'>"
                "<defs>"
                "<linearGradient id='e-tail-1' x1='0%' y1='100%' x2='100%' y2='0%'>"
                "<stop offset='0%' stop-color='#fb7185' stop-opacity='0'/>"
                "<stop offset='52%' stop-color='#fb7185' stop-opacity='0.52'/>"
                "<stop offset='100%' stop-color='#fff1f2' stop-opacity='0.96'/></linearGradient>"
                "<linearGradient id='e-tail-2' x1='0%' y1='100%' x2='100%' y2='0%'>"
                "<stop offset='0%' stop-color='#818cf8' stop-opacity='0'/>"
                "<stop offset='100%' stop-color='#fda4af' stop-opacity='0.68'/></linearGradient>"
                "<radialGradient id='e-glow' cx='50%' cy='50%' r='50%'>"
                "<stop offset='0%' stop-color='#fff1f2' stop-opacity='0.65'/>"
                "<stop offset='55%' stop-color='#fb7185' stop-opacity='0.24'/>"
                "<stop offset='100%' stop-color='#fb7185' stop-opacity='0'/></radialGradient>"
                "<radialGradient id='e-planet' cx='35%' cy='35%' r='65%'>"
                "<stop offset='0%' stop-color='#fda4af' stop-opacity='0.28'/>"
                "<stop offset='55%' stop-color='#4c1d4b' stop-opacity='0.22'/>"
                "<stop offset='100%' stop-color='#0b1326' stop-opacity='0.05'/></radialGradient>"
                "</defs>"
                "<ellipse cx='510' cy='58' rx='190' ry='78' transform='rotate(-18 510 58)' fill='none' stroke='#fda4af' stroke-opacity='0.14' stroke-width='1' stroke-dasharray='5 7'/>"
                "<ellipse cx='510' cy='58' rx='150' ry='62' transform='rotate(-18 510 58)' fill='none' stroke='#fda4af' stroke-opacity='0.20' stroke-width='1'/>"
                "<circle cx='510' cy='58' r='112' fill='none' stroke='#cbd5e1' stroke-opacity='0.10' stroke-width='1'/>"
                "<circle cx='510' cy='58' r='70' fill='none' stroke='#fb7185' stroke-opacity='0.28' stroke-width='1'/>"
                "<circle cx='510' cy='58' r='34' fill='none' stroke='#fda4af' stroke-opacity='0.30' stroke-width='1' stroke-dasharray='2 3'/>"
                "<path d='M250,158 Q400,106 526,46' fill='none' stroke='url(#e-tail-1)' stroke-width='3.8' stroke-linecap='round'/>"
                "<path d='M315,146 Q425,102 526,46' fill='none' stroke='url(#e-tail-2)' stroke-width='1.7' stroke-linecap='round'/>"
                "<path d='M365,164 Q455,120 526,46' fill='none' stroke='url(#e-tail-2)' stroke-width='1.0' stroke-linecap='round' opacity='0.65'/>"
                "<circle cx='526' cy='46' r='30' fill='url(#e-glow)'/><circle cx='526' cy='46' r='4.8' fill='#fff1f2'/>"
                "<path d='M16,300 Q66,272 114,250' fill='none' stroke='url(#e-tail-1)' stroke-width='1.5' stroke-linecap='round' opacity='0.58'/>"
                "<circle cx='114' cy='250' r='2.1' fill='#fff1f2' fill-opacity='0.85'/>"
                "<circle cx='34' cy='885' r='64' fill='url(#e-planet)'/>"
                "<ellipse cx='34' cy='885' rx='98' ry='22' transform='rotate(-16 34 885)' fill='none' stroke='#fda4af' stroke-opacity='0.20' stroke-width='1.2'/>"
                "<g stroke='#fda4af' stroke-opacity='0.15' stroke-width='0.9' fill='none'>"
                "<path d='M448,380 L512,420 L558,392 L542,472 L488,495 Z'/><path d='M512,420 L488,495'/>"
                "<path d='M42,540 L92,585 L68,648 L128,622'/></g>"
                "<g fill='#fff1f2' fill-opacity='0.65'>"
                "<circle cx='448' cy='380' r='1.9'/><circle cx='512' cy='420' r='2.4'/><circle cx='558' cy='392' r='1.7'/>"
                "<circle cx='542' cy='472' r='2.1'/><circle cx='488' cy='495' r='1.7'/><circle cx='42' cy='540' r='1.9'/>"
                "<circle cx='92' cy='585' r='2.1'/><circle cx='68' cy='648' r='1.6'/><circle cx='128' cy='622' r='1.8'/></g>"
                "<g transform='translate(546,162) rotate(-28)' opacity='0.48' stroke='#fda4af' fill='none' stroke-width='1.2'>"
                "<rect x='-18' y='-4' width='12' height='8' fill='#fb7185' fill-opacity='0.22'/>"
                "<rect x='6' y='-4' width='12' height='8' fill='#fb7185' fill-opacity='0.22'/>"
                "<rect x='-4' y='-5' width='8' height='10' rx='1' fill='#fda4af' fill-opacity='0.35'/>"
                "<line x1='-6' y1='0' x2='-4' y2='0'/><line x1='4' y1='0' x2='6' y2='0'/></g>"
                "<circle cx='590' cy='920' r='160' fill='none' stroke='#fb7185' stroke-opacity='0.14' stroke-width='1.2' stroke-dasharray='4 6'/>"
                "<circle cx='590' cy='920' r='110' fill='none' stroke='#fda4af' stroke-opacity='0.11' stroke-width='1'/>"
                "<g fill='#ffffff'>"
                "<circle cx='215' cy='38' r='1.2' fill-opacity='0.58'/><circle cx='145' cy='22' r='1.5' fill-opacity='0.52'/>"
                "<circle cx='318' cy='28' r='1.2' fill-opacity='0.64'/><circle cx='78' cy='86' r='1.4' fill-opacity='0.48'/>"
                "<circle cx='182' cy='180' r='1.1' fill-opacity='0.38'/><circle cx='340' cy='220' r='1.0' fill-opacity='0.35'/>"
                "<circle cx='28' cy='420' r='1.3' fill-opacity='0.45'/><circle cx='572' cy='320' r='1.2' fill-opacity='0.42'/>"
                "<circle cx='548' cy='580' r='1.4' fill-opacity='0.48'/><circle cx='26' cy='690' r='1.1' fill-opacity='0.40'/>"
                "<circle cx='240' cy='910' r='1.2' fill-opacity='0.38'/><circle cx='420' cy='885' r='1.0' fill-opacity='0.35'/></g>"
                "<path d='M436,18 l2,4.6 l4.6,2 l-4.6,2 l-2,4.6 l-2,-4.6 l-4.6,-2 l4.6,-2 z' fill='#fff1f2' fill-opacity='0.88'/>"
                "<path d='M564,122 l1.5,3.5 l3.5,1.5 l-3.5,1.5 l-1.5,3.5 l-1.5,-3.5 l-3.5,-1.5 l3.5,-1.5 z' fill='#fda4af' fill-opacity='0.78'/>"
                "<path d='M36,148 l1.4,3.2 l3.2,1.4 l-3.2,1.4 l-1.4,3.2 l-1.4,-3.2 l-3.2,-1.4 l3.2,-1.4 z' fill='#fda4af' fill-opacity='0.58'/>"
                "<path d='M552,690 l1.8,4 l4,1.8 l-4,1.8 l-1.8,4 l-1.8,-4 l-4,-1.8 l4,-1.8 z' fill='#fff1f2' fill-opacity='0.62'/>"
                "<path d='M26,760 l1.4,3.2 l3.2,1.4 l-3.2,1.4 l-1.4,3.2 l-1.4,-3.2 l-3.2,-1.4 l3.2,-1.4 z' fill='#fda4af' fill-opacity='0.55'/>"
                "<circle cx='448' cy='26' r='1.8' fill='#fda4af' fill-opacity='0.85'/>"
                "<circle cx='562' cy='98' r='2.2' fill='#fff1f2' fill-opacity='0.72'/>"
                "<circle cx='402' cy='62' r='1.5' fill='#ffffff' fill-opacity='0.8'/>"
                "<circle cx='468' cy='102' r='3' fill='none' stroke='#fda4af' stroke-opacity='0.45' stroke-width='1'/>"
                "</svg>"
            )
            style = (
                _DIGEST_BG_CSS
                + "*{box-sizing:border-box;margin:0;padding:0;}"
                "body{background:#050814;padding:18px 12px;font-family:'PingFang SC','Noto Sans CJK SC','Microsoft YaHei',sans-serif;color:#e2e8f0;}"
                ".card{max-width:600px;margin:0 auto;padding:24px 26px 20px;position:relative;overflow:hidden;border-radius:16px;"
                "background:linear-gradient(180deg,#0b1326 0%,#080f1f 55%,#070c1a 100%);"
                "border:1px solid rgba(251,113,133,.32);box-shadow:0 12px 40px rgba(0,0,0,.65);--rail:rgba(251,113,133,.16);}"
                ".inner{position:relative;z-index:1;}"
                ".top-pill{display:inline-flex;align-items:center;gap:6px;font-family:Consolas,monospace;font-size:10px;font-weight:700;"
                "color:#fff1f2;background:rgba(251,113,133,.14);border:1px solid rgba(251,113,133,.36);padding:3px 10px;border-radius:99px;margin-bottom:10px;letter-spacing:.08em;}"
                ".masthead{display:flex;justify-content:space-between;align-items:center;border-top:2px solid #fb7185;border-bottom:1px solid rgba(251,113,133,.30);padding:9px 0 8px;margin-bottom:14px;}"
                ".brand{font-size:21px;font-weight:900;letter-spacing:.04em;color:#f0f9ff;text-shadow:0 0 14px rgba(251,113,133,.35);}"
                ".date{font-family:Consolas,monospace;font-size:11px;color:#fff1f2;background:rgba(251,113,133,.16);border:1px solid rgba(251,113,133,.40);padding:3px 10px;border-radius:99px;white-space:nowrap;}"
                ".headline{font-size:31px;font-weight:900;line-height:1.18;color:#f8fafc;margin-bottom:8px;letter-spacing:.01em;}"
                ".subtitle{font-size:13.5px;font-weight:500;color:#cbd5e1;margin-bottom:16px;}"
                ".flow{border-top:1px solid rgba(148,163,184,.24);padding-top:16px;}"
                ".flow::after{content:'';display:block;clear:both;}"
                ".rail{float:right;width:194px;margin:0 0 14px 16px;}"
                ".tldr-box{border:1px solid rgba(251,113,133,.42);border-top:3px solid #fb7185;border-radius:12px;"
                "padding:12px;background:rgba(12,24,48,.84);margin-bottom:12px;}"
                ".tldr-title{font-size:12px;font-weight:800;letter-spacing:.03em;margin-bottom:8px;color:#fda4af;}"
                ".tldr-list{list-style:none;}"
                ".tldr-list li{font-size:11.3px;line-height:1.54;color:#e2e8f0;padding-left:11px;position:relative;margin-bottom:6px;}"
                ".tldr-list li:last-child{margin-bottom:0;}"
                ".tldr-list li::before{content:'✦';position:absolute;left:0;color:#fb7185;font-size:9px;top:2px;}"
                ".quote-box{background:linear-gradient(135deg,rgba(136,19,55,.35),rgba(15,23,42,.92));border:1px solid rgba(253,164,175,.35);"
                "border-left:3px solid #fb7185;border-radius:12px;padding:13px;font-size:12.5px;font-weight:700;line-height:1.54;color:#f8fafc;}"
                ".sec-block{margin-bottom:15px;}"
                ".sec-head{font-size:15px;font-weight:800;color:#f8fafc;padding-bottom:4px;border-bottom:1px solid rgba(251,113,133,.32);margin-bottom:8px;overflow:hidden;letter-spacing:.02em;}"
                ".sec-head::before{content:'◆ ';color:#fb7185;font-size:12px;}"
                ".bullet-list{list-style:none;}"
                ".bullet-list li{font-size:12.7px;line-height:1.65;color:#cbd5e1;padding-left:12px;position:relative;margin-bottom:7px;}"
                ".bullet-list li::before{content:'•';position:absolute;left:0;color:#fb7185;font-weight:900;}"
                ".bullet-list li strong{color:#f8fafc;font-weight:800;}"
                ".bullet-list li .bullet-body{display:block;margin-top:2px;}"
                ".footer{clear:both;border-top:1px solid rgba(251,113,133,.25);margin-top:16px;padding-top:10px;display:flex;justify-content:space-between;font-size:10.5px;color:#94a3b8;}"
                ".footer-dot{font-family:Consolas,monospace;font-weight:700;color:#fda4af;letter-spacing:.06em;}"
                ".empty{font-size:13px;line-height:1.7;color:#94a3b8;}"
            )
            pill_text = "☾ EVENING ORBIT · 20:30"
            date_badge = f"{escape(date_label)} · 晚报" if date_label else "晚报"

        bg_svg = self._digest_background_scaffold(is_morning=is_morning, hero=bg_svg)

        rail_title = "🎁 福利雷达 · 额度/重置"
        if not perks and not quote:
            # 兜底文本没有 perks/quote：取前几条标题做“速览”栏，保住右栏版面。
            highlights: list[str] = []
            for sec in sections:
                raw_t = str(sec.get("title", "") or "").strip()
                if not raw_t or raw_t in highlights:
                    continue
                highlights.append(raw_t if len(raw_t) <= 34 else f"{raw_t[:33].rstrip()}…")
                if len(highlights) == 4:
                    break
            if len(highlights) >= 3:
                perks = highlights
                rail_title = "⚡ 速览 · 今日要闻"

        rail_html = ""
        if perks or quote:
            parts = []
            if perks:
                li_html = "".join(f"<li>{escape(x)}</li>" for x in perks[:8])
                parts.append(f"<div class='tldr-box'><div class='tldr-title'>{rail_title}</div><ul class='tldr-list'>{li_html}</ul></div>")
            if quote:
                parts.append(f"<div class='quote-box'>“{quote}”</div>")
            rail_html = f"<div class='rail'>{''.join(parts)}</div>"

        sec_html_parts = []
        if order:
            for cat in order:
                items = grouped[cat]
                lis = []
                for sec in items:
                    raw_t = str(sec.get("title", "") or "").strip()
                    raw_b = self._clean_digest_summary(raw_t, sec.get("summary", "") or sec.get("content", ""))
                    title_text = raw_t
                    body_text = raw_b
                    if title_text and body_text:
                        if len(title_text) > _DIGEST_BULLET_INLINE_TITLE_MAX:
                            lis.append(
                                f"<li><strong>{escape(title_text)}</strong>"
                                f"<span class='bullet-body'>{escape(body_text)}</span></li>"
                            )
                        else:
                            lis.append(f"<li><strong>{escape(title_text)}</strong> — {escape(body_text)}</li>")
                    elif title_text:
                        lis.append(f"<li><strong>{escape(title_text)}</strong></li>")
                    elif body_text:
                        lis.append(f"<li>{escape(body_text)}</li>")
                sec_html_parts.append(
                    f"<div class='sec-block'><div class='sec-head'>{escape(cat)}</div>"
                    f"<ul class='bullet-list'>{''.join(lis)}</ul></div>"
                )
        else:
            sec_html_parts.append("<div class='sec-block'><p class='empty'>暂无日报内容</p></div>")

        src_text = " · ".join(sources[:4]) if sources else "RSS"
        return (
            f"<html><head><meta charset='utf-8' /><style>{style}</style></head><body>"
            f"<div class='card'>{bg_svg}<div class='inner'>"
            f"<div class='top-pill'>{pill_text}</div>"
            f"<div class='masthead'><span class='brand'>{brand}</span><span class='date'>{date_badge}</span></div>"
            f"<div class='headline'>{title}</div>"
            + (f"<div class='subtitle'>{subtitle}</div>" if subtitle else "")
            + f"<div class='flow'>{rail_html}{''.join(sec_html_parts)}</div>"
            + f"<div class='footer'><span>信源：{escape(src_text)}</span><span class='footer-dot'>☄ HALLEY STATION</span></div>"
            + "</div></div></body></html>"
        )

    async def _prepare_aggregate_digest_images(self, digest: dict[str, Any]) -> dict[str, Any]:
        if not bool(digest.get("include_images", True)):
            return digest
        prepared = dict(digest)
        sections = []
        for section in list(digest.get("sections", []) or []):
            if not isinstance(section, dict):
                continue
            current = dict(section)
            if not str(current.get("image_path", "") or "").strip():
                image_url = str(current.get("image_url", "") or "").strip()
                if image_url:
                    image_path = await self._cache_remote_image_for_send(image_url, current)
                    if image_path:
                        current["image_path"] = image_path
            sections.append(current)
        prepared["sections"] = sections
        return prepared

    def _render_aggregate_digest_image_file(self, digest: dict[str, Any]) -> str:
        output_dir = self._aggregate_image_output_dir()
        return self._aggregate_image_renderer.render(digest, output_dir)

    def _aggregate_image_output_dir(self) -> Path:
        try:
            from astrbot.core.utils.astrbot_path import plugin_cache_dir

            return Path(plugin_cache_dir()) / "aggregate_images"
        except Exception:
            pass
        return Path("data") / "plugin_data" / "astrbot_plugin_rss_forwarder" / "aggregate_images"

    async def dispatch_aggregate_digest(self, digest: dict[str, Any]) -> DispatchResult:
        origins = self._resolve_aggregate_origins(digest)
        if not origins:
            logger.warning("skip aggregate digest dispatch: no available targets for digest=%s", digest)
            return DispatchResult()

        render_mode = str(digest.get("render_mode", "text") or "text").strip().lower()
        try:
            if render_mode == "image":
                try:
                    payload = await self._build_aggregate_digest_image_payload(digest)
                except Exception as exc:
                    logger.warning(
                        "aggregate image render failed, fallback to text mode id=%s: %s",
                        digest.get("id", ""),
                        exc,
                    )
                    chain = self._build_aggregate_digest_text_chain(digest)
                    payload = self._as_chain_result_if_possible(digest, chain)
            else:
                chain = self._build_aggregate_digest_text_chain(digest)
                payload = self._as_chain_result_if_possible(digest, chain)
        except Exception as exc:
            logger.error("build aggregate payload failed id=%s: %s", digest.get("id", ""), exc)
            return DispatchResult(transient_failure_count=1)

        result = DispatchResult()
        for unified_msg_origin in origins:
            if self._is_origin_temporarily_disabled(unified_msg_origin):
                result.skipped_disabled_count += 1
                result.skipped_disabled_origins.append(unified_msg_origin)
                continue
            fingerprint = await self._build_aggregate_digest_fingerprint(digest, unified_msg_origin)
            require_receipt = self.requires_proactive_receipt(unified_msg_origin)
            if require_receipt and not (
                self._has_receipt_support(unified_msg_origin, result)
                and self._can_confirm_payload(unified_msg_origin, result, payload)
            ):
                continue
            if not await self._claim_for_origin(fingerprint, unified_msg_origin, result):
                continue
            try:
                await self._send_primary(unified_msg_origin, payload, require_receipt)
                result.success_count += 1
                result.success_origins.append(unified_msg_origin)
                await self._confirm_dispatch(fingerprint)
                logger.info(
                    "aggregate digest sent origin=%s digest=%s render_mode=%s payload=%s",
                    unified_msg_origin,
                    str(digest.get("id", "") or "").strip(),
                    render_mode,
                    self._payload_debug_label(payload),
                )
            except Exception as exc:
                await self._release_dispatch(fingerprint)
                if self._is_permanent_target_error(exc):
                    self._disable_origin_temporarily(unified_msg_origin)
                    result.permanent_failure_count += 1
                    result.permanent_failure_origins.append(unified_msg_origin)
                    logger.error(
                        "聚合推送发送失败 origin=%s: %s。已将该 target 短时间暂停重试。",
                        unified_msg_origin,
                        exc or "unknown error",
                    )
                    continue
                result.transient_failure_count += 1
                result.transient_failure_origins.append(unified_msg_origin)
                logger.error("聚合推送发送失败 origin=%s: %s", unified_msg_origin, exc)
        return result

    async def dispatch_daily_digest(self, digest: dict[str, Any]) -> DispatchResult:
        target_ids = list(digest.get("target_ids", []) or [])
        origins = self._resolve_target_origins(target_ids)
        if not origins:
            logger.warning("skip daily digest dispatch: no available targets for digest=%s", digest)
            return DispatchResult()

        render_mode = str(digest.get("render_mode", "text") or "text").strip().lower()
        try:
            if render_mode == "image":
                try:
                    payload = await self._build_daily_digest_image_payload(digest)
                except Exception as exc:
                    logger.warning(
                        "daily digest image render failed, fallback to text mode id=%s: %s",
                        digest.get("id", ""),
                        exc,
                    )
                    chain = self._build_daily_digest_text_chain(digest)
                    payload = self._as_chain_result_if_possible(digest, chain)
            else:
                chain = self._build_daily_digest_text_chain(digest)
                payload = self._as_chain_result_if_possible(digest, chain)
        except Exception as exc:
            logger.error("build daily digest payload failed id=%s: %s", digest.get("id", ""), exc)
            return DispatchResult(transient_failure_count=1)

        result = DispatchResult()
        for unified_msg_origin in origins:
            if self._is_origin_temporarily_disabled(unified_msg_origin):
                result.skipped_disabled_count += 1
                result.skipped_disabled_origins.append(unified_msg_origin)
                continue
            fingerprint = await self._build_daily_digest_fingerprint(digest, unified_msg_origin)
            require_receipt = self.requires_proactive_receipt(unified_msg_origin)
            if require_receipt and not (
                self._has_receipt_support(unified_msg_origin, result)
                and self._can_confirm_payload(unified_msg_origin, result, payload)
            ):
                continue
            if not await self._claim_for_origin(fingerprint, unified_msg_origin, result):
                continue
            try:
                await self._send_primary(unified_msg_origin, payload, require_receipt)
                result.success_count += 1
                result.success_origins.append(unified_msg_origin)
                await self._confirm_dispatch(fingerprint)
                logger.info(
                    "daily digest sent origin=%s digest=%s render_mode=%s payload=%s",
                    unified_msg_origin,
                    str(digest.get("id", "") or "").strip(),
                    render_mode,
                    self._payload_debug_label(payload),
                )
            except Exception as exc:
                await self._release_dispatch(fingerprint)
                if self._is_permanent_target_error(exc):
                    self._disable_origin_temporarily(unified_msg_origin)
                    result.permanent_failure_count += 1
                    result.permanent_failure_origins.append(unified_msg_origin)
                    logger.error(
                        "日报发送失败 origin=%s: %s。已将该 target 短时间暂停重试。",
                        unified_msg_origin,
                        exc or "unknown error",
                    )
                    continue
                result.transient_failure_count += 1
                result.transient_failure_origins.append(unified_msg_origin)
                logger.error("日报发送失败 origin=%s: %s", unified_msg_origin, exc)
        return result

    @staticmethod
    def _is_permanent_target_error(exc: Exception) -> bool:
        text = str(exc or "").strip().lower()
        if not text:
            return False
        transient_markers = (
            "timeout",
            "timed out",
            "retcode=1200",
            "rich media transfer failed",
            "eventchecker failed",
            "api not available",
            "apinotavailable",
            "serviceandmethod",
            "ntevent",
            "server disconnected",
            "connection",
            "temporarily",
            "temporary",
            "超时",
            "暂时",
            "临时",
            "连接",
        )
        if any(marker in text for marker in transient_markers):
            return False
        permanent_markers = (
            "not support",
            "unsupported",
            "invalid target",
            "invalid origin",
            "invalid session",
            "target not found",
            "session not found",
            "not found",
            "no such target",
            "no such session",
            "无效",
            "不支持",
            "不存在",
            "找不到",
        )
        return any(marker in text for marker in permanent_markers)
