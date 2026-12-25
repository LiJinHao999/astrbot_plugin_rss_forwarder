import sys
import types
import unittest
from unittest.mock import AsyncMock
from tempfile import TemporaryDirectory
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path


astrbot_module = types.ModuleType("astrbot")
astrbot_api_module = types.ModuleType("astrbot.api")
astrbot_api_module.logger = types.SimpleNamespace(
    info=lambda *a, **k: None,
    warning=lambda *a, **k: None,
    error=lambda *a, **k: None,
)
sys.modules.setdefault("astrbot", astrbot_module)
sys.modules["astrbot.api"] = astrbot_api_module

ROOT = Path(__file__).resolve().parents[1]
PACKAGE_NAME = "astrbot_rss_testpkg_dispatcher"
package_module = types.ModuleType(PACKAGE_NAME)
package_module.__path__ = [str(ROOT)]
sys.modules[PACKAGE_NAME] = package_module


def _load_module(module_name: str):
    full_name = f"{PACKAGE_NAME}.{module_name}"
    spec = spec_from_file_location(full_name, ROOT / f"{module_name}.py")
    module = module_from_spec(spec)
    sys.modules[full_name] = module
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


config_module = _load_module("config")
dispatcher_module = _load_module("dispatcher")
RSSConfig = config_module.RSSConfig
FeedDispatcher = dispatcher_module.FeedDispatcher
DailyDigestImageRenderer = dispatcher_module.DailyDigestImageRenderer


class _FakeContext:
    def __init__(
        self,
        fail_first_send: bool = False,
        fail_on_calls: set[int] | None = None,
        send_results: list[object] | None = None,
    ):
        self.fail_first_send = fail_first_send
        self.fail_on_calls = set(fail_on_calls or set())
        self.send_results = list(send_results or [])
        if fail_first_send:
            self.fail_on_calls.add(1)
        self.send_calls = 0
        self.sent: list[tuple[str, object]] = []

    async def send_message(self, unified_msg_origin, payload):
        self.send_calls += 1
        if self.send_calls in self.fail_on_calls:
            raise RuntimeError("temporary send failure")
        self.sent.append((unified_msg_origin, payload))
        if self.send_results:
            return self.send_results.pop(0)
        return None


class _FakeStorage:
    def __init__(self):
        self.pending: set[str] = set()
        self.sent: set[str] = set()
        self.claims: list[str] = []
        self.confirms: list[str] = []
        self.releases: list[str] = []

    async def claim_dispatch(self, fingerprint: str, ttl_seconds: int = 0) -> bool:
        self.claims.append(fingerprint)
        if fingerprint in self.pending or fingerprint in self.sent:
            return False
        self.pending.add(fingerprint)
        return True

    async def confirm_dispatch(self, fingerprint: str, ttl_seconds: int = 0) -> None:
        self.confirms.append(fingerprint)
        self.pending.discard(fingerprint)
        self.sent.add(fingerprint)

    async def release_dispatch(self, fingerprint: str) -> None:
        self.releases.append(fingerprint)
        self.pending.discard(fingerprint)


class _FakeStorageWithCache(_FakeStorage):
    def __init__(self, cache_dir: str | Path):
        super().__init__()
        self.cache_dir = Path(cache_dir)

    def plugin_cache_dir(self):
        return self.cache_dir


class _Plain:
    def __init__(self, text=""):
        self.text = text


class _Image:
    def __init__(self, url=""):
        self.url = url
        self.path = ""

    @classmethod
    def fromURL(cls, url):
        return cls(url=url)

    @classmethod
    def fromFileSystem(cls, path):
        item = cls(url="")
        item.path = path
        return item


class _Video:
    def __init__(self, url=""):
        self.url = url
        self.path = ""

    @classmethod
    def fromURL(cls, url):
        return cls(url=url)

    @classmethod
    def fromFileSystem(cls, path):
        item = cls(url="")
        item.path = path
        return item


class _MessageChain:
    def __init__(self, chain=None):
        self.chain = chain or []


class _StarRenderer:
    def __init__(self, fail: bool = False):
        self.fail = fail
        self.calls: list[tuple[str, dict]] = []

    async def html_render(self, tmpl, data, return_url=True, options=None):
        self.calls.append((tmpl, data))
        if self.fail:
            raise RuntimeError("render unavailable")
        return "digest-image"


class _FakeNetworkStrategy:
    def __init__(self):
        self.refresh_count = 0

    async def get_official_endpoints(self):
        self.refresh_count += 1


class _FakeHtmlRenderer:
    def __init__(self):
        self.network_strategy = _FakeNetworkStrategy()


html_renderer = _FakeHtmlRenderer()


class _RefreshableStarRenderer:
    def __init__(self):
        self.calls = 0

    async def html_render(self, tmpl, data, return_url=True, options=None):
        self.calls += 1
        if html_renderer.network_strategy.refresh_count == 0:
            raise RuntimeError("HTTP 502")
        return "digest-image"


class DispatcherTests(unittest.IsolatedAsyncioTestCase):
    async def test_qq_official_without_receipt_does_not_send_or_confirm(self):
        context = _FakeContext()
        context.get_platform_inst = lambda _id: types.SimpleNamespace(
            meta=lambda: types.SimpleNamespace(name="qq_official_webhook")
        )
        storage = _FakeStorage()
        dispatcher = FeedDispatcher(context=context, config=self._build_config(), storage=storage)
        dispatcher._build_text_message_chain = lambda *a, **kw: "payload"
        result = await dispatcher.dispatch({"title": "Test", "feed_id": "feed-1"})
        self.assertEqual(result.transient_failure_origins, ["default:GroupMessage:1"])
        self.assertEqual(result.success_count, 0)
        self.assertEqual(context.send_calls, 0)
        self.assertEqual(storage.claims, [])

    async def test_qq_receipt_is_strict_and_rejects_unsplittable_multi_media(self):
        config = self._build_config()
        config.targets[0].platform = "qq_official"
        context = _FakeContext(send_results=[None, True])
        context.supports_proactive_send_receipt = lambda _origin: True
        storage = _FakeStorage()
        dispatcher = FeedDispatcher(context=context, config=config, storage=storage)
        payload = types.SimpleNamespace(chain=[
            types.SimpleNamespace(type="Plain"), types.SimpleNamespace(type="Image"),
            types.SimpleNamespace(type="Video"),
        ])
        dispatcher._build_text_message_chain = lambda *a, **kw: payload
        item = {"title": "Test", "feed_id": "feed-1"}
        self.assertEqual((await dispatcher.dispatch(item)).transient_failure_count, 1)
        self.assertEqual(context.send_calls, 0)
        payload.chain.pop()
        self.assertEqual((await dispatcher.dispatch(item)).transient_failure_count, 1)
        self.assertEqual(len(storage.confirms), 0)
        self.assertEqual((await dispatcher.dispatch(item)).success_count, 1)
        self.assertEqual(context.send_calls, 2)
        self.assertEqual(len(storage.confirms), 1)

    async def test_pending_claim_is_retryable_and_sent_claim_is_final(self):
        storage = _FakeStorage()
        storage.claim_dispatch_status = AsyncMock(side_effect=["pending", "claimed", "sent"])
        context = _FakeContext()
        dispatcher = FeedDispatcher(context=context, config=self._build_config(), storage=storage)
        dispatcher._build_text_message_chain = lambda *a, **kw: "message"
        item = {"title": "Test", "feed_id": "feed-1"}
        pending = await dispatcher.dispatch(item)
        self.assertEqual(pending.transient_failure_origins, ["default:GroupMessage:1"])
        self.assertFalse(pending.skipped_duplicate_origins)
        self.assertEqual(context.send_calls, 0)
        self.assertEqual((await dispatcher.dispatch(item)).success_count, 1)
        self.assertEqual((await dispatcher.dispatch(item)).skipped_duplicate_count, 1)
        self.assertEqual(context.send_calls, 1)

    def _build_config(self):
        return RSSConfig.from_context(
            {
                "feeds": [{"id": "feed-1", "url": "https://example.com/rss", "enabled": True}],
                "targets": [
                    {
                        "id": "target-1",
                        "platform": "qq",
                        "unified_msg_origin": "default:GroupMessage:1",
                        "enabled": True,
                    }
                ],
                "jobs": [
                    {
                        "id": "job-1",
                        "feed_ids": ["feed-1"],
                        "target_ids": ["target-1"],
                        "interval_seconds": 300,
                        "enabled": True,
                    }
                ],
                "render_mode": "text",
                "dedup_ttl_seconds": 3600,
            }
        )

    def test_daily_digest_image_renderer_outputs_png_and_scales_height(self):
        renderer = DailyDigestImageRenderer()
        short_digest = {
            "id": "short",
            "title": "RSS 日报",
            "window_start_text": "2026-05-27 23:00",
            "window_end_text": "2026-05-28 23:00",
            "item_count": 1,
            "content": "1. 一条新闻",
        }
        long_digest = {
            "id": "long",
            "title": "RSS 日报",
            "window_start_text": "2026-05-27 23:00",
            "window_end_text": "2026-05-28 23:00",
            "item_count": 12,
            "content": "\n".join(f"{i}. 这是一条较长的硬件新闻摘要，用于验证日报图片高度会随正文内容增长。" for i in range(1, 13)),
        }

        with TemporaryDirectory() as tmpdir:
            short_path = renderer.render(short_digest, tmpdir)
            long_path = renderer.render(long_digest, tmpdir)

            from PIL import Image

            with Image.open(short_path) as short_img, Image.open(long_path) as long_img:
                self.assertEqual(short_img.format, "PNG")
                self.assertEqual(short_img.width, renderer.WIDTH)
                self.assertEqual(long_img.width, renderer.WIDTH)
                self.assertGreater(long_img.height, short_img.height)

    def _build_two_target_config(self):
        return RSSConfig.from_context(
            {
                "feeds": [{"id": "feed-1", "url": "https://example.com/rss", "enabled": True}],
                "targets": [
                    {
                        "id": "target-normal",
                        "platform": "qq",
                        "unified_msg_origin": "default:FriendMessage:562506516",
                        "compact_mode": "normal",
                        "enabled": True,
                    },
                    {
                        "id": "target-compact",
                        "platform": "qq",
                        "unified_msg_origin": "default:GroupMessage:764968756",
                        "compact_mode": "compact",
                        "enabled": True,
                    },
                ],
                "jobs": [
                    {
                        "id": "job-1",
                        "feed_ids": ["feed-1"],
                        "target_ids": ["target-normal", "target-compact"],
                        "interval_seconds": 300,
                        "compact_mode_enabled": False,
                        "enabled": True,
                    }
                ],
                "render_mode": "text",
                "dedup_ttl_seconds": 3600,
            }
        )

    async def test_dispatch_respects_explicit_job_and_feed_scopes(self):
        config = self._build_config()
        first = config.targets[0].unified_msg_origin
        second = "default:GroupMessage:2"
        third = "default:GroupMessage:3"
        disabled = "default:GroupMessage:4"
        config.targets.extend([
            config_module.TargetConfig("target-2", "qq", second),
            config_module.TargetConfig("target-3", "qq", third),
            config_module.TargetConfig("target-disabled", "qq", disabled, enabled=False),
        ])
        config.jobs.extend([
            config_module.JobConfig("job-2", ["feed-1"], ["target-2"]),
            config_module.JobConfig("job-3", ["feed-2"], ["target-3"]),
            config_module.JobConfig("job-disabled", ["feed-1"], ["target-3"], enabled=False),
            config_module.JobConfig("job-disabled-target", ["feed-3"], ["target-disabled"]),
            config_module.JobConfig("job-unknown-target", ["feed-3"], ["missing"]),
        ])

        cases = [
            ("single job with shared feed", {"job_id": "job-1", "feed_id": "feed-1"}, [first]),
            ("single job with extra jobs", {"job_id": "job-1", "job_ids": ["job-2"]}, [first]),
            ("scheduler pending subset", {
                "job_id": "job-1", "feed_id": "feed-1", "_target_origins": [second, first],
            }, [first]),
            ("disjoint pending origins", {"job_id": "job-1", "_target_origins": second}, []),
            ("empty pending origins", {"job_id": "job-1", "_target_origins": []}, []),
            ("invalid pending origins", {"job_id": "job-1", "_target_origins": None}, []),
            ("unknown job", {"job_id": "missing", "job_ids": ["job-2"], "feed_id": "feed-1"}, []),
            ("disabled job", {"job_id": "job-disabled", "_target_origins": [third]}, []),
            ("disabled target", {"job_id": "job-disabled-target", "feed_id": "feed-3"}, []),
            ("unknown target", {"job_id": "job-unknown-target", "feed_id": "feed-3"}, []),
            ("empty job", {"job_id": "", "feed_id": "feed-1"}, []),
            ("multiple jobs", {"job_ids": ["job-1", "job-3", "missing"], "feed_id": "feed-1"}, [first, third]),
            ("job list pending subset", {"job_ids": "job-2", "_target_origins": [first, second]}, [second]),
            ("unknown job list", {"job_ids": ["missing"], "feed_id": "feed-1"}, []),
            ("empty job list", {"job_ids": [], "feed_id": "feed-1"}, []),
            ("known feed", {"feed_id": "feed-1"}, [first, second]),
            ("feed pending subset", {"feed_id": "feed-2", "_target_origins": [first, third]}, [third]),
            ("unknown feed", {"feed_id": "missing"}, []),
            ("empty feed", {"feed_id": ""}, []),
            ("feed without valid targets", {"feed_id": "feed-3"}, []),
            ("origins without job or feed", {"_target_origins": [first, disabled]}, [first]),
            ("no routing fields", {}, []),
            ("target IDs alone cannot authorize ordinary delivery", {"target_ids": ["target-1"]}, []),
            ("empty target IDs", {"job_id": "job-1", "target_ids": []}, []),
            ("invalid target IDs", {"job_id": "job-1", "target_ids": ["missing", "target-disabled"]}, []),
            ("target IDs can only narrow job list", {
                "job_ids": ["job-1", "job-2"], "target_ids": ["target-2", "target-3"],
            }, [second]),
        ]
        for case, scope, expected in cases:
            with self.subTest(case=case):
                context = _FakeContext()
                dispatcher = FeedDispatcher(context=context, config=config)
                dispatcher._build_text_message_chain = lambda item, **kwargs: "payload"

                result = await dispatcher.dispatch({"title": "Title", **scope})

                self.assertEqual([origin for origin, _ in context.sent], expected)
                self.assertEqual(result.success_origins, expected)

    async def test_dispatch_rejects_explicit_origins_when_no_job_allows_them(self):
        config = self._build_config()
        config.jobs[0].enabled = False
        context = _FakeContext()
        dispatcher = FeedDispatcher(context=context, config=config)
        dispatcher._build_text_message_chain = lambda item, **kwargs: "payload"

        result = await dispatcher.dispatch({
            "title": "Title", "_target_origins": [config.targets[0].unified_msg_origin],
        })

        self.assertEqual(context.sent, [])
        self.assertEqual(result.success_count, 0)

    async def test_duplicate_dispatch_is_blocked_before_send(self):
        context = _FakeContext()
        storage = _FakeStorage()
        dispatcher = FeedDispatcher(context=context, config=self._build_config(), storage=storage)
        dispatcher._build_text_message_chain = lambda item, **kwargs: "payload"

        async def fake_hash(_image_url: str) -> str:
            return "image-sha256"

        dispatcher._hash_image_bytes = fake_hash

        item = {
            "job_id": "job-1",
            "guid": "guid-1",
            "title": "Title",
            "summary": "Summary",
            "link": "https://example.com/post/1",
            "published_at": "2026-03-27T00:00:00+00:00",
            "image_url": "https://example.com/a.jpg",
        }

        first = await dispatcher.dispatch(item)
        second = await dispatcher.dispatch(item)

        self.assertEqual(first.success_count, 1)
        self.assertEqual(second.skipped_duplicate_count, 1)
        self.assertEqual(len(context.sent), 1)
        self.assertEqual(len(storage.confirms), 1)

    async def test_media_work_shared_without_sharing_confirmation(self):
        config = self._build_config()
        config.targets.extend([
            config_module.TargetConfig("text", "qq", "qq:group:0", compact_mode="compact"),
            config_module.TargetConfig("second", "qq", "qq:group:2"),
        ])
        config.jobs[0].target_ids += ["text", "second"]
        storage = _FakeStorage()
        dispatcher = FeedDispatcher(context=_FakeContext(), config=config, storage=storage)
        dispatcher._build_text_message_chain = lambda item, **kwargs: "text"
        dispatcher._cache_remote_image_for_send = AsyncMock(return_value="/tmp/local.jpg")
        dispatcher._hash_local_file = AsyncMock(return_value="hash")
        dispatcher._hash_image_bytes = AsyncMock(return_value="remote-hash")
        item = {"job_id": "job-1", "title": "News", "image_url": "https://example.com/a.jpg"}
        compact = await dispatcher.dispatch(dict(item, _target_origins=["qq:group:0"]))
        self.assertEqual(compact.success_count, 1)
        dispatcher._cache_remote_image_for_send.assert_not_awaited()
        dispatcher._hash_image_bytes.assert_not_awaited()
        both = await dispatcher.dispatch(dict(item, _target_origins=[config.targets[0].unified_msg_origin, "qq:group:2"]))
        self.assertEqual(both.success_count, 2)
        self.assertEqual(len(set(storage.confirms)), 3)
        dispatcher._cache_remote_image_for_send.assert_awaited_once()
        dispatcher._hash_local_file.assert_awaited_once()

    async def test_image_targets_share_render_but_keep_independent_delivery(self):
        config = self._build_config()
        config.render_mode = "image"
        config.targets.append(config_module.TargetConfig("second", "qq", "qq:group:2"))
        config.jobs[0].target_ids.append("second")
        storage = _FakeStorage()
        dispatcher = FeedDispatcher(context=_FakeContext(), config=config, storage=storage)
        dispatcher.html_render = AsyncMock(return_value="https://example.invalid/card.png")
        dispatcher._as_image_result_if_possible = lambda item, image: [image]
        result = await dispatcher.dispatch({"job_id": "job-1", "title": "News"})
        self.assertEqual(len(set(result.success_origins)), 2)
        self.assertEqual(len(set(storage.confirms)), 2)
        dispatcher.html_render.assert_awaited_once()

    def test_build_card_html_uses_newspaper_style(self):
        config = self._build_config()
        dispatcher = FeedDispatcher(context=_FakeContext(), config=config, storage=_FakeStorage())
        html = dispatcher._build_card_html({
            "title": "AI 接口更新",
            "source": "TechDaily",
            "published_at": "2026-12-24 10:00",
            "summary": "这是一段摘要正文。",
            "link": "https://example.invalid/post",
        })
        self.assertIn("class='paper'", html)
        self.assertIn("class='masthead'", html)
        self.assertIn("class='rail'", html)
        self.assertIn("AI 接口更新", html)
        self.assertIn("TechDaily", html)

    def test_digest_bullets_clip_long_text_and_break_long_titles(self):
        config = self._build_config()
        dispatcher = FeedDispatcher(context=_FakeContext(), config=config, storage=_FakeStorage())
        medium_title = "MCP 支持内联媒体，机器人插件与 JetBrains 自动化齐更新"
        long_summary = "腾讯云 TokenHub 将 Hy4 flash 无缝升级为 Hy4.1 flash，继续使用原 model 参数即可调用。" * 4
        html = dispatcher._build_digest_newspaper_html({
            "title": "12小时AI生态简报",
            "sections": [{"category": "产品与开发工具", "title": medium_title, "summary": long_summary}],
        })
        self.assertIn(f"<strong>{medium_title}</strong><span class='bullet-body'>", html)
        self.assertNotIn(long_summary, html)
        self.assertIn("…", html)

    async def test_html_render_uses_custom_t2i_url_when_configured(self):
        config = self._build_config()
        config.t2i_url = "http://127.0.0.1:8080"
        context = _FakeContext()
        context.html_render = AsyncMock(return_value="should-not-be-called")
        dispatcher = FeedDispatcher(context=context, config=config, storage=_FakeStorage())
        dispatcher._render_with_custom_t2i = AsyncMock(return_value="http://127.0.0.1:8080/text2img/abc123")
        result = await dispatcher.html_render("<html></html>")
        self.assertEqual(result, "http://127.0.0.1:8080/text2img/abc123")
        dispatcher._render_with_custom_t2i.assert_awaited_once_with("<html></html>", "http://127.0.0.1:8080")
        context.html_render.assert_not_awaited()

    def test_config_validates_t2i_url_scheme(self):
        config = self._build_config()
        config.t2i_url = "ftp://127.0.0.1:8080"
        with self.assertRaises(config_module.ConfigValidationError):
            config.validate()

    async def test_pil_render_runs_outside_event_loop(self):
        import threading
        dispatcher = FeedDispatcher(context=_FakeContext(), config=self._build_config(), storage=_FakeStorage())
        worker = await dispatcher._render_file(lambda digest: threading.get_ident(), {})
        self.assertNotEqual(worker, threading.get_ident())

    async def test_daily_digest_send_false_releases_dispatch_claim_for_retry(self):
        context = _FakeContext(send_results=[False, True])
        storage = _FakeStorage()
        dispatcher = FeedDispatcher(context=context, config=self._build_config(), storage=storage)
        dispatcher._build_daily_digest_text_chain = lambda digest: "digest-payload"

        digest = {
            "id": "digest-send-false",
            "title": "芯片日报",
            "target_ids": ["target-1"],
            "render_mode": "text",
            "window_start_text": "2026-03-27 09:00",
            "window_end_text": "2026-03-28 09:00",
            "item_count": 2,
            "content": "1. [TechPowerUp] AMD 推出新 CPU",
        }

        first = await dispatcher.dispatch_daily_digest(digest)
        second = await dispatcher.dispatch_daily_digest(digest)

        self.assertEqual(first.transient_failure_count, 1)
        self.assertEqual(first.success_count, 0)
        self.assertEqual(second.success_count, 1)
        self.assertEqual(len(storage.releases), 1)
        self.assertEqual(len(context.sent), 2)
        self.assertEqual(len(storage.confirms), 1)

    async def test_duplicate_dispatch_uses_source_fields_when_translation_differs(self):
        context = _FakeContext()
        storage = _FakeStorage()
        dispatcher = FeedDispatcher(context=context, config=self._build_config(), storage=storage)
        dispatcher._build_text_message_chain = lambda item, **kwargs: "payload"

        async def fake_hash(_image_url: str) -> str:
            return "image-sha256"

        dispatcher._hash_image_bytes = fake_hash

        first_item = {
            "job_id": "job-1",
            "guid": "guid-translation",
            "title": "第一版中文标题",
            "summary": "第一版中文摘要",
            "_source_title": "English title",
            "_source_summary": "English summary",
            "link": "https://example.com/post/source",
            "published_at": "2026-03-27T00:00:00+00:00",
            "image_url": "https://example.com/a.jpg",
        }
        second_item = {
            "job_id": "job-1",
            "guid": "guid-translation",
            "title": "第二版中文标题",
            "summary": "第二版中文摘要",
            "_source_title": "English title",
            "_source_summary": "English summary",
            "link": "https://example.com/post/source",
            "published_at": "2026-03-27T00:00:00+00:00",
            "image_url": "https://example.com/a.jpg",
        }

        first = await dispatcher.dispatch(first_item)
        second = await dispatcher.dispatch(second_item)

        self.assertEqual(first.success_count, 1)
        self.assertEqual(second.skipped_duplicate_count, 1)
        self.assertEqual(len(context.sent), 1)

    async def test_failed_send_releases_dispatch_claim_for_retry(self):
        context = _FakeContext(fail_first_send=True)
        storage = _FakeStorage()
        dispatcher = FeedDispatcher(context=context, config=self._build_config(), storage=storage)
        dispatcher._build_text_message_chain = lambda item, **kwargs: "payload"

        item = {
            "job_id": "job-1",
            "guid": "guid-2",
            "title": "Retry",
            "summary": "Retry summary",
            "link": "https://example.com/post/2",
            "published_at": "2026-03-27T00:01:00+00:00",
        }

        first = await dispatcher.dispatch(item)
        context.fail_first_send = False
        second = await dispatcher.dispatch(item)

        self.assertEqual(first.transient_failure_count, 1)
        self.assertEqual(second.success_count, 1)
        self.assertEqual(len(storage.releases), 1)
        self.assertEqual(len(context.sent), 1)

    async def test_send_false_releases_dispatch_claim_for_retry(self):
        context = _FakeContext(send_results=[False, True])
        storage = _FakeStorage()
        dispatcher = FeedDispatcher(context=context, config=self._build_config(), storage=storage)
        dispatcher._build_text_message_chain = lambda item, **kwargs: "payload"

        item = {
            "job_id": "job-1",
            "guid": "guid-send-false",
            "title": "Send False",
            "summary": "Send false summary",
            "link": "https://example.com/post/send-false",
            "published_at": "2026-03-27T00:02:00+00:00",
        }

        first = await dispatcher.dispatch(item)
        second = await dispatcher.dispatch(item)

        self.assertEqual(first.transient_failure_count, 1)
        self.assertEqual(first.success_count, 0)
        self.assertEqual(second.success_count, 1)
        self.assertEqual(len(storage.releases), 1)
        self.assertEqual(len(context.sent), 2)

    async def test_daily_digest_dispatch_uses_target_ids_and_blocks_duplicates(self):
        context = _FakeContext()
        storage = _FakeStorage()
        dispatcher = FeedDispatcher(context=context, config=self._build_config(), storage=storage)
        dispatcher._build_daily_digest_text_chain = lambda digest: "digest-payload"

        digest = {
            "id": "digest-1",
            "title": "芯片日报",
            "target_ids": ["target-1"],
            "render_mode": "text",
            "window_start_text": "2026-03-27 09:00",
            "window_end_text": "2026-03-28 09:00",
            "item_count": 2,
            "content": "1. [TechPowerUp] AMD 推出新 CPU",
        }

        first = await dispatcher.dispatch_daily_digest(digest)
        second = await dispatcher.dispatch_daily_digest(digest)

        self.assertEqual(first.success_count, 1)
        self.assertEqual(second.skipped_duplicate_count, 1)
        self.assertEqual(len(context.sent), 1)

    async def test_daily_digest_dispatch_supports_image_render_mode(self):
        context = _FakeContext()
        async def html_render(_html):
            return "digest-image"

        context.html_render = html_render
        storage = _FakeStorage()
        dispatcher = FeedDispatcher(context=context, config=self._build_config(), storage=storage)
        dispatcher._resolve_messagechain_cls = lambda: _MessageChain
        dispatcher._resolve_image_cls = lambda: _Image
        dispatcher._render_daily_digest_image_file = lambda digest: "/tmp/digest-2.png"

        digest = {
            "id": "digest-2",
            "title": "图卡日报",
            "target_ids": ["target-1"],
            "render_mode": "image",
            "window_start_text": "2026-03-27 09:00",
            "window_end_text": "2026-03-28 09:00",
            "item_count": 1,
            "content": "1. [Feed] Title",
        }

        result = await dispatcher.dispatch_daily_digest(digest)

        self.assertEqual(result.success_count, 1)
        payload = context.sent[0][1]
        self.assertIsInstance(payload, _MessageChain)
        self.assertEqual(payload.chain[0].path, "/tmp/digest-2.png")

    async def test_daily_digest_image_render_ignores_star_html_render(self):
        context = _FakeContext()
        renderer = _StarRenderer()
        storage = _FakeStorage()
        dispatcher = FeedDispatcher(
            context=context,
            config=self._build_config(),
            storage=storage,
            renderer=renderer,
        )
        dispatcher._resolve_messagechain_cls = lambda: _MessageChain
        dispatcher._resolve_image_cls = lambda: _Image
        dispatcher._render_daily_digest_image_file = lambda digest: "/tmp/digest-star-render.png"

        digest = {
            "id": "digest-star-render",
            "title": "图卡日报",
            "target_ids": ["target-1"],
            "render_mode": "image",
            "window_start_text": "2026-03-27 09:00",
            "window_end_text": "2026-03-28 09:00",
            "item_count": 1,
            "content": "1. [Feed] Title",
        }

        result = await dispatcher.dispatch_daily_digest(digest)

        self.assertEqual(result.success_count, 1)
        payload = context.sent[0][1]
        self.assertIsInstance(payload, _MessageChain)
        self.assertEqual(payload.chain[0].path, "/tmp/digest-star-render.png")
        self.assertEqual(renderer.calls, [])

    async def test_html_render_refreshes_t2i_endpoints_after_first_failure(self):
        html_renderer.network_strategy.refresh_count = 0
        context = _FakeContext()
        renderer = _RefreshableStarRenderer()
        storage = _FakeStorage()
        dispatcher = FeedDispatcher(
            context=context,
            config=self._build_config(),
            storage=storage,
            renderer=renderer,
        )

        result = await dispatcher.html_render("<html><body>probe</body></html>")

        self.assertEqual(result, "digest-image")
        self.assertEqual(renderer.calls, 2)
        self.assertEqual(html_renderer.network_strategy.refresh_count, 1)

    async def test_image_render_active_send_wraps_rendered_url_as_image_chain(self):
        context = _FakeContext()
        async def html_render(_html):
            return "rendered-card-url"

        context.html_render = html_render
        storage = _FakeStorage()
        config = RSSConfig.from_context(
            {
                "feeds": [{"id": "feed-1", "url": "https://example.com/rss", "enabled": True}],
                "targets": [
                    {
                        "id": "target-1",
                        "platform": "qq",
                        "unified_msg_origin": "default:GroupMessage:1",
                        "enabled": True,
                    }
                ],
                "jobs": [
                    {
                        "id": "job-1",
                        "feed_ids": ["feed-1"],
                        "target_ids": ["target-1"],
                        "interval_seconds": 300,
                        "enabled": True,
                    }
                ],
                "render_mode": "image",
            }
        )
        dispatcher = FeedDispatcher(context=context, config=config, storage=storage)
        dispatcher._resolve_messagechain_cls = lambda: _MessageChain
        dispatcher._resolve_image_cls = lambda: _Image

        item = {
            "job_id": "job-1",
            "guid": "guid-image",
            "title": "Title",
            "summary": "Summary",
            "link": "https://example.com/post",
            "published_at": "2026-03-27T00:00:00+00:00",
        }

        result = await dispatcher.dispatch(item)

        self.assertEqual(result.success_count, 1)
        payload = context.sent[0][1]
        self.assertIsInstance(payload, _MessageChain)
        self.assertEqual(payload.chain[0].url, "rendered-card-url")

    async def test_daily_digest_image_render_falls_back_to_text_when_render_fails(self):
        context = _FakeContext()
        renderer = _StarRenderer(fail=True)
        storage = _FakeStorage()
        dispatcher = FeedDispatcher(
            context=context,
            config=self._build_config(),
            storage=storage,
            renderer=renderer,
        )
        dispatcher._resolve_messagechain_cls = lambda: _MessageChain
        dispatcher._resolve_plain_cls = lambda: _Plain

        digest = {
            "id": "digest-image-fallback",
            "title": "图卡日报",
            "target_ids": ["target-1"],
            "render_mode": "image",
            "window_start_text": "2026-03-27 09:00",
            "window_end_text": "2026-03-28 09:00",
            "item_count": 1,
            "content": "1. [Feed] Title",
        }

        result = await dispatcher.dispatch_daily_digest(digest)

        self.assertEqual(result.success_count, 1)
        payload = context.sent[0][1]
        self.assertIsInstance(payload, _MessageChain)
        self.assertIn("图卡日报", payload.chain[0].text)
        self.assertIn("1. [Feed] Title", payload.chain[0].text)

    async def test_daily_digest_image_mode_uses_local_file_renderer_without_html_render(self):
        context = _FakeContext()
        renderer = _StarRenderer(fail=True)
        storage = _FakeStorage()
        dispatcher = FeedDispatcher(
            context=context,
            config=self._build_config(),
            storage=storage,
            renderer=renderer,
        )
        dispatcher._resolve_messagechain_cls = lambda: _MessageChain
        dispatcher._resolve_image_cls = lambda: _Image
        dispatcher._render_daily_digest_image_file = lambda digest: "/tmp/rss-digest.png"

        digest = {
            "id": "digest-local-image",
            "title": "本地图片日报",
            "target_ids": ["target-1"],
            "render_mode": "image",
            "window_start_text": "2026-05-27 23:00",
            "window_end_text": "2026-05-28 23:00",
            "item_count": 2,
            "content": "1. 第一条新闻\n2. 第二条新闻",
        }

        result = await dispatcher.dispatch_daily_digest(digest)

        self.assertEqual(result.success_count, 1)
        payload = context.sent[0][1]
        self.assertIsInstance(payload, _MessageChain)
        self.assertEqual(payload.chain[0].path, "/tmp/rss-digest.png")
        self.assertEqual(renderer.calls, [])

    async def test_twitter_text_dispatch_includes_multiple_images_and_videos(self):
        context = _FakeContext()
        storage = _FakeStorage()
        dispatcher = FeedDispatcher(context=context, config=self._build_config(), storage=storage)
        dispatcher._resolve_messagechain_cls = lambda: _MessageChain
        dispatcher._resolve_plain_cls = lambda: _Plain
        dispatcher._resolve_image_cls = lambda: _Image
        dispatcher._resolve_video_cls = lambda: _Video

        item = {
            "job_id": "job-1",
            "source_type": "twitter",
            "guid": "twitter:alice:1",
            "title": "@alice",
            "summary": "hello",
            "link": "https://x.com/alice/status/1",
            "image_urls": [
                "https://nitter.example.com/pic/a.jpg",
                "https://nitter.example.com/pic/b.jpg",
            ],
            "video_urls": ["https://nitter.example.com/video/a.mp4"],
            "image_paths": ["/tmp/a.jpg"],
            "video_paths": ["/tmp/a.mp4"],
        }

        result = await dispatcher.dispatch(item)

        self.assertEqual(result.success_count, 1)
        self.assertEqual(len(context.sent), 1)
        payload = context.sent[0][1]
        self.assertIsInstance(payload, _MessageChain)
        self.assertEqual(sum(isinstance(part, _Image) for part in payload.chain), 1)
        self.assertEqual(sum(isinstance(part, _Video) for part in payload.chain), 1)
        image = next(part for part in payload.chain if isinstance(part, _Image))
        video = next(part for part in payload.chain if isinstance(part, _Video))
        self.assertIsInstance(image, _Image)
        self.assertIsInstance(video, _Video)
        self.assertEqual(image.path, "/tmp/a.jpg")
        self.assertEqual(video.path, "/tmp/a.mp4")

    async def test_display_flags_hide_source_time_and_twitter_link(self):
        context = _FakeContext()
        storage = _FakeStorage()
        config = RSSConfig.from_context(
            {
                "feeds": [{"id": "feed-1", "url": "https://example.com/rss", "enabled": True}],
                "targets": [
                    {
                        "id": "target-1",
                        "platform": "qq",
                        "unified_msg_origin": "default:GroupMessage:1",
                        "enabled": True,
                    }
                ],
                "jobs": [
                    {
                        "id": "job-1",
                        "feed_ids": ["feed-1"],
                        "target_ids": ["target-1"],
                        "interval_seconds": 300,
                        "enabled": True,
                    }
                ],
                "display_source": False,
                "display_time": False,
                "display_link": True,
            }
        )
        dispatcher = FeedDispatcher(context=context, config=config, storage=storage)
        dispatcher._resolve_messagechain_cls = lambda: _MessageChain
        dispatcher._resolve_plain_cls = lambda: _Plain

        item = {
            "job_id": "job-1",
            "source_type": "twitter",
            "guid": "twitter:alice:2",
            "title": "@alice",
            "summary": "hello",
            "source": "Twitter @alice",
            "published_at": "2026-05-05T00:00:00+00:00",
            "link": "https://x.com/alice/status/2",
            "send_link": False,
        }

        result = await dispatcher.dispatch(item)

        self.assertEqual(result.success_count, 1)
        plain = context.sent[0][1].chain[0].text
        self.assertIn("@alice", plain)
        self.assertIn("hello", plain)
        self.assertNotIn("来源：", plain)
        self.assertNotIn("时间：", plain)
        self.assertNotIn("https://x.com/alice/status/2", plain)

    async def test_compact_mode_sends_title_only_text(self):
        context = _FakeContext()
        storage = _FakeStorage()
        dispatcher = FeedDispatcher(context=context, config=self._build_config(), storage=storage)
        dispatcher._resolve_messagechain_cls = lambda: _MessageChain
        dispatcher._resolve_plain_cls = lambda: _Plain

        item = {
            "job_id": "job-1",
            "compact_mode_enabled": True,
            "guid": "item-compact",
            "title": "Only Title",
            "summary": "Summary should not appear.",
            "source": "Feed",
            "published_at": "2026-05-05T00:00:00+00:00",
            "link": "https://example.com/post",
            "image_urls": ["https://example.com/a.jpg"],
        }

        result = await dispatcher.dispatch(item)

        self.assertEqual(result.success_count, 1)
        plain = context.sent[0][1].chain[0].text
        self.assertEqual(plain, "Only Title")
        self.assertEqual(len(context.sent[0][1].chain), 1)

    async def test_compact_mode_can_send_source_images_in_text_mode(self):
        context = _FakeContext()
        storage = _FakeStorage()
        dispatcher = FeedDispatcher(context=context, config=self._build_config(), storage=storage)
        dispatcher._resolve_messagechain_cls = lambda: _MessageChain
        dispatcher._resolve_plain_cls = lambda: _Plain
        dispatcher._resolve_image_cls = lambda: _Image

        item = {
            "job_id": "job-1",
            "compact_mode_enabled": True,
            "compact_mode_send_images": True,
            "guid": "item-compact-image",
            "title": "Only Title",
            "summary": "Summary should not appear.",
            "source": "Feed",
            "published_at": "2026-05-05T00:00:00+00:00",
            "link": "https://example.com/post",
            "image_urls": ["https://example.com/a.jpg"],
        }

        result = await dispatcher.dispatch(item)

        self.assertEqual(result.success_count, 1)
        self.assertEqual(len(context.sent), 1)
        payload = context.sent[0][1]
        self.assertEqual(payload.chain[0].text, "Only Title")
        self.assertEqual(payload.chain[1].url, "https://example.com/a.jpg")
        self.assertEqual(len(payload.chain), 2)

    async def test_compact_mode_can_send_single_source_image_in_text_mode(self):
        context = _FakeContext()
        storage = _FakeStorage()
        dispatcher = FeedDispatcher(context=context, config=self._build_config(), storage=storage)
        dispatcher._resolve_messagechain_cls = lambda: _MessageChain
        dispatcher._resolve_plain_cls = lambda: _Plain
        dispatcher._resolve_image_cls = lambda: _Image

        item = {
            "job_id": "job-1",
            "compact_mode_enabled": True,
            "compact_mode_send_images": True,
            "guid": "item-compact-single-image",
            "title": "Only Title",
            "summary": "Summary should not appear.",
            "source": "Feed",
            "published_at": "2026-05-05T00:00:00+00:00",
            "link": "https://example.com/post",
            "image_url": "https://example.com/single.jpg",
        }

        result = await dispatcher.dispatch(item)

        self.assertEqual(result.success_count, 1)
        self.assertEqual(len(context.sent), 1)
        payload = context.sent[0][1]
        self.assertEqual(payload.chain[0].text, "Only Title")
        self.assertEqual(payload.chain[1].url, "https://example.com/single.jpg")
        self.assertEqual(len(payload.chain), 2)

    async def test_text_mode_sends_source_images_in_same_message(self):
        context = _FakeContext()
        storage = _FakeStorage()
        dispatcher = FeedDispatcher(context=context, config=self._build_config(), storage=storage)
        dispatcher._resolve_messagechain_cls = lambda: _MessageChain
        dispatcher._resolve_plain_cls = lambda: _Plain
        dispatcher._resolve_image_cls = lambda: _Image

        item = {
            "job_id": "job-1",
            "feed_id": "feed-1",
            "guid": "item-text-extra-image",
            "title": "Title",
            "summary": "Summary",
            "source": "Feed",
            "published_at": "2026-05-05T00:00:00+00:00",
            "link": "https://example.com/post",
            "image_url": "https://example.com/source.jpg",
        }

        result = await dispatcher.dispatch(item)

        self.assertEqual(result.success_count, 1)
        self.assertEqual(storage.confirms, storage.claims)
        self.assertEqual(len(context.sent), 1)
        self.assertEqual(len(context.sent[0][1].chain), 2)
        self.assertEqual(context.sent[0][1].chain[0].text.splitlines()[0], "Title")
        self.assertEqual(context.sent[0][1].chain[1].url, "https://example.com/source.jpg")

    async def test_text_mode_caches_remote_image_before_inline_send(self):
        context = _FakeContext()
        with TemporaryDirectory() as tmpdir:
            storage = _FakeStorageWithCache(tmpdir)
            dispatcher = FeedDispatcher(context=context, config=self._build_config(), storage=storage)
            dispatcher._resolve_messagechain_cls = lambda: _MessageChain
            dispatcher._resolve_plain_cls = lambda: _Plain
            dispatcher._resolve_image_cls = lambda: _Image

            async def fake_cache(image_url, item):
                self.assertEqual(image_url, "https://example.com/source.jpg")
                return str(Path(tmpdir) / "source_media" / "cached.jpg")

            dispatcher._cache_remote_image_for_send = fake_cache

            item = {
                "job_id": "job-1",
                "feed_id": "feed-1",
                "guid": "item-text-cached-image",
                "title": "Title",
                "summary": "Summary",
                "source": "Feed",
                "published_at": "2026-05-05T00:00:00+00:00",
                "link": "https://example.com/post",
                "image_url": "https://example.com/source.jpg",
            }

            result = await dispatcher.dispatch(item)

        self.assertEqual(result.success_count, 1)
        payload = context.sent[0][1]
        self.assertEqual(len(context.sent), 1)
        self.assertEqual(payload.chain[0].text.splitlines()[0], "Title")
        self.assertEqual(payload.chain[1].path, str(Path(tmpdir) / "source_media" / "cached.jpg"))
        self.assertEqual(payload.chain[1].url, "")

    async def test_inline_source_image_failure_releases_dispatch_claim(self):
        context = _FakeContext(fail_on_calls={1})
        storage = _FakeStorage()
        dispatcher = FeedDispatcher(context=context, config=self._build_config(), storage=storage)
        dispatcher._resolve_messagechain_cls = lambda: _MessageChain
        dispatcher._resolve_plain_cls = lambda: _Plain
        dispatcher._resolve_image_cls = lambda: _Image

        item = {
            "job_id": "job-1",
            "feed_id": "feed-1",
            "guid": "item-extra-image-fails",
            "title": "Title",
            "summary": "Summary",
            "source": "Feed",
            "published_at": "2026-05-05T00:00:00+00:00",
            "link": "https://example.com/post",
            "image_url": "https://example.com/source.jpg",
        }

        result = await dispatcher.dispatch(item)

        self.assertEqual(context.send_calls, 1)
        self.assertEqual(result.success_count, 0)
        self.assertEqual(result.transient_failure_count, 1)
        self.assertEqual(storage.confirms, [])
        self.assertEqual(storage.releases, storage.claims)

    async def test_feed_send_images_false_suppresses_rss_source_images(self):
        context = _FakeContext()
        storage = _FakeStorage()
        config = RSSConfig.from_context(
            {
                "feeds": [
                    {
                        "id": "feed-no-images",
                        "url": "https://example.com/rss",
                        "send_images": False,
                        "enabled": True,
                    }
                ],
                "targets": [
                    {
                        "id": "target-1",
                        "platform": "qq",
                        "unified_msg_origin": "default:GroupMessage:1",
                        "enabled": True,
                    }
                ],
                "jobs": [
                    {
                        "id": "job-1",
                        "feed_ids": ["feed-no-images"],
                        "target_ids": ["target-1"],
                        "interval_seconds": 300,
                        "enabled": True,
                    }
                ],
                "render_mode": "text",
            }
        )
        dispatcher = FeedDispatcher(context=context, config=config, storage=storage)
        dispatcher._resolve_messagechain_cls = lambda: _MessageChain
        dispatcher._resolve_plain_cls = lambda: _Plain
        dispatcher._resolve_image_cls = lambda: _Image

        item = {
            "job_id": "job-1",
            "feed_id": "feed-no-images",
            "guid": "item-feed-no-images",
            "title": "Title",
            "summary": "Summary",
            "source": "Feed",
            "published_at": "2026-05-05T00:00:00+00:00",
            "link": "https://example.com/post",
            "image_url": "https://example.com/source.jpg",
        }

        result = await dispatcher.dispatch(item)

        self.assertEqual(result.success_count, 1)
        self.assertEqual(len(context.sent), 1)
        self.assertEqual(len(context.sent[0][1].chain), 1)
        self.assertEqual(context.sent[0][1].chain[0].text.splitlines()[0], "Title")

    async def test_compact_mode_can_send_source_images_with_image_card(self):
        context = _FakeContext()

        async def html_render(_html):
            return "rendered-card-url"

        context.html_render = html_render
        storage = _FakeStorage()
        config = RSSConfig.from_context(
            {
                "feeds": [{"id": "feed-1", "url": "https://example.com/rss", "enabled": True}],
                "targets": [
                    {
                        "id": "target-1",
                        "platform": "qq",
                        "unified_msg_origin": "default:GroupMessage:1",
                        "enabled": True,
                    }
                ],
                "jobs": [
                    {
                        "id": "job-1",
                        "feed_ids": ["feed-1"],
                        "target_ids": ["target-1"],
                        "interval_seconds": 300,
                        "compact_mode_enabled": True,
                        "compact_mode_send_images": True,
                        "enabled": True,
                    }
                ],
                "render_mode": "image",
            }
        )
        dispatcher = FeedDispatcher(context=context, config=config, storage=storage)
        dispatcher._resolve_messagechain_cls = lambda: _MessageChain
        dispatcher._resolve_plain_cls = lambda: _Plain
        dispatcher._resolve_image_cls = lambda: _Image

        item = {
            "job_id": "job-1",
            "compact_mode_enabled": True,
            "compact_mode_send_images": True,
            "guid": "item-compact-card-image",
            "title": "Only Title",
            "summary": "Summary should not appear.",
            "source": "Feed",
            "published_at": "2026-05-05T00:00:00+00:00",
            "link": "https://example.com/post",
            "image_urls": ["https://example.com/a.jpg"],
        }

        result = await dispatcher.dispatch(item)

        self.assertEqual(result.success_count, 1)
        self.assertEqual(len(context.sent), 2)
        self.assertEqual(context.sent[0][1].chain[0].url, "rendered-card-url")
        self.assertEqual(context.sent[1][1].chain[0].url, "https://example.com/a.jpg")

    async def test_target_compact_mode_overrides_job_default_per_origin(self):
        context = _FakeContext()
        storage = _FakeStorage()
        dispatcher = FeedDispatcher(
            context=context,
            config=self._build_two_target_config(),
            storage=storage,
        )
        dispatcher._resolve_messagechain_cls = lambda: _MessageChain
        dispatcher._resolve_plain_cls = lambda: _Plain

        item = {
            "job_id": "job-1",
            "guid": "item-target-compact",
            "title": "Only One Title",
            "summary": "Normal target should receive this summary.",
            "source": "Feed",
            "published_at": "2026-05-05T00:00:00+00:00",
            "link": "https://example.com/post",
        }

        result = await dispatcher.dispatch(item)

        self.assertEqual(result.success_count, 2)
        sent_by_origin = {
            origin: payload.chain[0].text
            for origin, payload in context.sent
        }
        self.assertIn(
            "Normal target should receive this summary.",
            sent_by_origin["default:FriendMessage:562506516"],
        )
        self.assertEqual(sent_by_origin["default:GroupMessage:764968756"], "Only One Title")

    async def test_display_flags_hide_image_card_meta_and_link(self):
        context = _FakeContext()
        storage = _FakeStorage()
        config = RSSConfig.from_context(
            {
                "feeds": [{"id": "feed-1", "url": "https://example.com/rss", "enabled": True}],
                "targets": [
                    {
                        "id": "target-1",
                        "platform": "qq",
                        "unified_msg_origin": "default:GroupMessage:1",
                        "enabled": True,
                    }
                ],
                "jobs": [
                    {
                        "id": "job-1",
                        "feed_ids": ["feed-1"],
                        "target_ids": ["target-1"],
                        "interval_seconds": 300,
                        "enabled": True,
                    }
                ],
                "display_source": False,
                "display_time": False,
                "display_link": False,
            }
        )
        dispatcher = FeedDispatcher(context=context, config=config, storage=storage)

        html = dispatcher._build_card_html(
            {
                "job_id": "job-1",
                "guid": "item-1",
                "title": "Title",
                "summary": "Summary",
                "source": "Feed",
                "published_at": "2026-05-05T00:00:00+00:00",
                "link": "https://example.com/post",
            }
        )

        self.assertNotIn("来源：", html)
        self.assertNotIn("时间：", html)
        self.assertNotIn("https://example.com/post", html)

    async def test_compact_mode_image_card_contains_title_only(self):
        dispatcher = FeedDispatcher(
            context=_FakeContext(),
            config=self._build_config(),
            storage=_FakeStorage(),
        )

        html = dispatcher._build_card_html(
            {
                "job_id": "job-1",
                "compact_mode_enabled": True,
                "guid": "item-compact",
                "title": "Only Title",
                "summary": "Summary should not appear.",
                "source": "Feed",
                "published_at": "2026-05-05T00:00:00+00:00",
                "link": "https://example.com/post",
            }
        )

        self.assertIn("Only Title", html)
        self.assertNotIn("Summary should not appear.", html)
        self.assertNotIn("来源：", html)
        self.assertNotIn("时间：", html)
        self.assertNotIn("https://example.com/post", html)


if __name__ == "__main__":
    unittest.main()
