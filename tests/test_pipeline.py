import asyncio
import json
import sys
import types
import unittest
from io import BytesIO
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from unittest.mock import AsyncMock, Mock
from urllib.error import HTTPError
from urllib.parse import parse_qs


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
PACKAGE_NAME = "astrbot_rss_testpkg_pipeline"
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
pipeline_module = _load_module("pipeline")
RSSConfig = config_module.RSSConfig
FeedPipeline = pipeline_module.FeedPipeline


class _DummyContext:
    def __init__(self):
        self.last_llm_kwargs = None
        self.llm_calls = 0

    async def llm_generate(self, **kwargs):
        self.llm_calls += 1
        self.last_llm_kwargs = kwargs
        return types.SimpleNamespace(
            completion_text='{"title":"中文标题","summary":"中文摘要"}'
        )

    async def get_current_chat_provider_id(self, umo):
        return "umo-provider"


class LlmRetryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.ctx = _DummyContext()
        self.config = RSSConfig(
            feeds=[], targets=[], jobs=[], llm_enabled=True, llm_provider_id="configured",
            llm_retry_attempts=2,
        )
        self.pipe = FeedPipeline(self.ctx, self.config)
        self.entry = {"title": "New GPUs released", "summary": "Two graphics cards are now available."}
        self._delays = pipeline_module._LLM_RETRY_DELAYS
        pipeline_module._LLM_RETRY_DELAYS = (0, 0, 0)

    def tearDown(self):
        pipeline_module._LLM_RETRY_DELAYS = self._delays

    async def test_digest_retries_a_bad_payload_and_keeps_the_json(self):
        self.ctx.llm_generate = AsyncMock(side_effect=[
            types.SimpleNamespace(role="err", completion_text=""),
            json.dumps(
                {"title": "12小时AI生态早报", "sections": [{"category": "硬件", "title": "新显卡发布"}]},
                ensure_ascii=False,
            ),
        ])
        result = await self.pipe.build_daily_digest_content({}, [dict(self.entry, source="A")])
        self.assertEqual(result["engine"], "llm")
        self.assertEqual(result["llm_reason"], "ok")
        self.assertEqual(result["sections"][0]["category"], "硬件")
        self.assertEqual(self.ctx.llm_generate.await_count, 2)

    async def test_digest_gives_up_after_the_configured_attempts(self):
        self.ctx.llm_generate = AsyncMock(side_effect=RuntimeError("offline"))
        result = await self.pipe.build_daily_digest_content({}, [dict(self.entry, source="A")])
        self.assertEqual(result["engine"], "fallback")
        self.assertEqual(result["llm_reason"], "exception:RuntimeError")
        self.assertEqual(self.ctx.llm_generate.await_count, 3)
        self.assertEqual(result["sections"][0]["title"], "New GPUs released")

    async def test_digest_repairs_a_key_that_lost_its_opening_quote(self):
        payload = json.dumps(
            {
                "brand": "🌠 哈雷卫星简报",
                "title": "12小时AI生态简报",
                "perks": ["混元送百亿 Tokens"],
                "sections": [{"category": "福利雷达", "title": "混元送百亿 Tokens", "summary": "各赠100亿 tokens。"}],
            },
            ensure_ascii=False,
            separators=(",", ":"),
        )
        damaged = payload.replace(',"perks":', ' ,perks":')
        self.ctx.llm_generate = AsyncMock(
            return_value=types.SimpleNamespace(role="assistant", completion_text=damaged),
        )
        result = await self.pipe.build_daily_digest_content({}, [dict(self.entry, source="A")])
        self.assertEqual(result["engine"], "llm")
        self.assertEqual(result["title"], "12小时AI生态简报")
        self.assertEqual(result["perks"], ["混元送百亿 Tokens"])
        self.assertEqual(result["sections"][0]["title"], "混元送百亿 Tokens")
        self.assertEqual(self.ctx.llm_generate.await_count, 1)

    async def test_digest_never_ships_unrepairable_json_as_the_body(self):
        self.ctx.llm_generate = AsyncMock(
            return_value=types.SimpleNamespace(role="assistant", completion_text='{"brand":"简报","sections": [ {,,, '),
        )
        result = await self.pipe.build_daily_digest_content({}, [dict(self.entry, source="A")])
        self.assertEqual(result["engine"], "fallback")
        self.assertEqual(result["llm_reason"], "invalid_payload")
        self.assertNotIn('"brand"', result["content"])
        self.assertEqual(result["sections"][0]["title"], "New GPUs released")

    async def test_aggregate_retries_a_transient_failure(self):
        self.ctx.llm_generate = AsyncMock(side_effect=[
            types.SimpleNamespace(role="err", completion_text=""),
            json.dumps(
                {"title": "显卡新闻", "sections": [
                    {"title": "新显卡发布", "summary": "两款显卡上市", "item_indices": [1]},
                ]},
                ensure_ascii=False,
            ),
        ])
        result = await self.pipe.build_aggregate_content(
            {}, [dict(self.entry, image_url="https://example.invalid/news.png")],
        )
        self.assertEqual(result["engine"], "llm")
        self.assertEqual(result["sections"][0]["title"], "新显卡发布")
        self.assertEqual(self.ctx.llm_generate.await_count, 2)

    async def test_untranslated_output_is_not_retried(self):
        self.ctx.llm_generate = AsyncMock(return_value="1. [A] New GPUs released")
        result = await self.pipe.build_daily_digest_content({}, [dict(self.entry, source="A")])
        self.assertEqual(result["llm_reason"], "untranslated")
        self.assertEqual(self.ctx.llm_generate.await_count, 1)


class TranslationRecoveryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.ctx = _DummyContext()
        self.ctx.llm_generate = AsyncMock(side_effect=RuntimeError("offline"))
        self.config = RSSConfig(
            feeds=[], targets=[], jobs=[], llm_enabled=True, llm_provider_id="configured",
            llm_retry_attempts=0,
            google_translate_enabled=True, google_translate_api_key="fixture",
        )
        self.pipe = FeedPipeline(self.ctx, self.config)
        self.entry = {"title": "New GPUs released", "summary": "Two graphics cards are now available."}
        self.google = self.pipe._google_translate_batch_blocking = Mock(
            return_value=["新显卡发布", "两款显卡现已上市。"],
        )

    async def test_untranslated_json_and_non_text_fields_reach_google_in_diagnostics_and_delivery(self):
        for result in (
            self.entry,
            {"title": "新显卡发布", "summary": self.entry["summary"]},
            {"title": ["中文"], "summary": {"text": "正文"}},
            {"title": "新製品が登場", "summary": "二つの製品が発売されました。"},
        ):
            with self.subTest(result=result):
                self.ctx.llm_generate = AsyncMock(return_value=json.dumps(result))
                report = await self.pipe.diagnose_translation(self.entry)
                self.assertEqual(report["selected_engine"], "google")
                self.assertFalse(report["llm"]["ok"])
                item = await self.pipe.process(self.entry)
                self.assertEqual(item["title"], "新显卡发布")
                self.assertEqual(item["_source_summary"], self.entry["summary"])

    async def test_synchronous_provider_failure_and_google_echo_preserve_original(self):
        self.ctx.llm_generate = Mock(side_effect=RuntimeError("provider rejected request"))
        self.google.return_value = list(self.entry.values())
        item = await self.pipe.process(self.entry)
        self.assertEqual(item["title"], self.entry["title"])
        self.google.assert_called_once()

    async def test_provider_exception_uses_google_once(self):
        item = await self.pipe.process(self.entry)
        self.assertEqual(item["title"], "新显卡发布")
        self.assertEqual(item["summary"], "两款显卡现已上市。")
        self.ctx.llm_generate.assert_awaited_once()
        self.google.assert_called_once_with(list(self.entry.values()))

    async def test_explicit_non_chinese_google_target_and_brands_are_preserved(self):
        self.config.google_translate_target_lang = "en"
        self.google.return_value = list(self.entry.values())
        item = await self.pipe.process({"title": "显卡发布", "summary": "两款产品已上市。"})
        self.assertEqual(item["title"], self.entry["title"])
        self.ctx.llm_generate = AsyncMock(return_value='{"title":"RTX 5090","summary":"新显卡发布。"}')
        item = await self.pipe.process(self.entry)
        self.assertEqual(item["title"], "RTX 5090")
        self.google.assert_called_once()

    async def test_translation_diagnostics_match_the_active_pipeline(self):
        self.google.side_effect = TimeoutError
        report = await self.pipe.diagnose_translation(self.entry)
        self.assertEqual(set(report), {"input_chars", "selected_engine", "llm", "google"})
        self.assertEqual(report["selected_engine"], "fallback")
        self.assertEqual(report["llm"]["error"], "exception:RuntimeError")
        self.assertEqual(report["google"]["error"], "timeout")
        item = await self.pipe.process(dict(self.entry, title="<b>New GPUs released</b>"))
        self.assertEqual(item["title"], self.entry["title"])
        self.assertEqual(item["summary"], self.entry["summary"])

    async def test_cancelled_task_never_starts_backups(self):
        self.ctx.llm_generate = AsyncMock(side_effect=asyncio.CancelledError)
        with self.assertRaises(asyncio.CancelledError):
            await self.pipe.process(self.entry)
        self.google.assert_not_called()

    async def test_aggregate_english_json_preserves_image_and_uses_backup_once(self):
        self.ctx.llm_generate = AsyncMock(return_value=json.dumps({
            "title": "显卡新闻", "sections": [dict(self.entry, item_indices=[1], image_index=1)],
        }))
        item = dict(self.entry, image_url="https://example.invalid/news.png")
        result = await self.pipe.build_aggregate_content({}, [item])
        self.assertEqual(result["sections"][0]["title"], "新显卡发布")
        self.assertEqual(result["sections"][0]["image_url"], item["image_url"])
        self.assertEqual(result["llm_reason"], "untranslated")
        self.ctx.llm_generate.assert_awaited_once()
        self.google.assert_called_once()

    async def test_mixed_aggregate_only_translates_failed_section_and_keeps_grouping(self):
        self.ctx.llm_generate = AsyncMock(return_value=json.dumps({
            "title": "硬件快讯",
            "sections": [
                {"title": "处理器发布", "summary": "两家媒体报道了同一事件。", "item_indices": [1, 2]},
                dict(self.entry, item_indices=[3], image_index=3),
            ],
        }))
        result = await self.pipe.build_aggregate_content({}, [
            {"title": "First CPU source"}, {"title": "Second CPU source"},
            dict(self.entry, image_url="https://example.invalid/3.jpg"),
        ])
        self.google.assert_called_once_with(list(self.entry.values()))
        self.assertEqual(result["title"], "硬件快讯")
        self.assertEqual(result["sections"][0]["item_indices"], [1, 2])
        self.assertEqual(result["sections"][1]["image_url"], "https://example.invalid/3.jpg")
        self.assertIn("新显卡发布", result["content"])
        self.assertNotIn("New GPUs released", result["content"])

    async def test_google_rate_limit_reports_status_without_response_body(self):
        pipe = FeedPipeline(self.ctx, self.config)
        pipe._build_google_opener = Mock()
        pipe._build_google_opener.return_value.open.side_effect = HTTPError(
            "https://example.invalid/", 429, "rate limited", {}, BytesIO(b"private"),
        )
        report = await pipe.diagnose_translation(self.entry)
        self.assertEqual(report["google"]["error"], "http:429")
        self.assertEqual(report["selected_engine"], "fallback")
        self.assertNotIn("private", str(report))

    async def test_google_timeout_preserves_news_across_all_delivery_modes(self):
        self.google.side_effect = TimeoutError
        result = await self.pipe.process(self.entry)
        aggregate = await self.pipe.build_aggregate_content({}, [self.entry])
        digest = await self.pipe.build_daily_digest_content({}, [self.entry])
        self.assertEqual(result["title"], self.entry["title"])
        self.assertEqual(aggregate["sections"][0]["title"], self.entry["title"])
        self.assertIn(self.entry["title"], digest["content"])

    async def test_missing_google_row_does_not_shift_digest_titles(self):
        pipe = FeedPipeline(self.ctx, self.config)
        pipe._build_google_opener = Mock()
        response = {"data": {"translations": [{"translatedText": "第一条"}, {}, {"translatedText": "第三条"}]}}
        opener = pipe._build_google_opener.return_value
        opener.open.return_value = BytesIO(json.dumps(response).encode())
        items = [{"title": title, "source": "A"} for title in ("First", "Second", "Third")]
        result = await pipe.build_daily_digest_content({}, items)
        self.assertEqual(parse_qs(opener.open.call_args.args[0].data.decode())["q"], ["First", "Second", "Third"])
        self.assertEqual(result["content"], "1. [A] 第一条\n2. [A] Second\n3. [A] 第三条")

    async def test_digest_timeout_preserves_completed_titles_and_original_for_remainder(self):
        self.config.google_translate_timeout_seconds = 0.05

        async def delayed(texts):
            if texts[0] == "News 0":
                return ["译文"] * len(texts), "ok"
            await asyncio.Event().wait()

        self.pipe._google_texts = delayed
        items = [{"title": f"News {i}", "source": "A"} for i in range(65)]
        result = await asyncio.wait_for(self.pipe.build_daily_digest_content({"max_items": 65}, items), 1)
        self.assertEqual(result["content"].splitlines()[-2:], ["64. [A] 译文", "65. [A] News 64"])

    async def test_error_role_never_publishes_provider_body(self):
        self.ctx.llm_generate = AsyncMock(return_value=types.SimpleNamespace(
            role="err", completion_text="供应商错误：private",
        ))
        self.google.return_value = ["新显卡发布"]
        result = await self.pipe.build_daily_digest_content({}, [dict(self.entry, source="A")])
        self.assertEqual(result["content"], "1. [A] 新显卡发布")
        self.assertEqual(result["llm_reason"], "invalid_payload")

    async def test_chinese_source_label_does_not_hide_an_english_digest(self):
        self.ctx.llm_generate = AsyncMock(return_value="1. [硬件新闻] New GPUs released")
        self.google.return_value = ["新显卡发布"]
        result = await self.pipe.build_daily_digest_content({}, [dict(self.entry, source="硬件新闻")])
        self.assertEqual(result["content"], "1. [硬件新闻] 新显卡发布")
        self.assertEqual(result["llm_reason"], "untranslated")

    async def test_empty_or_error_response_and_summary_only_reach_google(self):
        self.google.return_value = ["两款显卡现已上市。"]
        self.ctx.llm_generate = AsyncMock(return_value={"error": "offline", "text": "不可使用的响应"})
        result = await self.pipe.process({"summary": self.entry["summary"]})
        self.assertNotIn("title", result)
        self.assertEqual(result["summary"], "两款显卡现已上市。")
        self.google.assert_called_once_with([self.entry["summary"]])

    async def test_chinese_summary_can_include_a_japanese_product_name(self):
        self.ctx.llm_generate = AsyncMock(return_value=json.dumps({
            "title": "游戏新品发布", "summary": "新作《テスト》将于下周登陆多个平台。",
        }))
        item = await self.pipe.process(self.entry)
        self.assertEqual(item["title"], "游戏新品发布")
        self.google.assert_not_called()

    async def test_digest_batches_foreign_titles_and_preserves_untranslated_rows(self):
        self.google.return_value = ["新显卡发布", "More graphics cards arrive"]
        items = [
            dict(self.entry, feed_title="A"),
            {"title": "硬件更新", "feed_title": "B"},
            {"title": "More graphics cards arrive", "feed_title": "C"},
        ]
        result = await self.pipe.build_daily_digest_content({}, items)
        self.google.assert_called_once_with([self.entry["title"], items[2]["title"]])
        self.assertEqual(result["content"], "1. [A] 新显卡发布\n2. [B] 硬件更新\n3. [C] More graphics cards arrive")
        self.assertEqual(result["engine"], "fallback")
        self.ctx.llm_generate.assert_awaited_once()
        self.assertEqual(items[0]["title"], "New GPUs released")

    async def test_empty_response_object_and_foreign_digest_are_not_deliverable_text(self):
        self.google.side_effect = RuntimeError("unavailable")
        for response in (types.SimpleNamespace(completion_text=""), "1. Two new GPUs released"):
            with self.subTest(response=response):
                self.ctx.llm_generate = AsyncMock(return_value=response)
                result = await self.pipe.build_daily_digest_content({}, [dict(self.entry, source="A")])
                self.assertEqual(result["content"], "1. [A] New GPUs released")

    async def test_custom_english_digest_remains_valid(self):
        self.ctx.llm_generate = AsyncMock(return_value="1. New GPUs released")
        result = await self.pipe.build_daily_digest_content(
            {"prompt_template": "Write an English bulletin: {items}"}, [self.entry],
        )
        self.assertEqual(result["engine"], "llm")
        self.google.assert_not_called()


class PipelineTests(unittest.IsolatedAsyncioTestCase):
    async def test_llm_uses_configured_provider_id_and_translates_title_summary(self):
        ctx = _DummyContext()
        cfg = RSSConfig(
            feeds=[],
            targets=[],
            jobs=[],
            llm_enabled=True,
            llm_provider_id="manual-provider",
            llm_profile="rss_enrich",
            llm_timeout_seconds=5,
            max_input_chars=2000,
        )
        pipe = FeedPipeline(ctx, cfg)

        out = await pipe.process({"title": "Hello", "summary": "World"})

        self.assertEqual(out.get("title"), "中文标题")
        self.assertEqual(out.get("summary"), "中文摘要")
        self.assertEqual(ctx.last_llm_kwargs.get("chat_provider_id"), "manual-provider")

    async def test_llm_success_should_not_call_google(self):
        ctx = _DummyContext()
        cfg = RSSConfig(
            feeds=[],
            targets=[],
            jobs=[],
            llm_enabled=True,
            llm_provider_id="manual-provider",
            google_translate_enabled=True,
            google_translate_api_key="k",
        )
        pipe = FeedPipeline(ctx, cfg)

        calls = {"google": 0}

        async def google_mock(_source):
            calls["google"] += 1
            return {"title": "谷歌标题", "summary": "谷歌摘要"}, "ok"

        pipe._try_google_translate_fields = google_mock

        out = await pipe.process({"title": "Hello", "summary": "World"})

        self.assertEqual(out.get("title"), "中文标题")
        self.assertEqual(out.get("summary"), "中文摘要")
        self.assertEqual(calls["google"], 0)

    async def test_fallback_to_google_when_llm_times_out(self):
        class TimeoutContext(_DummyContext):
            async def llm_generate(self, **kwargs):
                await asyncio.sleep(0.05)
                return types.SimpleNamespace(completion_text='{"title":"慢","summary":"慢"}')

        ctx = TimeoutContext()
        cfg = RSSConfig(
            feeds=[],
            targets=[],
            jobs=[],
            llm_enabled=True,
            llm_provider_id="manual-provider",
            llm_timeout_seconds=0.01,
            google_translate_enabled=True,
            google_translate_api_key="k",
        )
        pipe = FeedPipeline(ctx, cfg)

        calls = {"google": 0}

        async def google_mock(_source):
            calls["google"] += 1
            return {"title": "谷歌标题", "summary": "谷歌摘要"}, "ok"

        pipe._try_google_translate_fields = google_mock

        out = await pipe.process({"title": "Hello", "summary": "World"})

        self.assertEqual(out.get("title"), "谷歌标题")
        self.assertEqual(out.get("summary"), "谷歌摘要")
        self.assertEqual(calls["google"], 1)

    async def test_google_direct_when_llm_disabled(self):
        ctx = _DummyContext()
        cfg = RSSConfig(
            feeds=[],
            targets=[],
            jobs=[],
            llm_enabled=False,
            google_translate_enabled=True,
            google_translate_api_key="k",
        )
        pipe = FeedPipeline(ctx, cfg)
        async def google_mock(_source):
            return {"title": "直连标题", "summary": "直连摘要"}, "ok"

        pipe._try_google_translate_fields = google_mock

        out = await pipe.process({"title": "Hello", "summary": "World"})

        self.assertEqual(out.get("title"), "直连标题")
        self.assertEqual(out.get("summary"), "直连摘要")
        self.assertEqual(ctx.llm_calls, 0)

    async def test_disabled_translation_preserves_the_original_entry(self):
        cfg = RSSConfig(feeds=[], targets=[], jobs=[])
        pipe = FeedPipeline(_DummyContext(), cfg)
        entry = {"title": "Original title"}
        self.assertIs(await pipe.process(entry), entry)
        self.assertEqual(pipe.context.llm_calls, 0)

    async def test_prompt_uses_cleaned_content_without_html_tags(self):
        ctx = _DummyContext()
        cfg = RSSConfig(
            feeds=[],
            targets=[],
            jobs=[],
            llm_enabled=True,
            llm_provider_id="manual-provider",
            llm_timeout_seconds=5,
        )
        pipe = FeedPipeline(ctx, cfg)

        await pipe.process(
            {
                "title": 'AMD "Medusa Point"',
                "summary": 'AMD &quot;<a href="https://example.com">Medusa</a>&quot; test',
            }
        )

        prompt = str(ctx.last_llm_kwargs.get("prompt", ""))
        self.assertIn('AMD "Medusa Point"', prompt)
        self.assertIn('AMD " Medusa " test', prompt)
        self.assertNotIn("<a href", prompt)
        self.assertNotIn("&quot;", prompt)

    async def test_build_daily_digest_content_uses_llm_prompt(self):
        ctx = _DummyContext()

        async def digest_llm_generate(**kwargs):
            ctx.last_llm_kwargs = kwargs
            return types.SimpleNamespace(completion_text="1. [TechPowerUp] AMD 推出新 CPU")

        ctx.llm_generate = digest_llm_generate
        cfg = RSSConfig(
            feeds=[],
            targets=[],
            jobs=[],
            llm_enabled=True,
            llm_provider_id="manual-provider",
            llm_timeout_seconds=5,
        )
        pipe = FeedPipeline(ctx, cfg)

        result = await pipe.build_daily_digest_content(
            {
                "title": "芯片日报",
                "prompt_template": "标题：{title}\n窗口：{window_start}-{window_end}\n最多：{max_items}\n条目：\n{items}",
                "window_start_text": "2026-03-27 09:00",
                "window_end_text": "2026-03-28 09:00",
                "max_items": 5,
            },
            [
                {
                    "feed_title": "TechPowerUp",
                    "title": "AMD launches CPU",
                    "summary": "Summary",
                    "link": "https://example.com/1",
                    "published_at": "2026-03-28T00:00:00+00:00",
                }
            ],
            unified_msg_origin="qq:group:1",
        )

        self.assertEqual(result["engine"], "llm")
        self.assertIn("AMD 推出新 CPU", result["content"])
        self.assertIn("芯片日报", str(ctx.last_llm_kwargs.get("prompt", "")))
        self.assertIn("2026-03-27 09:00", str(ctx.last_llm_kwargs.get("prompt", "")))

    async def test_build_daily_digest_content_uses_digest_timeout_override(self):
        class SlowContext(_DummyContext):
            async def llm_generate(self, **kwargs):
                await asyncio.sleep(0.05)
                self.last_llm_kwargs = kwargs
                return types.SimpleNamespace(completion_text="1. [TechPowerUp] 中文日报")

        ctx = SlowContext()
        cfg = RSSConfig(
            feeds=[],
            targets=[],
            jobs=[],
            llm_enabled=True,
            llm_provider_id="manual-provider",
            llm_timeout_seconds=0.01,
        )
        pipe = FeedPipeline(ctx, cfg)

        result = await pipe.build_daily_digest_content(
            {
                "title": "芯片日报",
                "window_start_text": "2026-03-27 09:00",
                "window_end_text": "2026-03-28 09:00",
                "max_items": 5,
                "llm_timeout_seconds": 1,
            },
            [
                {
                    "feed_title": "TechPowerUp",
                    "title": "AMD launches CPU",
                    "summary": "Summary",
                    "link": "https://example.com/1",
                    "published_at": "2026-03-28T00:00:00+00:00",
                }
            ],
            unified_msg_origin="qq:group:1",
        )

        self.assertEqual(result["engine"], "llm")
        self.assertIn("中文日报", result["content"])

    async def test_build_daily_digest_content_falls_back_to_numbered_titles(self):
        ctx = _DummyContext()
        cfg = RSSConfig(
            feeds=[],
            targets=[],
            jobs=[],
            llm_enabled=False,
        )
        pipe = FeedPipeline(ctx, cfg)

        result = await pipe.build_daily_digest_content(
            {
                "title": "芯片日报",
                "window_start_text": "2026-03-27 09:00",
                "window_end_text": "2026-03-28 09:00",
                "max_items": 5,
            },
            [
                {
                    "feed_title": "TechPowerUp",
                    "title": "AMD launches CPU",
                    "summary": "Summary",
                    "link": "https://example.com/1",
                    "published_at": "2026-03-28T00:00:00+00:00",
                }
            ],
            unified_msg_origin="qq:group:1",
        )

        self.assertEqual(result["engine"], "fallback")
        self.assertEqual(result["content"], "1. [TechPowerUp] AMD launches CPU")

    async def test_fallback_to_cleaned_english_when_llm_and_google_fail(self):
        class FailingContext(_DummyContext):
            async def llm_generate(self, **kwargs):
                raise RuntimeError("boom")

        ctx = FailingContext()
        cfg = RSSConfig(
            feeds=[],
            targets=[],
            jobs=[],
            llm_enabled=True,
            llm_provider_id="manual-provider",
            google_translate_enabled=True,
            google_translate_api_key="k",
            llm_timeout_seconds=1,
            google_translate_timeout_seconds=1,
        )
        pipe = FeedPipeline(ctx, cfg)

        async def fail_google(_source):
            return {}, "exception:RuntimeError"

        pipe._try_google_translate_fields = fail_google

        out = await pipe.process(
            {
                "title": "English Title",
                "summary": 'A &quot;<a href="https://x">link</a>&quot; remains',
            }
        )

        self.assertEqual(out.get("title"), "English Title")
        self.assertEqual(out.get("summary"), 'A " link " remains')


if __name__ == "__main__":
    unittest.main()
