"""插件身份解析。

AstrBot 用 ``metadata.yaml`` 的 ``name`` 作为插件身份，Page 桥接
(``window.AstrBotPluginPage``) 也按该身份拼出 ``/api/plug/<name>/...``。
插件目录名、模块包名可能与之不同（例如 fork 改名后目录仍是旧名），
因此 Page API 需要按全部候选身份注册路由。
"""

from __future__ import annotations

import re
from pathlib import Path


LEGACY_PLUGIN_NAME = "astrbot_plugin_rss_forwarder"
_METADATA_NAME_RE = re.compile(r"^name:\s*(\S+)\s*$", re.MULTILINE)


def _metadata_plugin_name() -> str:
    try:
        text = Path(__file__).with_name("metadata.yaml").read_text(encoding="utf-8")
    except OSError:
        return ""
    match = _METADATA_NAME_RE.search(text)
    return match.group(1).strip("'\"") if match else ""


def route_prefixes(package: str) -> tuple[str, ...]:
    """返回 Page API 路由前缀，按 metadata 名、包名、旧名去重。"""
    names = (
        _metadata_plugin_name(),
        str(package or "").rsplit(".", 1)[-1],
        LEGACY_PLUGIN_NAME,
    )
    return tuple(dict.fromkeys(name for name in names if name))
