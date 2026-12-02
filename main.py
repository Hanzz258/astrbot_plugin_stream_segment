from __future__ import annotations

import asyncio
import importlib
import math
import random
import re
from collections.abc import AsyncGenerator
from typing import Any

from astrbot.api import logger
from astrbot.api.event import AstrMessageEvent, MessageChain
from astrbot.api.message_components import BaseMessageComponent, Plain
from astrbot.api.star import Context, Star

DEFAULT_REGEX = r"[^\r\n]*?[。？！~…]+|[^\r\n]+"
DEFAULT_SPLIT_WORDS = ["。", "？", "！", "~", "…"]
DEFAULT_INTERVAL = (1.5, 3.5)
DEFAULT_LOG_BASE = 2.6

_ORIG_ATTR = "_stream_segment_original"
_PLUGIN_ATTR = "_stream_segment_plugin"

# Platforms whose send_streaming implements `use_fallback=True` real-time segmenting.
_TARGET_EVENT_SPECS: tuple[tuple[str, str], ...] = (
    (
        "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_message_event",
        "AiocqhttpMessageEvent",
    ),
    (
        "astrbot.core.platform.sources.weixin_oc.weixin_oc_event",
        "WeixinOCMessageEvent",
    ),
    (
        "astrbot.core.platform.sources.slack.slack_event",
        "SlackMessageEvent",
    ),
    (
        "astrbot.core.platform.sources.line.line_event",
        "LineMessageEvent",
    ),
    (
        "astrbot.core.platform.sources.mattermost.mattermost_event",
        "MattermostMessageEvent",
    ),
    (
        "astrbot.core.platform.sources.misskey.misskey_event",
        "MisskeyPlatformEvent",
    ),
)


def _parse_interval(value: Any) -> tuple[float, float]:
    if isinstance(value, (int, float)) and math.isfinite(value):
        v = max(0.0, float(value))
        return v, v

    if isinstance(value, (list, tuple)) and value:
        try:
            nums = [
                max(0.0, float(x)) for x in value[:2] if math.isfinite(float(x))
            ]
            if len(nums) == 1:
                return nums[0], nums[0]
            if len(nums) >= 2:
                return (min(nums[0], nums[1]), max(nums[0], nums[1]))
        except (TypeError, ValueError):
            return DEFAULT_INTERVAL

    if isinstance(value, str):
        parts = [p for p in value.replace(" ", "").split(",") if p]
        try:
            nums = [max(0.0, float(p)) for p in parts[:2]]
            if nums and all(math.isfinite(n) for n in nums):
                if len(nums) == 1:
                    return nums[0], nums[0]
                return (min(nums[0], nums[1]), max(nums[0], nums[1]))
        except ValueError:
            pass

    return DEFAULT_INTERVAL


def _resolve_log_base(value: Any) -> float:
    try:
        base = float(value)
    except (TypeError, ValueError):
        return DEFAULT_LOG_BASE
    if not math.isfinite(base) or base <= 1.0:
        return DEFAULT_LOG_BASE
    return base


def _word_count(text: str) -> int:
    if all(ord(c) < 128 for c in text):
        return len(text.split())
    return len([c for c in text if c.isalnum()])


def _calc_interval(seg_cfg: dict[str, Any], text: str | None) -> float:
    method = seg_cfg.get("interval_method", "random")
    if method == "log":
        if text is not None:
            wc = _word_count(text)
            base = _resolve_log_base(seg_cfg.get("log_base", DEFAULT_LOG_BASE))
            i = math.log(wc + 1, base)
            return random.uniform(i, i + 0.5)
        return random.uniform(1.0, 1.75)

    low, high = _parse_interval(seg_cfg.get("interval", "1.5,3.5"))
    return random.uniform(low, high)


def _compile_splitter(
    seg_cfg: dict[str, Any],
) -> tuple[str, re.Pattern[str] | None, list[str]]:
    split_mode = str(seg_cfg.get("split_mode") or "regex")
    if split_mode == "words":
        raw_words = seg_cfg.get("split_words") or DEFAULT_SPLIT_WORDS
        words = sorted(
            [w for w in raw_words if isinstance(w, str) and w],
            key=len,
            reverse=True,
        )
        if not words:
            return "words", None, []
        escaped = [re.escape(w) for w in words]
        pattern = re.compile(f".*?(?:{'|'.join(escaped)})|.+$", re.DOTALL)
        return "words", pattern, words

    regex_str = seg_cfg.get("regex") or DEFAULT_REGEX
    try:
        pattern = re.compile(regex_str, re.DOTALL | re.MULTILINE)
    except re.error as e:
        logger.error(
            f"[stream_segment] Invalid segmented_reply regex {regex_str!r}: {e}; "
            "falling back to default."
        )
        pattern = re.compile(DEFAULT_REGEX, re.DOTALL | re.MULTILINE)
    return "regex", pattern, []


def _compile_cleanup(seg_cfg: dict[str, Any]) -> re.Pattern[str] | None:
    rule = seg_cfg.get("content_cleanup_rule")
    if not rule or not isinstance(rule, str):
        return None
    try:
        return re.compile(rule)
    except re.error as e:
        logger.error(
            f"[stream_segment] Invalid content_cleanup_rule {rule!r}: {e}; "
            "skipping cleanup."
        )
        return None


def _extract_segments(
    buffer: str,
    pattern: re.Pattern[str] | None,
    *,
    final: bool,
) -> tuple[list[str], str]:
    if not buffer:
        return [], ""

    if pattern is None:
        return ([buffer], "") if final else ([], buffer)

    matches = list(pattern.finditer(buffer))
    if not matches:
        if final:
            return ([buffer], "") if buffer.strip() else ([], "")
        return [], buffer

    if final:
        segments = [m.group(0) for m in matches if m.group(0)]
        tail = buffer[matches[-1].end() :]
        if tail.strip():
            segments.append(tail)
        return segments, ""

    last = matches[-1]
    if last.end() < len(buffer):
        ready = [m.group(0) for m in matches if m.group(0)]
        return ready, buffer[last.end() :]

    if len(matches) >= 2:
        ready = [m.group(0) for m in matches[:-1] if m.group(0)]
        return ready, buffer[matches[-2].end() :]

    return [], buffer


def _clean_segment(
    seg: str,
    split_mode: str,
    split_words: list[str],
    cleanup_pattern: re.Pattern[str] | None,
) -> str:
    if split_mode == "words" and split_words:
        for word in split_words:
            if seg.endswith(word):
                seg = seg[: -len(word)]
                break

    seg = seg.strip()
    if cleanup_pattern is not None and seg:
        seg = cleanup_pattern.sub("", seg).strip()
    return seg


class Main(Star):
    def __init__(self, context: Context) -> None:
        super().__init__(context)
        self._patched_classes: list[type[AstrMessageEvent]] = []
        self._install_patches()

    def _get_seg_config(self, event: AstrMessageEvent) -> dict[str, Any]:
        try:
            umo = getattr(event, "unified_msg_origin", None)
            cfg = self.context.get_config(umo=umo) if umo else self.context.get_config()
            if cfg is not None and hasattr(cfg, "get"):
                platform_settings = cfg.get("platform_settings") or {}
                if hasattr(platform_settings, "get"):
                    return platform_settings.get("segmented_reply") or {}
        except Exception as e:
            logger.warning(
                f"[stream_segment] Failed to read segmented_reply config: {e}"
            )
        return {}

    def _patch_event_class(self, event_cls: type[AstrMessageEvent]) -> None:
        current = event_cls.send_streaming
        original = getattr(current, _ORIG_ATTR, current)

        plugin_ref = self

        async def patched_send_streaming(
            event_self: AstrMessageEvent,
            generator: AsyncGenerator[MessageChain, None],
            use_fallback: bool = False,
        ):
            if not use_fallback:
                return await original(event_self, generator, use_fallback=False)

            seg_cfg = plugin_ref._get_seg_config(event_self)
            if not seg_cfg.get("enable", True):
                return await original(event_self, generator, use_fallback=True)

            split_mode, split_pattern, split_words = _compile_splitter(seg_cfg)
            cleanup_pattern = _compile_cleanup(seg_cfg)

            loop = asyncio.get_running_loop()
            last_send_ts: float | None = None
            text_buffer = ""

            def is_aborted() -> bool:
                return bool(
                    event_self.is_stopped()
                    and event_self.get_extra("agent_stop_requested")
                )

            async def pace_before_send(text_for_interval: str | None) -> bool:
                nonlocal last_send_ts
                if last_send_ts is not None:
                    target = _calc_interval(seg_cfg, text_for_interval)
                    remaining = target - (loop.time() - last_send_ts)
                    if remaining > 0:
                        await asyncio.sleep(remaining)
                return not is_aborted()

            async def send_text_segments(segments: list[str]) -> bool:
                nonlocal last_send_ts
                for raw_seg in segments:
                    cleaned = _clean_segment(
                        raw_seg,
                        split_mode,
                        split_words,
                        cleanup_pattern,
                    )
                    if not cleaned:
                        continue
                    if not await pace_before_send(cleaned):
                        return False
                    try:
                        await event_self.send(MessageChain([Plain(cleaned)]))
                        last_send_ts = loop.time()
                    except Exception as e:
                        logger.error(
                            f"[stream_segment] Failed to send text segment: {e}",
                            exc_info=True,
                        )
                return True

            async def flush_buffer(*, final: bool) -> bool:
                nonlocal text_buffer
                ready, text_buffer = _extract_segments(
                    text_buffer,
                    split_pattern,
                    final=final,
                )
                if not ready:
                    return True
                return await send_text_segments(ready)

            async def send_non_plain(comp: BaseMessageComponent) -> bool:
                nonlocal last_send_ts
                if not await pace_before_send(None):
                    return False
                try:
                    await event_self.send(MessageChain(chain=[comp]))
                    last_send_ts = loop.time()
                except Exception as e:
                    logger.error(
                        f"[stream_segment] Failed to send component {comp!r}: {e}",
                        exc_info=True,
                    )
                return True

            aborted = False
            async for chain in generator:
                if not isinstance(chain, MessageChain):
                    continue
                if getattr(chain, "type", None) == "break":
                    if not await flush_buffer(final=True):
                        aborted = True
                        break
                    continue

                for comp in chain.chain:
                    if isinstance(comp, Plain):
                        if not comp.text:
                            continue
                        text_buffer += comp.text
                        if not await flush_buffer(final=False):
                            aborted = True
                            break
                    else:
                        if not await flush_buffer(final=True):
                            aborted = True
                            break
                        if not await send_non_plain(comp):
                            aborted = True
                            break

                if aborted:
                    break

            if not aborted and text_buffer:
                await flush_buffer(final=True)

            return await AstrMessageEvent.send_streaming(
                event_self,
                generator,
                use_fallback,
            )

        setattr(patched_send_streaming, _ORIG_ATTR, original)
        setattr(patched_send_streaming, _PLUGIN_ATTR, self)
        event_cls.send_streaming = patched_send_streaming
        self._patched_classes.append(event_cls)

    def _install_patches(self) -> None:
        patched_names: list[str] = []
        for module_path, class_name in _TARGET_EVENT_SPECS:
            try:
                module = importlib.import_module(module_path)
                event_cls = getattr(module, class_name, None)
            except Exception as e:
                logger.debug(
                    f"[stream_segment] Skipped optional adapter {class_name}: {e}"
                )
                continue

            if (
                isinstance(event_cls, type)
                and issubclass(event_cls, AstrMessageEvent)
                and event_cls.send_streaming is not AstrMessageEvent.send_streaming
            ):
                self._patch_event_class(event_cls)
                patched_names.append(class_name)

        if patched_names:
            logger.info(
                "[stream_segment] Installed WebUI-driven real-time streaming "
                f"segmentation for: {', '.join(patched_names)}"
            )
        else:
            logger.warning(
                "[stream_segment] No supported fallback streaming adapters found."
            )

    async def terminate(self) -> None:
        restored_names: list[str] = []
        for event_cls in self._patched_classes:
            current = event_cls.send_streaming
            if getattr(current, _PLUGIN_ATTR, None) is self:
                original = getattr(current, _ORIG_ATTR, None)
                if callable(original):
                    event_cls.send_streaming = original
                    restored_names.append(event_cls.__name__)
        self._patched_classes.clear()
        if restored_names:
            logger.info(
                "[stream_segment] Restored original send_streaming for: "
                f"{', '.join(restored_names)}"
            )
