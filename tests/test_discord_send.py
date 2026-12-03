from __future__ import annotations

import pytest

import discord_send
from alerting_enabled import ENV_VAR


def test_chunk_message_keeps_short_messages_whole() -> None:
    assert discord_send.chunk_message("hello") == ["hello"]


def test_chunk_message_splits_long_messages() -> None:
    message = "a" * 2100

    chunks = discord_send.chunk_message(message)

    assert len(chunks) == 2
    assert all(len(chunk) <= 2000 for chunk in chunks)
    assert "".join(chunks) == message


def test_discord_send_is_a_noop_when_alerts_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(ENV_VAR, raising=False)
    called: dict[str, str] = {}

    def fake_post(url, json, timeout):  # type: ignore[no-untyped-def]
        called["url"] = url
        raise AssertionError("discord_send must not post when alerts are disabled")

    monkeypatch.setattr(discord_send.requests, "post", fake_post)

    discord_send.discord_send("should not be sent", webhook_url="https://example.invalid/hook")

    assert called == {}