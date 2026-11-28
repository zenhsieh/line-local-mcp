from __future__ import annotations

import json
from pathlib import Path

from line_local_mcp.cockpit import (
    _handle_input,
    _injection_badge,
    _width,
    reconcile_todos,
    toggle_injection,
)
from line_local_mcp.pipeline import (
    _append_jsonl,
    inject_pending,
    injection_active,
    injection_switch,
    load_profile,
    set_injection_switch,
)


def make(tmp_path: Path, *, injection: bool, payload: str = "event") -> object:
    config = tmp_path / "pipeline.toml"
    block = (
        f"""
[profiles.client.injection]
enabled = true
target_strategy = "explicit"
target = "reviewer"
payload = "{payload}"
agent_command = ["{tmp_path / "fake-agent.sh"}", "{{target}}", "{{prompt}}"]
"""
        if injection
        else ""
    )
    config.write_text(
        f"""
[profiles.client]
project_label = "Client"
contact = "Client"
state_dir = "{tmp_path / "state"}"
todo_file = "{tmp_path / "tasks.md"}"
[profiles.client.mcp]
command = ["/bin/true"]
{block}
""",
        encoding="utf-8",
    )
    script = tmp_path / "fake-agent.sh"
    script.write_text('#!/bin/sh\nprintf \'%s\\n\' "$2" >> "$(dirname "$0")/delivered.log"\n')
    script.chmod(0o700)
    return load_profile(config, "client")


def event(text: str) -> dict:
    return {
        "messages": [{"time": "2026-01-01 10:00", "from": "Client", "type": "text", "text": text}]
    }


def test_switch_off_pauses_without_consuming_backlog(tmp_path):
    profile = make(tmp_path, injection=True)
    _append_jsonl(profile.inbox_file, event("one"))
    assert injection_switch(profile) is None
    assert injection_active(profile)

    set_injection_switch(profile, False)
    assert inject_pending(profile) == {"sent": 0, "failed": 0, "disabled": 0, "paused": 1}
    assert not (tmp_path / "delivered.log").exists()
    assert not profile.injection_state_file.exists()  # nothing marked seen while paused


def test_switch_on_skips_backlog_and_delivers_only_new_events(tmp_path):
    profile = make(tmp_path, injection=True)
    _append_jsonl(profile.inbox_file, event("arrived while paused"))
    set_injection_switch(profile, False)
    result = set_injection_switch(profile, True)
    assert result["backlog_skipped"] == 1
    assert inject_pending(profile)["sent"] == 0  # backlog was not replayed

    _append_jsonl(profile.inbox_file, event("fresh"))
    assert inject_pending(profile)["sent"] == 1
    delivered = (tmp_path / "delivered.log").read_text()
    assert "fresh" in delivered and "arrived while paused" not in delivered


def test_unconfigured_profile_has_no_switch(tmp_path):
    profile = make(tmp_path, injection=False)
    assert not profile.injection_configured
    assert toggle_injection(profile) is None
    assert _injection_badge(profile, True)[0].strip() == "注入 —"
    assert inject_pending(profile)["disabled"] == 1


def test_dashboard_key_and_click_toggle(tmp_path):
    profile = make(tmp_path, injection=True)
    assert injection_active(profile)
    _handle_input("i", "pending", 0, 11, profile)
    assert injection_active(profile) is False
    assert json.loads(profile.injection_override_file.read_text())["enabled"] is False
    # arrow keys carry an ESC prefix and must not toggle
    _handle_input("\x1b[C", "pending", 0, 11, profile)
    assert injection_active(profile) is False
    # a click on the badge (just right of the three tabs) toggles back on
    x = (
        _width(" 待辦 99 ")
        + 2
        + _width(" 待核准 99 ")
        + 2
        + _width(" 完成 99 ")
        + 2
        + 3
    )
    _handle_input(f"\x1b[<0;{x};11M", "pending", 0, 11, profile)
    assert injection_active(profile) is True


def test_clicking_status_row_and_review_tab_select_review(tmp_path):
    profile = make(tmp_path, injection=False)
    assert _handle_input("\x1b[<0;4;1M", "pending", 3, 11, profile) == ("review", 0)

    x = _width(" 待辦 99 ") + 2 + 3
    assert _handle_input(f"\x1b[<0;{x};11M", "completed", 2, 11, profile) == ("review", 0)

def test_task_summary_payload_keeps_full_conversation_out_of_agent_context(tmp_path):
    profile = make(tmp_path, injection=True, payload="task-summary")
    _append_jsonl(
        profile.inbox_file,
        {
            "messages": [
                {
                    "time": "2026-01-01 10:00",
                    "from": "Client",
                    "type": "text",
                    "text": "Action needed",
                },
                {
                    "time": "2026-01-01 10:01",
                    "from": "Client",
                    "type": "text",
                    "text": "private follow-up must stay in customer cockpit",
                },
            ],
            "attachments": [],
        },
    )
    # one task per message (since 2026-09-21): the batch makes two tasks,
    # but injection still sends one task-summary per inbox event
    assert reconcile_todos(profile)["created"] == 2
    assert inject_pending(profile)["sent"] == 1
    delivered = (tmp_path / "delivered.log").read_text()
    assert "Action needed" in delivered
    assert "message_count" in delivered
    assert "private follow-up must stay in customer cockpit" not in delivered


def test_compact_payload_is_one_short_line_per_item():
    from line_local_mcp.pipeline import _event_compact

    event = {
        "attachments": [
            {"available": True, "kind": "image", "media_id": "111", "time": "2026-10-14 12:22"},
            {"available": False, "kind": "file", "media_id": "222", "filename": "a.pdf", "time": "2026-10-14 12:23"},
        ],
        "messages": [
            {"text": "感謝", "time": "2026-10-14 12:21", "type": "text"},
            {"text": "", "time": "2026-10-14 12:21", "type": "image"},
        ],
    }
    assert _event_compact(event) == "12:21 感謝 / 12:22 [圖 111] / 12:23 [檔✗ 222 a.pdf]"


def test_compact_speaker_and_multi_time_options():
    from line_local_mcp.pipeline import _event_compact

    one = {"attachments": [], "messages": [
        {"from": "Alice", "text": "Sounds good!", "time": "2026-01-05 10:01", "type": "text"}]}
    assert _event_compact(one) == "10:01 Sounds good!"  # default unchanged
    assert _event_compact(one, speaker=True, time="multi") == "Alice：Sounds good!"
    assert _event_compact(one, time="multi") == "Sounds good!"
    assert _event_compact(one, speaker=True) == "10:01 Alice：Sounds good!"

    many = {
        "attachments": [{"available": True, "kind": "image", "media_id": "123", "from": "Bob",
                         "time": "2026-01-05 10:02"}],
        "messages": [{"from": "Alice", "text": "Sounds good!", "time": "2026-01-05 10:01", "type": "text"},
                     {"from": "", "text": "no name", "time": "2026-01-05 10:03", "type": "text"}],
    }
    assert _event_compact(many, speaker=True, time="multi") == (
        "10:01 Alice：Sounds good! / 10:02 Bob：[圖 123] / 10:03 no name"
    )


def test_compact_options_parse_and_validate(tmp_path):
    import pytest

    from line_local_mcp.pipeline import load_profile

    base = """
[profiles.p]
project_label = "P"
contact = "C"
state_dir = "{d}/s"
todo_file = "{d}/t.md"
source = "jsonl"
source_file = "{d}/e.jsonl"
[profiles.p.injection]
payload = "compact"
{extra}
"""
    cfg = tmp_path / "a.toml"
    cfg.write_text(base.format(d=tmp_path, extra=""))
    p = load_profile(cfg, "p")
    assert (p.compact_speaker, p.compact_time) == (False, "always")
    cfg.write_text(base.format(d=tmp_path, extra='compact_speaker = true\ncompact_time = "multi"'))
    p = load_profile(cfg, "p")
    assert (p.compact_speaker, p.compact_time) == (True, "multi")
    cfg.write_text(base.format(d=tmp_path, extra='compact_time = "never"'))
    with pytest.raises(ValueError):
        load_profile(cfg, "p")


def test_pleasantry_detection():
    from line_local_mcp.pipeline import _is_pleasantry

    def ev(*texts, att=False):
        return {"messages": [{"text": t} for t in texts], "attachments": [{"kind": "image"}] if att else []}

    assert _is_pleasantry(ev("好的，感謝"))
    assert _is_pleasantry(ev("感謝", "恩恩"))
    assert _is_pleasantry(ev("OK👍"))
    assert not _is_pleasantry(ev("好的", att=True))
    assert not _is_pleasantry(ev("剛印出來的今天要寄的，再麻煩了"))
    assert not _is_pleasantry(ev("好的，3箱"))
    assert not _is_pleasantry(ev(""))
