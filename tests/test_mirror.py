from __future__ import annotations

import asyncio
import fcntl
import hashlib
import json
import os
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace

import pytest
from PIL import Image

from line_local_mcp.mirror import (
    Mirror,
    classify_sync,
    collect,
    load_collector_config,
)
from line_local_mcp.pipeline import inject_pending, load_profile, watch

MESSAGES = {
    "Client": [
        {"time": "2026-01-01 10:00", "from": "Client", "chatId": "c1", "type": "text", "text": "hi"},
        {"time": "2026-01-01 10:01", "from": "Me", "chatId": "c1", "type": "text", "text": "hello"},
    ],
    "Other": [
        {"time": "2026-01-01 11:00", "from": "Other", "chatId": "c2", "type": "text", "text": "yo"},
    ],
}
ATTACHMENTS = {
    "Client": [{"time": "2026-01-01 10:02", "from": "Client", "media_id": "m1", "kind": "image"}],
    "Other": [],
}


class FakeArchive:
    """Stands in for LineArchiveClient.  Records every call; can be told to fail /sync."""

    def __init__(self, *, sync_result=None, sync_raises=None):
        self.calls: list[tuple[str, str]] = []
        self.sync_result = sync_result if sync_result is not None else {
            "full": False,
            "sync": "[sync] upserted 3 rows | total messages=10 | watermark=1 | full=False",
        }
        self.sync_raises = sync_raises

    def request(self, method, path, params=None):
        self.calls.append((method, path))
        if path == "/sync":
            if self.sync_raises:
                raise self.sync_raises
            return self.sync_result
        name = params["name"]
        if path == "/chat":
            return {"messages": list(MESSAGES[name])}
        if path == "/attachments":
            return {"attachments": list(ATTACHMENTS[name])}
        raise AssertionError(path)

    def fetch_media(self, media_id):
        self.calls.append(("GET", "/media"))
        return SimpleNamespace(data=b"image-bytes", filename="photo.jpg", mime="image/jpeg")


def write_config(
    tmp_path: Path, *, profile_source: str = "mirror", extra: str = "", profile_extra: str = ""
) -> Path:
    config = tmp_path / "pipeline.toml"
    config.write_text(
        f"""
[collector]
mirror_db = "{tmp_path / 'mirror' / 'line.sqlite'}"
chats = ["Client", "Other", "Client"]
poll_limit = 50
{extra}

[profiles.client]
project_label = "Client"
contact = "Client"
incoming_aliases = ["Client"]
state_dir = "{tmp_path / 'state'}"
todo_file = "{tmp_path / 'tasks.md'}"
source = "{profile_source}"
{profile_extra}
""",
        encoding="utf-8",
    )
    return config


def test_collector_config_dedupes_chats_and_expands_paths(tmp_path):
    config = load_collector_config(write_config(tmp_path))
    assert config.chats == ("Client", "Other")
    assert config.mirror_db == tmp_path / "mirror" / "line.sqlite"
    assert config.trigger_sync is True


def test_collect_is_idempotent_and_records_sync(tmp_path):
    config = load_collector_config(write_config(tmp_path))
    archive = FakeArchive()
    first = collect(config, archive)
    assert first["sync_ok"] is True
    assert first["new_events"] == 4  # 3 messages + 1 attachment
    assert archive.calls.count(("POST", "/sync")) == 1

    second = collect(config, archive)
    assert second["new_events"] == 0
    assert second["chats"]["Client"] == {"fetched": 3, "new": 0}

    mirror = Mirror(config.mirror_db, readonly=True)
    try:
        assert mirror.stats()["messages"] == 3
        assert mirror.stats()["attachments"] == 1
        assert mirror.get_meta("last_sync")["ok"] is True
        assert mirror.get_meta("last_sync_error") is None
        assert oct(config.mirror_db.stat().st_mode & 0o777) == "0o600"
        assert mirror.conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    finally:
        mirror.close()


def test_incremental_inbox_keeps_unknown_sender_and_media_private(tmp_path):
    config_path = write_config(tmp_path, extra=(
        f'media_chats = ["Client"]\nmedia_dir = "{tmp_path / "state" / "media"}"'),
        profile_extra=(f'capture_all_senders = true\nself_sender_id = "Me"\nmedia_dir = "{tmp_path / "state" / "media"}"'))
    archive = FakeArchive()
    config = load_collector_config(config_path)
    collect(config, archive)
    profile = load_profile(config_path, "client")
    assert asyncio.run(watch(profile))["new_messages"] == 1
    events = [json.loads(line) for line in profile.inbox_file.read_text().splitlines()]
    assert len(events) == 2
    assert events[1]["attachments"][0]["media_status"] == "saved"
    saved = Path(events[1]["attachments"][0]["local_path"])
    assert saved.read_bytes() == b"image-bytes"
    assert saved.stat().st_mode & 0o777 == 0o600
    assert saved.parent.stat().st_mode & 0o777 == 0o700
    manifest = saved.parent / "manifest.jsonl"
    details = json.loads(manifest.read_text().splitlines()[0])
    assert details["filename"] == "photo.jpg"
    assert details["sha256"] == hashlib.sha256(b"image-bytes").hexdigest()
    assert manifest.stat().st_mode & 0o777 == 0o600
    assert events[1]["attachments"][0]["sha256"] == details["sha256"]
    assert events[1]["attachments"][0]["original_filename"] == "photo.jpg"
    assert asyncio.run(watch(profile))["new_messages"] == 0
    assert len(profile.inbox_file.read_text().splitlines()) == 2
    mirror = Mirror(config.mirror_db)
    try:
        mirror.insert_events([("unknown-id", "message", "Client", {
            "time": "2026-01-01 10:03", "from": "New Person", "type": "text", "text": "new"})], "now")
    finally:
        mirror.close()
    assert asyncio.run(watch(profile))["new_messages"] == 1
    assert json.loads(profile.inbox_file.read_text().splitlines()[-1])["messages"][0]["sender_status"] == "unknown"


def test_collector_saves_media_in_isolated_chat_directories(tmp_path):
    config_path = write_config(tmp_path, extra=f'''
[collector.media_dirs]
Client = "{tmp_path / 'client-media'}"
Other = "{tmp_path / 'other-media'}"
''')

    class TwoMediaArchive(FakeArchive):
        def request(self, method, path, params=None):
            if path == "/attachments" and params["name"] == "Other":
                return {"attachments": [{"media_id": "m2", "kind": "file", "filename": "sheet.xlsx"}]}
            return super().request(method, path, params)

    config = load_collector_config(config_path)
    archive = TwoMediaArchive()
    collect(config, archive)
    assert (tmp_path / "client-media" / hashlib.sha256(b"m1").hexdigest()).is_file()
    assert (tmp_path / "other-media" / hashlib.sha256(b"m2").hexdigest()).is_file()
    assert len((tmp_path / "client-media" / "manifest.jsonl").read_text().splitlines()) == 1
    assert len((tmp_path / "other-media" / "manifest.jsonl").read_text().splitlines()) == 1
    collect(config, archive)
    assert archive.calls.count(("GET", "/media")) == 2
    assert len((tmp_path / "client-media" / "manifest.jsonl").read_text().splitlines()) == 1


def test_media_manifest_appends_enrichment_without_rewriting_old_row(tmp_path):
    config_path = write_config(tmp_path, extra=(
        f'media_chats = ["Client"]\nmedia_dir = "{tmp_path / "media"}"'))
    config = load_collector_config(config_path)
    archive = FakeArchive()
    collect(config, archive)
    manifest = tmp_path / "media" / "manifest.jsonl"
    first = manifest.read_text().splitlines()[0]
    legacy = json.loads(first)
    for key in ("chat_id", "sender", "time", "kind"):
        legacy.pop(key)
    manifest.write_text(json.dumps(legacy) + "\n")
    collect(config, archive)
    lines = manifest.read_text().splitlines()
    assert len(lines) == 2
    assert lines[0] == json.dumps(legacy)
    assert json.loads(lines[1])["kind"] == "image"
    assert archive.calls.count(("GET", "/media")) == 1


def test_video_attachment_with_jpeg_bytes_is_marked_preview(tmp_path):
    config_path = write_config(tmp_path, extra=(
        f'media_chats = ["Client"]\nmedia_dir = "{tmp_path / "media"}"'))
    output = BytesIO()
    Image.new("RGB", (500, 214), "white").save(output, format="JPEG")

    class VideoPreviewArchive(FakeArchive):
        def request(self, method, path, params=None):
            if path == "/attachments":
                return {"attachments": [{"media_id": "video-1", "kind": "video",
                                          "mime": "video/mp4", "filename": "clip.mp4"}]}
            return super().request(method, path, params)

        def fetch_media(self, media_id):
            return SimpleNamespace(data=output.getvalue(), filename="clip.mp4", mime="video/mp4")

    collect(load_collector_config(config_path), VideoPreviewArchive())
    manifest = tmp_path / "media" / "manifest.jsonl"
    row = json.loads(manifest.read_text().splitlines()[0])
    assert row["mime"] == "video/mp4"
    assert row["detected_mime"] == "image/jpeg"
    assert row["quality"] == "preview"


def test_incremental_inbox_keeps_original_when_unsend_event_arrives(tmp_path):
    config_path = write_config(tmp_path, profile_extra="capture_all_senders = true")
    profile = load_profile(config_path, "client")
    mirror = Mirror(load_collector_config(config_path).mirror_db)
    try:
        mirror.insert_events([("original", "message", "Client", {
            "from": "Client", "type": "text", "text": "keep me", "message_id": "m1"})], "now")
    finally:
        mirror.close()
    asyncio.run(watch(profile))
    mirror = Mirror(load_collector_config(config_path).mirror_db)
    try:
        mirror.insert_events([("unsend", "message", "Client", {
            "from": "Client", "type": "unsend", "message_id": "m1", "unsent_at": "later"})], "later")
    finally:
        mirror.close()
    asyncio.run(watch(profile))
    events = [json.loads(line) for line in profile.inbox_file.read_text().splitlines()]
    assert events[0]["messages"][0]["text"] == "keep me"
    assert events[1]["unsend"] == {"status": "已收回", "at": "later",
                                    "notice": "已收回 at later", "message_id": "m1"}


def test_incremental_inbox_reads_beyond_latest_window_and_recovers_cursor(tmp_path):
    config_path = write_config(tmp_path, profile_extra="capture_all_senders = true\npoll_limit = 2")
    profile = load_profile(config_path, "client")
    mirror = Mirror(load_collector_config(config_path).mirror_db)
    try:
        mirror.insert_events([(f"event-{n}", "message", "Client", {
            "from": "Client", "type": "text", "text": str(n)}) for n in range(5)], "now")
    finally:
        mirror.close()
    assert asyncio.run(watch(profile))["new_messages"] == 5
    assert len(profile.inbox_file.read_text().splitlines()) == 5
    state = json.loads(profile.state_file.read_text())
    state["mirror_seq"] = 0  # simulate crash before cursor replacement
    profile.state_file.write_text(json.dumps(state))
    assert asyncio.run(watch(profile))["new_messages"] == 0
    assert len(profile.inbox_file.read_text().splitlines()) == 5


def test_old_message_recollected_today_backfills_without_notification(tmp_path):
    config_path = write_config(tmp_path, profile_extra="""
capture_all_senders = true
notify_after = "2026-11-05T14:21:55+08:00"
[profiles.client.injection]
enabled = true
target_strategy = "explicit"
target = "test"
agent_command = ["/bin/true"]
""")
    profile = load_profile(config_path, "client")
    mirror = Mirror(load_collector_config(config_path).mirror_db)
    try:
        mirror.insert_events([("old-but-new-seq", "message", "Client", {
            "from": "Client", "type": "text", "time": "2026-06-11 14:21",
            "text": "historical"})], "2026-11-05T18:08:24+08:00")
    finally:
        mirror.close()
    assert asyncio.run(watch(profile))["new_messages"] == 1
    old = json.loads(profile.inbox_file.read_text().splitlines()[0])
    assert old["backfill"] is True
    assert inject_pending(profile)["skipped_backfill"] == 1
    mirror = Mirror(load_collector_config(config_path).mirror_db)
    try:
        mirror.insert_events([("new", "message", "Client", {
            "from": "Client", "type": "text", "time": "2026-11-05 18:09",
            "text": "new"})], "2026-11-05T18:09:00+08:00")
    finally:
        mirror.close()
    assert asyncio.run(watch(profile))["new_messages"] == 1
    current = json.loads(profile.inbox_file.read_text().splitlines()[-1])
    assert current["backfill"] is False
    assert inject_pending(profile)["sent"] == 1


def test_pre_fix_inbox_row_without_backfill_flag_is_suppressed_by_source_time(tmp_path):
    config_path = write_config(tmp_path, profile_extra="""
notify_after = "2026-11-05T14:21:55+08:00"
[profiles.client.injection]
enabled = true
target_strategy = "explicit"
target = "test"
agent_command = ["/bin/true"]
""")
    profile = load_profile(config_path, "client")
    profile.state_dir.mkdir(parents=True)
    profile.inbox_file.write_text(json.dumps({"messages": [{
        "time": "2026-06-11 14:21", "from": "Client", "text": "historical"}]}) + "\n")
    result = inject_pending(profile)
    assert result["sent"] == 0
    assert result["skipped_backfill"] == 1


def test_crashed_sync_is_recorded_not_raised_and_pull_continues(tmp_path):
    config = load_collector_config(write_config(tmp_path))
    traceback_text = (
        'Traceback (most recent call last):\n  File "line_sync.py", line 123, in main\n'
        "apsw.BusyError: database is locked"
    )
    result = collect(config, FakeArchive(sync_result={"full": False, "sync": traceback_text}))
    assert result["sync_ok"] is False
    assert "database is locked" in result["sync_error"]
    assert result["new_events"] == 4  # the pull still happened

    mirror = Mirror(config.mirror_db, readonly=True)
    try:
        assert mirror.get_meta("last_sync")["ok"] is False
        assert "database is locked" in mirror.get_meta("last_sync_error")
    finally:
        mirror.close()


def test_sync_transport_error_is_recorded(tmp_path):
    config = load_collector_config(write_config(tmp_path))
    result = collect(config, FakeArchive(sync_raises=RuntimeError("cannot reach LINE API")))
    assert result["sync_ok"] is False
    assert result["sync_error"].startswith("RuntimeError")
    assert result["new_events"] == 4


def test_classify_sync_variants():
    assert classify_sync({"sync": "[sync] upserted 0 rows"}) is None
    assert classify_sync({"error": "busy"}) == "busy"
    assert "BusyError" in classify_sync({"sync": "Traceback ...\napsw.BusyError: database is locked"})
    assert classify_sync("nope") is not None


def test_concurrent_collector_run_is_skipped(tmp_path):
    config = load_collector_config(write_config(tmp_path))
    config.lock_file.parent.mkdir(parents=True, exist_ok=True)
    holder = os.open(config.lock_file, os.O_RDWR | os.O_CREAT, 0o600)
    fcntl.flock(holder, fcntl.LOCK_EX | fcntl.LOCK_NB)
    try:
        archive = FakeArchive()
        result = collect(config, archive)
        assert result["skipped"]
        assert archive.calls == []  # the archive was never touched
    finally:
        os.close(holder)


def test_watcher_reads_mirror_without_network(tmp_path):
    config_path = write_config(tmp_path)
    collect(load_collector_config(config_path), FakeArchive())
    profile = load_profile(config_path, "client")
    assert profile.source == "mirror"
    assert profile.mirror_db == tmp_path / "mirror" / "line.sqlite"
    assert profile.mcp_command == ()

    first = asyncio.run(watch(profile))
    assert first["new_messages"] == 1  # only the message from the client, not from "Me"
    assert first["new_attachments"] == 1
    inbox = [json.loads(line) for line in profile.inbox_file.read_text().splitlines()]
    assert len(inbox) == 1
    assert {row["from"] for row in inbox[0]["messages"]} == {"Client"}

    second = asyncio.run(watch(profile))
    assert second["new_messages"] == 0
    assert second["new_attachments"] == 0
    assert len(profile.inbox_file.read_text().splitlines()) == 1
    state = json.loads(profile.state_file.read_text())
    assert state["last_sync"]["source"] == "mirror"
    assert state["last_sync"]["last_sync_error"] is None


def test_watcher_captures_outgoing_as_evidence_not_as_a_task(tmp_path):
    config_path = write_config(tmp_path, profile_extra='self_sender_id = "Me"')
    collect(load_collector_config(config_path), FakeArchive())
    profile = load_profile(config_path, "client")

    result = asyncio.run(watch(profile))
    assert result["new_messages"] == 1  # still only the client's message
    assert result["new_outgoing"] == 1

    outbox = [json.loads(line) for line in profile.outbox_file.read_text().splitlines()]
    assert len(outbox) == 1
    assert outbox[0]["messages"] == [
        {"time": "2026-01-01 10:01", "from": "Me", "chatId": "c1", "type": "text", "text": "hello"}
    ]
    inbox = [json.loads(line) for line in profile.inbox_file.read_text().splitlines()]
    assert all(row["from"] != "Me" for event in inbox for row in event["messages"])

    # a second pass sees nothing new in either direction
    second = asyncio.run(watch(profile))
    assert second["new_messages"] == 0
    assert second["new_outgoing"] == 0
    assert len(profile.outbox_file.read_text().splitlines()) == 1


def test_outgoing_capture_is_off_without_self_sender_id(tmp_path):
    config_path = write_config(tmp_path)  # no self_sender_id configured
    collect(load_collector_config(config_path), FakeArchive())
    profile = load_profile(config_path, "client")

    result = asyncio.run(watch(profile))
    assert result["new_outgoing"] == 0
    assert not profile.outbox_file.exists()


def test_watcher_reports_missing_mirror(tmp_path):
    profile = load_profile(write_config(tmp_path), "client")
    with pytest.raises(RuntimeError, match="run the collector"):
        asyncio.run(watch(profile))


def test_mirror_profile_needs_a_database(tmp_path):
    config = tmp_path / "pipeline.toml"
    config.write_text(
        f"""
[profiles.client]
project_label = "Client"
contact = "Client"
state_dir = "{tmp_path / 'state'}"
todo_file = "{tmp_path / 'tasks.md'}"
source = "mirror"
""",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="mirror_db"):
        load_profile(config, "client")


def test_mcp_profile_still_requires_mcp_configuration(tmp_path):
    config = tmp_path / "pipeline.toml"
    config.write_text(
        f"""
[profiles.client]
project_label = "Client"
contact = "Client"
state_dir = "{tmp_path / 'state'}"
todo_file = "{tmp_path / 'tasks.md'}"
""",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="mcp.command"):
        load_profile(config, "client")


def test_jsonl_profile_requires_a_source_file(tmp_path):
    config = tmp_path / "pipeline.toml"
    config.write_text(
        f"""
[profiles.client]
project_label = "Client"
contact = "agent"
state_dir = "{tmp_path / 'state'}"
todo_file = "{tmp_path / 'tasks.md'}"
source = "jsonl"
""",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="source_file"):
        load_profile(config, "client")


def test_watcher_reads_jsonl_without_replaying_rows(tmp_path):
    source = tmp_path / "events.jsonl"
    first_event = {
        "time": "2026-09-10T10:00:00+08:00",
        "from": "agent-a",
        "type": "text",
        "text": "first verified milestone",
    }
    source.write_text(json.dumps(first_event) + "\n", encoding="utf-8")
    config = tmp_path / "pipeline.toml"
    config.write_text(
        f"""
[profiles.client]
project_label = "Release case"
contact = "agent-a"
incoming_aliases = ["agent-a", "agent-b"]
state_dir = "{tmp_path / 'state'}"
todo_file = "{tmp_path / 'tasks.md'}"
source = "jsonl"
source_file = "{source}"
""",
        encoding="utf-8",
    )
    profile = load_profile(config, "client")
    assert profile.mcp_command == ()

    bootstrap = asyncio.run(watch(profile, bootstrap=True))
    assert bootstrap["new_messages"] == 0
    assert not profile.inbox_file.exists()

    no_op = asyncio.run(watch(profile))
    assert no_op["new_messages"] == 0

    second_event = {
        "time": "2026-09-10T10:01:00+08:00",
        "from": "agent-b",
        "type": "text",
        "text": "second verified milestone",
    }
    with source.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(second_event) + "\n")

    collected = asyncio.run(watch(profile))
    assert collected["new_messages"] == 1
    assert asyncio.run(watch(profile))["new_messages"] == 0
    inbox = [json.loads(line) for line in profile.inbox_file.read_text().splitlines()]
    assert len(inbox) == 1
    assert inbox[0]["messages"] == [{**second_event, "chatId": None}]
    state = json.loads(profile.state_file.read_text())
    assert state["last_sync"]["source"] == "jsonl"
