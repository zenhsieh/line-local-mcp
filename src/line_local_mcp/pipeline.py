"""Config-driven, read-only LINE event pipeline.

The pipeline deliberately separates collection, durable inbox storage, task tracking,
presentation, and optional agent notification.  It never sends or mutates LINE data.
"""

from __future__ import annotations

import argparse
import asyncio
import fcntl
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import tomllib
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

TASK_RE = re.compile(
    r"^(?P<indent>[ \t]*)(?P<prefix>- \[(?P<checked>[ xX])\]\s+)"
    r"(?:\[(?:#)?(?P<task_id>\d{2,})\]\s+)?(?P<body>.*)$"
)
NEXT_ID_RE = re.compile(r"^<!--\s*next-task-id:\s*(\d+)\s*-->$")
PLACEHOLDER_RE = re.compile(r"\{(profile|project_label|target|prompt)\}")
SELF_LABEL = "我"


@dataclass(frozen=True)
class Profile:
    name: str
    project_label: str
    contact: str
    incoming_aliases: frozenset[str]
    state_dir: Path
    todo_file: Path
    poll_limit: int
    keep_fingerprints: int
    mcp_command: tuple[str, ...]
    mcp_env: dict[str, str]
    mcp_config_file: Path | None
    mcp_server_name: str
    injection_enabled: bool
    target_strategy: str
    target: str
    target_resolver_command: tuple[str, ...]
    agent_command: tuple[str, ...]
    prompt_template: str
    injection_payload: str
    skip_pleasantries: bool
    new_task_status: str
    source: str = "mcp"
    mirror_db: Path | None = None
    source_file: Path | None = None
    self_sender_id: str = ""
    capture_all_senders: bool = False
    mirror_start_seq: int = 0
    media_dir: Path | None = None
    notify_after: str = ""
    compact_speaker: bool = False
    compact_time: str = "always"

    @property
    def state_file(self) -> Path:
        return self.state_dir / "watch-state.json"

    @property
    def inbox_file(self) -> Path:
        return self.state_dir / "inbox.jsonl"

    @property
    def outbox_file(self) -> Path:
        """Messages this account sent.  Evidence for the cockpit, never a task source."""
        return self.state_dir / "outbox.jsonl"

    @property
    def outbox_state_file(self) -> Path:
        """Seen-tracking for outgoing capture, kept separate from ``state_file``.

        Outgoing fingerprints have always been folded into the main incoming
        seen-set (it never filtered by direction), so a profile that enables
        ``self_sender_id`` after months of running would otherwise find every past
        reply already "seen" and silently skip the very backlog it needs to
        backfill.  A dedicated tracker lets enabling the flag catch up on history.
        """
        return self.state_dir / "outbox-state.json"

    @property
    def lock_file(self) -> Path:
        return self.state_dir / "pipeline.lock"

    @property
    def injection_state_file(self) -> Path:
        return self.state_dir / "injection-state.json"

    @property
    def injection_override_file(self) -> Path:
        """Runtime switch written by the cockpit; absent means follow the profile."""
        return self.state_dir / "injection-override.json"

    @property
    def injection_configured(self) -> bool:
        return self.injection_enabled and self.target_strategy != "disabled"


def _expand(value: str) -> str:
    return os.path.expandvars(os.path.expanduser(value))


def _string_list(value: Any, field: str) -> tuple[str, ...]:
    if not isinstance(value, list) or not all(isinstance(part, str) for part in value):
        raise ValueError(f"{field} must be an array of strings")
    return tuple(_expand(part) for part in value)


def load_profile(config_path: Path, name: str) -> Profile:
    document = tomllib.loads(config_path.read_text(encoding="utf-8"))
    raw = document.get("profiles", {}).get(name)
    if not isinstance(raw, dict):
        raise ValueError(f"profile {name!r} not found in {config_path}")  # noqa: TRY004
    required = ("project_label", "contact", "state_dir", "todo_file")
    missing = [key for key in required if not str(raw.get(key, "")).strip()]
    if missing:
        raise ValueError(f"profile {name!r} is missing: {', '.join(missing)}")

    mcp = raw.get("mcp", {})
    injection = raw.get("injection", {})
    if not isinstance(mcp, dict) or not isinstance(injection, dict):
        raise ValueError("mcp and injection must be TOML tables")  # noqa: TRY004
    source = str(raw.get("source", "mcp"))
    if source not in {"mcp", "mirror", "jsonl"}:
        raise ValueError("source must be mcp, mirror, or jsonl")
    mirror_db = str(raw.get("mirror_db", "")).strip()
    if source == "mirror" and not mirror_db:
        # fall back to the host-wide collector's database
        from .mirror import mirror_db_from_config

        shared = mirror_db_from_config(config_path)
        if shared is None:
            raise ValueError("source = mirror needs mirror_db or a [collector] table")
        mirror_db = str(shared)
    source_file = str(raw.get("source_file", "")).strip()
    if source == "jsonl" and not source_file:
        raise ValueError("source = jsonl needs source_file")
    direct_command = mcp.get("command", [])
    config_file = mcp.get("config_file")
    if source == "mcp" and not direct_command and not config_file:
        raise ValueError("configure either mcp.command or mcp.config_file")
    env = mcp.get("env", {})
    if not isinstance(env, dict) or not all(
        isinstance(key, str) and isinstance(value, str) for key, value in env.items()
    ):
        raise ValueError("mcp.env must contain string values")
    strategy = str(injection.get("target_strategy", "disabled"))
    if strategy not in {"disabled", "explicit", "resolver-command"}:
        raise ValueError("target_strategy must be disabled, explicit, or resolver-command")
    injection_payload = str(injection.get("payload", "event"))
    if injection_payload not in {"event", "task-summary", "compact"}:
        raise ValueError("injection.payload must be event, task-summary, or compact")
    compact_time = str(injection.get("compact_time", "always"))
    if compact_time not in {"always", "multi"}:
        raise ValueError("injection.compact_time must be always or multi")

    aliases = raw.get("incoming_aliases", [raw["contact"]])
    notify_after = str(raw.get("notify_after", "")).strip()
    if notify_after and datetime.fromisoformat(notify_after).tzinfo is None:
        raise ValueError("notify_after must include a timezone offset")
    return Profile(
        name=name,
        project_label=str(raw["project_label"]),
        contact=str(raw["contact"]),
        incoming_aliases=frozenset(str(item) for item in aliases),
        state_dir=Path(_expand(str(raw["state_dir"]))),
        todo_file=Path(_expand(str(raw["todo_file"]))),
        poll_limit=int(raw.get("poll_limit", 200)),
        keep_fingerprints=int(raw.get("keep_fingerprints", 2000)),
        mcp_command=_string_list(direct_command, "mcp.command") if direct_command else (),
        mcp_env={key: _expand(value) for key, value in env.items()},
        mcp_config_file=Path(_expand(str(config_file))) if config_file else None,
        mcp_server_name=str(mcp.get("server_name", "line-local")),
        injection_enabled=bool(injection.get("enabled", False)),
        target_strategy=strategy,
        target=str(injection.get("target", "")),
        target_resolver_command=_string_list(
            injection.get("target_resolver_command", []), "target_resolver_command"
        ),
        agent_command=_string_list(injection.get("agent_command", []), "agent_command"),
        prompt_template=str(
            injection.get(
                "prompt_template",
                "[{project_label} LINE] New read-only archive event. Review it and propose action; "
                "do not reply to LINE or mutate live systems. Event: {prompt}",
            )
        ),
        injection_payload=injection_payload,
        skip_pleasantries=bool(injection.get("skip_pleasantries", False)),
        new_task_status=(
            str(raw.get("new_task_status", "")).strip()
            or ("EVENT" if source == "jsonl" else "LINE")
        ),
        source=source,
        mirror_db=Path(_expand(mirror_db)) if mirror_db else None,
        source_file=Path(_expand(source_file)) if source_file else None,
        self_sender_id=str(raw.get("self_sender_id", "")).strip(),
        capture_all_senders=bool(raw.get("capture_all_senders", False)),
        mirror_start_seq=int(raw.get("mirror_start_seq", 0)),
        media_dir=Path(_expand(str(raw["media_dir"]))) if raw.get("media_dir") else None,
        notify_after=notify_after,
        compact_speaker=bool(injection.get("compact_speaker", False)),
        compact_time=compact_time,
    )


def _load_json(path: Path, default: Any) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError, json.JSONDecodeError):
        return default


def _write_private(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    temporary.chmod(0o600)
    temporary.replace(path)


@contextmanager
def _lock(profile: Profile) -> Iterator[None]:
    profile.state_dir.mkdir(parents=True, exist_ok=True)
    with profile.lock_file.open("a+", encoding="utf-8") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        yield


def _atomic_write_text(path: Path, text: str, mode: int = 0o664) -> None:
    """Replace a text file atomically using a unique sibling temporary file."""

    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=path.parent
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        temporary.chmod(mode)
        temporary.replace(path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def _backup_todo(path: Path, keep: int = 3) -> None:
    """Rotate byte-exact todo backups while the profile lock is held."""

    if not path.exists():
        return
    for index in range(keep, 1, -1):
        previous = path.with_name(f"{path.name}.bak.{index - 1}")
        current = path.with_name(f"{path.name}.bak.{index}")
        if previous.exists():
            previous.replace(current)
    backup = path.with_name(f"{path.name}.bak.1")
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{backup.name}.", suffix=".tmp", dir=path.parent
    )
    os.close(descriptor)
    temporary = Path(temporary_name)
    try:
        shutil.copy2(path, temporary)
        temporary.replace(backup)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def _write_todo(profile: Profile, lines: list[str]) -> None:
    _backup_todo(profile.todo_file)
    _atomic_write_text(profile.todo_file, "\n".join(lines) + "\n")


def _server_parameters(profile: Profile) -> StdioServerParameters:
    env = os.environ.copy()
    if profile.mcp_command:
        command, *args = profile.mcp_command
        env.update(profile.mcp_env)
        return StdioServerParameters(command=command, args=args, env=env)
    config = _load_json(profile.mcp_config_file or Path(), {})
    server = config.get("mcpServers", {}).get(profile.mcp_server_name)
    if not isinstance(server, dict) or not server.get("command"):
        raise RuntimeError(
            f"MCP server {profile.mcp_server_name!r} missing in {profile.mcp_config_file}"
        )
    env.update({str(key): _expand(str(value)) for key, value in server.get("env", {}).items()})
    env.update(profile.mcp_env)
    return StdioServerParameters(
        command=_expand(str(server["command"])),
        args=[_expand(str(value)) for value in server.get("args", [])],
        env=env,
    )


def _tool_json(result: Any) -> dict[str, Any]:
    if getattr(result, "isError", False):
        raise RuntimeError("LINE MCP tool returned an error")
    for block in result.content:
        text = getattr(block, "text", None)
        if text:
            value = json.loads(text)
            if isinstance(value, dict):
                return value
    raise RuntimeError("LINE MCP tool returned no JSON object")


def _fetch_from_mirror(profile: Profile) -> tuple[list[dict[str, Any]], list[dict[str, Any]], Any]:
    """Read the newest rows for this contact from the host-wide mirror.  No network."""
    from .mirror import Mirror

    assert profile.mirror_db is not None
    if not profile.mirror_db.exists():
        raise RuntimeError(
            f"mirror database {profile.mirror_db} does not exist yet; run the collector"
        )
    mirror = Mirror(profile.mirror_db, readonly=True)
    try:
        messages = [
            row for _fp, row in mirror.latest(profile.contact, "message", profile.poll_limit)
        ]
        attachments = [
            row for _fp, row in mirror.latest(profile.contact, "attachment", profile.poll_limit)
        ]
        sync = {
            "source": "mirror",
            "last_collected_at": mirror.get_meta("last_collected_at"),
            "last_sync": mirror.get_meta("last_sync"),
            "last_sync_error": mirror.get_meta("last_sync_error"),
        }
    finally:
        mirror.close()
    return messages, attachments, sync


def _fetch_from_jsonl(profile: Profile) -> tuple[list[dict[str, Any]], list[dict[str, Any]], Any]:
    """Read an append-only local event feed without modifying its cursor or bytes."""
    assert profile.source_file is not None
    if not profile.source_file.exists():
        raise RuntimeError(f"JSONL source {profile.source_file} does not exist")

    messages: list[dict[str, Any]] = []
    attachments: list[dict[str, Any]] = []
    lines = profile.source_file.read_text(encoding="utf-8").splitlines()
    for line_number, raw in enumerate(lines, start=1):
        if not raw.strip():
            continue
        try:
            row = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise RuntimeError(
                f"invalid JSONL source row {line_number} in {profile.source_file}"
            ) from exc
        if not isinstance(row, dict):
            raise TypeError(
                f"JSONL source row {line_number} in {profile.source_file} is not an object"
            )
        kind = str(row.get("kind", "message"))
        event = {key: value for key, value in row.items() if key != "kind"}
        if kind == "message":
            messages.append(event)
        elif kind == "attachment":
            attachments.append(event)
        else:
            raise RuntimeError(
                f"JSONL source row {line_number} has unsupported kind {kind!r}"
            )

    stat = profile.source_file.stat()
    sync = {
        "source": "jsonl",
        "source_file": str(profile.source_file),
        "line_count": len(lines),
        "last_collected_at": datetime.fromtimestamp(stat.st_mtime).astimezone().isoformat(
            timespec="seconds"
        ),
        "last_sync_error": None,
    }
    return messages, attachments, sync


async def _fetch(profile: Profile) -> tuple[list[dict[str, Any]], list[dict[str, Any]], Any]:
    if profile.source == "mirror":
        return _fetch_from_mirror(profile)
    if profile.source == "jsonl":
        return _fetch_from_jsonl(profile)
    async with (
        stdio_client(_server_parameters(profile)) as streams,
        ClientSession(*streams) as session,
    ):
        await session.initialize()
        sync = _tool_json(await session.call_tool("line_sync", {}))
        messages = _tool_json(
            await session.call_tool(
                "line_get_messages", {"contact": profile.contact, "limit": profile.poll_limit}
            )
        ).get("messages", [])
        attachments = _tool_json(
            await session.call_tool(
                "line_list_attachments",
                {"contact": profile.contact, "limit": profile.poll_limit},
            )
        ).get("attachments", [])
    return messages, attachments, sync


def _message_rows(messages: list[dict[str, Any]]) -> list[tuple[str, dict[str, Any]]]:
    occurrences: Counter[str] = Counter()
    rows = []
    for message in messages:
        stable = {key: message.get(key) for key in ("time", "from", "chatId", "type", "text")}
        for key in ("id", "message_id", "unsent_at"):
            if key in message:
                stable[key] = message[key]
        # Local case sources may describe lane topology and current execution state.
        # Keep optional metadata only when present so existing LINE fingerprints remain stable.
        for key in ("parent", "state", "progress"):
            if key in message:
                stable[key] = message.get(key)
        raw = json.dumps(stable, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        occurrence = occurrences[raw]
        occurrences[raw] += 1
        original_id = stable.get("id") or stable.get("message_id")
        identity = (f"{original_id}:{stable.get('type')}:{stable.get('unsent_at')}"
                    if original_id else f"{raw}:{occurrence}")
        digest = hashlib.sha256(f"message:{identity}".encode()).hexdigest()
        rows.append((digest, stable))
    return rows


def _attachment_rows(items: list[dict[str, Any]]) -> list[tuple[str, dict[str, Any]]]:
    rows = []
    for item in items:
        raw = str(item.get("media_id") or json.dumps(item, ensure_ascii=False, sort_keys=True))
        rows.append((hashlib.sha256(f"attachment:{raw}".encode()).hexdigest(), item))
    return rows


def _append_jsonl(path: Path, event: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    with os.fdopen(descriptor, "a", encoding="utf-8") as handle:
        handle.write(json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n")


async def watch(profile: Profile, bootstrap: bool = False) -> dict[str, Any]:
    if profile.source == "mirror" and profile.capture_all_senders:
        return _watch_mirror_incremental(profile, bootstrap)
    messages, attachments, sync = await _fetch(profile)
    with _lock(profile):
        state = _load_json(profile.state_file, {"seen": []})
        seen = set(state.get("seen", []))
        message_rows = _message_rows(messages)
        attachment_rows = _attachment_rows(attachments)
        incoming_messages = [
            row
            for fingerprint, row in message_rows
            if fingerprint not in seen
            and row.get("from") in profile.incoming_aliases
            and row.get("type") == "text"
            and str(row.get("text", "")).strip()
        ]
        incoming_attachments = [
            row
            for fingerprint, row in attachment_rows
            if fingerprint not in seen and row.get("from") in profile.incoming_aliases
        ]
        outbox_state = _load_json(profile.outbox_state_file, {"seen": []})
        outbox_seen = set(outbox_state.get("seen", []))
        outgoing_messages = [
            row
            for fingerprint, row in message_rows
            if fingerprint not in outbox_seen
            and profile.self_sender_id
            and row.get("from") == profile.self_sender_id
            and row.get("type") == "text"
            and str(row.get("text", "")).strip()
        ]
        now = datetime.now().astimezone().isoformat(timespec="seconds")
        if not bootstrap and (incoming_messages or incoming_attachments):
            _append_jsonl(
                profile.inbox_file,
                {
                    "detected_at": now,
                    "profile": profile.name,
                    "project_label": profile.project_label,
                    "contact": profile.contact,
                    "messages": sorted(incoming_messages, key=lambda row: str(row.get("time", ""))),
                    "attachments": sorted(
                        incoming_attachments, key=lambda row: str(row.get("time", ""))
                    ),
                },
            )
        if not bootstrap and outgoing_messages:
            # Evidence only: never assigned a task, never forwarded to agent injection.
            _append_jsonl(
                profile.outbox_file,
                {
                    "detected_at": now,
                    "profile": profile.name,
                    "contact": profile.contact,
                    "messages": sorted(outgoing_messages, key=lambda row: str(row.get("time", ""))),
                },
            )
        newest = [fingerprint for fingerprint, _row in message_rows + attachment_rows]
        merged = list(dict.fromkeys(newest + list(state.get("seen", []))))
        _write_private(
            profile.state_file,
            {
                "profile": profile.name,
                "contact": profile.contact,
                "last_checked_at": now,
                "seen": merged[: profile.keep_fingerprints],
                "last_sync": sync,
            },
        )
        if profile.self_sender_id:
            outbox_newest = [
                fingerprint
                for fingerprint, row in message_rows
                if row.get("from") == profile.self_sender_id
            ]
            outbox_merged = list(dict.fromkeys(outbox_newest + list(outbox_state.get("seen", []))))
            _write_private(
                profile.outbox_state_file, {"seen": outbox_merged[: profile.keep_fingerprints]}
            )
    return {
        "checked_at": now,
        "bootstrap": bootstrap,
        "new_messages": 0 if bootstrap else len(incoming_messages),
        "new_attachments": 0 if bootstrap else len(incoming_attachments),
        "new_outgoing": 0 if bootstrap else len(outgoing_messages),
        "inbox": str(profile.inbox_file),
    }


def _before_notify_after(profile: Profile, event: dict[str, Any]) -> bool:
    """Classify an old source event even when it arrived in the mirror today."""
    if not profile.notify_after:
        return False
    cutoff = datetime.fromisoformat(profile.notify_after)
    values = [str(row.get("time") or "") for row in
              event.get("messages", []) + event.get("attachments", [])]
    values = [value for value in values if value]
    if not values:
        values = [str(event.get("source_time") or event.get("mirror_collected_at") or "")]
    parsed = []
    for value in values:
        try:
            when = datetime.fromisoformat(value)
        except ValueError:
            continue
        parsed.append(when if when.tzinfo else when.replace(tzinfo=cutoff.tzinfo))
    return bool(parsed) and all(when < cutoff for when in parsed)


def _watch_mirror_incremental(profile: Profile, bootstrap: bool) -> dict[str, Any]:
    """Capture every mirror event once by mirror sequence, including unknown senders."""
    from .mirror import Mirror, media_path, read_media_manifest

    assert profile.mirror_db is not None
    with _lock(profile):
        state = _load_json(profile.state_file, {})
        cursor = int(state.get("mirror_seq", profile.mirror_start_seq))
        mirror = Mirror(profile.mirror_db, readonly=True)
        try:
            rows = mirror.since(profile.contact, cursor)
            sync = {"source": "mirror", "last_collected_at": mirror.get_meta("last_collected_at"),
                    "last_sync_error": mirror.get_meta("last_sync_error")}
        finally:
            mirror.close()
        # Recovery after an append succeeded but cursor replacement did not.
        recorded = {str(event.get("mirror_fingerprint")) for _fp, event in inbox_rows(profile)}
        recorded_outgoing = {str(event.get("mirror_fingerprint"))
                             for _fp, event in outbox_rows(profile)}
        media_manifest = read_media_manifest(profile.media_dir) if profile.media_dir else {}
        counts = Counter()
        now = datetime.now().astimezone().isoformat(timespec="seconds")
        for seq, fingerprint, kind, payload, collected_at in rows:
            sender = str(payload.get("from") or "")
            if sender == profile.self_sender_id and profile.self_sender_id:
                if not bootstrap and fingerprint not in recorded_outgoing:
                    _append_jsonl(profile.outbox_file, {"detected_at": now, "profile": profile.name,
                        "mirror_seq": seq, "mirror_fingerprint": fingerprint,
                        "messages": [payload] if kind == "message" else [],
                        "attachments": [payload] if kind == "attachment" else []})
                    recorded_outgoing.add(fingerprint)
                    counts["outgoing"] += 1
            elif fingerprint not in recorded and not bootstrap:
                row = dict(payload)
                row["sender_status"] = "known" if sender in profile.incoming_aliases else "unknown"
                event_type = str(row.get("type") or "").lower()
                unsent = event_type in {"unsend", "retract", "retracted"} or bool(row.get("unsent_at"))
                if kind == "attachment" and profile.media_dir is not None:
                    media_id = str(row.get("media_id") or "")
                    if media_id:
                        path = media_path(profile.media_dir, media_id)
                        row["local_path"] = str(path) if path.is_file() else None
                        row["media_status"] = "saved" if path.is_file() else "unavailable"
                        if path.is_file():
                            details = media_manifest.get(media_id, {})
                            row["sha256"] = details.get("sha256") or hashlib.sha256(
                                path.read_bytes()).hexdigest()
                            row["original_filename"] = details.get("filename") or row.get("filename")
                            row["quality"] = details.get("quality", "unknown")
                            row["detected_mime"] = details.get("detected_mime")
                            row["width"] = details.get("width")
                            row["height"] = details.get("height")
                event = {"detected_at": now, "profile": profile.name,
                         "project_label": profile.project_label, "contact": profile.contact,
                         "mirror_seq": seq, "mirror_fingerprint": fingerprint,
                         "mirror_collected_at": collected_at,
                         "source_time": row.get("time"),
                         "messages": [row] if kind == "message" and not unsent else [],
                         "attachments": [row] if kind == "attachment" else []}
                event["backfill"] = seq <= profile.mirror_start_seq or _before_notify_after(
                    profile, event)
                if unsent:
                    unsent_at = row.get("unsent_at") or row.get("time") or now
                    event["unsend"] = {"status": "已收回", "at": unsent_at,
                                       "notice": f"已收回 at {unsent_at}",
                                       "message_id": row.get("id") or row.get("message_id")}
                _append_jsonl(profile.inbox_file, event)
                recorded.add(fingerprint)
                counts[kind] += 1
            cursor = seq
            state.update({"profile": profile.name, "contact": profile.contact,
                          "last_checked_at": now, "mirror_seq": cursor, "last_sync": sync})
            _write_private(profile.state_file, state)
        if not rows:
            state.update({"profile": profile.name, "contact": profile.contact,
                          "last_checked_at": now, "mirror_seq": cursor, "last_sync": sync})
            _write_private(profile.state_file, state)
    return {"checked_at": now, "bootstrap": bootstrap,
            "new_messages": counts["message"], "new_attachments": counts["attachment"],
            "new_outgoing": counts["outgoing"], "inbox": str(profile.inbox_file)}


def _read_jsonl_rows(path: Path) -> list[tuple[str, dict[str, Any]]]:
    rows = []
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except FileNotFoundError:
        return rows
    for raw in lines:
        try:
            event = json.loads(raw)
        except json.JSONDecodeError:
            continue
        rows.append((hashlib.sha256(raw.encode()).hexdigest(), event))
    return rows


def inbox_rows(profile: Profile) -> list[tuple[str, dict[str, Any]]]:
    return _read_jsonl_rows(profile.inbox_file)


def outbox_rows(profile: Profile) -> list[tuple[str, dict[str, Any]]]:
    """Outgoing evidence recorded by watch().  Never a task source."""
    return _read_jsonl_rows(profile.outbox_file)


def _resolve_target(profile: Profile) -> str:
    if profile.target_strategy == "explicit":
        if not profile.target:
            raise RuntimeError("explicit injection target is empty")
        return profile.target
    if profile.target_strategy == "resolver-command":
        if not profile.target_resolver_command:
            raise RuntimeError("target_resolver_command is empty")
        result = subprocess.run(
            profile.target_resolver_command, text=True, capture_output=True, check=False, timeout=15
        )
        candidates = [line.strip() for line in result.stdout.splitlines() if line.strip()]
        if result.returncode or len(candidates) != 1:
            raise RuntimeError("target resolver must return exactly one non-empty line")
        return candidates[0]
    raise RuntimeError("agent injection is disabled")


def _render_argv(parts: tuple[str, ...], values: dict[str, str]) -> list[str]:
    return [PLACEHOLDER_RE.sub(lambda match: values[match.group(1)], part) for part in parts]


def injection_switch(profile: Profile) -> bool | None:
    """The runtime override: True/False when the cockpit set one, None when untouched."""
    value = _load_json(profile.injection_override_file, {}).get("enabled")
    return value if isinstance(value, bool) else None


def injection_active(profile: Profile) -> bool:
    """Configured in the profile *and* not paused at runtime."""
    return profile.injection_configured and injection_switch(profile) is not False


def set_injection_switch(profile: Profile, enabled: bool) -> dict[str, Any]:
    """Flip the runtime switch.  Turning it on never replays the backlog.

    Everything already in the inbox while injection was off has been visible on the
    dashboard and in the task file; it is marked as seen so only events that arrive
    from now on reach the agent.
    """
    skipped = 0
    if enabled:
        state = _load_json(profile.injection_state_file, {"seen": []})
        seen = list(state.get("seen", []))
        seen_set = set(seen)
        for fingerprint, _event in inbox_rows(profile):
            if fingerprint not in seen_set:
                seen.append(fingerprint)
                seen_set.add(fingerprint)
                skipped += 1
        _write_private(profile.injection_state_file, {"seen": seen[-profile.keep_fingerprints :]})
    _write_private(
        profile.injection_override_file,
        {
            "enabled": enabled,
            "changed_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        },
    )
    return {
        "enabled": enabled,
        "configured": profile.injection_configured,
        "backlog_skipped": skipped,
    }


def _event_task_summary(profile: Profile, fingerprint: str, event: dict[str, Any]) -> str:
    """Return the durable task reference without forwarding the full conversation."""

    marker = f"<!-- line-event:{fingerprint} -->"
    try:
        todo_lines = profile.todo_file.read_text(encoding="utf-8").splitlines()
    except FileNotFoundError:
        todo_lines = []
    for line in todo_lines:
        task = TASK_RE.match(line)
        if not task or marker not in line:
            continue
        body = re.sub(r"\s*<!-- [^>]+ -->", "", task.group("body")).strip()
        return json.dumps(
            {
                "lane": profile.name,
                "project_label": profile.project_label,
                "task_id": int(task.group("task_id")) if task.group("task_id") else None,
                "task": body,
                "message_count": len(event.get("messages", [])),
                "attachment_count": len(event.get("attachments", [])),
                "detail_location": "customer Case Cockpit",
            },
            ensure_ascii=False,
        )

    messages = event.get("messages", [])
    attachments = event.get("attachments", [])
    if messages:
        first = messages[0]
        summary = " ".join(str(first.get("text", "")).split())[:240]
    elif attachments:
        first = attachments[0]
        summary = f"[attachment] {first.get('filename') or first.get('kind') or ''}"[:240]
    else:
        summary = "LINE archive event"
    return json.dumps(
        {
            "lane": profile.name,
            "project_label": profile.project_label,
            "task_id": None,
            "task": summary,
            "message_count": len(messages),
            "attachment_count": len(attachments),
            "detail_location": "customer Case Cockpit",
        },
        ensure_ascii=False,
    )


_COMPACT_KIND = {"image": "圖", "file": "檔", "video": "影", "audio": "音", "sticker": "貼"}


def _event_compact(event: dict[str, Any], *, speaker: bool = False, time: str = "always") -> str:
    """One short line per item: ``HH:MM text`` or ``HH:MM [圖 media_id]``.

    Legend (documented for the receiving agent): 圖/檔/影/音/貼 = attachment kind,
    ``✗`` = attachment not downloadable, the id after the kind is the media_id for
    line_read_media.

    ``speaker=True`` prefixes each item with ``發話者：`` (the LINE display name in
    ``from``); group profiles need it because the contact is the group, not a person.
    ``time="multi"`` drops ``HH:MM`` when the event has a single item, because the
    receiving header already carries the time; with several items each keeps its time.
    Defaults keep the original format.
    """

    rows: list[tuple[str, str, str]] = []
    for msg in event.get("messages", []):
        text = " ".join(str(msg.get("text", "")).split())
        if not text:
            continue
        rows.append((str(msg.get("time", "")), str(msg.get("from", "") or ""), text[:400]))
    for att in event.get("attachments", []):
        kind = _COMPACT_KIND.get(str(att.get("kind", "")), str(att.get("kind", "") or "附"))
        mark = "" if att.get("available", True) else "✗"
        name = att.get("filename") if att.get("kind") == "file" else None
        label = f"[{kind}{mark} {att.get('media_id', '')}" + (f" {name}" if name else "") + "]"
        rows.append((str(att.get("time", "")), str(att.get("from", "") or ""), label))
    rows.sort(key=lambda row: row[0])
    with_time = time != "multi" or len(rows) > 1
    out = []
    for when, who, body in rows:
        hhmm = (when[-5:] if len(when) >= 5 else when) if with_time else ""
        text = f"{who}：{body}" if speaker and who else body
        out.append(f"{hhmm} {text}".strip())
    return " / ".join(out) or "(空事件)"


_PLEASANTRY_TOKENS = sorted(
    {
        "好的", "好喔", "好唷", "好囉", "好啦", "好", "嗯嗯", "恩恩", "嗯", "恩", "喔", "哦",
        "謝謝", "感謝", "多謝", "謝啦", "謝了", "謝", "辛苦了", "辛苦", "收到", "了解", "瞭解",
        "知道了", "沒問題", "ok", "okay", "讚", "好喔感謝", "麻煩了", "再麻煩了", "麻煩你了",
    },
    key=len,
    reverse=True,
)
_PLEASANTRY_STRIP = re.compile(r"[\s\W_]+", re.UNICODE)


def _is_pleasantry(event: dict[str, Any]) -> bool:
    """True when the event is only courtesy text (thanks / ok / 嗯) with no attachment.

    Such events stay in the inbox and Case Cockpit; they are just not injected.
    Anything with an attachment, a number, or an unknown word is NOT a pleasantry.
    """

    if event.get("attachments"):
        return False
    texts = [str(m.get("text", "")) for m in event.get("messages", []) if str(m.get("text", "")).strip()]
    if not texts:
        return False
    for text in texts:
        rest = _PLEASANTRY_STRIP.sub("", text).lower()
        if not rest:
            continue
        changed = True
        while rest and changed:
            changed = False
            for token in _PLEASANTRY_TOKENS:
                if rest.startswith(token):
                    rest = rest[len(token):]
                    changed = True
                    break
        if rest:
            return False
    return True


def inject_pending(profile: Profile) -> dict[str, int]:
    if not profile.injection_configured:
        return {"sent": 0, "failed": 0, "disabled": 1, "paused": 0}
    if injection_switch(profile) is False:
        return {"sent": 0, "failed": 0, "disabled": 0, "paused": 1}
    if not profile.agent_command:
        raise RuntimeError("injection.agent_command is required when injection is enabled")
    state = _load_json(profile.injection_state_file, {"seen": []})
    seen = list(state.get("seen", []))
    seen_set = set(seen)
    sent = failed = 0
    skipped_pleasantries = 0
    skipped_backfill = 0
    for fingerprint, event in inbox_rows(profile):
        if fingerprint in seen_set:
            continue
        if event.get("backfill") is True or _before_notify_after(profile, event):
            seen.append(fingerprint)
            seen_set.add(fingerprint)
            _write_private(profile.injection_state_file, {"seen": seen[-profile.keep_fingerprints :]})
            skipped_backfill += 1
            continue
        if profile.skip_pleasantries and _is_pleasantry(event):
            seen.append(fingerprint)
            seen_set.add(fingerprint)
            _write_private(profile.injection_state_file, {"seen": seen[-profile.keep_fingerprints :]})
            skipped_pleasantries += 1
            continue
        try:
            target = _resolve_target(profile)
            if profile.injection_payload == "task-summary":
                raw_event = _event_task_summary(profile, fingerprint, event)
            elif profile.injection_payload == "compact":
                raw_event = _event_compact(
                    event, speaker=profile.compact_speaker, time=profile.compact_time
                )[:4000]
            else:
                raw_event = json.dumps(event, ensure_ascii=False)[:12000]
            prompt = profile.prompt_template.format(
                profile=profile.name,
                project_label=profile.project_label,
                target=target,
                prompt=raw_event,
            )
            argv = _render_argv(
                profile.agent_command,
                {
                    "profile": profile.name,
                    "project_label": profile.project_label,
                    "target": target,
                    "prompt": prompt,
                },
            )
            result = subprocess.run(argv, text=True, capture_output=True, check=False, timeout=30)
            if result.returncode:
                failed += 1
                break
        except (OSError, RuntimeError, subprocess.TimeoutExpired, KeyError, ValueError):
            failed += 1
            break
        seen.append(fingerprint)
        seen_set.add(fingerprint)
        _write_private(profile.injection_state_file, {"seen": seen[-profile.keep_fingerprints :]})
        sent += 1
    result = {"sent": sent, "failed": failed, "disabled": 0, "paused": 0}
    if skipped_pleasantries:
        result["skipped_pleasantries"] = skipped_pleasantries
    if skipped_backfill:
        result["skipped_backfill"] = skipped_backfill
    return result


def _ensure_task_ids_locked(profile: Profile) -> list[str]:
    try:
        original = profile.todo_file.read_text(encoding="utf-8")
    except FileNotFoundError:
        source_name = "event" if profile.source == "jsonl" else "LINE"
        original = f"# {profile.project_label} {source_name} tasks\n\n<!-- next-task-id: 1 -->\n\n"
    lines = original.splitlines()
    used: set[int] = set()
    marker_index = None
    marker_next = 1
    for index, line in enumerate(lines):
        marker = NEXT_ID_RE.match(line)
        task = TASK_RE.match(line)
        if marker:
            marker_index, marker_next = index, max(marker_next, int(marker.group(1)))
        elif task and task.group("task_id"):
            used.add(int(task.group("task_id")))
    next_id = max(marker_next, max(used, default=0) + 1)
    changed = False
    for index, line in enumerate(lines):
        task = TASK_RE.match(line)
        if not task or task.group("task_id"):
            continue
        while next_id in used:
            next_id += 1
        lines[index] = (
            f"{task.group('indent')}{task.group('prefix')}"
            f"[{next_id:02d}] {task.group('body')}"
        )
        used.add(next_id)
        next_id += 1
        changed = True
    marker_text = f"<!-- next-task-id: {next_id} -->"
    if marker_index is None:
        lines[1:1] = ["", marker_text]
        changed = True
    elif lines[marker_index] != marker_text:
        lines[marker_index] = marker_text
        changed = True
    if changed or not profile.todo_file.exists():
        _write_todo(profile, lines)
    return lines


def ensure_task_ids(profile: Profile) -> list[str]:
    with _lock(profile):
        return _ensure_task_ids_locked(profile)


def todo_add(profile: Profile, text: str, status: str = "待決") -> int:
    with _lock(profile):
        lines = _ensure_task_ids_locked(profile)
        marker_index = next(index for index, line in enumerate(lines) if NEXT_ID_RE.match(line))
        task_id = int(NEXT_ID_RE.match(lines[marker_index]).group(1))  # type: ignore[union-attr]
        lines[marker_index] = f"<!-- next-task-id: {task_id + 1} -->"
        lines.append(f"- [ ] [{task_id:02d}] [{status}] {text}")
        _write_todo(profile, lines)
    return task_id


def todo_complete(profile: Profile, task_id: int) -> bool:
    with _lock(profile):
        lines = _ensure_task_ids_locked(profile)
        changed = False
        for index, line in enumerate(lines):
            task = TASK_RE.match(line)
            if task and task.group("task_id") and int(task.group("task_id")) == task_id:
                lines[index] = re.sub(
                    r"^(?P<indent>[ \t]*)- \[[ xX]\]",
                    r"\g<indent>- [x]",
                    line,
                    count=1,
                )
                changed = True
                break
        if changed:
            _write_todo(profile, lines)
        return changed


def dashboard_text(profile: Profile) -> str:
    pending, completed = [], []
    for line in ensure_task_ids(profile):
        task = TASK_RE.match(line)
        if not task:
            continue
        row = (
            f"{int(task.group('task_id')):02d} "
            f"{task.group('indent')}{task.group('body')}"
        )
        (completed if task.group("checked").lower() == "x" else pending).append(row)
    events = []
    for _fingerprint, event in inbox_rows(profile)[-20:]:
        for message in event.get("messages", []):
            if message.get("type") == "text" and str(message.get("text", "")).strip():
                events.append((str(message.get("time", "")), str(message["text"]).strip()))
        for item in event.get("attachments", []):
            events.append((str(item.get("time", "")), f"[attachment] {item.get('filename', '')}"))
    for _fingerprint, event in outbox_rows(profile)[-20:]:
        for message in event.get("messages", []):
            text = str(message.get("text", "")).strip()
            if text:
                events.append((str(message.get("time", "")), f"{SELF_LABEL}: {text}"))
    events.sort(reverse=True)
    checked = _load_json(profile.state_file, {}).get("last_checked_at", "never")
    source_name = "events" if profile.source == "jsonl" else "LINE"
    lines = [
        f"{profile.project_label} {source_name} | pending {len(pending)} | completed {len(completed)} | sync {checked}",
        "",
        "PENDING",
        *(pending or ["(none)"]),
        "",
        "LATEST",
        *[f"{timestamp} {text}" for timestamp, text in events[:10]],
    ]
    return "\n".join(lines)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="line-local-pipeline")
    parser.add_argument("--config", type=Path, required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    watch_parser = commands.add_parser("watch")
    watch_parser.add_argument("profile")
    watch_parser.add_argument("--bootstrap", action="store_true")
    run_parser = commands.add_parser("run")
    run_parser.add_argument("profile")
    run_parser.add_argument("--bootstrap", action="store_true")
    inject_parser = commands.add_parser("inject")
    inject_parser.add_argument("profile")
    dashboard_parser = commands.add_parser("dashboard")
    dashboard_parser.add_argument("profile")
    dashboard_parser.add_argument("--watch", action="store_true")
    dashboard_parser.add_argument("--interval", type=float, default=2.0)
    todo_parser = commands.add_parser("todo")
    todo_parser.add_argument("profile")
    todo_commands = todo_parser.add_subparsers(dest="todo_command", required=True)
    add_parser = todo_commands.add_parser("add")
    add_parser.add_argument("text")
    add_parser.add_argument("--status", default="待決")
    complete_parser = todo_commands.add_parser("complete")
    complete_parser.add_argument("task_id", type=int)
    todo_commands.add_parser("list")
    return parser


def main() -> int:
    args = _parser().parse_args()
    try:
        profile = load_profile(args.config, args.profile)
        if args.command in {"watch", "run"}:
            result = asyncio.run(watch(profile, args.bootstrap))
            if args.command == "run" and not args.bootstrap:
                result["injection"] = inject_pending(profile)
            print(json.dumps(result, ensure_ascii=False))
        elif args.command == "inject":
            print(json.dumps(inject_pending(profile), ensure_ascii=False))
        elif args.command == "todo":
            if args.todo_command == "add":
                print(f"{todo_add(profile, args.text, args.status):02d}")
            elif args.todo_command == "complete":
                return 0 if todo_complete(profile, args.task_id) else 1
            else:
                print(dashboard_text(profile))
        elif args.command == "dashboard":
            while True:
                print("\033[2J\033[H" + dashboard_text(profile), end="", flush=True)
                if not args.watch:
                    print()
                    break
                time.sleep(max(0.25, args.interval))
        return 0
    except (OSError, RuntimeError, TypeError, ValueError) as exc:
        print(f"line-local-pipeline: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
