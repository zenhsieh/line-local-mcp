"""Single-writer local mirror of the read-only LINE archive.

One collector process is the only thing on this host that talks to the archive API.
It triggers one incremental ``/sync``, pulls the configured chats, and appends unseen
events to a local SQLite database opened in WAL mode.  Watchers never call the archive
again: they read the mirror, which has exactly one writer, so readers and the writer
never block each other.

The mirror is append-only.  Nothing here sends, marks read, or otherwise mutates LINE.
"""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import posixpath
import sqlite3
import sys
import tempfile
import tomllib
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import Path
from typing import Any, Protocol

from .config import ConfigurationError, Settings

SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    seq          INTEGER PRIMARY KEY AUTOINCREMENT,
    fingerprint  TEXT NOT NULL UNIQUE,
    kind         TEXT NOT NULL CHECK (kind IN ('message', 'attachment')),
    chat         TEXT NOT NULL,
    sender       TEXT,
    time         TEXT,
    payload      TEXT NOT NULL,
    collected_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS events_chat_seq ON events (chat, kind, seq);
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


class ArchiveReader(Protocol):
    def request(self, method: str, path: str, params: dict[str, str | int] | None = None) -> Any: ...


@dataclass(frozen=True)
class CollectorConfig:
    mirror_db: Path
    chats: tuple[str, ...]
    poll_limit: int
    env: dict[str, str]
    trigger_sync: bool
    media_chats: tuple[str, ...] = ()
    media_dir: Path | None = None
    media_dirs: dict[str, Path] | None = None

    @property
    def lock_file(self) -> Path:
        return self.mirror_db.with_suffix(self.mirror_db.suffix + ".lock")


def _expand(value: str) -> str:
    return os.path.expandvars(os.path.expanduser(value))


def load_collector_config(config_path: Path) -> CollectorConfig:
    document = tomllib.loads(config_path.read_text(encoding="utf-8"))
    raw = document.get("collector")
    if not isinstance(raw, dict):
        raise ValueError(f"[collector] table not found in {config_path}")  # noqa: TRY004
    mirror_db = str(raw.get("mirror_db", "")).strip()
    if not mirror_db:
        raise ValueError("collector.mirror_db is required")
    chats = raw.get("chats", [])
    if not isinstance(chats, list) or not chats or not all(isinstance(c, str) for c in chats):
        raise ValueError("collector.chats must be a non-empty array of chat names")
    env = raw.get("env", {})
    if not isinstance(env, dict) or not all(
        isinstance(key, str) and isinstance(value, str) for key, value in env.items()
    ):
        raise ValueError("collector.env must contain string values")
    media_dirs = raw.get("media_dirs", {})
    if not isinstance(media_dirs, dict) or not all(
        isinstance(chat, str) and isinstance(path, str) and path.strip()
        for chat, path in media_dirs.items()
    ):
        raise ValueError("collector.media_dirs must map chat names to paths")
    if any(chat not in chats for chat in media_dirs):
        raise ValueError("collector.media_dirs contains a chat outside collector.chats")
    return CollectorConfig(
        mirror_db=Path(_expand(mirror_db)),
        chats=tuple(dict.fromkeys(chats)),
        poll_limit=int(raw.get("poll_limit", 200)),
        env={key: _expand(value) for key, value in env.items()},
        trigger_sync=bool(raw.get("trigger_sync", True)),
        media_chats=tuple(raw.get("media_chats", [])),
        media_dir=Path(_expand(str(raw["media_dir"]))) if raw.get("media_dir") else None,
        media_dirs={chat: Path(_expand(path)) for chat, path in media_dirs.items()},
    )


def mirror_db_from_config(config_path: Path) -> Path | None:
    """Return collector.mirror_db if the config declares a collector, else None."""
    document = tomllib.loads(config_path.read_text(encoding="utf-8"))
    raw = document.get("collector")
    if not isinstance(raw, dict) or not str(raw.get("mirror_db", "")).strip():
        return None
    return Path(_expand(str(raw["mirror_db"])))


class Mirror:
    """Thin wrapper around the SQLite file.  Open one per process."""

    def __init__(self, path: Path, *, readonly: bool = False):
        self.path = path
        if readonly:
            self.conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=15)
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            existed = path.exists()
            self.conn = sqlite3.connect(path, timeout=15)
            if not existed:
                os.chmod(path, 0o600)
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.execute("PRAGMA synchronous=NORMAL")
            self.conn.executescript(SCHEMA)
        self.conn.execute("PRAGMA busy_timeout=15000")
        self.conn.row_factory = sqlite3.Row

    def close(self) -> None:
        self.conn.close()

    # -- writes (collector only) -------------------------------------------------

    def insert_events(
        self, rows: list[tuple[str, str, str, dict[str, Any]]], collected_at: str
    ) -> int:
        """Insert (fingerprint, kind, chat, payload) rows; return how many were new."""
        before = self.conn.total_changes
        with self.conn:
            self.conn.executemany(
                "INSERT OR IGNORE INTO events (fingerprint, kind, chat, sender, time, payload,"
                " collected_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        fingerprint,
                        kind,
                        chat,
                        payload.get("from"),
                        str(payload.get("time", "")),
                        json.dumps(payload, ensure_ascii=False, sort_keys=True),
                        collected_at,
                    )
                    for fingerprint, kind, chat, payload in rows
                ],
            )
        return self.conn.total_changes - before

    def set_meta(self, key: str, value: Any) -> None:
        with self.conn:
            self.conn.execute(
                "INSERT INTO meta (key, value) VALUES (?, ?)"
                " ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, json.dumps(value, ensure_ascii=False, sort_keys=True)),
            )

    # -- reads (watchers) --------------------------------------------------------

    def get_meta(self, key: str, default: Any = None) -> Any:
        row = self.conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return json.loads(row["value"]) if row else default

    def latest(self, chat: str, kind: str, limit: int) -> list[tuple[str, dict[str, Any]]]:
        """Newest ``limit`` events of one kind for one chat, oldest first."""
        cursor = self.conn.execute(
            "SELECT fingerprint, payload FROM events WHERE chat = ? AND kind = ?"
            " ORDER BY seq DESC LIMIT ?",
            (chat, kind, limit),
        )
        rows = [(row["fingerprint"], json.loads(row["payload"])) for row in cursor]
        rows.reverse()
        return rows

    def since(self, chat: str, seq: int) -> list[tuple[int, str, str, dict[str, Any], str]]:
        """All later rows, without a newest-N window that can silently skip bursts."""
        return [(row["seq"], row["fingerprint"], row["kind"], json.loads(row["payload"]),
                 row["collected_at"])
                for row in self.conn.execute(
                    "SELECT seq, fingerprint, kind, payload, collected_at FROM events"
                    " WHERE chat = ? AND seq > ? ORDER BY seq", (chat, seq))]

    def stats(self) -> dict[str, Any]:
        counts = {
            row["kind"]: row["n"]
            for row in self.conn.execute("SELECT kind, COUNT(*) AS n FROM events GROUP BY kind")
        }
        chats = self.conn.execute("SELECT COUNT(DISTINCT chat) AS n FROM events").fetchone()["n"]
        return {"messages": counts.get("message", 0), "attachments": counts.get("attachment", 0),
                "chats": chats, "last_collected_at": self.get_meta("last_collected_at"),
                "last_sync": self.get_meta("last_sync"), "last_sync_error": self.get_meta("last_sync_error")}


def media_path(directory: Path, media_id: str) -> Path:
    return directory / hashlib.sha256(media_id.encode()).hexdigest()


def _save_media(directory: Path, media_id: str, data: bytes) -> Path:
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(directory, 0o700)
    target = media_path(directory, media_id)
    if target.exists():
        return target
    descriptor, temp = tempfile.mkstemp(prefix=".media-", dir=directory)
    try:
        os.fchmod(descriptor, 0o600)
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp, target)
    finally:
        if os.path.exists(temp):
            os.unlink(temp)
    return target


def read_media_manifest(directory: Path) -> dict[str, dict[str, Any]]:
    manifest = directory / "manifest.jsonl"
    try:
        lines = manifest.read_text(encoding="utf-8").splitlines()
    except FileNotFoundError:
        return {}
    rows = {}
    for line in lines:
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(row, dict) and isinstance(row.get("media_id"), str):
            rows[row["media_id"]] = row
    return rows


def _detected_media_mime(data: bytes) -> str | None:
    if data.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if data[:6] in (b"GIF87a", b"GIF89a"):
        return "image/gif"
    if data.startswith(b"%PDF-"):
        return "application/pdf"
    if data.startswith(b"PK\x03\x04"):
        return "application/zip"
    if len(data) >= 12 and data[4:8] == b"ftyp":
        return "video/mp4"
    return None


def _record_media(directory: Path, item: dict[str, Any], source: Any,
                  recorded: dict[str, dict[str, Any]]) -> None:
    """Append the checksum and source name once, after the bytes are durable."""
    from .media import image_size, is_thumbnail

    media_id = str(item["media_id"])
    if media_id in recorded and all(
        key in recorded[media_id]
        for key in ("chat_id", "sender", "time", "kind", "detected_mime")
    ):
        return
    path = media_path(directory, media_id)
    data = path.read_bytes()
    dimensions = image_size(data)
    detected_mime = _detected_media_mime(data)
    raw_name = item.get("filename") or getattr(source, "filename", None)
    original_name = posixpath.basename(str(raw_name).replace("\\", "/")) if raw_name else None
    row = {
        "media_id": media_id,
        "attachment_fingerprint": hashlib.sha256(f"attachment:{media_id}".encode()).hexdigest(),
        "chat_id": item.get("chatId"),
        "sender": item.get("from"),
        "time": item.get("time"),
        "kind": item.get("kind"),
        "filename": original_name,
        "mime": getattr(source, "mime", None) or item.get("mime"),
        "detected_mime": detected_mime,
        "bytes": len(data),
        "sha256": hashlib.sha256(data).hexdigest(),
        "width": dimensions[0] if dimensions else None,
        "height": dimensions[1] if dimensions else None,
        "quality": "preview" if is_thumbnail(dimensions) or (
            item.get("kind") == "video" and detected_mime in
            {"image/jpeg", "image/png", "image/gif"}) else "unknown",
        "source": "archive /media",
    }
    manifest = directory / "manifest.jsonl"
    descriptor = os.open(manifest, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    with os.fdopen(descriptor, "a", encoding="utf-8") as handle:
        handle.write(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n")
        handle.flush()
        os.fsync(handle.fileno())
    recorded[media_id] = row

@contextmanager
def _single_flight(lock_file: Path) -> Iterator[bool]:
    lock_file.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(lock_file, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
            return
        yield True
    finally:
        os.close(descriptor)


def classify_sync(result: Any) -> str | None:
    """Return an error string when the archive reported a failed sync, else None.

    The archive currently answers HTTP 200 with the sync script's stdout in ``sync``;
    a crash shows up as a traceback in that string.  Treat that as a failure so the
    mirror never records a crashed sync as success.
    """
    if not isinstance(result, dict):
        return f"unexpected sync response type {type(result).__name__}"
    if result.get("error"):
        return str(result["error"])
    text = str(result.get("sync", ""))
    if "Traceback" in text or "Error" in text.split("\n")[-1]:
        return text.strip().splitlines()[-1][:300]
    return None


def collect(config: CollectorConfig, client: ArchiveReader) -> dict[str, Any]:
    """One collection pass.  Safe to run from a timer; overlapping runs skip."""
    from .pipeline import _attachment_rows, _message_rows  # local import: avoids a cycle

    with _single_flight(config.lock_file) as acquired:
        if not acquired:
            return {"skipped": "collector already running", "mirror": str(config.mirror_db)}
        now = datetime.now().astimezone().isoformat(timespec="seconds")
        mirror = Mirror(config.mirror_db)
        try:
            sync_error: str | None = None
            sync_result: Any = None
            if config.trigger_sync:
                try:
                    sync_result = client.request("POST", "/sync")
                    sync_error = classify_sync(sync_result)
                except Exception as exc:  # noqa: BLE001 - keep pulling; another caller may have synced
                    sync_error = f"{type(exc).__name__}: {exc}"
            new_total = 0
            per_chat: dict[str, dict[str, int]] = {}
            pull_errors: dict[str, str] = {}
            media_errors: dict[str, str] = {}
            for chat in config.chats:
                try:
                    messages = client.request(
                        "GET", "/chat", {"name": chat, "limit": config.poll_limit}
                    )
                    attachments = client.request(
                        "GET", "/attachments", {"name": chat, "limit": config.poll_limit}
                    )
                except Exception as exc:  # noqa: BLE001
                    pull_errors[chat] = f"{type(exc).__name__}: {exc}"
                    continue
                message_list = messages.get("messages", []) if isinstance(messages, dict) else []
                attachment_list = (
                    attachments.get("attachments", []) if isinstance(attachments, dict) else []
                )
                media_dir = (config.media_dirs or {}).get(chat)
                if media_dir is None and chat in config.media_chats:
                    media_dir = config.media_dir
                if media_dir is not None:
                    recorded_media = read_media_manifest(media_dir)
                    for item in attachment_list:
                        media_id = str(item.get("media_id") or "")
                        if not media_id:
                            continue
                        target = media_path(media_dir, media_id)
                        if item.get("available") is False and not target.exists():
                            continue
                        try:
                            payload = None
                            if not target.exists():
                                payload = client.fetch_media(media_id)  # type: ignore[attr-defined]
                                _save_media(media_dir, media_id, payload.data)
                            _record_media(media_dir, item, payload, recorded_media)
                        except Exception as exc:  # noqa: BLE001 - metadata still lands
                            media_errors[hashlib.sha256(media_id.encode()).hexdigest()] = (
                                f"{type(exc).__name__}: {exc}")
                rows = [(fp, "message", chat, row) for fp, row in _message_rows(message_list)]
                rows += [(fp, "attachment", chat, row) for fp, row in _attachment_rows(attachment_list)]
                new = mirror.insert_events(rows, now)
                new_total += new
                per_chat[chat] = {"fetched": len(rows), "new": new}
            mirror.set_meta("last_collected_at", now)
            if config.trigger_sync:
                mirror.set_meta("last_sync", {"at": now, "ok": sync_error is None,
                                              "summary": None if sync_error else str(
                                                  (sync_result or {}).get("sync", ""))[:200]})
                mirror.set_meta("last_sync_error", sync_error)
            return {
                "collected_at": now,
                "mirror": str(config.mirror_db),
                "sync_ok": None if not config.trigger_sync else sync_error is None,
                "sync_error": sync_error,
                "new_events": new_total,
                "chats": per_chat,
                "pull_errors": pull_errors,
                "media_errors": media_errors,
            }
        finally:
            mirror.close()


def _client_from_env(env: dict[str, str]) -> ArchiveReader:
    from .client import LineArchiveClient
    from .redaction import Redactor

    os.environ.update(env)
    settings = Settings.from_env()
    return LineArchiveClient(settings, Redactor(settings.redaction_mode, settings.redactor_command))


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="line-local-collector")
    parser.add_argument("--config", required=True, type=Path)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="one read-only collection pass into the mirror")
    run.add_argument("--chat", action="append", help="collect only named configured chats")
    commands.add_parser("stats", help="print mirror counts and last sync state")
    return parser


def main() -> int:
    args = _parser().parse_args()
    try:
        config = load_collector_config(args.config)
        if args.command == "stats":
            mirror = Mirror(config.mirror_db, readonly=True)
            try:
                result = mirror.stats()
            finally:
                mirror.close()
        else:
            if args.chat:
                if any(chat not in config.chats for chat in args.chat):
                    raise ValueError("--chat includes a chat outside collector.chats")
                config = replace(config, chats=tuple(dict.fromkeys(args.chat)))
            result = collect(config, _client_from_env(config.env))
    except (ValueError, ConfigurationError, sqlite3.Error) as exc:
        print(f"line-local-collector: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0 if not result.get("pull_errors") else 1


if __name__ == "__main__":
    raise SystemExit(main())
