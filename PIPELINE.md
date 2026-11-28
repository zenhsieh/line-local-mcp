# Read-only event pipeline

The event pipeline is an optional layer around `line-local-mcp`. It does not scrape
LINE, acknowledge messages, mark them read, or send replies. `line_sync` means “ask
the user-owned archive to refresh”; every LINE-facing operation remains read-only.

## Components and failure boundaries

1. `watch` asks the MCP server to sync, reads one canonical contact (including the
   configured incoming display-name aliases), fingerprints messages and attachments,
   and appends only unseen incoming events to a profile-local JSONL inbox.
2. Inbox append happens before the cursor is replaced. Both files use private modes;
   a profile lock prevents overlapping timer runs.
3. `todo` maintains a human-editable Markdown file. The `next-task-id` marker is the
   high-water mark, so a number is not reused when a completed row is removed.
4. `dashboard` reads the task file, inbox and watcher state. It is presentation only.
5. `inject` is optional and disabled by default. A failed notification remains unseen
   and is retried. Commands are argument arrays, never shell strings.

`line-local-case-cockpit` is the reusable interactive composition extracted from
two independently operated case dashboards. Its `run` command performs one read-only watch,
creates exactly one durable task for every new inbox event, and then invokes the
same optional fail-closed injection contract. Its `dashboard --watch` command shows
pending/completed tasks and recent LINE input in a two-column terminal view. Project
labels, contacts, paths and agent targets remain private profile configuration; they
are never compiled into the shared tool.

## Collector and local mirror (one writer per database)

The archive on the LINE machine is SQLite, and SQLite allows one writer at a time.
Two watchers that each call `/sync` on the same schedule therefore make every other
sync fail with `database is locked`.  The fix is structural, not a timer offset:

```text
LINE machine                  this host
archive.sqlite  ── /sync ──▶  line-local-collector  ──▶  mirror.sqlite (WAL, one writer)
   one writer      one caller                              ▲  ▲  ▲
                                                           watchers read only
```

- `line-local-collector run` is the **only** process on this host that calls the
  archive.  It takes a non-blocking lock (overlapping runs skip), triggers one
  `/sync`, pulls every chat in `collector.chats`, and appends unseen events to the
  mirror with the same fingerprints the watchers already use.
- A sync that comes back as a traceback or an error is recorded in the mirror's
  `meta` table (`last_sync_error`) and in the run's JSON output.  The pull still
  happens, because another caller may have refreshed the archive.
- Watchers with `source = "mirror"` never open the network or an MCP subprocess.
  They read the newest `poll_limit` rows for their contact from the mirror and run
  the unchanged seen-set / inbox / task logic.  Their `watch-state.json` shows the
  collector's `last_collected_at` and `last_sync_error` so staleness is visible.
- The mirror is opened in WAL mode with a busy timeout.  Readers never block the
  writer and the writer never blocks readers.  Do not add a second writer.

For a group that must keep every sender, set `capture_all_senders = true`,
`self_sender_id`, and `mirror_start_seq` on that profile. The watcher then reads
every mirror row after its saved `mirror_seq`, appends one inbox row per event,
and labels senders outside `incoming_aliases` as `unknown`. The mirror sequence
is saved after the inbox append; a retry checks existing mirror fingerprints.
Set `notify_after` to the pilot activation time with a timezone offset. A row
whose original message time predates that boundary is appended with
`backfill = true` and marked seen for injection. The injection check also
classifies older inbox rows that predate this flag, so they cannot be replayed
as new notifications. Newly collected historical rows can have fresh mirror
sequence numbers when the upstream text changes; sequence alone is insufficient.
Set `media_chats` and `media_dir` on the collector to copy available attachment
bytes into a private `0700` directory with `0600` files. The profile may use the
same `media_dir` to link each attachment row to its local copy. A failed media
fetch leaves metadata with `media_status = "unavailable"` and is retried on a
later collection pass while the attachment remains in the archive's result window.
For multiple isolated profiles, use `[collector.media_dirs]` to map each chat to
its private directory. Each directory also gets an append-only `manifest.jsonl`
with the original filename when supplied, SHA-256 of the saved bytes, MIME,
detected byte format, dimensions, preview/unknown quality, and attachment identity fields.
For example, a video attachment whose `/media` bytes are JPEG is marked as a
preview. The inbox
attachment row records the matching path and checksum. These are the bytes
returned by archive `/media`; a small preview cannot be promoted to an original
image. The collector's `LINE_MCP_MAX_MEDIA_BYTES` caps one download; larger or
unavailable media remain metadata only. See the separate upstream event-feed
proposal in `docs/line-upstream-event-feed-proposal.md`.

If the upstream archive exposes an unsend event or `unsent_at`, the watcher appends
a separate `已收回` record and keeps the original row. The current archive `/chat`
response has no original message ID or unsend event, so polling cannot recover
a message retracted before the archive exposes it. Shorter polling reduces that
window; strict preservation requires an upstream receive-time event feed.

Install `systemd/line-local-collector.{service,timer}` once per host, then switch
profiles to `source = "mirror"` one at a time following the migration steps below.
Interactive MCP sessions should stop calling `line_sync`; the collector keeps the
archive fresh.

## Profile schema

See `pipeline.example.toml`. Required profile keys are `project_label`, `contact`,
`state_dir`, and `todo_file`.  `source` is `mcp` (default), `mirror`, or `jsonl`;
a mirror profile needs `mirror_db` or a host-wide `[collector]` table. A JSONL
profile needs an append-only `source_file`; every line is an object with the
canonical message fields (`time`, `from`, `type`, `text`) and an optional
`kind` of `message` (default) or `attachment`. The reader never modifies the
source file. `incoming_aliases` should include every sender display
name which represents that contact. Files from different customers must never share a
state directory.

`new_task_status` sets the status badge stamped on newly created tasks. It defaults to
`LINE`, or `EVENT` for a `jsonl` profile; set it explicitly to route a lane into a
different triage bucket (`待分流`, for example).

`self_sender_id` is optional and names the `from` value the archive uses for messages
*you* sent. When set, those outgoing messages are recorded in a separate `outbox.jsonl`
as **evidence only**: they never become tasks and are never forwarded to agent
injection. The cockpit then renders the full back-and-forth and flags pending tasks that
already got a reply. Replying is not resolving, so that flag never closes a task, and it
carries the archive dimension separately (`歸檔未知` until a profile is given a concrete,
verifiable archive check) rather than letting an acknowledgement read as a hand-off.
Outgoing fingerprints are tracked in their own `outbox-state.json`, so enabling the flag
on a long-running profile backfills history instead of finding it all already "seen".

The MCP subprocess can be defined directly with `mcp.command` and `mcp.env`, or read
from one named server in a Claude-compatible JSON file with `mcp.config_file` and
`mcp.server_name`. `$VARS` and `~` are expanded. Keep bearer tokens out of tracked
configuration.

Agent delivery supports only these target strategies:

- `disabled`: safe default; collection and dashboard continue without an agent.
- `explicit`: use a stable agent name supplied by the deployment, not a pane id.
- `resolver-command`: run a site-owned helper which must resolve exactly one target
  and print it as exactly one non-empty line. Zero, multiple, timeout, or non-zero exit
  fails closed.

`agent_command` is an argv array with optional `{target}`, `{prompt}`, `{profile}` and
`{project_label}` placeholders. It is executed without a shell. Never configure it to
call a LINE-send command.

`injection.payload` chooses what reaches that command. `event` (default) forwards the
whole event; `task-summary` forwards only the durable task reference — lane, task id,
one-line task, and counts — leaving the conversation in the profile-local inbox and the
customer cockpit.

## Dashboards

`line-local-case-cockpit dashboard <profile>` is the single-case view: 待辦 / 待核准 /
完成 tabs on the left, the source's latest rows on the right. A `jsonl` profile relabels
itself (事件 rather than LINE) and renders the pane-progress tree instead of a flat
message list.

`line-local-case-cockpit space-dashboard <profile>...` is the task-only pilot view over
several lanes at once: one flattened, oldest-first queue on the left and, for the
selected lane, only the source rows its unfinished tasks actually reference. It is
source-agnostic — `mcp`, `mirror`, and `jsonl` lanes can sit side by side, and each
lane's panel is labelled from its own source.

## If you fork this to add sending

This project stops at notification on purpose: nothing in `line-local-mcp` or this
pipeline can send, mark-read, or otherwise mutate LINE, so the trust boundary is easy
to state and easy to audit. Closing the loop from "agent drafted a reply" to "LINE
received it" is a materially different risk and belongs in your fork, not here—but if
you build it, the shape of the risk is the same regardless of which archive or send API
you're driving:

- **This is account automation, not a business integration.** A personal LINE account
  sending programmatically, through any channel, risks the account itself—no test
  suite catches "LINE decided this looks like a bot."
- **A draft is not a send.** Wire the agent's output to a queue a human confirms, the
  same way `resolver-command` must resolve to exactly one target or fail closed
  (`_resolve_target` above)—never let agent output reach a send call unreviewed.
- **Rate-limit and de-duplicate independently of the agent.** An agent that retries,
  loops, or gets asked twice should not be able to cause two sends; use the same
  fingerprint-before-append discipline `watch()` already uses for the inbox.
- **Log every send attempt with an idempotency key**, durably, before the network call—
  not after—so a crash mid-send is a replay-safe retry, not a silent double-send or a
  silent loss.
- **A send-capable credential is a different asset than a read-only one.** Do not reuse
  the archive's bearer token or its storage; scope and rotate it separately, and assume
  its compromise is worse.
- **Keep it out of this package.** A send path changes what every consumer of
  `line-local-mcp` needs to audit, even ones who never enable it. Ship it as a separate,
  clearly-labeled module in your fork.

## Migrating an existing project watcher

Do not switch a live watcher in place. This sequence prevents replay and preserves an
easy rollback:

1. Create a new private TOML profile with a new, empty `state_dir`; point its
   `todo_file` at a copied task file first.
2. Run `watch PROFILE --bootstrap`. Confirm it emits zero historical events and inspect
   `watch-state.json` permissions and contact aliases.
3. Stop the old timer. Run the new `run PROFILE` manually twice; the second run must
   report zero new events and must not append to `inbox.jsonl`.
4. Add one synthetic archive event or wait for a harmless real event. Confirm exactly
   one inbox row. Keep injection disabled for this test.
5. If agent delivery is desired, configure a stable target or fail-closed resolver,
   enable it, then run `inject PROFILE`. Confirm exactly one delivery and a no-op on the
   second invocation.
6. Install and enable `line-local-pipeline@PROFILE.timer`. Leave the old state and unit
   files intact but disabled for rollback. Do not merge state directories between
   customers.
7. Only after an observation period should the copied task file become canonical.

The project-specific watcher, dashboard, systemd units, and current LINE data do not
need to be modified during development or migration planning.
