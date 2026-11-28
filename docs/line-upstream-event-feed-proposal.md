# Proposal: receive-time LINE event feed (separate project)

The current archive API exposes snapshots without an original message ID or an
unsend event. Polling can preserve only events that appear in a snapshot. A message
received and retracted between polls cannot be reconstructed from this host.

## Upstream contract to investigate

- Emit an append-only event at receipt time with a stable upstream message ID,
  chat ID, sender ID, receive time, event type, and original payload reference.
- Emit a separate unsend event referencing the original message ID and its event
  time. Never rewrite or delete the original event.
- Give attachments a stable message ID, media ID, source filename, MIME type,
  byte length, and an explicit indicator for preview versus original bytes.
- Expose an ordered, authenticated, read-only replay cursor with idempotent
  delivery. A consumer acknowledges only after its private inbox append succeeds.
- Define retention, access control, redaction, and retry behavior before using
  the feed in a live customer profile.

This proposal does not change the upstream client, decrypt its database, or
attempt a private LINE server request. The archive owner's supported event
source and original-media retrieval capability must be confirmed first.
