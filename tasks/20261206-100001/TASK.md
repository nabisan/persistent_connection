# Persistent connection core

- STATUS: CLOSED
- PRIORITY: 90
- TAGS: release

0.1.0. Persistent_connection_kernel v0.16 semantics: retry deadline taken
before each attempt, address and error dedup since the last attempt, close
waits for an attempt in flight, close_when_current_connection_is_closed,
last-event replay to late subscribers. connected() waits for a replacement
instead of returning a closed connection. Dropping the last handle closes.
