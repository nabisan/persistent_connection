## Release v0.1.0

- Initial release: `Persistent` keeps one live connection. Randomized retry
  delay, address and error dedup since the last attempt, every transition
  reported as an `Event`, last event replayed to late subscribers.
  `connected()` waits for a replacement; `close` waits for an attempt in
  flight; `close_when_current_connection_is_closed`. Dropping the last handle
  closes.
