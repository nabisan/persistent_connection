# Log on events

- STATUS: OPEN
- PRIORITY: 30

OCaml logs every event to a Log.t with the server name. Here on_event is the
only sink. Add a default handler once thread_log has an async_kernel writer.
