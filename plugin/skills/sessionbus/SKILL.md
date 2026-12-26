---
name: sessionbus
description: Use Sessionbus in managed AGY peers and lanes to discover and message peers, delegate tasks, collect lane results, trace child traffic, and transfer files.
---

# Sessionbus

Use the native MCP tool named `sessionbus` with an `action` and an `arguments`
object. The server is `sessionbus-agy_sessionbus` in the managed terminal and
`sessionbus` in a managed ACP lane. If the tool is absent or reports an inactive
attachment, report that state. The installed skill alone does not attach a
conversation. Use the MCP tool directly for these operations.

## Discovery and messages

Call `list` with `{}` to discover visible peers. Its `self_info.session_id`
identifies your own attachment. Use IDs from the returned rows when a name is
ambiguous. Use `describe` with a lane product to inspect its supported open fields.

```json
{"action":"send","arguments":{"target":"RETURNED_SESSION_ID","message":"Your complete message"}}
```

Supply `message` and exactly one of `target`, `targets`, or `group`. `host` is
available with `group`. The field for all message text is `message`.

Keep the delivery ID, disposition, and reason. `written` is a local write,
`injected` is reported native admission, and `queued_for_next_turn` is bounded
scheduling. Confirm any expected reply or effect separately. A `no_receipt`
outcome leaves submission uncertain. Preserve it without automatic resend.

## Lanes and results

Use the Sessionbus `models` action with `product` and optional `host`
to get the model IDs for a fresh lane. If the returned state is `available`,
pass a returned ID unchanged as `open.model` when spawning on that host.

Create a lane with `spawn`, `product`, `name`, and an explicit `open` object.
Use the selected product's `describe` result for native open options.

```json
{"action":"spawn","arguments":{"product":"agy-peer","name":"child","open":{}}}
```

Use `run` to wait for work or `start` to return a Run reference immediately.
Keep the returned `session_id` and `run_id`. `status` and `wait` read without
consuming. Omit `run_id` to read the oldest retained record for a lane.

- For `done`, read the result, outcome and native stop reason, then `ack`.
- For `unavailable`, record its reason, then `ack` the retained record.
- For `running`, keep the reference and collect later. A wait timeout or
  cancelled wait leaves native work active.

`ack` consumes the oldest terminal record. A completion notice contains a Run
reference and state. Use `wait` or `status` to read the actual result. An
`interrupt` acknowledgment confirms the request. Collect the terminal separately.

Parent-owned lanes default to `persistent:false` and notify their owner. A
persistent lane uses an explicit `notify_target`. The independent `auto_close_ms`
defaults to 60000 after a native terminal. Use zero to disable it. `close` retires
the worker and its unacknowledged results. Use `spawn` with `resume_session_id`
to reopen saved native history. Persistence survives resume. Supply a custom
`auto_close_ms` again when resuming. `forget` removes the daemon's resume record.

Use `trace` with a direct child's `session_id` and mode `off`, `events`, or
`content`. It changes subsequent live message tracing. `events` reports message
and receipt metadata. `content` also carries the bodies. Read Run results with
`status` or `wait`.

## Files

- `transfer.offer` takes `target`, `source`, and optional `name`.
- `transfer.request` takes `target`, `what`, `destination`, optional `name`,
  and optional `overwrite`.
- Accept a file offer with `transfer.accept`, its `id`, and `destination`.
  Answer a request with its `id` and `source`. Replace an existing destination
  only when requested, using `overwrite:true`.
- `transfer.status` and `transfer.cancel` take the transfer `id`.

Paths are local to the endpoint using them. A completed transfer confirms the
byte count and SHA-256. An unknown outcome leaves publication uncertain, so
check the destination before attempting another transfer.
