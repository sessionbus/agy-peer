# AGY peer and lane boundaries

The peer runs the user's stock Antigravity terminal with its existing login,
settings and permissions. The launcher owns one private endpoint and one
Sessionbus attachment for the native conversation identified by its hook.
Native utility and print commands pass through. Ordinary AGY launches have
no Sessionbus owner. The SDK owns reconnect, peer routing and transfers.

The interactive owner accepts bounded FIFO input only when it has a live
native admission path. At PreInvocation or PostInvocation it may hand off
the oldest pending messages to the matching native conversation. At idle,
the one-shot native daemon reads its private mailbox and exits, which makes
AGY wake its own conversation with the daemon output. Both routes acquire
ownership under the same lock. Once committed to a mailbox or hook response,
an input is never retried. An uncommitted input stays pending across missed
hook opportunities. A newly probed daemon allows subsequent idle messages.
The adapter adds only the command mechanics for arming that daemon. No
AGY language-server credentials are used.

A lane owns one AGY ACP child, one native UUID, an initialized Sessionbus
MCP endpoint and one SDK Worker. Each Run waits for every ACP prompt that it
admitted before settling. Active delivery writes a native steer only while
the original prompt remains active at the serialized submission boundary.
A delivery that misses that boundary remains owned by the SDK/daemon.
An uncertain write is never returned to the daemon for automatic replay.
Cancellation is ordered against prompt writes and stops the native session.
Transport loss yields an unavailable outcome when no native terminal was
received. The Worker owns collection, acknowledgment, retirement and resume
policy. Resume requests the same native UUID and never replays bus input.

Verification must cover launch and tool availability, live active delivery
and repeated idle wake separately, cancel and later input, session ownership
and shutdown, real replies through the public tool, transfers, and native
lane lifecycle. Earlier one-shot stock TUI and ACP proofs establish useful
mechanisms. The integrated product still needs those checks.

The native smoke on AGY 1.5.18 identified a permission boundary. The MCP
endpoint initialized and AGY called its tool, but requests for human approval
were cancelled in the headless adapter. A caller can opt in to approving
only the managed Sessionbus tool for one lane. The ACP child must identify
the owned UUID and exact programmatic tool and offer allow_once. Missing,
unknown, ambiguous and other requests still cancel. No global AGY policy
changes or all-tools bypass are needed. A cancelled permission is visible
in the Run outcome, even when AGY reports end_turn with no answer.

Interactive native selection includes `--conversation`, `--resume`, and
`-r`. Treat their following UUID as an option value. A selecting launch
without a prompt therefore still arms the listener, and hooks for a
different native conversation cannot claim that launch.

## UMKA verification on 2026-11-30

Permanent AGY 1.5.18 and Sessionbus 0.5.16 ran the reviewed development
builds `4337d72` and `c16b335`. The installer and reinstall verified the
actual binary hash and enabled native plugin. The initial lane returned
a plain prompt, resumed its original UUID with history recall, cancelled a
native turn and then accepted another prompt. The revised build sent a
real Sessionbus message, moved a fixture file in both directions with the
same SHA-256, and sent again after same-UUID resume with its lane option
retained. A native lane used its MCP tool to spawn, start, wait for,
acknowledge and forget a child lane. A separate Open applied plan mode and
high reasoning effort. Completion notification and lane retirement were
observed on a lane configured with automatic close.

An offered file woke an idle AGY lane. A message submitted during a Tool
Run changed the final reply in that Run. The native transcript showed the
wait tool, its running result, the incoming envelope and the changed
reply. That transcript does not expose a native task boundary, so it
cannot settle whether AGY processed the message in the original active
task or a successor. The earlier pure-text test completed the original
numbered output before replying to the steer.

The integrated stock TUI was blocked before launch by the test driver's
AF_UNIX restriction. A private AF_UNIX probe returned EPERM while a
pseudoterminal opened normally. Local tests cover delivery ownership,
listener rearming, stale listeners and selection arguments. Native
interactive launch, repeat wake, active delivery, native permissions,
MCP scoping and session switch still require live acceptance.
