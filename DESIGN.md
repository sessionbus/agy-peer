# AGY peer and lane boundaries

The peer runs the user's stock Antigravity terminal with its existing login,
settings and permissions. The launcher owns private hook and MCP endpoints
and one Sessionbus attachment for the active native conversation. The first
invocation hook establishes attachment. The native status line reports title
and conversation changes. A title update reasserts the same identity and a
conversation switch moves the attachment. Unattempted input can be handed to
its original conversation when the user returns to it in that launch.
Native utility and print commands pass through. Ordinary AGY launches have
no Sessionbus owner. The SDK owns reconnect, peer routing and transfers.

The interactive owner accepts bounded FIFO input only when it has a live
native admission path. At PreInvocation or PostInvocation it may hand off
the oldest pending messages to the matching native conversation. At idle,
the one-shot native daemon reads its private mailbox and exits, which makes
AGY wake its own conversation with the daemon output. Both routes acquire
ownership under the same lock. Creating the one-shot mailbox commits its
batch. The hook helper reports whether it wrote any native stdout. An
incomplete helper response or a confirmed zero-byte stdout write leaves the
claimed input pending. A positive stdout write or loss of the confirmation
after a complete helper response retires the attempted batch. Messages can
still enter the FIFO while the committed mailbox is waking the conversation.
The adapter adds only the command mechanics for arming that daemon. No
AGY language-server credentials are used.

A lane owns one AGY ACP child, one native UUID, an initialized Sessionbus
MCP endpoint and one SDK Worker. Each Run waits for every ACP prompt that it
admitted before settling. Active delivery writes a native steer while the same
Run has at least one admitted native prompt at the serialized submission boundary.
A delivery that misses that boundary remains owned by the SDK/daemon.
An uncertain write is never returned to the daemon for automatic replay.
Cancellation is ordered against prompt writes and stops the native session.
Transport loss yields an unavailable outcome when no native terminal was
received. Loss of the last initialized MCP forwarder retires the lane. The
adapter keeps the latest Run reference through SDK publication even after it
closes active steering admission. Its close request allows the SDK to drain
already admitted reads before retiring the worker. The Worker owns collection,
acknowledgment, retirement and resume
policy. Resume requests the same native UUID and never replays bus input.

Verification must cover launch and tool availability, live active delivery
and repeated idle wake separately, cancel and later input, session ownership
and shutdown, real replies through the public tool, transfers, and native
lane lifecycle. Earlier one-shot stock TUI and ACP proofs establish useful
mechanisms. The integrated product observations are recorded below with their
build and native version. A full release matrix remains open.

The native smoke on AGY 1.5.18 identified a permission boundary. The MCP
endpoint initialized and AGY called its tool, but requests for human approval
were cancelled in the headless adapter. The lane now approves only the managed
Sessionbus tool, using `allow_once` for a single option on its current owned
Run. The adapter verifies the conversation and Run again at its serialized ACP
write. Missing, unknown, ambiguous and other requests still cancel. A cancelled
permission is visible in the Run outcome when AGY reports end_turn with no
answer.

Interactive native selection includes `--conversation`, `--resume`, and
`-r`. Treat their following UUID as an option value. A selecting launch
without a prompt therefore still arms the listener, and hooks for a
different native conversation cannot claim that launch.

An explicit UUID launch takes its native lock before starting AGY. The process
guard retains that lock through native exit. On an in-terminal switch, both
locks remain held until the owner updates the bus attachment. If Sessionbus
setup fails after lock preparation, an acknowledged rollback releases the
pending lock and leaves stock AGY running. If the guard cannot acknowledge a
prepare, commit, or rollback, the launcher stops the native process because
lock ownership is uncertain. Each new attachment uses the launch's original
daemon socket. The shell's
stock terminal receives input and terminal signals directly. After abnormal
wrapper exit the guard reaps its child and unlinks its recorded private socket
paths if they still refer to the same sockets.

The ACP lane name is the bus name. AGY's documented ACP interface exposes no
native title setter or automatic retitle control for lanes. This is the R5
relaxation in the Sessionbus protocol. Interactive AGY titles appear when the
native status line reports them and they fit the protocol's name field.

An in-terminal switch can select an idle conversation before AGY runs its
first listener setup invocation. During that interval an idle send can return
`native_wake_not_ready`. The next native invocation can arm its listener. A
short setup invocation handles this on fresh managed launches with no prompt.

## Parity candidate checks on AGY 1.5.23

On the permanent PDEV and UMKA installs, build `946aa0d` provided the bundled
skill and managed MCP calls with ordinary permissions. PDEV observed native
`/rename` update the roster on the same UUID, `/clear` replace the row, and
`/resume` return to the original named row. A duplicate explicit resume was
rejected before native startup. Two independent idle sends produced fresh
replies in the stock terminal. The pre-invocation send after `/resume` returned
`native_wake_not_ready`. The next invocation rearmed the listener.

The UMKA stock terminal and headless lane each incorporated two active
corrections into their original result. A lane closed and reopened the same
native UUID with history recall, and native `cancelled` was followed by a
successful Run. Direct-child content tracing delivered the real body and
receipt. A file request and a cross-host offer/return matched their original
bytes. Declining a separate offer completed with zero bytes moved. Killing
only the owned interactive wrapper on PDEV reaped its stock AGY child and
removed both private sockets. These checks cover Linux. The documented native
ACP denial defect below remains applicable.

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

The initial stock-TUI test driver was blocked before launch. Its private
AF_UNIX socket probe returned EPERM while a pseudoterminal opened normally.
Local tests cover delivery ownership, listener rearming, stale listeners
and selection arguments.

## Stock TUI verification on UMKA

The authorized Codex test-driver lane ran without its sandbox. The installed
peer was `a7b8dec` and the native TUI reported AGY `1.5.20`. AGY used its
existing permission policy. The new fixture directory requested workspace
trust. Relaunching from `/home/antst` let the native startup turn arm the
listener under the existing trust settings.

Two independent Sessionbus sends each woke the same idle stock TUI and
produced the expected fresh assistant reply. After each reply, a different
watcher published an advancing heartbeat and the terminal returned to idle.
The sanitized screens are `idle-one-screen.sanitized.txt` and
`idle-two-screen.sanitized.txt` in the UMKA fixture directory
`/home/antst/agy-stock-accept-20261130-c21LO1QX`.

An active-turn send was submitted while a separate stock TUI displayed
`Generating` and got `queued_for_next_turn`. The original 600-line answer
finished, then AGY replied to the queued message and returned to idle with
an advancing watcher. The screen did not establish a native task boundary
between the two replies. The busy fixture's peer and watcher retired on
exit. Its evidence is in `busy-accept-evidence` under the fixture directory.

A launch with `--resume` reconnected the same native conversation UUID
and displayed its prior assistant reply. A new watcher reached ready. A
Sessionbus send then woke the resumed terminal, elicited a fresh reply and
rearmed the watcher. The resumed fixture retired on exit. Its evidence is
in `busy-resume-evidence` under the fixture directory.

An inbound file offer woke the original TUI and prompted AGY to call the
configured Sessionbus MCP tool. The expanded native approval prompt showed
the expected `transfer.accept` ID and fixture-only destination. The
offer expired with zero bytes transferred while the approval was pending.

## Managed TUI tool approval

The managed launcher should approve the exact `sessionbus-agy_sessionbus/sessionbus`
MCP tool for this native process. The stock TUI already receives offer notifications.
The missing approval is at the subsequent MCP call, before Sessionbus can validate
and execute `transfer.accept`. A native session-only `--settings` file enabled an
actual tool call on UMKA without changes to the installed settings.

The launch projection must preserve caller settings, other native approvals, and
matching native ask or deny rules. Keep the existing plugin, endpoints, watcher,
identity, transfer paths, retries, and lane behavior. There is no transport or queue
change. Use a private settings file in the launch owner directory so the existing
lifetime and cleanup cover startup failure, interrupts, and native exit. Concurrent
launches own distinct files. Ordinary AGY, command passthrough, and shared settings
stay outside this projection.

The UMKA control showed that repeated native `--settings` flags take the last
document. The launcher therefore composes one document using the last caller
value, preserving sibling settings and the caller's existing permission lists.
Inspection of the installed AGY 1.5.15 companion binary shows a separate merge
for `permissions` that combines its three rule lists. The native permissions
engine arbitrates allow, ask, and deny. The manual per-launch UMKA projection
on AGY 1.5.20 passed both file transfers, with a byte-identical return.

## Active-work verification on AGY 1.5.20

The Sessionbus BUSY-MID contract requires a correction to affect the original
task at its next supported native step. The live fixtures used two consecutive
managed MCP waits. Each checkpoint gave the sender an opportunity to submit a
fresh correction before the task finished. The native transcript and original
Run output establish the order.

- On `04c53d0`, the first lane correction changed the next checkpoint. The
  second got `queued_for_next_turn` while that task still had work. The original
  Run ended with `NO-SECOND-CORRECTION`, and the queued correction appeared in a
  separate Run. The adapter gated delivery on the first ACP prompt's response
  even while another admitted prompt still represented active work.
- On `78d7aa5`, both lane corrections received `written` and changed the
  original task. Lane `886bc78e-592e-4358-a003-de3c54120127` emitted a checkpoint
  with the first correction, then the original `run-gvj2kyq612ad/1` ended with
  both corrections. The native transcript places both inputs before its final
  step. The same lane returned `cancelled` on a subsequent explicit interrupt,
  handled an idle message without a separate Run request, and resumed with the
  same native UUID and history.
- On `78d7aa5` the stock terminal kept a single native conversation and acted
  on each correction at the model invocation after its wait. Conversation
  `44d3d98c-0860-4d9a-a096-fd9cd506d93f` recorded each correction immediately
  before the changed planner step, with both in the original final reply. An
  idle send then woke the terminal without input at its keyboard. It accepted
  and returned a 71-byte file with byte equality verified on the sender. The
  launch generated only its existing per-session MCP allowance, and the native
  settings file retained the same checksum. This fixture supplied the managed
  MCP argument shape after an earlier attempt stalled on invalid tool calls.

The owner heartbeat also checks for queued input when the existing watcher
becomes ready after Stop. The regression test delays the watcher until after
Stop and verifies FIFO publication and a single handoff. The stock-terminal
live test confirms ordinary idle wake. The late-ready race was tested locally.

### Native ACP permission denial with a concurrent prompt

An AGY 1.5.20 lane can stay pending when an already-admitted concurrent prompt
is followed by denial of a native tool. In a direct ACP reproduction, the
first request returned `end_turn`, the later permission request advertised a
unique `reject_once`, and selecting it still left the concurrent request
pending without a model step. AGY's log reported an idle session with one input
outstanding. In the adapter fixture and direct native probe, one explicit
interrupt yielded a correlated `cancelled` response. This recovery ends the
task while the correction's consumption remains unverified. The adapter keeps
normal permission handling and relies on native terminal responses.

On December 3, 2026, the direct ACP probe on UMKA reproduced the hang with
AGY 1.5.23. The client wrote the second `session/prompt` before AGY requested
tool permission. The first prompt returned `end_turn`, and the client selected
the native `reject_once` option. The second prompt stayed pending for 45
seconds after the denial. After one explicit `session/cancel`, the second
prompt returned a correlated `cancelled` response. The probe observed no
model reaction to the correction. Evidence is in `events3.log` and
`result3.json` under `~/.cache/agy-acp-deny-78d7aa5/` on UMKA.

On December 3, 2026, the owner accepted this known limitation for the
initial `agy-peer` release. The released runtime source is the implementation
tested at `78d7aa5`. The 1.5.23 retest covers this native ACP case.

On December 4, the pre-permission timing reproduced on AGY 1.5.24. After
the native denial, the second prompt remained pending for the full 45-second
window. One explicit `session/cancel` produced its correlated `cancelled`
response. Neither expected model response marker appeared.

## Linux compatibility on AGY 1.6.7

On January 1, 2027, UMKA ran the permanent installation of AGY 1.6.7 and
`agy-peer` build `c805045`. A default-permission lane sent a message with the
managed tool and completed with native `end_turn`. The same lane reopened
under its existing ID and returned a codeword from its history. The stock
terminal kept the requested `-n` roster name through its first reply. Its
first `/rename` confirmed in the native pane and left the roster name in
place. A second `/rename` updated that same row. The status-line
payload gives the title without its origin. A plain AGY conversation reopened
through `--conversation` with its original ID, recalled its history, and sent
through the managed tool. A separate default-permission lane accepted a file
from PDEV and offered the same file back to PDEV. Both transfers completed,
and the returned 48-byte file matched the original byte for byte.

Native Escape stopped a foreground command in the stock terminal. The message
queued during the command and a fresh message sent after Escape both remained
absent from native history and had no reply for more than 120 seconds. The
next human prompt admitted both to the same conversation, and the model sent
the two expected replies. A new Sessionbus message alone still did not wake
this cancelled terminal.

In a separate idle stock terminal, Sessionbus wrote the older of two
successive messages to the watcher and queued the younger one. Native
history recorded the younger as `USER_INPUT` at step 5 and the older as
`SYSTEM_MESSAGE` at step 7. The assistant acknowledged both. AGY 1.6.7
still exhibits this order inversion across the two input paths.

The direct native ACP denial probe also reproduced. The second prompt was
written before the permission request. After the probe selected the single
`reject_once` option, that prompt remained pending for 45 seconds. One
`session/cancel` then returned its correlated `cancelled` response. The first
prompt returned `end_turn`; neither expected assistant marker appeared.
Evidence is in `native-denial/events3.log` and `native-denial/result3.json`
under `/home/antst/sessionbus-evidence/agy-167-operator.7RjDac` on UMKA. These
checks cover the named Linux paths.

AGY 1.6.7 also offers a shared local server. On UMKA, an owned native
`agy server run` started and the managed `--server` terminal opened. Its
probe replied that the Sessionbus `list` failed and no row appeared under
the requested peer name. The matching `--no-server` control registered the
requested peer and the managed `list` succeeded. In each test, the native
settings digest was unchanged from before launch. The managed endpoints and
status callback are launch-owned. This result leaves shared-server attachment
unsupported by the current integration. The owned server and both terminal
fixtures were closed.
