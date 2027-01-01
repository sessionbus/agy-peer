# Antigravity CLI Sessionbus package

`agy-peer` uses your signed-in native `agy`. A managed interactive launch
opens the stock Antigravity terminal. A lane owns one native ACP session and
runs without an interactive terminal. Both use the same installed executable.

## Install and update

Install and sign in to `agy` and start the [Sessionbus daemon](https://github.com/sessionbus/sessionbus)
as the same user. Use your normal login, home, and configuration. The terminal
and daemon need `agy` and `~/.local/bin` on their PATH. Set `AGY_PEER_AGY_BIN`
when you need to select a specific native CLI executable.

```sh
curl -fsSL https://raw.githubusercontent.com/sessionbus/agy-peer/main/scripts/install-agy.sh | sh
agy-peer --version
agy --version
```

Re-run the same command after closing managed AGY sessions to update the
existing installation. To pin a release, pass `SESSIONBUS_VERSION` to the
installer shell.

```sh
curl -fsSL https://raw.githubusercontent.com/sessionbus/agy-peer/main/scripts/install-agy.sh |
  SESSIONBUS_VERSION=v0.1.2 sh
```

For a trusted mirror, set `SESSIONBUS_DOWNLOAD_ROOT` to the directory URL for
one release, with its matching `SHA256SUMS` and platform archives.

For a manual install, download the matching `agy-peer-<os>-<arch>.tar.gz`
and `SHA256SUMS` from [Releases](https://github.com/sessionbus/agy-peer/releases).
Compare the archive's `sha256sum` output (or `shasum -a 256` on macOS) with the
entry for that filename before extracting it into an empty directory. From
the extracted directory run `./install`. The original v0.1.0 archive uses
`./scripts/install ./agy-peer`.

For a source installation with Go 1.24 or newer, run from the repository root.

```sh
GOWORK=off go build -trimpath -o dist/agy-peer ./cmd/agy-peer
./scripts/install dist/agy-peer
```

The installer places the binary in `~/.local/libexec/sessionbus/agy/agy-peer`,
links `~/.local/bin/agy-peer`, and uses native `agy plugin validate --strict`
and `agy plugin install` for `sessionbus-agy`. Reinstall refreshes the owned
plugin and launcher while preserving native login, history, and user permission
settings. If native plugin installation fails, resolve the native error and
re-run the installer. The binary replacement runs only after native plugin
installation succeeds. The native plugin includes the `sessionbus` skill.

To advertise AGY in the Sessionbus host roster, add `agy-peer` to the
daemon's existing `SESSIONBUS_PRODUCTS` list and restart the daemon. The
daemon uses its own PATH for direct `describe` and `spawn` requests.
[Configure advertised products](https://github.com/sessionbus/sessionbus#configure-advertised-products).

## Interactive use

```sh
agy-peer -n agy-work -g peer-dev
agy-peer --resume NATIVE_CONVERSATION_UUID -g peer-dev
```

- `-n` or `--peer-name` supplies the initial Sessionbus roster name. The
  wrapper keeps it while AGY reports the initial native title. On explicit
  resume, a saved untitled conversation can report an empty initial title.
  A later different native title updates the roster if it fits the Sessionbus
  name rules. When the first `/rename` supplies a fresh conversation's first
  reported title, the roster can keep the requested launch name. A subsequent
  different native title updates the same roster entry.
  Peers without a roster name remain reachable by native ID or group. `-g` or `--group`
  accepts comma-separated groups and can be repeated. Put these flags before
  `--`.
- `--resume UUID` selects the same native conversation as `--conversation UUID`.
  Starting with v0.1.1, the launcher forwards both spellings as `--conversation`.
  AGY's native `-r` also selects an existing conversation. If AGY selects a
  different native conversation during startup, the wrapper stops that turn
  when the native hook and status line confirm the mismatch. Use `/resume` in
  the open terminal to select the requested conversation, or quit and
  relaunch with the correct ID. Native utility and print commands pass
  through to `agy` with their original arguments.
- The native `--dangerously-skip-permissions` flag explicitly selects native
  approval bypass. Starting with v0.1.1, managed interactive launches also
  accept `--name` for the roster name and `-yolo` or `--yolo` for native approval
  bypass. Use the native bypass flag on v0.1.0. Ordinary launches use AGY's
  current permission settings.

The wrapper starts a short setup turn when no initial prompt is supplied.
After the native conversation attaches, use the bundled `sessionbus` skill and
tool to discover peers, send messages, operate lanes, and transfer files. The
launcher provides session-local allowance for the exact managed MCP tool and
the launch's listener command. AGY's deny and ask rules still take precedence.
The launcher composes caller-supplied `--settings` and uses AGY's native status
line callback to observe the current conversation and title.

Run `agy-peer --no-server` on AGY 1.6.7 to use the embedded native server if
you have configured AGY to attach to a shared server. In the Linux test,
`agy-peer --server` opened AGY's shared-server terminal but did not register a
Sessionbus peer or provide a working managed tool. The embedded launch
registered and completed a managed `list` without changing native settings.

The native listener wakes the same terminal when idle. At a supported native
invocation during active work, AGY can take queued messages into the current
task. A conversation selected inside the TUI can require its first invocation
to arm the listener. Pending input belongs to the conversation that accepted
it. Quitting the managed terminal retires its attachment. Plain `agy` has no
managed attachment.

On Linux with AGY 1.5.24 or 1.6.7, Esc can leave accepted messages waiting in the
managed peer until you continue in the same conversation. Check the
conversation before resending. Messages sent in quick succession just after
a turn may appear out of order in AGY's history when one arrives through the
listener and the other through a native hook. If the launcher dies and its
guard closes the stock terminal, relaunch with `--resume UUID` to open the
saved conversation.

## Managed lanes

Call `describe` with `product: "agy-peer"` for the installed worker's contract.
Use `spawn` with that product, a child name, and an `open` object. AGY recognizes
`cwd`, `permission_mode`, `model`, `reasoning_effort` and `arguments`; the native
ACP session determines available models, modes and effort choices. The work
directory and native workspace access must be usable by the daemon user.

The adapter selects AGY's one-time approval for the exact managed Sessionbus
MCP tool on its active Run. Earlier launch recipes can keep `--allow-sessionbus`
in `open.arguments`. The adapter cancels other permission callbacks requiring
human approval in the headless lane. Interactive YOLO aliases apply to the
terminal launch. The Sessionbus lane name identifies the lane on the bus.
AGY exposes native rename in the TUI. Its documented ACP interface gives
the adapter no equivalent operation for setting a lane's native title.

Lanes require AGY's ACP embedded context capability. Sessionbus messages use
an embedded text resource to keep slash-command text literal. The resource
retains the Sessionbus sender and message ID. AGY still records the outer ACP
prompt as user input. Ordinary controller Run prompts use native ACP text.

The managed tool takes an `action` and an `arguments` object. For example,
`{"action":"spawn","arguments":{"product":"agy-peer","name":"agy-review","open":{}}}`
starts a lane that can use the managed tool.

Use Sessionbus `run` to submit work or `start` to get its Run ID immediately.
`status` and `wait` read retained state. Use `ack` after collecting the terminal
result. `interrupt` requests native cancellation. `close` retires the worker.
Use `spawn` with `resume_session_id` to reopen a durable offline lane with the
same native conversation and history. `forget` removes the daemon's resume
record. See the [Sessionbus protocol](https://github.com/sessionbus/sessionbus/blob/main/bus/docs/PROTOCOL.md)
for lane policies and result states.
Peers and lanes use the same Sessionbus file-transfer actions. `written` is a
delivery receipt, so check the native reply or tool result for actual execution.
A `rejected` receipt with reason `no_receipt` leaves the outcome uncertain.
Preserve the delivery ID and check the recipient before resending.

### Known native ACP limitation

With AGY 1.5.20, 1.5.23, and 1.5.24, a native tool denial can leave a concurrent
correction pending and the lane Run stuck. Use Sessionbus `interrupt`, then `wait` for the
Run's `interrupted` result and native stop reason `cancelled`. This ends the
native task. Check the conversation and any effects before manually resending.
See [the reproduction and evidence](https://github.com/sessionbus/agy-peer/blob/main/DESIGN.md#native-acp-permission-denial-with-a-concurrent-prompt).
A direct native ACP test on AGY 1.6.7 reproduced the pending prompt after a
tool denial.

On Linux with AGY 1.5.24, a correction already submitted to ACP can persist
in native history after an interrupt. It can affect the next explicit run
or incoming message that starts work. The native `cancelled` result confirms
the current work stopped.

## Check or remove an installation

Check `command -v agy-peer`, `agy-peer --version`, `agy --version`, and
`agy plugin list --json`. The `sessionbus-agy` plugin should be enabled.
If the daemon cannot discover `agy-peer`, verify its PATH separately from
your terminal's PATH. If a launch stops for sign-in or workspace trust,
resolve the native prompt in an ordinary `agy` session and relaunch.

To remove the integration, first close its managed sessions. Uninstall the
owned plugin and remove the launcher symlink and binary at the paths above.
The native CLI, login, and conversation history can stay in place.

```sh
agy plugin uninstall sessionbus-agy
rm "$HOME/.local/bin/agy-peer" "$HOME/.local/libexec/sessionbus/agy/agy-peer"
```
