# Sessionbus for Antigravity CLI

`agy-peer` launches the stock Antigravity terminal. The same binary is the
Sessionbus lane worker for product `agy-peer`.

## Build and install

You need Antigravity CLI with native sign-in and the Sessionbus daemon. Use
the same login and native configuration you use for ordinary `agy`.

Download the archive for your platform and extract it in an empty directory.
Run the included installer from that directory. [Binary releases](https://github.com/sessionbus/agy-peer/releases)

```sh
./scripts/install ./agy-peer
```

To build from source, use Go 1.24 or newer.

```sh
go build -trimpath -o dist/agy-peer ./cmd/agy-peer
./scripts/install dist/agy-peer
```

Place `~/.local/bin` on the user's and Sessionbus service's PATH. The
installer uses AGY's own plugin commands. It does not edit its login or
permission settings. `AGY_PEER_AGY_BIN` selects a particular native CLI
when needed.

## Interactive peer

```sh
agy-peer --peer-name agy-work --group peer-dev
agy-peer --conversation <native-conversation-uuid> --group peer-dev
```

The managed launch starts a short setup turn if no initial prompt was
provided. Antigravity runs the listener as its own background daemon.
A live listener can wake the same terminal when an idle message arrives.
During a model turn the native invocation hooks carry pending messages
at the next eligible step. Use the Sessionbus tool to discover and send
messages, operate lanes, and transfer files. Native utility and print
commands pass through.

For an interactive peer, the launcher adds a session-only allowance for its
exact Sessionbus MCP tool. The launch uses AGY's native permission precedence
and keeps the effective caller-supplied `--settings` document and its other
rules.

## Lanes

Select `agy-peer` in Sessionbus `describe` and `spawn`. The lane runs AGY's
native ACP server with the same login. It registers after the Sessionbus
MCP tool initializes. The SDK handles lane policies, retained results and
acknowledgment. Native permission callbacks requiring human approval are
cancelled in the headless lane by default. A caller may include
`"--allow-sessionbus"` in `open.arguments` to approve only a native,
one-time permission request for the managed Sessionbus tool. Other tool
permissions follow the native policy and headless cancellation. Use
`describe` for accepted launch fields.

### Known lane limitation

On AGY 1.5.20 and 1.5.23, a tool denial can leave a concurrent correction
pending and the lane Run stuck. To recover, use Sessionbus `interrupt` on the
affected lane, then `wait` for the Run's `interrupted` result with native stop
reason `cancelled`. The interrupt ends the current native task. Check the
conversation before manually resending because the correction may already have
taken effect. [Reproduction and release decision](DESIGN.md#native-acp-permission-denial-with-a-concurrent-prompt)

See the live results and remaining native coverage in the
[design and verification status](DESIGN.md).
