# Sessionbus Antigravity peer

Connect native Google Antigravity CLI sessions through [Sessionbus](https://github.com/sessionbus/sessionbus).
One Go binary provides interactive peers in the stock Antigravity terminal and
managed lanes with native history and permissions.

## Install

Install and sign in to Antigravity CLI (`agy`), and install and start the
Sessionbus daemon under the same user. Keep `agy` and `~/.local/bin` on the
daemon service's PATH as well as your terminal's PATH.

```sh
curl -fsSL https://raw.githubusercontent.com/sessionbus/agy-peer/main/scripts/install-agy.sh | sh
agy-peer --version
agy-peer -n agy-work -g peer-dev
```

The installer selects the latest stable release, verifies the archive checksum,
and uses AGY's own plugin installer. Set `SESSIONBUS_VERSION=v0.1.0` to pin the
initial release. Re-run the installer to update the same installation. Published
archives cover Linux and macOS on amd64 and arm64. Target machines do not need
Go, Node.js or npm. See [releases](https://github.com/sessionbus/agy-peer/releases)
and the [release notes](docs/releases).

The [AGY product guide](agy/README.md) covers paths, upgrades and removal,
interactive flags, native permissions, resume, lane lifecycle, and troubleshooting.
Sessionbus v0.5.16 was used for the live checks on Linux. Native macOS runtime
coverage remains open. See [implementation and verification](DESIGN.md) for
the tested builds and the native ACP permission-denial limitation.

## Build and test

```sh
git clone https://github.com/sessionbus/agy-peer.git
cd agy-peer
GOWORK=off go mod download
GOWORK=off go test ./...
GOWORK=off go test -race ./...
GOWORK=off go vet ./...
GOWORK=off scripts/package-product agy ./dist
```

Builds require Go 1.24 or newer. The archive carries the exact source revision
in `SOURCE.txt`. Stable releases come from signed `vX.Y.Z` tags matching
`RELEASE_VERSION`. Native AGY updates are independent of peer releases.
