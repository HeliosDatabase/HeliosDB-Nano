# Install Channels

HeliosDB-Nano ships through several channels. Prebuilt binaries get you from
zero to first query in under a minute; building from source takes 20–40
minutes of compile time.

Prebuilt targets are attached to
[GitHub Releases](https://github.com/HeliosDatabase/HeliosDB-Nano/releases):

| Target | Archive |
|---|---|
| `x86_64-unknown-linux-gnu` | `heliosdb-nano-vX.Y.Z-x86_64-unknown-linux-gnu.tar.gz` |
| `aarch64-unknown-linux-gnu` | `heliosdb-nano-vX.Y.Z-aarch64-unknown-linux-gnu.tar.gz` |
| `aarch64-apple-darwin` | `heliosdb-nano-vX.Y.Z-aarch64-apple-darwin.tar.gz` |
| `x86_64-pc-windows-msvc` | `heliosdb-nano-vX.Y.Z-x86_64-pc-windows-msvc.zip` |

Each archive contains the `heliosdb-nano` binary, `LICENSE`, and `README.md`
at the archive root. Every release also carries a single `SHA256SUMS` file
covering all archives.

Not shipped: WASM/browser builds, musl (Alpine) builds, and Intel macOS (all
non-WASM targets fall back to Docker or building from source below). Linux
release binaries (`x86_64` and `aarch64`) are built in `manylinux_2_28` with a CI
`readelf -V` gate enforcing `glibc <= 2.28` (Ubuntu 20.04+, Debian 10+, RHEL/Rocky 8+).

## 1. Install script (Linux / macOS)

```sh
curl -fsSL https://install.heliosdb.com/nano.sh | sh
# (Mirror: https://raw.githubusercontent.com/HeliosDatabase/HeliosDB-Nano/main/scripts/install.sh)
```

Detects OS/arch, downloads the latest release archive, verifies it against
`SHA256SUMS`, and installs to `~/.local/bin` (or `/usr/local/bin` when run as
root). Options:

```sh
sh install.sh <release-tag>                    # pin a release tag
HELIOSDB_INSTALL_DIR=/opt/bin sh install.sh    # custom install dir
```

## 2. cargo-binstall

If you have Rust tooling but don't want the 20–40 min compile:

```sh
cargo install cargo-binstall   # once
cargo binstall heliosdb-nano
```

`[package.metadata.binstall]` in `Cargo.toml` points binstall at the release
artifacts; it falls back to compiling from source for targets without a
prebuilt archive.

## 3. Manual download + verification

```sh
VERSION=<release-tag>
TARGET=x86_64-unknown-linux-gnu
BASE=https://github.com/HeliosDatabase/HeliosDB-Nano/releases/download/$VERSION

curl -fsSLO "$BASE/heliosdb-nano-$VERSION-$TARGET.tar.gz"
curl -fsSLO "$BASE/SHA256SUMS"
grep "heliosdb-nano-$VERSION-$TARGET.tar.gz" SHA256SUMS | sha256sum -c -   # macOS: shasum -a 256 -c -
tar -xzf "heliosdb-nano-$VERSION-$TARGET.tar.gz" heliosdb-nano
./heliosdb-nano --version
```

## 4. Docker (GHCR)

Official multi-arch image (linux/amd64 + linux/arm64), built by release CI from
the release's own Linux binaries (`Dockerfile.binary`) and published as
`ghcr.io/heliosdatabase/heliosdb-nano:X.Y.Z` (also `:X.Y`, `:vX.Y.Z` and
`:latest`):

```sh
docker run -d --name heliosdb -p 5432:5432 \
  -e HELIOSDB_PASSWORD=change-me \
  -v heliosdb_data:/data \
  ghcr.io/heliosdatabase/heliosdb-nano:latest

psql "postgresql://postgres:change-me@localhost:5432/postgres?sslmode=require" -c 'SELECT 1'
```

When the password comes from a **file** (Docker Compose `secrets:` or a bind
mount), the image runs as uid/gid 999 (`USER heliosdb` in the Dockerfile), so a
host file left `0600` and owned by your login is unreadable and the container
exits. Make it 999-readable: `sudo chown 999:999 <file> && chmod 600 <file>`,
or `chmod 644` if you cannot change ownership (world-readable on the host).
Compose file secrets are bind mounts, so host owner/mode carry into the
container; Kubernetes Secrets mount `0444` by default.

The entrypoint (`deployment/docker/docker-entrypoint.sh`):

- starts the server with `--data-dir $HELIOSDB_DATA_DIR` (default `/data`) and
  `--listen 0.0.0.0` unless you pass those flags yourself. If `HELIOSDB_PROFILE`
  is set (for example `oltp`, `read_heavy`, `analytics`, `vector`, `agent`,
  `edge`, `fast`, `fast_ingest`) and no `--profile` flag is passed, the
  entrypoint forwards `--profile "$HELIOSDB_PROFILE"` ([all profiles](deployment-profiles.md)).
  Mount a named
  volume at `/data`: it is the only mount point the image pre-creates for
  uid 999, and Docker makes a named volume mounted at any other new path
  root-owned. To keep the database in a subdirectory, set
  `HELIOSDB_DATA_DIR=/data/<name>` and still mount the volume at `/data`; the
  directory is created on start. A fresh host bind mount is root-owned too —
  `chown -R 999:999` it first. The container exits with an explanation if the
  directory is not writable;
- turns `HELIOSDB_PASSWORD` (or `HELIOSDB_PASSWORD_FILE`, for Docker/Kubernetes
  secrets) into `--auth scram-sha-256` — trust auth is refused on a container's
  `0.0.0.0` listener, so without a password the container exits with an
  explanation. The password reaches the server through the environment or
  `--password-file`, so it never appears in the host's process table. A binary
  that predates `--password-file` support (4.41.0 and earlier) is refused with
  an upgrade message rather than being handed the password on the command line;
- generates a self-signed TLS certificate in `/data/tls` on first start, so
  `sslmode=require` works; supply your own with `HELIOSDB_TLS_CERT` +
  `HELIOSDB_TLS_KEY`, or disable with `HELIOSDB_TLS=off`;
- binds the HTTP API (port 8080: REST, branches, vector stores) to `127.0.0.1`
  inside the container by default. The HTTP API shares the PostgreSQL wire
  credential, so with the container's `--auth scram-sha-256` every route except
  `/health` requires HTTP Basic (the MCP `/mcp` route also accepts the
  `HELIOSDB_MCP_TOKEN` bearer token). The listener does not terminate TLS, and
  authenticated HTTP on a non-loopback plaintext bind is refused at startup, so
  publishing 8080 or widening `HELIOSDB_HTTP_LISTEN` would fail rather than
  expose a surface; front it with a TLS terminator instead;
- passes any other command through: `docker run --rm -it IMAGE repl --memory`,
  `docker run --rm IMAGE --version`.

The server runs as uid/gid 999; port 8080 serves `/health` (used by the image
`HEALTHCHECK`). To build locally from source instead (e.g. for custom feature
flags):

```sh
docker build -f deployment/docker/Dockerfile -t heliosdb-nano .
```

## 5. From source (crates.io, embedded library, or git)

Default Cargo features in v5.0.0 include `encryption`, `vector-search`, `vector-persist`, `ring-crypto`, `ha-tier1`, `mcp-endpoint`, `code-graph`, and `graph-rag`. Compiling from source is only needed for musl/Alpine, Intel macOS, older glibc, minimal `--no-default-features --features embedded` library builds, `fips`, or `code-embed`:

```sh
cargo install heliosdb-nano --locked           # CLI binary (default features)
cargo add heliosdb-nano                        # Embedded Rust library (`heliosdb-nano = "5.0"`)
cargo add heliosdb-nano --no-default-features --features embedded  # Lean library without server/tree-sitter/MCP

# From a git clone (default build or custom feature recipes):
git clone https://github.com/HeliosDatabase/HeliosDB-Nano && cd HeliosDB-Nano
cargo build --release --locked

# In-process ONNX embedder (`fastembed-rs`, needs Rust >= 1.92; adds ~30 MB):
# (On RHEL/AlmaLinux/Rocky 9 with glibc < 2.38, set ORT_LIB_PATH & ORT_PREFER_DYNAMIC_LINK=1)
cargo build --release --features "code-graph,code-embed"

# FIPS 140-3 crypto (AWS-LC FIPS Cert #4816; swaps ring-crypto):
cargo build --release --no-default-features \
  --features "fips,encryption,vector-search,vector-persist,ha-tier1"
```

Note: Package-manager channels such as npm (`heliosdb-nano` binary) and Homebrew are not published; treat a channel as available only if listed on the releases page.

Build prerequisites: Rust 1.88+ (Rust 1.92+ with `code-embed`), `clang`/`libclang` (for RocksDB bindgen), and on Linux `pkg-config` + OpenSSL headers (`libssl-dev`). See [`docs.rs/heliosdb-nano`](https://docs.rs/heliosdb-nano) and [`examples/`](../../examples/) for embedded Rust API usage.

## 6. Cloud Deployment Templates

| Platform | Template |
|---|---|
| **Docker / Compose** | [`deployment/docker/`](../../deployment/docker/) |
| **Fly.io** | [`deployment/flyio/`](../../deployment/flyio/) |
| **Railway** | [`deployment/railway/`](../../deployment/railway/) |
| **Render** | [`deployment/render/`](../../deployment/render/) |

## Verifying any download

1. Fetch `SHA256SUMS` from the same release as the archive.
2. `sha256sum -c` (Linux) or `shasum -a 256 -c` (macOS) the line matching
   your archive — see channel 3 above.
3. The checksum file is generated in CI in the same workflow run that builds
   the binaries (`.github/workflows/release.yml`, `attach-binaries` job).

## First query after install

```sh
heliosdb-nano repl --data-dir ./helios-data
```
