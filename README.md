<p align="center"><img src="docs/logo.svg" width="88" alt="Kafkascope logo"></p>

# Kafkascope

**English** · [简体中文](README.zh-CN.md)

**A fast, native Kafka workbench. No JVM. No browser. One binary.**

[![CI](https://github.com/mqc77/kafkascope/actions/workflows/ci.yml/badge.svg)](https://github.com/mqc77/kafkascope/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Rust 1.88+](https://img.shields.io/badge/rust-1.88%2B-orange.svg)](Cargo.toml)

![Kafkascope overview](docs/overview.png)

Kafkascope is a desktop and CLI Kafka workbench written in Rust. It talks directly to brokers through
`librdkafka`, starts in roughly 0.3 seconds, and keeps everything local: no telemetry, no server to
deploy, no browser tab.

## Why another Kafka UI?

- `provectus/kafka-ui` (12k+ stars) has not been updated since July 2024.
- Kafdrop and AKHQ are JVM applications; Redpanda Console is a web app you deploy.
- Existing tools are excellent at cluster administration, but heavy for the daily loop:
  *“what is actually in this topic right now?”*

Kafkascope focuses on that read/inspect loop: open, connect, browse, filter, tail, check lag,
produce one message, close. It is deliberately narrower than an admin platform, and it ships as a
single native binary.

| | Kafkascope | Kafka UI | Kafdrop | AKHQ |
|---|---|---|---|---|
| Runtime | Native Rust | JVM | JVM | JVM |
| Deployment | Desktop binary | Web server | Web server | Web server |
| Built-in demo data | Yes | No | No | No |
| Headless CLI | Yes | No | No | No |
| Read-only mode | Yes | RBAC | No | RBAC |
| Admin depth | Narrow (v0.1) | Deep | Medium | Deep |

## Features (v0.1)

- **Cross-platform**: one binary for macOS, Linux and Windows.
- **Connection profiles** for PLAINTEXT, SSL, SASL/PLAIN and SASL/SCRAM-SHA-256/512.
- **Cluster overview**: brokers, topic/partition counts and rule-based health findings.
- **Topic browser**: partitions, leaders, replicas, ISR, low/high watermarks and retained messages.
- **Message browser**: read from beginning, end, an absolute offset or a timestamp; limit results;
  filter by substring or `re:` regex; pretty-print JSON; inspect headers; export JSONL.
- **Live tail**: poll the selected partition every two seconds without duplicates.
- **Consumer group lag**: committed offsets vs. high watermarks, member assignments, per-partition
  lag and total backlog.
- **Produce**: topic/partition/key/headers with an optional confirmation gate.
- **Read-only mode** per connection, which disables every write path.
- **Demo mode** with realistic topics, Chinese payloads, a backlog and an under-replicated partition,
  so the UI can be evaluated without a broker.
- **Headless CLI** for scripts, CI and benchmarks.

![Topics and messages](docs/topics.png)

![Message detail](docs/message.png)

![Consumer group lag](docs/groups.png)

![Health checks](docs/health.png)

## Install

### Prebuilt binaries

Download the archive for your platform from [Releases](https://github.com/mqc77/kafkascope/releases).
The release workflow publishes macOS arm64, Linux x86_64 and Windows x86_64 archives.

On macOS, Gatekeeper may require:

```bash
xattr -d com.apple.quarantine kafkascope kafkascope-cli
```

On Windows, extract the zip and run `kafkascope.exe` (GUI) or `kafkascope-cli.exe` (CLI) from
PowerShell or CMD. The binaries are not code-signed, so SmartScreen may show “Unknown publisher”;
choose **More info → Run anyway**.

### From source

macOS/Linux prerequisites: Rust 1.88+, a C compiler, OpenSSL headers and `pkg-config`. Linux also
needs `build-essential`, `libssl-dev` and `zlib1g-dev`.

Windows prerequisites: MSVC C++ Build Tools, CMake, Perl and NASM. Build with the `windows-build`
feature, which uses CMake for librdkafka and a vendored, statically linked OpenSSL.

```bash
# Desktop app
cargo run -p kafkascope -- --demo

# Point it at a real broker without creating a profile
cargo run -p kafkascope -- --bootstrap localhost:9092

# Portable release binaries (macOS/Linux)
cargo build --release -p kafkascope -p kafkascope-cli --features vendored-ssl

# Windows release binaries
cargo build --release -p kafkascope -p kafkascope-cli --features windows-build
```

## Quick start

1. Start the built-in demo: `cargo run -p kafkascope -- --demo`.
2. Or add a connection: **New connection** → bootstrap servers → security → **Connect**.
3. Pick a topic on the left, choose a partition and an offset, then **Fetch** or toggle **Live tail**.
4. Open **Consumer groups** and click a group to compute committed offsets and lag.
5. **Produce** writes one message and asks for confirmation by default.

### Local Kafka for development

```bash
./scripts/dev-kafka.sh up     # single-node KRaft broker on 127.0.0.1:19092
./scripts/dev-kafka.sh down
```

## CLI

The same core is available without a window. On Windows, use `kafkascope-cli.exe` instead of
`kafkascope-cli`:

```bash
# List topics
kafkascope-cli topics --bootstrap localhost:9092

# Read 20 messages from a timestamp
kafkascope-cli consume --bootstrap localhost:9092 \
  --topic orders --partition 0 --timestamp "2026-12-11 09:00:00" --limit 20

# Consumer group lag
kafkascope-cli lag --bootstrap localhost:9092 --group order-processor

# Produce from stdin
echo '{"hello":"kafka"}' | kafkascope-cli produce \
  --bootstrap localhost:9092 --topic orders --key order-1

# Seed and benchmark
kafkascope-cli seed --bootstrap localhost:9092 --topic bench --partition 0 --count 10000
kafkascope-cli bench --bootstrap localhost:9092 --topic bench --partition 0 --count 10000
```

SASL example:

```bash
export KAFKASCOPE_PASSWORD='...'
kafkascope-cli topics \
  --bootstrap broker:9093 \
  --security-protocol sasl_ssl \
  --sasl-mechanism scram-sha-512 \
  --username alice \
  --ca-cert ./ca.pem
```

## Performance

Measured on an Apple Silicon Mac against a local single-node KRaft broker, release build:

| Metric | Result |
|---|---|
| Cold start to first frame | ~0.33 s |
| Idle RSS (real cluster, 200 messages) | ~170 MB |
| GUI binary / CLI binary | 17 MB / 11 MB (vendored OpenSSL, macOS/Linux) |
| Windows package | 12 MB zip (19 MB GUI / 14 MB CLI) |
| Batch produce | ~4.8k msg/s (500-message batches) |
| Bounded fetch | ~2.5k msg/s (1,000-message pages) |

These are engineering sanity checks, not a competitive benchmark. The GUI RSS includes the GPU
surface and a CJK font; the point is that there is no JVM, no Node runtime and no separate web
server. The CLI prints its own measurement:

```bash
kafkascope-cli bench --bootstrap localhost:19092 --topic bench --partition 0 --count 10000
```

## Architecture

```
crates/
  kafkascope-core/   Backend trait, rdkafka implementation, demo backend,
                     config, decoding, health rules
  kafkascope/        egui desktop app + background Kafka worker
  kafkascope-cli/    headless commands and benchmarks
```

- All Kafka calls are blocking `librdkafka` calls and run on a dedicated worker thread. The UI never
  blocks on the network.
- `Backend` is a small trait with two implementations: the real Kafka client and an in-memory demo
  cluster. Tests and screenshots use the same UI path as production.
- Consumer group lag uses committed offsets from the group and high watermarks from the partition.
  Empty groups fall back to scanning non-internal topics (capped to keep the UI responsive).
- Passwords are kept in memory for the session and are never written to `config.toml`.

## Safety

- **Read-only mode** is enforced in the backend, not just hidden in the UI.
- Producing requires confirmation by default.
- TLS certificate verification can be disabled, but only as an explicit per-connection opt-in.
- No telemetry, analytics or network calls other than the brokers you configure.

## Roadmap

- Schema Registry, Avro and Protobuf decoding.
- OS keychain integration for saved passwords.
- Multi-partition live tail and server-side message search.
- Optional AI-assisted lag/schema explanations (metadata only, opt-in).
- Homebrew tap, winget/MSI packaging and a signed macOS app bundle.

## Non-goals (for now)

Kafkascope is not trying to replace AKHQ/Kafka UI as a cluster administration platform. ACLs,
Kafka Connect, ksqlDB and multi-tenant RBAC are out of scope for v0.1.

## Development

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
./scripts/integration.sh   # requires Docker
```

The integration script starts Kafka, seeds messages, verifies consume/bench/lag/health, and removes
the container on exit.

## Contributing

Issues and pull requests are welcome. For larger changes, open an issue first so the approach can be
discussed. Please run `cargo fmt` and `cargo clippy` before submitting.

## License

MIT. See [LICENSE](LICENSE).
