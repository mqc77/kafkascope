# Changelog

## 0.1.2 - 2026-12-11

Windows GUI polish.

- The Windows GUI binary is now a `windows_subsystem = "windows"` executable in release builds, so
  double-clicking `kafkascope.exe` no longer opens a console window. Debug builds keep the console
  for logs.
- CLI remains a console executable.

## 0.1.1 - 2026-12-11

Windows support.

- Windows x86_64 GUI + CLI zip, built with CMake and a vendored, statically linked OpenSSL.
- New `windows-build` Cargo feature (`rdkafka/cmake-build` + `rdkafka/ssl-vendored`).
- CI job for Windows compilation and a CLI demo smoke test.
- Release workflow now publishes macOS arm64, Linux x86_64 and Windows x86_64 artifacts.
- README updates for Windows prerequisites, unsigned-binary SmartScreen behaviour and downloads.

## 0.1.0 - 2026-12-11

Initial public release.

- Native egui desktop app and headless CLI built on `librdkafka`.
- Connection profiles: PLAINTEXT, SSL, SASL/PLAIN, SASL/SCRAM-SHA-256/512.
- Cluster overview, topic/partition metadata and watermarks.
- Message browser with offset/timestamp seeks, substring and regex filters, JSON pretty-printing,
  headers, JSONL export and per-partition live tail.
- Consumer group lag with member assignments and per-partition committed offsets.
- Produce with headers, delivery confirmation and an optional confirmation gate.
- Backend-enforced read-only mode.
- Rule-based health checks for offline/under-replicated partitions, group state and lag.
- In-memory demo cluster with realistic data, including CJK payloads.
- Batch produce path and CLI benchmarks.
- Docker-based integration script and GitHub Actions CI.
