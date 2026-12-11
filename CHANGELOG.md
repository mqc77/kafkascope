# Changelog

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
