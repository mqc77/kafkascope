# Kafkascope v0.1.0

## English

A fast, native Kafka workbench in Rust. No JVM, no browser, one binary.

Highlights:

- Native egui desktop app and headless CLI sharing one `librdkafka` backend.
- PLAINTEXT / SSL / SASL PLAIN / SCRAM-SHA-256/512 connection profiles.
- Topic and partition browser with leaders, replicas, ISR and watermarks.
- Message browser with offset/timestamp seeks, substring and `re:` regex filters, JSON pretty-printing,
  headers, JSONL export and live tail.
- Consumer group lag with member assignments and per-partition committed offsets.
- Produce with headers and an optional confirmation gate; backend-enforced read-only mode.
- Rule-based health checks and a built-in demo cluster with CJK payloads.
- Batch produce path, CLI benchmarks, Docker integration test and GitHub Actions CI.

Assets:

- `kafkascope-v0.1.0-aarch64-apple-darwin.tar.gz` (macOS Apple Silicon)
- `kafkascope-v0.1.0-x86_64-unknown-linux-gnu.tar.gz` (Linux x86_64)

Known limits: passwords are session-only (OS keychain is planned), Windows packages are not available
yet, and Schema Registry/Avro/Protobuf decoding is on the roadmap.

## 简体中文

一个用 Rust 编写的原生 Kafka 工作台：没有 JVM，没有浏览器，只有一个二进制。

本版亮点：

- egui 桌面端与 headless CLI 共用同一套 `librdkafka` 后端。
- 支持 PLAINTEXT / SSL / SASL PLAIN / SCRAM-SHA-256/512 连接。
- Topic / Partition 浏览：leader、replica、ISR、watermark。
- 消息浏览：offset/时间戳定位、子串与 `re:` 正则过滤、JSON 美化、header 查看、JSONL 导出、
  实时 tail。
- 消费组 lag：成员分配、分区 committed offset、总积压。
- 生产消息支持 header 与确认开关；只读模式由后端强制执行。
- 规则化健康检查，以及带中文 payload 的内置 demo 集群。
- 批量生产、CLI benchmark、Docker 集成测试与 GitHub Actions CI。

产物：

- `kafkascope-v0.1.0-aarch64-apple-darwin.tar.gz`（macOS Apple Silicon）
- `kafkascope-v0.1.0-x86_64-unknown-linux-gnu.tar.gz`（Linux x86_64）

已知限制：密码仅保存在本次会话内（计划接入系统 keychain），暂未提供 Windows 安装包，
Schema Registry / Avro / Protobuf 解码在 roadmap 中。
