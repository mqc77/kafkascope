# Kafkascope

[English](README.md) · **简体中文**

**原生 Kafka 工作台：没有 JVM，没有浏览器，只有一个二进制。**

![Kafkascope 概览](docs/overview.png)

Kafkascope 是一个用 Rust 编写的 Kafka 桌面端 + CLI 工具。它通过 `librdkafka` 直连 broker，
冷启动约 0.3 秒，所有数据留在本机：没有遥测，不需要部署 Web 服务。

## 为什么再做一版？

- `provectus/kafka-ui`（1.2 万+ star）自 2024 年 7 月后没有更新。
- Kafdrop、AKHQ 都是 JVM 应用；Redpanda Console 需要部署一个 Web 前端。
- 现有工具擅长集群管理，但日常“这个 topic 里现在有什么？”的查看链路偏重。

Kafkascope 专注读/查链路：打开、连接、浏览、过滤、实时 tail、看 lag、生产一条消息、关闭。
v0.1 的功能范围刻意收窄，形态是单个原生二进制。

## 功能（v0.1）

- **连接配置**：PLAINTEXT、SSL、SASL/PLAIN、SASL/SCRAM-SHA-256/512。
- **集群概览**：broker、topic/partition 数量、规则化健康检查。
- **Topic 浏览**：分区、leader、replica、ISR、low/high watermark、保留消息量。
- **消息浏览**：从 beginning/end/指定 offset/时间戳读取；limit；子串或 `re:` 正则过滤；
  JSON 美化；header 查看；导出 JSONL。
- **实时 tail**：每 2 秒轮询当前分区，按 offset 去重。
- **消费组 lag**：committed offset 对比 high watermark、成员分配、分区 lag、总积压。
- **生产消息**：topic/partition/key/headers，默认需要确认。
- **只读模式**：按连接启用，后端强制执行，禁用所有写路径。
- **Demo 模式**：内置真实感数据（中文 payload、积压、欠副本分区），无需 broker 即可体验。
- **Headless CLI**：脚本、CI、benchmark 均可使用。

![Topics 与消息](docs/topics.png)

## 安装

### 预编译二进制

从 [Releases](https://github.com/mqc77/kafkascope/releases) 下载（v0.1 提供 macOS arm64 与
Linux x86_64）。macOS 可能需要在终端解除隔离：

```bash
xattr -d com.apple.quarantine kafkascope kafkascope-cli
```

### 从源码构建

需要 Rust 1.88+、C 编译器、OpenSSL 头文件和 `pkg-config`。Linux 还需要
`build-essential`、`libssl-dev`、`zlib1g-dev`。

```bash
cargo run -p kafkascope -- --demo
cargo run -p kafkascope -- --bootstrap localhost:9092
cargo build --release -p kafkascope -p kafkascope-cli
```

## 快速开始

1. `cargo run -p kafkascope -- --demo` 启动内置 demo。
2. 或点击 **New connection**，填写 bootstrap servers、安全配置，然后 **Connect**。
3. 左侧选择 topic，选择分区和起始位置，点击 **Fetch** 或开启 **Live tail**。
4. 进入 **Consumer groups**，点击组名计算 committed offset 与 lag。
5. **Produce** 写一条消息，默认需要确认。

本地开发 Kafka：

```bash
./scripts/dev-kafka.sh up     # 127.0.0.1:19092 单节点 KRaft
./scripts/dev-kafka.sh down
```

## CLI

```bash
kafkascope-cli topics --bootstrap localhost:9092
kafkascope-cli consume --bootstrap localhost:9092 \
  --topic orders --partition 0 --offset beginning --limit 20
kafkascope-cli lag --bootstrap localhost:9092 --group order-processor
echo '{"hello":"kafka"}' | kafkascope-cli produce \
  --bootstrap localhost:9092 --topic orders --key order-1
kafkascope-cli seed --bootstrap localhost:9092 --topic bench --partition 0 --count 10000
kafkascope-cli bench --bootstrap localhost:9092 --topic bench --partition 0 --count 10000
```

SASL 示例：

```bash
export KAFKASCOPE_PASSWORD='...'
kafkascope-cli topics \
  --bootstrap broker:9093 \
  --security-protocol sasl_ssl \
  --sasl-mechanism scram-sha-512 \
  --username alice \
  --ca-cert ./ca.pem
```

## 性能

Apple Silicon、本地单节点 KRaft、release 构建：

| 指标 | 结果 |
|---|---|
| 冷启动到首帧 | ~0.33 s |
| 空闲 RSS（真实集群，200 条消息） | ~170 MB |
| GUI / CLI 二进制 | 17 MB / 11 MB（vendored OpenSSL） |
| 批量生产 | ~4.8k msg/s（500 条/批） |
| 有界拉取 | ~2.5k msg/s（1000 条/页） |

这些是工程自检，不是竞品 benchmark。GUI RSS 包含 GPU surface 和 CJK 字体；核心结论是没有 JVM、
没有 Node、没有额外 Web 服务。

## 架构

```
crates/
  kafkascope-core/   Backend trait、rdkafka 实现、demo 后端、配置、解码、健康规则
  kafkascope/        egui 桌面端 + 后台 Kafka worker
  kafkascope-cli/    headless 命令与 benchmark
```

- 所有 Kafka 调用都是阻塞的 `librdkafka` 调用，运行在独立 worker 线程，UI 不会被网络阻塞。
- `Backend` 是一个小 trait，有真实 Kafka 与内存 Demo 两个实现；测试和截图走同一套 UI 路径。
- 消费组 lag 使用 committed offset 与分区 high watermark；空组会回退扫描非内部 topic
  （有上限，避免超大集群卡住 UI）。
- 密码仅保存在本次会话内存中，不写入 `config.toml`。

## 安全

- **只读模式**在后端强制生效，不只是 UI 隐藏。
- 生产消息默认需要确认。
- 可关闭 TLS 证书校验，但必须按连接显式开启。
- 除配置的 broker 外没有任何遥测或外部网络请求。

## Roadmap

- Schema Registry、Avro、Protobuf 解码。
- 操作系统 keychain 保存密码。
- 多分区 live tail、服务端消息搜索。
- 可选的 AI lag/schema 解释（只发送元数据，显式开启）。
- Windows 安装包与 Homebrew tap。

## 开发

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
./scripts/integration.sh   # 需要 Docker
```

集成脚本会启动 Kafka、灌入消息、验证 consume/bench/lag/health，并在退出时清理容器。

## License

MIT，见 [LICENSE](LICENSE)。
