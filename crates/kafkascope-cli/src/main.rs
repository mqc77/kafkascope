use std::io::Read;
use std::path::PathBuf;
use std::time::Instant;

use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand};
use kafkascope_core::backend::Backend;
use kafkascope_core::config::{ClusterProfile, SaslMechanism, SecurityProtocol};
use kafkascope_core::decode;
use kafkascope_core::demo::DemoBackend;
use kafkascope_core::kafka::KafkaBackend;
use kafkascope_core::model::{
    ConsumerGroupSummary, FetchRequest, GroupLag, HealthReport, KafkaMessage, OffsetSpec,
    ProduceRequest, TopicInfo,
};
use serde::Serialize;

#[derive(Parser)]
#[command(
    name = "kafkascope-cli",
    version,
    about = "Headless Kafka inspection, lag and benchmark tool"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Show the built-in demo cluster (no broker required)
    Demo {
        #[arg(long)]
        json: bool,
    },
    /// List topics
    Topics(ConnArgs),
    /// Consume a bounded batch from one partition
    Consume {
        #[command(flatten)]
        conn: ConnArgs,
        #[arg(long)]
        topic: String,
        #[arg(long, default_value_t = 0)]
        partition: i32,
        #[arg(long, default_value = "beginning")]
        offset: String,
        #[arg(long)]
        timestamp: Option<String>,
        #[arg(long, default_value_t = 20)]
        limit: usize,
        #[arg(long)]
        filter: Option<String>,
    },
    /// List consumer groups
    Groups(ConnArgs),
    /// Compute committed offsets and lag for a consumer group
    Lag {
        #[command(flatten)]
        conn: ConnArgs,
        #[arg(long)]
        group: String,
    },
    /// Produce one message
    Produce {
        #[command(flatten)]
        conn: ConnArgs,
        #[arg(long)]
        topic: String,
        #[arg(long)]
        partition: Option<i32>,
        #[arg(long)]
        key: Option<String>,
        #[arg(long)]
        value: Option<String>,
        #[arg(long)]
        file: Option<PathBuf>,
        /// key=value, repeatable
        #[arg(long = "header")]
        headers: Vec<String>,
    },
    /// Produce N synthetic messages (useful for benchmarks)
    Seed {
        #[command(flatten)]
        conn: ConnArgs,
        #[arg(long)]
        topic: String,
        #[arg(long)]
        partition: Option<i32>,
        #[arg(long, default_value_t = 1_000)]
        count: usize,
        #[arg(long, default_value = "seed")]
        prefix: String,
    },
    /// Run the rule-based health check
    Health(ConnArgs),
    /// Measure bounded fetch throughput
    Bench {
        #[command(flatten)]
        conn: ConnArgs,
        #[arg(long)]
        topic: String,
        #[arg(long, default_value_t = 0)]
        partition: i32,
        #[arg(long, default_value_t = 10_000)]
        count: usize,
        #[arg(long)]
        filter: Option<String>,
    },
}

#[derive(Args, Clone)]
struct ConnArgs {
    #[arg(long, env = "KAFKASCOPE_BOOTSTRAP")]
    bootstrap: String,
    #[arg(long, default_value = "cli")]
    name: String,
    #[arg(long, default_value = "plaintext")]
    security_protocol: String,
    #[arg(long, default_value = "plain")]
    sasl_mechanism: String,
    #[arg(long)]
    username: Option<String>,
    /// Prefer the KAFKASCOPE_PASSWORD environment variable to avoid shell
    /// history and process listings.
    #[arg(long, env = "KAFKASCOPE_PASSWORD")]
    password: Option<String>,
    #[arg(long)]
    ca_cert: Option<PathBuf>,
    #[arg(long)]
    skip_tls_verify: bool,
    #[arg(long)]
    read_only: bool,
    #[arg(long)]
    json: bool,
    #[arg(long, default_value_t = 10_000)]
    timeout_ms: u64,
}

impl ConnArgs {
    fn profile(&self) -> Result<ClusterProfile> {
        let mut profile = ClusterProfile::new(&self.name, &self.bootstrap);
        profile.security_protocol = parse_security(&self.security_protocol)?;
        profile.sasl_mechanism = parse_sasl(&self.sasl_mechanism)?;
        profile.username = self.username.clone();
        profile.ca_cert_path = self.ca_cert.clone();
        profile.skip_tls_verify = self.skip_tls_verify;
        profile.read_only = self.read_only;
        profile.validate()?;
        Ok(profile)
    }

    fn open(&self, read_only: bool) -> Result<KafkaBackend> {
        let mut profile = self.profile()?;
        if read_only {
            profile.read_only = true;
        }
        KafkaBackend::connect(&profile, self.password.as_deref())
            .map_err(|error| anyhow::anyhow!(error))
    }
}

fn parse_security(value: &str) -> Result<SecurityProtocol> {
    match value.to_ascii_lowercase().replace('-', "_").as_str() {
        "plaintext" => Ok(SecurityProtocol::Plaintext),
        "ssl" | "tls" => Ok(SecurityProtocol::Ssl),
        "sasl_plaintext" => Ok(SecurityProtocol::SaslPlaintext),
        "sasl_ssl" => Ok(SecurityProtocol::SaslSsl),
        other => bail!(
            "unknown security protocol {other:?}; expected plaintext, ssl, sasl_plaintext or sasl_ssl"
        ),
    }
}

fn parse_sasl(value: &str) -> Result<SaslMechanism> {
    match value.to_ascii_lowercase().replace('_', "-").as_str() {
        "plain" => Ok(SaslMechanism::Plain),
        "scram-sha-256" | "scram256" => Ok(SaslMechanism::ScramSha256),
        "scram-sha-512" | "scram512" => Ok(SaslMechanism::ScramSha512),
        other => bail!(
            "unknown SASL mechanism {other:?}; expected plain, scram-sha-256 or scram-sha-512"
        ),
    }
}

fn main() {
    // Restore default SIGPIPE behaviour. Without this, a downstream reader
    // such as `head` or `grep -q` closing the pipe turns every CLI command
    // into a broken-pipe panic.
    #[cfg(unix)]
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_DFL);
    }

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()),
        )
        .with_target(false)
        .init();

    let cli = Cli::parse();
    if let Err(error) = run(cli.command) {
        eprintln!("error: {error:#}");
        std::process::exit(1);
    }
}

fn run(command: Command) -> Result<()> {
    match command {
        Command::Demo { json } => demo(json),
        Command::Topics(args) => topics(&args),
        Command::Consume {
            conn,
            topic,
            partition,
            offset,
            timestamp,
            limit,
            filter,
        } => consume(
            &conn,
            &topic,
            partition,
            &offset,
            timestamp.as_deref(),
            limit,
            filter,
        ),
        Command::Groups(args) => groups(&args),
        Command::Lag { conn, group } => lag(&conn, &group),
        Command::Produce {
            conn,
            topic,
            partition,
            key,
            value,
            file,
            headers,
        } => produce(&conn, &topic, partition, key, value, file, &headers),
        Command::Seed {
            conn,
            topic,
            partition,
            count,
            prefix,
        } => seed(&conn, &topic, partition, count, &prefix),
        Command::Health(args) => health(&args),
        Command::Bench {
            conn,
            topic,
            partition,
            count,
            filter,
        } => bench(&conn, &topic, partition, count, filter),
    }
}

fn demo(json: bool) -> Result<()> {
    let mut backend = DemoBackend::new();
    let cluster = backend.cluster_info()?;
    let topics = backend.topics()?;
    let groups = backend.groups()?;
    let health = backend.health()?;
    if json {
        #[derive(Serialize)]
        struct Demo<'a> {
            cluster: &'a kafkascope_core::model::ClusterInfo,
            topics: &'a [TopicInfo],
            groups: &'a [ConsumerGroupSummary],
            health: &'a HealthReport,
        }
        print_json(&Demo {
            cluster: &cluster,
            topics: &topics,
            groups: &groups,
            health: &health,
        })?;
        return Ok(());
    }
    println!(
        "demo cluster · {} brokers · {} topics · {} partitions",
        cluster.brokers.len(),
        cluster.topic_count,
        cluster.partition_count
    );
    print_topics(&topics);
    print_groups(&groups);
    print_health(&health);
    Ok(())
}

fn topics(args: &ConnArgs) -> Result<()> {
    let mut backend = args.open(true)?;
    let topics = backend.topics()?;
    if args.json {
        print_json(&topics)?;
    } else {
        print_topics(&topics);
    }
    Ok(())
}

fn print_topics(topics: &[TopicInfo]) {
    println!(
        "{:<34} {:>10} {:>4} {:>3} {:>7}",
        "TOPIC", "PARTITIONS", "RF", "UR", "OFFLINE"
    );
    for topic in topics {
        println!(
            "{:<34} {:>10} {:>4} {:>3} {:>7}",
            topic.name,
            topic.partitions.len(),
            topic.replication_factor,
            topic.under_replicated_partitions(),
            topic.offline_partitions()
        );
    }
}

fn groups(args: &ConnArgs) -> Result<()> {
    let mut backend = args.open(true)?;
    let groups = backend.groups()?;
    if args.json {
        print_json(&groups)?;
    } else {
        print_groups(&groups);
    }
    Ok(())
}

fn print_groups(groups: &[ConsumerGroupSummary]) {
    println!(
        "{:<34} {:<10} {:<20} {:>7}",
        "GROUP", "STATE", "PROTOCOL", "MEMBERS"
    );
    for group in groups {
        println!(
            "{:<34} {:<10} {:<20} {:>7}",
            group.name, group.state, group.protocol, group.members
        );
    }
}

fn lag(args: &ConnArgs, group: &str) -> Result<()> {
    let mut backend = args.open(true)?;
    let lag = backend.group_lag(group)?;
    if args.json {
        print_json(&lag)?;
    } else {
        print_lag(&lag);
    }
    Ok(())
}

fn print_lag(lag: &GroupLag) {
    println!(
        "group {} · state {} · members {} · total lag {}",
        lag.group,
        lag.state,
        lag.members.len(),
        decode::human_count(lag.total_lag)
    );
    println!(
        "{:<34} {:>4} {:>12} {:>12} {:>12}",
        "TOPIC", "P", "COMMITTED", "HIGH", "LAG"
    );
    for partition in &lag.partitions {
        println!(
            "{:<34} {:>4} {:>12} {:>12} {:>12}",
            partition.topic,
            partition.partition,
            partition
                .committed
                .map(decode::human_count)
                .unwrap_or_else(|| "—".into()),
            partition
                .high_watermark
                .map(decode::human_count)
                .unwrap_or_else(|| "—".into()),
            partition
                .lag
                .map(decode::human_count)
                .unwrap_or_else(|| "—".into()),
        );
    }
}

fn consume(
    args: &ConnArgs,
    topic: &str,
    partition: i32,
    offset: &str,
    timestamp: Option<&str>,
    limit: usize,
    filter: Option<String>,
) -> Result<()> {
    if timestamp.is_some() && offset != "beginning" && offset != "end" {
        bail!("use either --timestamp or --offset, not both");
    }
    let offset_spec = match (timestamp, offset) {
        (Some(timestamp), _) => OffsetSpec::Timestamp(
            decode::parse_timestamp_input(timestamp).map_err(anyhow::Error::msg)?,
        ),
        (None, "beginning") => OffsetSpec::Beginning,
        (None, "end") => OffsetSpec::End,
        (None, value) => OffsetSpec::Offset(
            value
                .parse()
                .with_context(|| format!("invalid offset {value:?}"))?,
        ),
    };
    let mut backend = args.open(true)?;
    let result = backend.fetch_messages(&FetchRequest {
        topic: topic.to_string(),
        partition,
        offset: offset_spec,
        limit,
        timeout_ms: args.timeout_ms,
        filter,
    })?;
    if args.json {
        for message in &result.messages {
            println!("{}", serde_json::to_string(message)?);
        }
        return Ok(());
    }
    println!(
        "{} messages · scanned {} · {} · high {}",
        result.messages.len(),
        result.scanned,
        decode::format_elapsed_ms(result.elapsed_ms),
        result
            .high_watermark
            .map(decode::human_count)
            .unwrap_or_else(|| "—".into())
    );
    print_messages(&result.messages);
    Ok(())
}

fn print_messages(messages: &[KafkaMessage]) {
    println!("{:<10} {:<24} {:<24} VALUE", "OFFSET", "TIMESTAMP", "KEY");
    for message in messages {
        println!(
            "{:<10} {:<24} {:<24} {}",
            message.offset,
            message.timestamp_display(false),
            decode::preview(message.key.as_deref(), 22),
            decode::preview(message.value.as_deref(), 140)
        );
    }
}

fn produce(
    args: &ConnArgs,
    topic: &str,
    partition: Option<i32>,
    key: Option<String>,
    value: Option<String>,
    file: Option<PathBuf>,
    headers: &[String],
) -> Result<()> {
    if args.read_only {
        bail!("--read-only was passed; refusing to produce");
    }
    let value = match (value, file) {
        (Some(_), Some(_)) => bail!("use either --value or --file, not both"),
        (Some(value), None) => value,
        (None, Some(path)) => std::fs::read_to_string(&path)
            .with_context(|| format!("failed to read {}", path.display()))?,
        (None, None) => {
            let mut buffer = String::new();
            std::io::stdin()
                .read_to_string(&mut buffer)
                .context("failed to read message from stdin")?;
            buffer
        }
    };
    let mut parsed_headers = Vec::new();
    for header in headers {
        let (key, value) = header
            .split_once('=')
            .with_context(|| format!("header {header:?} must be key=value"))?;
        parsed_headers.push((key.to_string(), value.to_string()));
    }
    let mut backend = args.open(false)?;
    let result = backend.produce(&ProduceRequest {
        topic: topic.to_string(),
        partition,
        key,
        value,
        headers: parsed_headers,
        timeout_ms: args.timeout_ms,
    })?;
    if args.json {
        print_json(&result)?;
    } else {
        println!(
            "produced to partition {} at offset {}",
            result.partition, result.offset
        );
    }
    Ok(())
}

fn seed(
    args: &ConnArgs,
    topic: &str,
    partition: Option<i32>,
    count: usize,
    prefix: &str,
) -> Result<()> {
    if args.read_only {
        bail!("--read-only was passed; refusing to produce");
    }
    let mut backend = args.open(false)?;
    let started = Instant::now();
    let mut bytes = 0usize;
    let mut produced = 0usize;
    // Chunked batch produce keeps memory bounded while still amortising the
    // delivery round-trip across hundreds of messages.
    const CHUNK: usize = 500;
    while produced < count {
        let end = (produced + CHUNK).min(count);
        let mut requests = Vec::with_capacity(end - produced);
        for index in produced..end {
            let value = format!(
                r#"{{"seed":{index},"prefix":"{prefix}","payload":"kafkascope benchmark message"}}"#
            );
            bytes += value.len();
            requests.push(ProduceRequest {
                topic: topic.to_string(),
                partition,
                key: Some(format!("{prefix}-{index:08}")),
                value,
                headers: vec![("source".into(), "kafkascope-cli".into())],
                timeout_ms: args.timeout_ms,
            });
        }
        backend.produce_batch(&requests)?;
        produced = end;
    }
    let elapsed = started.elapsed();
    let rate = count as f64 / elapsed.as_secs_f64().max(0.001);
    if args.json {
        print_json(&serde_json::json!({
            "produced": count,
            "bytes": bytes,
            "elapsed_ms": elapsed.as_millis() as u64,
            "messages_per_second": rate,
        }))?;
    } else {
        println!(
            "produced {count} messages ({}) in {} · {:.0} msg/s",
            decode::human_bytes(bytes as u64),
            decode::format_elapsed_ms(elapsed.as_millis() as u64),
            rate
        );
    }
    Ok(())
}

fn health(args: &ConnArgs) -> Result<()> {
    let mut backend = args.open(true)?;
    let report = backend.health()?;
    if args.json {
        print_json(&report)?;
    } else {
        print_health(&report);
    }
    Ok(())
}

fn print_health(report: &HealthReport) {
    println!(
        "checked {} topics and {} groups in {} ms",
        report.checked_topics, report.checked_groups, report.elapsed_ms
    );
    if report.findings.is_empty() {
        println!("no findings");
        return;
    }
    for finding in &report.findings {
        println!(
            "[{}] {} {}",
            finding.severity.label(),
            finding.title,
            finding.target.as_deref().unwrap_or("")
        );
        println!("  {}", finding.detail);
    }
}

fn bench(
    args: &ConnArgs,
    topic: &str,
    partition: i32,
    count: usize,
    filter: Option<String>,
) -> Result<()> {
    let mut backend = args.open(true)?;
    let started = Instant::now();
    let mut fetched = 0usize;
    let mut bytes = 0usize;
    let mut offset = OffsetSpec::Beginning;
    let page_size = 1_000usize;
    let mut pages = 0usize;
    while fetched < count {
        let limit = (count - fetched).min(page_size);
        let result = backend.fetch_messages(&FetchRequest {
            topic: topic.to_string(),
            partition,
            offset,
            limit,
            timeout_ms: args.timeout_ms,
            filter: filter.clone(),
        })?;
        pages += 1;
        if result.messages.is_empty() {
            break;
        }
        fetched += result.messages.len();
        bytes += result
            .messages
            .iter()
            .map(|message| {
                message.value.as_ref().map_or(0, Vec::len)
                    + message.key.as_ref().map_or(0, Vec::len)
            })
            .sum::<usize>();
        let Some(next) = result.next_offset() else {
            break;
        };
        offset = OffsetSpec::Offset(next);
        if !result.has_more {
            break;
        }
        if pages > count / page_size + 10 {
            break;
        }
    }
    let elapsed = started.elapsed();
    let seconds = elapsed.as_secs_f64().max(0.001);
    let rate = fetched as f64 / seconds;
    let throughput = bytes as f64 / seconds / (1024.0 * 1024.0);
    if args.json {
        print_json(&serde_json::json!({
            "topic": topic,
            "partition": partition,
            "requested": count,
            "fetched": fetched,
            "bytes": bytes,
            "pages": pages,
            "elapsed_ms": elapsed.as_millis() as u64,
            "messages_per_second": rate,
            "mib_per_second": throughput,
        }))?;
    } else {
        println!(
            "fetched {fetched}/{count} messages ({}) in {} · {:.0} msg/s · {:.2} MiB/s",
            decode::human_bytes(bytes as u64),
            decode::format_elapsed_ms(elapsed.as_millis() as u64),
            rate,
            throughput
        );
    }
    Ok(())
}

fn print_json<T: Serialize>(value: &T) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(value)?);
    Ok(())
}
