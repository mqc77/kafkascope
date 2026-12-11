use std::collections::HashMap;
use std::time::Instant;

use crate::backend::{Backend, BackendError, Result};
use crate::decode;
use crate::health;
use crate::model::{
    BrokerInfo, ClusterInfo, ConsumerGroupSummary, FetchRequest, FetchResult, GroupLag,
    GroupMember, HealthReport, KafkaMessage, MessageHeader, OffsetSpec, PartitionInfo,
    PartitionLag, ProduceRequest, ProduceResult, TopicDetail, TopicInfo, TopicPartition,
};

/// In-memory cluster used by `--demo`, the first-run experience and tests.
/// It exercises the same code paths as the real backend so the UI can be
/// developed and screenshotted without a broker.
pub struct DemoBackend {
    topics: Vec<DemoTopic>,
    groups: Vec<DemoGroup>,
    read_only: bool,
}

struct DemoTopic {
    info: TopicInfo,
    /// Messages grouped by partition. Offsets are the vector indexes.
    partitions: Vec<Vec<KafkaMessage>>,
}

struct DemoGroup {
    summary: ConsumerGroupSummary,
    members: Vec<GroupMember>,
    assignments: Vec<TopicPartition>,
    committed: HashMap<TopicPartition, i64>,
}

impl Default for DemoBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl DemoBackend {
    pub fn new() -> Self {
        Self::with_read_only(false)
    }

    pub fn with_read_only(read_only: bool) -> Self {
        let mut rng = Rng::new(0x5eed_cafe);
        let base_timestamp = chrono::Utc::now().timestamp_millis() - 3_600_000;

        let orders = build_orders(&mut rng, base_timestamp);
        let payments = build_payments(&mut rng, base_timestamp + 60_000);
        let events = build_user_events(&mut rng, base_timestamp + 120_000);

        let topics = vec![orders, payments, events];
        let groups = build_groups(&topics);

        Self {
            topics,
            groups,
            read_only,
        }
    }

    fn topic(&self, name: &str) -> Option<&DemoTopic> {
        self.topics.iter().find(|topic| topic.info.name == name)
    }

    fn topic_mut(&mut self, name: &str) -> Option<&mut DemoTopic> {
        self.topics.iter_mut().find(|topic| topic.info.name == name)
    }
}

impl Backend for DemoBackend {
    fn cluster_info(&mut self) -> Result<ClusterInfo> {
        let partition_count = self
            .topics
            .iter()
            .map(|topic| topic.info.partitions.len())
            .sum();
        Ok(ClusterInfo {
            cluster_id: Some("kafkascope-demo".to_string()),
            brokers: vec![
                BrokerInfo {
                    id: 1,
                    host: "demo-broker-1".into(),
                    port: 9092,
                    controller: false,
                },
                BrokerInfo {
                    id: 2,
                    host: "demo-broker-2".into(),
                    port: 9092,
                    controller: false,
                },
                BrokerInfo {
                    id: 3,
                    host: "demo-broker-3".into(),
                    port: 9092,
                    controller: false,
                },
            ],
            controller_id: None,
            topic_count: self.topics.len(),
            partition_count,
        })
    }

    fn topics(&mut self) -> Result<Vec<TopicInfo>> {
        Ok(self.topics.iter().map(|topic| topic.info.clone()).collect())
    }

    fn topic_detail(&mut self, topic: &str) -> Result<TopicDetail> {
        let info = self
            .topic(topic)
            .ok_or_else(|| BackendError::NotFound(format!("topic {topic}")))?
            .info
            .clone();
        Ok(TopicDetail { info })
    }

    fn fetch_messages(&mut self, request: &FetchRequest) -> Result<FetchResult> {
        let started = Instant::now();
        let topic = self
            .topic(&request.topic)
            .ok_or_else(|| BackendError::NotFound(format!("topic {}", request.topic)))?;
        let messages = topic
            .partitions
            .get(request.partition as usize)
            .ok_or_else(|| {
                BackendError::Invalid(format!(
                    "partition {} does not exist in {}",
                    request.partition, request.topic
                ))
            })?;

        let high = messages.len() as i64;
        let low = 0i64;
        let limit = request.limit.clamp(1, 10_000);
        let start = match request.offset {
            OffsetSpec::Beginning => 0,
            OffsetSpec::End => (high - limit as i64).max(0),
            OffsetSpec::Offset(offset) => offset.clamp(0, high),
            OffsetSpec::Timestamp(timestamp) => messages
                .iter()
                .position(|message| message.timestamp.unwrap_or_default() >= timestamp)
                .map(|index| index as i64)
                .unwrap_or(high),
        };
        if start >= high {
            return Ok(FetchResult {
                topic: request.topic.clone(),
                partition: request.partition,
                messages: Vec::new(),
                scanned: 0,
                last_offset: None,
                has_more: false,
                start_offset: Some(start),
                low_watermark: Some(low),
                high_watermark: Some(high),
                elapsed_ms: started.elapsed().as_millis() as u64,
            });
        }

        let filter = request
            .filter
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty());
        let max_scan = limit.saturating_mul(100).min(100_000);
        let mut result = Vec::new();
        let mut scanned = 0usize;
        let mut last_offset = start - 1;
        for (index, message) in messages.iter().enumerate().skip(start as usize) {
            if result.len() >= limit || scanned >= max_scan {
                break;
            }
            scanned += 1;
            last_offset = index as i64;
            if filter.is_none_or(|needle| decode::matches_filter_ext(message, needle)) {
                result.push(message.clone());
            }
        }

        Ok(FetchResult {
            topic: request.topic.clone(),
            partition: request.partition,
            messages: result,
            scanned,
            last_offset: Some(last_offset),
            has_more: last_offset + 1 < high,
            start_offset: Some(start),
            low_watermark: Some(low),
            high_watermark: Some(high),
            elapsed_ms: started.elapsed().as_millis() as u64,
        })
    }

    fn groups(&mut self) -> Result<Vec<ConsumerGroupSummary>> {
        Ok(self
            .groups
            .iter()
            .map(|group| group.summary.clone())
            .collect())
    }

    fn group_lag(&mut self, group: &str) -> Result<GroupLag> {
        let started = Instant::now();
        let group = self
            .groups
            .iter()
            .find(|candidate| candidate.summary.name == group)
            .ok_or_else(|| BackendError::NotFound(format!("consumer group {group}")))?;

        let mut partitions = Vec::new();
        let mut total_lag = 0i64;
        for tp in &group.assignments {
            let high = self
                .topic(&tp.topic)
                .and_then(|topic| topic.partitions.get(tp.partition as usize))
                .map(|messages| messages.len() as i64)
                .unwrap_or(0);
            let committed = group.committed.get(tp).copied();
            let lag = committed.map(|committed| (high - committed).max(0));
            if let Some(value) = lag {
                total_lag += value;
            }
            partitions.push(PartitionLag {
                topic: tp.topic.clone(),
                partition: tp.partition,
                committed,
                low_watermark: Some(0),
                high_watermark: Some(high),
                lag,
            });
        }
        partitions.sort_by(|a, b| {
            a.topic
                .cmp(&b.topic)
                .then_with(|| a.partition.cmp(&b.partition))
        });

        Ok(GroupLag {
            group: group.summary.name.clone(),
            state: group.summary.state.clone(),
            members: group.members.clone(),
            partitions,
            total_lag,
            elapsed_ms: started.elapsed().as_millis() as u64,
        })
    }

    fn produce(&mut self, request: &ProduceRequest) -> Result<ProduceResult> {
        if self.read_only {
            return Err(BackendError::ReadOnly);
        }
        let topic_name = request.topic.clone();
        let topic = self
            .topic_mut(&topic_name)
            .ok_or_else(|| BackendError::NotFound(format!("topic {topic_name}")))?;

        let partition_count = topic.partitions.len() as i32;
        let partition = match request.partition {
            Some(partition) if partition >= 0 && partition < partition_count => partition,
            Some(partition) => {
                return Err(BackendError::Invalid(format!(
                    "partition {partition} is outside 0..{partition_count}"
                )));
            }
            None => {
                // Mirror Kafka's key-hash partitioning closely enough for a
                // demo: same key lands on the same partition.
                let hash = request
                    .key
                    .as_deref()
                    .map(stable_hash)
                    .unwrap_or_else(|| topic.partitions.len() as u64);
                (hash % topic.partitions.len() as u64) as i32
            }
        };

        let messages = &mut topic.partitions[partition as usize];
        let offset = messages.len() as i64;
        let message = KafkaMessage {
            topic: topic_name,
            partition,
            offset,
            timestamp: Some(chrono::Utc::now().timestamp_millis()),
            key: request.key.as_ref().map(|key| key.as_bytes().to_vec()),
            value: Some(request.value.as_bytes().to_vec()),
            headers: request
                .headers
                .iter()
                .map(|(key, value)| MessageHeader {
                    key: key.clone(),
                    value: value.as_bytes().to_vec(),
                })
                .collect(),
        };
        messages.push(message);
        if let Some(partition_info) = topic.info.partitions.get_mut(partition as usize) {
            partition_info.high_watermark = Some(offset + 1);
            partition_info.low_watermark = Some(0);
        }
        Ok(ProduceResult { partition, offset })
    }

    fn health(&mut self) -> Result<HealthReport> {
        let started = Instant::now();
        let cluster = self.cluster_info()?;
        let topics = self.topics()?;
        let groups = self.groups()?;
        let mut lags = Vec::new();
        for group in groups.iter().filter(|group| group.members > 0) {
            if let Ok(lag) = self.group_lag(&group.name) {
                lags.push(lag);
            }
        }
        let mut report = health::analyze(&cluster, &topics, &groups, &lags);
        report.elapsed_ms = started.elapsed().as_millis() as u64;
        Ok(report)
    }
}

fn build_orders(rng: &mut Rng, base_timestamp: i64) -> DemoTopic {
    let statuses = ["paid", "paid", "paid", "shipped", "refunded"];
    let mut partitions = Vec::new();
    let mut partition_infos = Vec::new();
    // Partition 2 deliberately holds a large backlog so the health check has
    // something meaningful to report in demo mode.
    let counts = [800usize, 420, 25_000, 600, 350, 510];
    for (partition, count) in counts.iter().enumerate() {
        let mut messages = Vec::with_capacity(*count);
        for offset in 0..*count {
            let user = 1_000 + rng.range(900);
            let amount = 19 + rng.range(480);
            let status = statuses[rng.range(statuses.len() as u64) as usize];
            let value = format!(
                r#"{{"order_id":"ord-{offset:06}","user_id":"u-{user}","amount":{amount}.90,"currency":"CNY","status":"{status}","items":[{{"sku":"SKU-{:03}","qty":{}}}],"source":"demo"}}"#,
                rng.range(200),
                1 + rng.range(3)
            );
            messages.push(KafkaMessage {
                topic: "orders".into(),
                partition: partition as i32,
                offset: offset as i64,
                timestamp: Some(base_timestamp + offset as i64 * 900),
                key: Some(format!("ord-{offset:06}").into_bytes()),
                value: Some(value.into_bytes()),
                headers: vec![
                    MessageHeader {
                        key: "trace-id".into(),
                        value: format!("tr-{:08x}", rng.next() as u32).into_bytes(),
                    },
                    MessageHeader {
                        key: "content-type".into(),
                        value: b"application/json".to_vec(),
                    },
                ],
            });
        }
        partition_infos.push(PartitionInfo {
            id: partition as i32,
            leader: Some((partition % 3 + 1) as i32),
            replicas: vec![1, 2, 3],
            isr: vec![1, 2, 3],
            low_watermark: Some(0),
            high_watermark: Some(*count as i64),
        });
        partitions.push(messages);
    }
    DemoTopic {
        info: TopicInfo {
            name: "orders".into(),
            internal: false,
            partitions: partition_infos,
            replication_factor: 3,
            cleanup_policy: Some("delete".into()),
        },
        partitions,
    }
}

fn build_payments(rng: &mut Rng, base_timestamp: i64) -> DemoTopic {
    let mut partitions = Vec::new();
    let mut partition_infos = Vec::new();
    for partition in 0..3usize {
        let count = 220;
        let mut messages = Vec::with_capacity(count);
        for offset in 0..count {
            let value = format!(
                r#"{{"payment_id":"pay-{partition}-{offset:05}","order_id":"ord-{:06}","provider":"{:?}","amount":{},"captured":{}}}"#,
                rng.range(900),
                ["alipay", "wechat", "card"][rng.range(3) as usize],
                10 + rng.range(900),
                rng.range(2) == 1
            );
            messages.push(KafkaMessage {
                topic: "payments".into(),
                partition: partition as i32,
                offset: offset as i64,
                timestamp: Some(base_timestamp + offset as i64 * 1_200),
                key: Some(format!("pay-{partition}-{offset:05}").into_bytes()),
                value: Some(value.into_bytes()),
                headers: vec![MessageHeader {
                    key: "content-type".into(),
                    value: b"application/json".to_vec(),
                }],
            });
        }
        // Partition 2 is intentionally under-replicated for the health demo.
        let isr = if partition == 2 {
            vec![1, 2]
        } else {
            vec![1, 2, 3]
        };
        partition_infos.push(PartitionInfo {
            id: partition as i32,
            leader: Some((partition + 1) as i32),
            replicas: vec![1, 2, 3],
            isr,
            low_watermark: Some(0),
            high_watermark: Some(count as i64),
        });
        partitions.push(messages);
    }
    DemoTopic {
        info: TopicInfo {
            name: "payments".into(),
            internal: false,
            partitions: partition_infos,
            replication_factor: 3,
            cleanup_policy: Some("delete".into()),
        },
        partitions,
    }
}

fn build_user_events(rng: &mut Rng, base_timestamp: i64) -> DemoTopic {
    let pages = ["/首页", "/商品/详情", "/购物车", "/订单/列表", "/设置"];
    let cities = ["上海", "北京", "深圳", "杭州", "成都"];
    let mut partitions = Vec::new();
    let mut partition_infos = Vec::new();
    for partition in 0..6usize {
        let count = 160;
        let mut messages = Vec::with_capacity(count);
        for offset in 0..count {
            let page = pages[rng.range(pages.len() as u64) as usize];
            let city = cities[rng.range(cities.len() as u64) as usize];
            let value = format!(
                r#"{{"event":"page_view","page":"{page}","city":"{city}","device":"iPhone 17","duration_ms":{}}}"#,
                rng.range(9_000)
            );
            messages.push(KafkaMessage {
                topic: "user-events".into(),
                partition: partition as i32,
                offset: offset as i64,
                timestamp: Some(base_timestamp + offset as i64 * 2_000),
                key: Some(format!("evt-{partition}-{offset:04}").into_bytes()),
                value: Some(value.into_bytes()),
                headers: vec![MessageHeader {
                    key: "trace-id".into(),
                    value: format!("ev-{:08x}", rng.next() as u32).into_bytes(),
                }],
            });
        }
        partition_infos.push(PartitionInfo {
            id: partition as i32,
            leader: Some((partition % 3 + 1) as i32),
            replicas: vec![1, 2, 3],
            isr: vec![1, 2, 3],
            low_watermark: Some(0),
            high_watermark: Some(count as i64),
        });
        partitions.push(messages);
    }
    DemoTopic {
        info: TopicInfo {
            name: "user-events".into(),
            internal: false,
            partitions: partition_infos,
            replication_factor: 3,
            cleanup_policy: Some("compact,delete".into()),
        },
        partitions,
    }
}

fn build_groups(topics: &[DemoTopic]) -> Vec<DemoGroup> {
    let high = |topic: &str, partition: i32| -> i64 {
        topics
            .iter()
            .find(|candidate| candidate.info.name == topic)
            .and_then(|candidate| candidate.partitions.get(partition as usize))
            .map(|messages| messages.len() as i64)
            .unwrap_or(0)
    };

    let order_assignments = (0..6)
        .map(|partition| TopicPartition {
            topic: "orders".into(),
            partition,
        })
        .collect::<Vec<_>>();
    let mut order_committed = HashMap::new();
    for tp in &order_assignments {
        // Partition 2 carries the backlog that triggers the health warning.
        let lag = match tp.partition {
            0 => 12,
            1 => 0,
            2 => 18_500,
            3 => 5,
            4 => 0,
            _ => 87,
        };
        order_committed.insert(tp.clone(), (high("orders", tp.partition) - lag).max(0));
    }

    let payment_assignments = (0..3)
        .map(|partition| TopicPartition {
            topic: "payments".into(),
            partition,
        })
        .collect::<Vec<_>>();
    let mut payment_committed = HashMap::new();
    for tp in &payment_assignments {
        let lag = match tp.partition {
            0 => 3,
            1 => 0,
            _ => 41,
        };
        payment_committed.insert(tp.clone(), (high("payments", tp.partition) - lag).max(0));
    }

    let event_assignments = (0..6)
        .map(|partition| TopicPartition {
            topic: "user-events".into(),
            partition,
        })
        .collect::<Vec<_>>();
    let mut event_committed = HashMap::new();
    for tp in &event_assignments {
        let lag = 5 + tp.partition as i64 * 3;
        event_committed.insert(tp.clone(), (high("user-events", tp.partition) - lag).max(0));
    }

    let mut legacy_committed = HashMap::new();
    for tp in &event_assignments {
        legacy_committed.insert(tp.clone(), (high("user-events", tp.partition) - 200).max(0));
    }

    vec![
        DemoGroup {
            summary: ConsumerGroupSummary {
                name: "order-processor".into(),
                state: "Stable".into(),
                protocol: "cooperative-sticky".into(),
                protocol_type: "consumer".into(),
                members: 2,
            },
            members: vec![
                GroupMember {
                    id: "consumer-1-8f2a".into(),
                    client_id: "order-processor-1".into(),
                    client_host: "/10.0.1.21".into(),
                    assignments: order_assignments[..3].to_vec(),
                },
                GroupMember {
                    id: "consumer-2-1c7b".into(),
                    client_id: "order-processor-2".into(),
                    client_host: "/10.0.1.22".into(),
                    assignments: order_assignments[3..].to_vec(),
                },
            ],
            assignments: order_assignments,
            committed: order_committed,
        },
        DemoGroup {
            summary: ConsumerGroupSummary {
                name: "fraud-detector".into(),
                state: "Stable".into(),
                protocol: "range".into(),
                protocol_type: "consumer".into(),
                members: 1,
            },
            members: vec![GroupMember {
                id: "consumer-3-77de".into(),
                client_id: "fraud-detector-1".into(),
                client_host: "/10.0.2.11".into(),
                assignments: payment_assignments.clone(),
            }],
            assignments: payment_assignments,
            committed: payment_committed,
        },
        DemoGroup {
            summary: ConsumerGroupSummary {
                name: "analytics-sink".into(),
                state: "Stable".into(),
                protocol: "cooperative-sticky".into(),
                protocol_type: "consumer".into(),
                members: 1,
            },
            members: vec![GroupMember {
                id: "consumer-4-90aa".into(),
                client_id: "analytics-sink-1".into(),
                client_host: "/10.0.3.7".into(),
                assignments: event_assignments.clone(),
            }],
            assignments: event_assignments.clone(),
            committed: event_committed,
        },
        DemoGroup {
            summary: ConsumerGroupSummary {
                name: "legacy-exporter".into(),
                state: "Empty".into(),
                protocol: String::new(),
                protocol_type: "consumer".into(),
                members: 0,
            },
            members: Vec::new(),
            assignments: event_assignments,
            committed: legacy_committed,
        },
    ]
}

fn stable_hash(value: &str) -> u64 {
    // FNV-1a: stable across runs, unlike DefaultHasher.
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in value.as_bytes() {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(0x100_0000_01b3);
    }
    hash
}

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0
    }

    fn range(&mut self, upper: u64) -> u64 {
        if upper == 0 { 0 } else { self.next() % upper }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn demo_cluster_has_topics_and_groups() {
        let mut backend = DemoBackend::new();
        let cluster = backend.cluster_info().unwrap();
        assert_eq!(cluster.brokers.len(), 3);
        assert_eq!(cluster.topic_count, 3);
        assert_eq!(cluster.partition_count, 15);
        assert_eq!(backend.topics().unwrap().len(), 3);
        assert_eq!(backend.groups().unwrap().len(), 4);
    }

    #[test]
    fn demo_fetch_respects_offset_and_filter() {
        let mut backend = DemoBackend::new();
        let result = backend
            .fetch_messages(&FetchRequest {
                topic: "user-events".into(),
                partition: 0,
                offset: OffsetSpec::Beginning,
                limit: 20,
                timeout_ms: 1_000,
                filter: Some("上海".into()),
            })
            .unwrap();
        assert!(!result.messages.is_empty());
        assert!(result.messages.iter().all(|message| {
            String::from_utf8_lossy(message.value.as_deref().unwrap()).contains("上海")
        }));

        let last = backend
            .fetch_messages(&FetchRequest {
                topic: "orders".into(),
                partition: 0,
                offset: OffsetSpec::End,
                limit: 10,
                timeout_ms: 1_000,
                filter: None,
            })
            .unwrap();
        assert_eq!(last.messages.len(), 10);
        assert_eq!(last.messages.last().unwrap().offset, 799);
        assert!(!last.has_more);
    }

    #[test]
    fn demo_group_lag_reports_backlog() {
        let mut backend = DemoBackend::new();
        let lag = backend.group_lag("order-processor").unwrap();
        assert_eq!(lag.partitions.len(), 6);
        assert!(lag.total_lag > 10_000);
        assert_eq!(lag.members.len(), 2);
    }

    #[test]
    fn demo_produce_appends_and_respects_read_only() {
        let mut backend = DemoBackend::new();
        let produced = backend
            .produce(&ProduceRequest {
                topic: "orders".into(),
                partition: Some(0),
                key: Some("ord-999999".into()),
                value: r#"{"status":"paid"}"#.into(),
                headers: vec![("source".into(), "test".into())],
                timeout_ms: 1_000,
            })
            .unwrap();
        assert_eq!(produced.partition, 0);
        assert_eq!(produced.offset, 800);

        let mut read_only = DemoBackend::with_read_only(true);
        assert!(matches!(
            read_only.produce(&ProduceRequest {
                topic: "orders".into(),
                ..Default::default()
            }),
            Err(BackendError::ReadOnly)
        ));
    }

    #[test]
    fn demo_health_finds_under_replication_and_lag() {
        let mut backend = DemoBackend::new();
        let report = backend.health().unwrap();
        assert!(
            report
                .findings
                .iter()
                .any(|finding| finding.title == "Under-replicated partitions")
        );
        assert!(
            report
                .findings
                .iter()
                .any(|finding| finding.title == "Consumer group is falling behind")
        );
    }
}
