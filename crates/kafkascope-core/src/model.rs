use chrono::{DateTime, Local, TimeZone, Utc};
use serde::{Deserialize, Serialize};

/// A broker as reported by the cluster metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerInfo {
    pub id: i32,
    pub host: String,
    pub port: i32,
    pub controller: bool,
}

/// High level cluster facts. Watermarks are intentionally not included here:
/// fetching them for every partition on every refresh is too expensive.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterInfo {
    pub cluster_id: Option<String>,
    pub brokers: Vec<BrokerInfo>,
    pub controller_id: Option<i32>,
    pub topic_count: usize,
    pub partition_count: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionInfo {
    pub id: i32,
    /// `None` means the partition currently has no leader (offline).
    pub leader: Option<i32>,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    pub low_watermark: Option<i64>,
    pub high_watermark: Option<i64>,
}

impl PartitionInfo {
    pub fn is_offline(&self) -> bool {
        self.leader.is_none()
    }

    pub fn is_under_replicated(&self) -> bool {
        self.isr.len() < self.replicas.len()
    }

    /// Number of retained messages, when watermarks are known.
    pub fn message_count(&self) -> Option<i64> {
        match (self.low_watermark, self.high_watermark) {
            (Some(low), Some(high)) if high >= low => Some(high - low),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicInfo {
    pub name: String,
    pub internal: bool,
    pub partitions: Vec<PartitionInfo>,
    pub replication_factor: usize,
    pub cleanup_policy: Option<String>,
}

impl TopicInfo {
    pub fn under_replicated_partitions(&self) -> usize {
        self.partitions
            .iter()
            .filter(|partition| partition.is_under_replicated())
            .count()
    }

    pub fn offline_partitions(&self) -> usize {
        self.partitions
            .iter()
            .filter(|partition| partition.is_offline())
            .count()
    }

    pub fn total_messages(&self) -> Option<i64> {
        let mut total = 0i64;
        let mut any = false;
        for partition in &self.partitions {
            if let Some(count) = partition.message_count() {
                total += count;
                any = true;
            }
        }
        any.then_some(total)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicDetail {
    pub info: TopicInfo,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageHeader {
    pub key: String,
    pub value: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaMessage {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    /// Epoch milliseconds, when the broker provided a timestamp.
    pub timestamp: Option<i64>,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub headers: Vec<MessageHeader>,
}

impl KafkaMessage {
    pub fn timestamp_utc(&self) -> Option<DateTime<Utc>> {
        self.timestamp
            .and_then(|ms| Utc.timestamp_millis_opt(ms).single())
    }

    pub fn timestamp_local(&self) -> Option<DateTime<Local>> {
        self.timestamp
            .and_then(|ms| Local.timestamp_millis_opt(ms).single())
    }

    pub fn timestamp_display(&self, local: bool) -> String {
        if local {
            self.timestamp_local()
                .map(|ts| ts.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
                .unwrap_or_else(|| "—".to_string())
        } else {
            self.timestamp_utc()
                .map(|ts| ts.format("%Y-%m-%d %H:%M:%S%.3f UTC").to_string())
                .unwrap_or_else(|| "—".to_string())
        }
    }
}

/// Where a message fetch starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OffsetSpec {
    Beginning,
    End,
    Offset(i64),
    /// Epoch milliseconds; resolved with Kafka's `offsets_for_times`.
    Timestamp(i64),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FetchRequest {
    pub topic: String,
    pub partition: i32,
    pub offset: OffsetSpec,
    pub limit: usize,
    pub timeout_ms: u64,
    /// Case-insensitive substring match against key, value and headers.
    pub filter: Option<String>,
}

impl Default for FetchRequest {
    fn default() -> Self {
        Self {
            topic: String::new(),
            partition: 0,
            offset: OffsetSpec::Beginning,
            limit: 100,
            timeout_ms: 5_000,
            filter: None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FetchResult {
    pub topic: String,
    pub partition: i32,
    pub messages: Vec<KafkaMessage>,
    /// Number of messages examined before filtering.
    pub scanned: usize,
    /// Last offset examined (matched or not); `None` when the fetch started at
    /// the log end. Live tail uses this to resume without gaps.
    pub last_offset: Option<i64>,
    /// True when the partition contains messages after the last scanned offset.
    pub has_more: bool,
    pub start_offset: Option<i64>,
    pub low_watermark: Option<i64>,
    pub high_watermark: Option<i64>,
    pub elapsed_ms: u64,
}

impl FetchResult {
    pub fn next_offset(&self) -> Option<i64> {
        self.last_offset.map(|offset| offset + 1)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TopicPartition {
    pub topic: String,
    pub partition: i32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupMember {
    pub id: String,
    pub client_id: String,
    pub client_host: String,
    pub assignments: Vec<TopicPartition>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerGroupSummary {
    pub name: String,
    pub state: String,
    pub protocol: String,
    pub protocol_type: String,
    pub members: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionLag {
    pub topic: String,
    pub partition: i32,
    /// `None` when the group has no committed offset for this partition.
    pub committed: Option<i64>,
    pub low_watermark: Option<i64>,
    pub high_watermark: Option<i64>,
    pub lag: Option<i64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupLag {
    pub group: String,
    pub state: String,
    pub members: Vec<GroupMember>,
    pub partitions: Vec<PartitionLag>,
    pub total_lag: i64,
    pub elapsed_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProduceRequest {
    pub topic: String,
    pub partition: Option<i32>,
    pub key: Option<String>,
    pub value: String,
    pub headers: Vec<(String, String)>,
    pub timeout_ms: u64,
}

impl Default for ProduceRequest {
    fn default() -> Self {
        Self {
            topic: String::new(),
            partition: None,
            key: None,
            value: String::new(),
            headers: Vec::new(),
            timeout_ms: 10_000,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProduceResult {
    pub partition: i32,
    pub offset: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Severity {
    Info,
    Warning,
    Critical,
}

impl Severity {
    pub fn label(self) -> &'static str {
        match self {
            Self::Info => "Info",
            Self::Warning => "Warning",
            Self::Critical => "Critical",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthFinding {
    pub severity: Severity,
    pub title: String,
    pub detail: String,
    pub target: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthReport {
    pub findings: Vec<HealthFinding>,
    pub checked_topics: usize,
    pub checked_groups: usize,
    pub elapsed_ms: u64,
}

impl HealthReport {
    pub fn worst_severity(&self) -> Option<Severity> {
        self.findings.iter().map(|finding| finding.severity).max()
    }
}
