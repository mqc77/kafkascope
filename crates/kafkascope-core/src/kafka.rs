use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::anyhow;
use rdkafka::client::ClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::message::{Header, Headers, Message, OwnedHeaders, Timestamp};
use rdkafka::producer::{BaseProducer, BaseRecord, DeliveryResult, Producer, ProducerContext};
use rdkafka::{Offset, TopicPartitionList};
use tracing::{debug, warn};
use uuid::Uuid;

use crate::backend::{Backend, BackendError, Result};
use crate::config::ClusterProfile;
use crate::decode;
use crate::health;
use crate::model::{
    BrokerInfo, ClusterInfo, ConsumerGroupSummary, FetchRequest, FetchResult, GroupLag,
    GroupMember, HealthReport, KafkaMessage, MessageHeader, PartitionInfo, PartitionLag,
    ProduceRequest, ProduceResult, TopicDetail, TopicInfo, TopicPartition,
};

const METADATA_TIMEOUT: Duration = Duration::from_secs(10);
const WATERMARK_TIMEOUT: Duration = Duration::from_secs(3);
const GROUP_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_GROUP_PARTITIONS: usize = 5_000;

type DeliveryOutcome = std::result::Result<ProduceResult, String>;

#[derive(Default)]
struct DeliveryState {
    outcomes: Mutex<Option<Vec<Option<DeliveryOutcome>>>>,
}

/// Producer context that records delivery reports by opaque index. The worker
/// serialises produce batches, so a single shared slot is sufficient.
struct DeliveryContext {
    state: Arc<DeliveryState>,
}

impl ClientContext for DeliveryContext {}

impl ProducerContext for DeliveryContext {
    type DeliveryOpaque = usize;

    fn delivery(&self, result: &DeliveryResult<'_>, opaque: usize) {
        let outcome = match result {
            Ok(message) => Ok(ProduceResult {
                partition: message.partition(),
                offset: message.offset(),
            }),
            Err((error, _)) => Err(error.to_string()),
        };
        if let Ok(mut slot) = self.state.outcomes.lock()
            && let Some(outcomes) = slot.as_mut()
            && let Some(entry) = outcomes.get_mut(opaque)
        {
            *entry = Some(outcome);
        }
    }
}

/// Direct librdkafka-backed backend. All calls block; the GUI owns one of
/// these inside a worker thread.
pub struct KafkaBackend {
    profile: ClusterProfile,
    password: Option<String>,
    consumer: BaseConsumer,
    producer: BaseProducer<DeliveryContext>,
    delivery: Arc<DeliveryState>,
}

impl KafkaBackend {
    pub fn connect(profile: &ClusterProfile, password: Option<&str>) -> Result<Self> {
        profile.validate().map_err(BackendError::Other)?;

        let inspect_group = format!("kafkascope-inspect-{}", Uuid::new_v4());
        let consumer: BaseConsumer =
            client_config(profile, password, Some(&inspect_group)).create()?;
        // Force one round-trip so authentication / DNS / TLS errors surface at
        // connect time instead of on the first user action.
        consumer.fetch_metadata(None, METADATA_TIMEOUT)?;

        let delivery = Arc::new(DeliveryState::default());
        let mut producer_config = client_config(profile, password, None);
        producer_config
            .set("acks", "all")
            .set("message.timeout.ms", "10000");
        let producer: BaseProducer<DeliveryContext> =
            producer_config.create_with_context(DeliveryContext {
                state: delivery.clone(),
            })?;

        Ok(Self {
            profile: profile.clone(),
            password: password.map(str::to_owned),
            consumer,
            producer,
            delivery,
        })
    }

    fn consumer_for_group(&self, group: &str) -> Result<BaseConsumer> {
        Ok(client_config(&self.profile, self.password.as_deref(), Some(group)).create()?)
    }

    fn watermarks(&self, topic: &str, partition: i32) -> Result<(i64, i64)> {
        Ok(self
            .consumer
            .fetch_watermarks(topic, partition, WATERMARK_TIMEOUT)?)
    }

    fn offset_for_timestamp(
        &self,
        topic: &str,
        partition: i32,
        timestamp_ms: i64,
    ) -> Result<Option<i64>> {
        let mut timestamps = TopicPartitionList::new();
        timestamps.add_partition_offset(topic, partition, Offset::Offset(timestamp_ms))?;
        let resolved = self
            .consumer
            .offsets_for_times(timestamps, WATERMARK_TIMEOUT)?;
        let offset = resolved
            .find_partition(topic, partition)
            .and_then(|element| match element.offset() {
                Offset::Offset(offset) if offset >= 0 => Some(offset),
                _ => None,
            });
        Ok(offset)
    }

    fn fetch_messages_inner(&self, request: &FetchRequest) -> Result<FetchResult> {
        let started = Instant::now();
        let limit = request.limit.clamp(1, 10_000);
        let (low, high) = self.watermarks(&request.topic, request.partition)?;

        if high <= low {
            return Ok(empty_fetch(request, low, high, None, started));
        }

        let start = match request.offset {
            crate::model::OffsetSpec::Beginning => low,
            crate::model::OffsetSpec::End => (high - limit as i64).max(low),
            crate::model::OffsetSpec::Offset(offset) => offset.clamp(low, high),
            crate::model::OffsetSpec::Timestamp(timestamp_ms) => self
                .offset_for_timestamp(&request.topic, request.partition, timestamp_ms)?
                .unwrap_or(high),
        };
        if start >= high {
            return Ok(empty_fetch(request, low, high, Some(start), started));
        }

        let mut assignment = TopicPartitionList::new();
        assignment.add_partition_offset(
            &request.topic,
            request.partition,
            Offset::Offset(start),
        )?;
        self.consumer.assign(&assignment)?;

        let filter = request
            .filter
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty());
        // Scanning more than `limit` is required when a filter is active.
        // The cap keeps a pathological filter from blocking the worker forever.
        let max_scan = limit.saturating_mul(100).min(100_000);
        let deadline = started + Duration::from_millis(request.timeout_ms.max(1_000));

        let mut messages = Vec::new();
        let mut scanned = 0usize;
        let mut last_offset = start - 1;
        let mut idle_polls = 0;

        while Instant::now() < deadline && messages.len() < limit && scanned < max_scan {
            match self.consumer.poll(Duration::from_millis(250)) {
                Some(Ok(message)) => {
                    if message.topic() != request.topic || message.partition() != request.partition
                    {
                        continue;
                    }
                    let offset = message.offset();
                    if offset < start {
                        continue;
                    }
                    last_offset = offset;
                    scanned += 1;
                    idle_polls = 0;
                    let message = to_message(&message);
                    if filter.is_none_or(|needle| decode::matches_filter_ext(&message, needle)) {
                        messages.push(message);
                    }
                }
                Some(Err(KafkaError::PartitionEOF(_))) => break,
                Some(Err(error)) => return Err(error.into()),
                None => {
                    idle_polls += 1;
                    // Four consecutive empty polls means we have caught up with
                    // the log end; no need to burn the full timeout.
                    if idle_polls >= 4 {
                        break;
                    }
                }
            }
        }

        let has_more = last_offset + 1 < high;
        Ok(FetchResult {
            topic: request.topic.clone(),
            partition: request.partition,
            messages,
            scanned,
            last_offset: Some(last_offset),
            has_more,
            start_offset: Some(start),
            low_watermark: Some(low),
            high_watermark: Some(high),
            elapsed_ms: started.elapsed().as_millis() as u64,
        })
    }

    fn lag_for_group(&self, group: &str) -> Result<GroupLag> {
        let started = Instant::now();
        let group_list = self.consumer.fetch_group_list(Some(group), GROUP_TIMEOUT)?;
        let Some(info) = group_list
            .groups()
            .iter()
            .find(|candidate| candidate.name() == group)
        else {
            return Err(BackendError::NotFound(format!("consumer group {group}")));
        };

        let mut members = Vec::new();
        let mut assigned: Vec<TopicPartition> = Vec::new();
        for member in info.members() {
            let assignments = member
                .assignment()
                .and_then(parse_consumer_assignment)
                .unwrap_or_default();
            assigned.extend(assignments.iter().cloned());
            members.push(GroupMember {
                id: member.id().to_string(),
                client_id: member.client_id().to_string(),
                client_host: member.client_host().to_string(),
                assignments,
            });
        }
        assigned.sort();
        assigned.dedup();

        // Empty groups (or assignments we cannot decode) still have committed
        // offsets. Fall back to every non-internal topic, capped to keep the
        // UI responsive on very large clusters.
        if assigned.is_empty() {
            for topic in self.topics_inner()? {
                if topic.internal {
                    continue;
                }
                for partition in &topic.partitions {
                    assigned.push(TopicPartition {
                        topic: topic.name.clone(),
                        partition: partition.id,
                    });
                }
            }
            assigned.sort();
            assigned.dedup();
        }
        let truncated = assigned.len() > MAX_GROUP_PARTITIONS;
        assigned.truncate(MAX_GROUP_PARTITIONS);

        let group_consumer = self.consumer_for_group(group)?;
        let mut offsets_request = TopicPartitionList::new();
        for tp in &assigned {
            offsets_request.add_partition_offset(&tp.topic, tp.partition, Offset::Invalid)?;
        }
        let committed = group_consumer.committed_offsets(offsets_request, GROUP_TIMEOUT)?;

        let mut partitions = Vec::with_capacity(assigned.len());
        let mut total_lag = 0i64;
        for tp in &assigned {
            let committed_offset =
                committed
                    .find_partition(&tp.topic, tp.partition)
                    .and_then(|element| match element.offset() {
                        Offset::Offset(offset) if offset >= 0 => Some(offset),
                        _ => None,
                    });
            let watermarks = self.watermarks(&tp.topic, tp.partition).ok();
            let (low, high) = match watermarks {
                Some((low, high)) => (Some(low), Some(high)),
                None => (None, None),
            };
            let lag = match (committed_offset, high) {
                (Some(committed), Some(high)) => {
                    // Data below the low watermark has been deleted; those
                    // messages are not recoverable and must not inflate lag.
                    let effective = committed.max(low.unwrap_or(committed));
                    Some((high - effective).max(0))
                }
                _ => None,
            };
            if let Some(value) = lag {
                total_lag += value;
            }
            partitions.push(PartitionLag {
                topic: tp.topic.clone(),
                partition: tp.partition,
                committed: committed_offset,
                low_watermark: low,
                high_watermark: high,
                lag,
            });
        }
        partitions.sort_by(|a, b| {
            a.topic
                .cmp(&b.topic)
                .then_with(|| a.partition.cmp(&b.partition))
        });

        if truncated {
            warn!(
                group,
                partitions = assigned.len(),
                "group lag truncated to {MAX_GROUP_PARTITIONS} partitions"
            );
        }

        Ok(GroupLag {
            group: group.to_string(),
            state: info.state().to_string(),
            members,
            partitions,
            total_lag,
            elapsed_ms: started.elapsed().as_millis() as u64,
        })
    }

    fn topics_inner(&self) -> Result<Vec<TopicInfo>> {
        let metadata = self.consumer.fetch_metadata(None, METADATA_TIMEOUT)?;
        let mut topics: Vec<TopicInfo> = metadata
            .topics()
            .iter()
            .map(|topic| {
                let partitions: Vec<PartitionInfo> = topic
                    .partitions()
                    .iter()
                    .map(|partition| {
                        let leader = partition.leader();
                        PartitionInfo {
                            id: partition.id(),
                            leader: (leader >= 0).then_some(leader),
                            replicas: partition.replicas().to_vec(),
                            isr: partition.isr().to_vec(),
                            low_watermark: None,
                            high_watermark: None,
                        }
                    })
                    .collect();
                let replication_factor = partitions
                    .iter()
                    .map(|partition| partition.replicas.len())
                    .max()
                    .unwrap_or(0);
                TopicInfo {
                    name: topic.name().to_string(),
                    internal: topic.name().starts_with("__"),
                    partitions,
                    replication_factor,
                    cleanup_policy: None,
                }
            })
            .collect();
        topics.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(topics)
    }
}

impl Backend for KafkaBackend {
    fn cluster_info(&mut self) -> Result<ClusterInfo> {
        let metadata = self.consumer.fetch_metadata(None, METADATA_TIMEOUT)?;
        let brokers: Vec<BrokerInfo> = metadata
            .brokers()
            .iter()
            .map(|broker| BrokerInfo {
                id: broker.id(),
                host: broker.host().to_string(),
                port: broker.port(),
                // rdkafka does not expose the controller id in this version.
                controller: false,
            })
            .collect();
        let topic_count = metadata.topics().len();
        let partition_count = metadata
            .topics()
            .iter()
            .map(|topic| topic.partitions().len())
            .sum();
        debug!(
            brokers = brokers.len(),
            topic_count, partition_count, "cluster metadata"
        );
        Ok(ClusterInfo {
            cluster_id: None,
            brokers,
            controller_id: None,
            topic_count,
            partition_count,
        })
    }

    fn topics(&mut self) -> Result<Vec<TopicInfo>> {
        self.topics_inner()
    }

    fn topic_detail(&mut self, topic: &str) -> Result<TopicDetail> {
        let mut info = self
            .topics()?
            .into_iter()
            .find(|candidate| candidate.name == topic)
            .ok_or_else(|| BackendError::NotFound(format!("topic {topic}")))?;
        for partition in &mut info.partitions {
            match self.watermarks(topic, partition.id) {
                Ok((low, high)) => {
                    partition.low_watermark = Some(low);
                    partition.high_watermark = Some(high);
                }
                Err(error) => {
                    warn!(topic, partition = partition.id, %error, "failed to fetch watermarks");
                }
            }
        }
        Ok(TopicDetail { info })
    }

    fn fetch_messages(&mut self, request: &FetchRequest) -> Result<FetchResult> {
        let result = self.fetch_messages_inner(request);
        // Always release the partition so the next fetch starts from a clean
        // assignment, including after an error.
        let _ = self.consumer.unassign();
        result
    }

    fn groups(&mut self) -> Result<Vec<ConsumerGroupSummary>> {
        let groups = self.consumer.fetch_group_list(None, GROUP_TIMEOUT)?;
        let mut summaries: Vec<ConsumerGroupSummary> = groups
            .groups()
            .iter()
            .map(|group| ConsumerGroupSummary {
                name: group.name().to_string(),
                state: group.state().to_string(),
                protocol: group.protocol().to_string(),
                protocol_type: group.protocol_type().to_string(),
                members: group.members().len(),
            })
            .collect();
        summaries.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(summaries)
    }

    fn group_lag(&mut self, group: &str) -> Result<GroupLag> {
        self.lag_for_group(group)
    }

    fn produce(&mut self, request: &ProduceRequest) -> Result<ProduceResult> {
        let mut results = self.produce_batch(std::slice::from_ref(request))?;
        results
            .pop()
            .ok_or_else(|| BackendError::Other(anyhow!("produce returned no result")))
    }

    fn produce_batch(&mut self, requests: &[ProduceRequest]) -> Result<Vec<ProduceResult>> {
        if self.profile.read_only {
            return Err(BackendError::ReadOnly);
        }
        if requests.is_empty() {
            return Ok(Vec::new());
        }

        // Drain anything left by a failed previous batch so late delivery
        // callbacks cannot write into the new outcome vector.
        let _ = self.producer.flush(Duration::from_millis(1_000));

        let mut timeout_ms = 1_000u64;
        for (index, request) in requests.iter().enumerate() {
            if request.topic.trim().is_empty() {
                return Err(BackendError::Invalid(format!(
                    "request {index}: topic is empty"
                )));
            }
            timeout_ms = timeout_ms.max(request.timeout_ms);
        }

        {
            let mut slot = self
                .delivery
                .outcomes
                .lock()
                .map_err(|_| BackendError::Other(anyhow!("delivery slot poisoned")))?;
            *slot = Some(vec![None; requests.len()]);
        }

        for (index, request) in requests.iter().enumerate() {
            let mut headers = OwnedHeaders::new();
            for (key, value) in &request.headers {
                headers = headers.insert(Header {
                    key,
                    value: Some(value.as_bytes()),
                });
            }
            let mut record = BaseRecord::with_opaque_to(&request.topic, index)
                .payload(&request.value)
                .headers(headers);
            if let Some(key) = &request.key {
                record = record.key(key);
            }
            if let Some(partition) = request.partition {
                record = record.partition(partition);
            }
            self.producer.send(record).map_err(|(error, _)| {
                let _ = self.producer.flush(Duration::from_millis(1_000));
                BackendError::Kafka(error)
            })?;
        }

        // One flush serves every delivery callback; this is the difference
        // between ~20 msg/s and thousands of msg/s on a local broker.
        self.producer
            .flush(Duration::from_millis(timeout_ms.min(120_000)))?;

        let outcomes = self
            .delivery
            .outcomes
            .lock()
            .map_err(|_| BackendError::Other(anyhow!("delivery slot poisoned")))?
            .take()
            .unwrap_or_default();
        let mut results = Vec::with_capacity(requests.len());
        for (index, outcome) in outcomes.into_iter().enumerate() {
            match outcome {
                Some(Ok(result)) => results.push(result),
                Some(Err(error)) => {
                    return Err(BackendError::Other(anyhow!(
                        "delivery {index} failed: {error}"
                    )));
                }
                None => {
                    return Err(BackendError::Other(anyhow!(
                        "delivery {index} timed out after {timeout_ms} ms"
                    )));
                }
            }
        }
        Ok(results)
    }

    fn health(&mut self) -> Result<HealthReport> {
        let started = Instant::now();
        let cluster = self.cluster_info()?;
        let topics = self.topics()?;
        let groups = self.groups()?;
        let mut lags = Vec::new();
        for group in groups.iter().filter(|group| group.members > 0).take(10) {
            match self.lag_for_group(&group.name) {
                Ok(lag) => lags.push(lag),
                Err(error) => {
                    warn!(group = %group.name, %error, "failed to compute group lag");
                }
            }
        }
        let mut report = health::analyze(&cluster, &topics, &groups, &lags);
        report.elapsed_ms = started.elapsed().as_millis() as u64;
        Ok(report)
    }
}

fn client_config(
    profile: &ClusterProfile,
    password: Option<&str>,
    group_id: Option<&str>,
) -> ClientConfig {
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", profile.bootstrap_servers.trim())
        .set("client.id", format!("kafkascope/{}", crate::VERSION))
        .set("socket.timeout.ms", "10000")
        .set("security.protocol", profile.security_protocol.as_kafka());

    if let Some(group_id) = group_id {
        config
            .set("group.id", group_id)
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("auto.offset.reset", "earliest")
            .set("enable.partition.eof", "true");
    }
    if profile.security_protocol.needs_sasl() {
        config
            .set("sasl.mechanism", profile.sasl_mechanism.as_kafka())
            .set(
                "sasl.username",
                profile.username.as_deref().unwrap_or_default(),
            );
        if let Some(password) = password {
            config.set("sasl.password", password);
        }
    }
    if profile.security_protocol.needs_tls()
        && let Some(path) = &profile.ca_cert_path
    {
        config.set("ssl.ca.location", path.display().to_string());
    }
    if profile.skip_tls_verify {
        config
            .set("enable.ssl.certificate.verification", "false")
            .set("ssl.endpoint.identification.algorithm", "none");
    }
    config
}

fn empty_fetch(
    request: &FetchRequest,
    low: i64,
    high: i64,
    start: Option<i64>,
    started: Instant,
) -> FetchResult {
    FetchResult {
        topic: request.topic.clone(),
        partition: request.partition,
        messages: Vec::new(),
        scanned: 0,
        last_offset: None,
        has_more: false,
        start_offset: start,
        low_watermark: Some(low),
        high_watermark: Some(high),
        elapsed_ms: started.elapsed().as_millis() as u64,
    }
}

fn to_message(message: &impl Message) -> KafkaMessage {
    let timestamp = match message.timestamp() {
        Timestamp::NotAvailable => None,
        Timestamp::CreateTime(ms) | Timestamp::LogAppendTime(ms) => Some(ms),
    };
    let headers = message
        .headers()
        .map(|headers| {
            headers
                .iter()
                .map(|header| MessageHeader {
                    key: header.key.to_string(),
                    value: header.value.unwrap_or_default().to_vec(),
                })
                .collect()
        })
        .unwrap_or_default();
    KafkaMessage {
        topic: message.topic().to_string(),
        partition: message.partition(),
        offset: message.offset(),
        timestamp,
        key: message.key().map(|key| key.to_vec()),
        value: message.payload().map(|value| value.to_vec()),
        headers,
    }
}

/// Decodes the Kafka consumer protocol assignment blob:
/// `int16 version, int32 topic_count, [string topic, int32 partition_count,
/// int32 partition...]...`.
fn parse_consumer_assignment(bytes: &[u8]) -> Option<Vec<TopicPartition>> {
    let mut reader = ByteReader::new(bytes);
    let _version = reader.read_i16()?;
    let topic_count = reader.read_i32()?;
    if !(0..=10_000).contains(&topic_count) {
        return None;
    }
    let mut assignments = Vec::new();
    for _ in 0..topic_count {
        let topic = reader.read_string()?;
        let partition_count = reader.read_i32()?;
        if !(0..=100_000).contains(&partition_count) {
            return None;
        }
        for _ in 0..partition_count {
            assignments.push(TopicPartition {
                topic: topic.clone(),
                partition: reader.read_i32()?,
            });
        }
    }
    Some(assignments)
}

struct ByteReader<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> ByteReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    fn take(&mut self, length: usize) -> Option<&'a [u8]> {
        let end = self.position.checked_add(length)?;
        if end > self.bytes.len() {
            return None;
        }
        let slice = &self.bytes[self.position..end];
        self.position = end;
        Some(slice)
    }

    fn read_i16(&mut self) -> Option<i16> {
        let bytes = self.take(2)?;
        Some(i16::from_be_bytes([bytes[0], bytes[1]]))
    }

    fn read_i32(&mut self) -> Option<i32> {
        let bytes = self.take(4)?;
        Some(i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    fn read_string(&mut self) -> Option<String> {
        let length = self.read_i16()?;
        if length < 0 {
            return None;
        }
        let bytes = self.take(length as usize)?;
        String::from_utf8(bytes.to_vec()).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_consumer_assignment() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&0i16.to_be_bytes()); // version
        bytes.extend_from_slice(&1i32.to_be_bytes()); // one topic
        bytes.extend_from_slice(&6i16.to_be_bytes());
        bytes.extend_from_slice(b"orders");
        bytes.extend_from_slice(&2i32.to_be_bytes()); // two partitions
        bytes.extend_from_slice(&0i32.to_be_bytes());
        bytes.extend_from_slice(&3i32.to_be_bytes());
        let assignments = parse_consumer_assignment(&bytes).unwrap();
        assert_eq!(assignments.len(), 2);
        assert_eq!(assignments[1].topic, "orders");
        assert_eq!(assignments[1].partition, 3);
    }

    #[test]
    fn rejects_truncated_assignment() {
        let bytes = [0, 0, 0, 0];
        assert!(parse_consumer_assignment(&bytes).is_none());
    }

    #[test]
    fn client_config_sets_security_fields() {
        let mut profile = ClusterProfile::new("secure", "broker:9093");
        profile.security_protocol = crate::config::SecurityProtocol::SaslSsl;
        profile.sasl_mechanism = crate::config::SaslMechanism::ScramSha512;
        profile.username = Some("alice".into());
        profile.ca_cert_path = Some("/tmp/ca.pem".into());
        profile.skip_tls_verify = true;
        let config = client_config(&profile, Some("secret"), Some("group-a"));
        let map = config.config_map();
        assert_eq!(map.get("security.protocol").copied(), Some("SASL_SSL"));
        assert_eq!(map.get("sasl.mechanism").copied(), Some("SCRAM-SHA-512"));
        assert_eq!(map.get("sasl.username").copied(), Some("alice"));
        // rdkafka's config_map redacts secrets; the password must never leak
        // through a debug/inspection path.
        assert_eq!(
            map.get("sasl.password").copied(),
            Some("[sanitized for safety]")
        );
        assert_eq!(map.get("ssl.ca.location").copied(), Some("/tmp/ca.pem"));
        assert_eq!(map.get("group.id").copied(), Some("group-a"));
    }
}
