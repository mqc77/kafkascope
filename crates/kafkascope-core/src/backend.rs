use thiserror::Error;

use crate::model::{
    ClusterInfo, ConsumerGroupSummary, FetchRequest, FetchResult, GroupLag, HealthReport,
    ProduceRequest, ProduceResult, TopicDetail, TopicInfo,
};

#[derive(Debug, Error)]
pub enum BackendError {
    #[error("Kafka error: {0}")]
    Kafka(#[from] rdkafka::error::KafkaError),

    #[error("not found: {0}")]
    NotFound(String),

    #[error("this cluster is in read-only mode; write operations are disabled")]
    ReadOnly,

    #[error("invalid request: {0}")]
    Invalid(String),

    #[error("unsupported: {0}")]
    Unsupported(String),

    #[error("{0}")]
    Other(#[from] anyhow::Error),
}

pub type Result<T> = std::result::Result<T, BackendError>;

/// Synchronous, UI-agnostic cluster operations. Implementations are owned by a
/// background worker thread, so every method may block on the network.
pub trait Backend: Send {
    fn cluster_info(&mut self) -> Result<ClusterInfo>;

    fn topics(&mut self) -> Result<Vec<TopicInfo>>;

    fn topic_detail(&mut self, topic: &str) -> Result<TopicDetail>;

    fn fetch_messages(&mut self, request: &FetchRequest) -> Result<FetchResult>;

    fn groups(&mut self) -> Result<Vec<ConsumerGroupSummary>>;

    fn group_lag(&mut self, group: &str) -> Result<GroupLag>;

    fn produce(&mut self, request: &ProduceRequest) -> Result<ProduceResult>;

    /// Optional bulk path. The default is correct but slow; real backends
    /// should pipeline sends and flush once.
    fn produce_batch(&mut self, requests: &[ProduceRequest]) -> Result<Vec<ProduceResult>> {
        let mut results = Vec::with_capacity(requests.len());
        for request in requests {
            results.push(self.produce(request)?);
        }
        Ok(results)
    }

    fn health(&mut self) -> Result<HealthReport>;
}
