use crate::model::{
    ClusterInfo, ConsumerGroupSummary, GroupLag, HealthFinding, HealthReport, Severity, TopicInfo,
};

const LAG_WARNING: i64 = 10_000;
const LAG_CRITICAL: i64 = 100_000;

/// Rule-based cluster health. Deliberately deterministic and local: no LLM,
/// no network calls, and no message payloads are inspected.
pub fn analyze(
    cluster: &ClusterInfo,
    topics: &[TopicInfo],
    groups: &[ConsumerGroupSummary],
    lags: &[GroupLag],
) -> HealthReport {
    let mut findings = Vec::new();

    if cluster.brokers.len() == 1 {
        findings.push(HealthFinding {
            severity: Severity::Info,
            title: "Single-broker cluster".to_string(),
            detail: "Replication cannot protect data on a one-broker cluster. This is expected for local development."
                .to_string(),
            target: None,
        });
    }

    for topic in topics {
        let offline = topic.offline_partitions();
        if offline > 0 {
            findings.push(HealthFinding {
                severity: Severity::Critical,
                title: "Offline partitions".to_string(),
                detail: format!(
                    "{offline} of {} partitions have no leader. Producers and consumers for those partitions will fail.",
                    topic.partitions.len()
                ),
                target: Some(topic.name.clone()),
            });
            continue;
        }
        let under_replicated = topic.under_replicated_partitions();
        if under_replicated > 0 {
            findings.push(HealthFinding {
                severity: Severity::Warning,
                title: "Under-replicated partitions".to_string(),
                detail: format!(
                    "{under_replicated} of {} partitions have fewer in-sync replicas than configured.",
                    topic.partitions.len()
                ),
                target: Some(topic.name.clone()),
            });
        }
        if topic.partitions.is_empty() {
            findings.push(HealthFinding {
                severity: Severity::Warning,
                title: "Topic has no partitions".to_string(),
                detail: "The broker metadata returned a topic without partitions.".to_string(),
                target: Some(topic.name.clone()),
            });
        }
    }

    for group in groups {
        let state = group.state.to_lowercase();
        if state != "stable" && state != "empty" {
            findings.push(HealthFinding {
                severity: Severity::Warning,
                title: "Consumer group is rebalancing".to_string(),
                detail: format!(
                    "Group state is {} with {} member(s). Throughput may be interrupted.",
                    group.state, group.members
                ),
                target: Some(group.name.clone()),
            });
        }
    }

    for lag in lags {
        if lag.total_lag >= LAG_CRITICAL {
            findings.push(HealthFinding {
                severity: Severity::Critical,
                title: "Consumer group is far behind".to_string(),
                detail: format!(
                    "Total lag is {} messages across {} partition(s). Check consumer health and downstream backpressure.",
                    lag.total_lag,
                    lag.partitions.len()
                ),
                target: Some(lag.group.clone()),
            });
        } else if lag.total_lag >= LAG_WARNING {
            findings.push(HealthFinding {
                severity: Severity::Warning,
                title: "Consumer group is falling behind".to_string(),
                detail: format!(
                    "Total lag is {} messages across {} partition(s).",
                    lag.total_lag,
                    lag.partitions.len()
                ),
                target: Some(lag.group.clone()),
            });
        }
    }

    if findings.is_empty() {
        findings.push(HealthFinding {
            severity: Severity::Info,
            title: "No obvious issues".to_string(),
            detail: "Brokers, partitions and consumer groups look healthy.".to_string(),
            target: None,
        });
    }

    findings.sort_by(|a, b| {
        b.severity
            .cmp(&a.severity)
            .then_with(|| a.title.cmp(&b.title))
            .then_with(|| a.target.cmp(&b.target))
    });

    HealthReport {
        findings,
        checked_topics: topics.len(),
        checked_groups: groups.len(),
        elapsed_ms: 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::PartitionInfo;

    fn topic(
        name: &str,
        leaders: &[Option<i32>],
        isr: &[&[i32]],
        replicas: &[&[i32]],
    ) -> TopicInfo {
        let partitions = leaders
            .iter()
            .enumerate()
            .map(|(index, leader)| PartitionInfo {
                id: index as i32,
                leader: *leader,
                replicas: replicas[index].to_vec(),
                isr: isr[index].to_vec(),
                low_watermark: None,
                high_watermark: None,
            })
            .collect();
        TopicInfo {
            name: name.into(),
            internal: false,
            partitions,
            replication_factor: 3,
            cleanup_policy: None,
        }
    }

    #[test]
    fn flags_offline_and_under_replicated() {
        let cluster = ClusterInfo {
            brokers: (1..=3)
                .map(|id| crate::model::BrokerInfo {
                    id,
                    host: "localhost".into(),
                    port: 9092,
                    controller: id == 1,
                })
                .collect(),
            ..Default::default()
        };
        let topics = vec![
            topic(
                "healthy",
                &[Some(1), Some(2)],
                &[&[1, 2, 3], &[1, 2, 3]],
                &[&[1, 2, 3], &[1, 2, 3]],
            ),
            topic(
                "sick",
                &[None, Some(2)],
                &[&[1, 2], &[1, 2]],
                &[&[1, 2, 3], &[1, 2, 3]],
            ),
        ];
        let report = analyze(&cluster, &topics, &[], &[]);
        assert!(
            report
                .findings
                .iter()
                .any(|f| f.title == "Offline partitions" && f.severity == Severity::Critical)
        );
        // A topic with offline partitions should not also emit a redundant
        // under-replicated finding.
        assert!(!report.findings.iter().any(
            |f| f.title == "Under-replicated partitions" && f.target.as_deref() == Some("sick")
        ));
    }

    #[test]
    fn flags_lag_thresholds() {
        let report = analyze(
            &ClusterInfo::default(),
            &[],
            &[ConsumerGroupSummary {
                name: "orders".into(),
                state: "Stable".into(),
                ..Default::default()
            }],
            &[GroupLag {
                group: "orders".into(),
                total_lag: 120_000,
                ..Default::default()
            }],
        );
        assert!(
            report
                .findings
                .iter()
                .any(|f| f.severity == Severity::Critical)
        );
    }

    #[test]
    fn healthy_cluster_has_an_ok_finding() {
        let report = analyze(&ClusterInfo::default(), &[], &[], &[]);
        assert_eq!(report.findings.len(), 1);
        assert_eq!(report.findings[0].severity, Severity::Info);
    }
}
