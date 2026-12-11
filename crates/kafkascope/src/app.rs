use std::collections::HashMap;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use eframe::egui::{self, Align2, Color32, FontId, RichText, Stroke, Vec2};
use egui_extras::{Column, TableBuilder};
use kafkascope_core::config::{
    AppConfig, ClusterProfile, SaslMechanism, SecurityProtocol, ThemeMode,
};
use kafkascope_core::decode;
use kafkascope_core::model::{
    ClusterInfo, ConsumerGroupSummary, FetchRequest, FetchResult, GroupLag, HealthReport,
    KafkaMessage, OffsetSpec, ProduceRequest, Severity, TopicDetail, TopicInfo,
};

use crate::theme;
use crate::worker::{Command, Event, WorkerHandle};

const TAIL_INTERVAL: Duration = Duration::from_millis(2_000);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Status {
    Disconnected,
    Connecting,
    Connected,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum View {
    Overview,
    Topics,
    Groups,
    Health,
    Settings,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StartMode {
    Beginning,
    End,
    Offset,
    Timestamp,
}

impl StartMode {
    const ALL: [Self; 4] = [Self::Beginning, Self::End, Self::Offset, Self::Timestamp];

    fn label(self) -> &'static str {
        match self {
            Self::Beginning => "Beginning",
            Self::End => "End (last N)",
            Self::Offset => "Offset",
            Self::Timestamp => "Timestamp",
        }
    }
}

#[derive(Default)]
struct Pending {
    cluster: bool,
    topics: bool,
    detail: bool,
    fetch: bool,
    groups: bool,
    lag: bool,
    produce: bool,
    health: bool,
}

impl Pending {
    fn any(&self) -> bool {
        self.cluster
            || self.topics
            || self.detail
            || self.fetch
            || self.groups
            || self.lag
            || self.produce
            || self.health
    }

    fn clear(&mut self) {
        *self = Self::default();
    }
}

struct Toast {
    text: String,
    severity: Severity,
    at: Instant,
}

struct ScreenshotPlan {
    path: PathBuf,
    started: Instant,
    delay: Duration,
    requested: bool,
}

struct FetchForm {
    partition: i32,
    start: StartMode,
    offset: String,
    timestamp: String,
    limit: usize,
    filter: String,
}

impl Default for FetchForm {
    fn default() -> Self {
        Self {
            partition: 0,
            start: StartMode::Beginning,
            offset: "0".into(),
            timestamp: String::new(),
            limit: 200,
            filter: String::new(),
        }
    }
}

impl FetchForm {
    fn build(&self, topic: &str) -> Result<FetchRequest, String> {
        let offset = match self.start {
            StartMode::Beginning => OffsetSpec::Beginning,
            StartMode::End => OffsetSpec::End,
            StartMode::Offset => {
                let value: i64 = self
                    .offset
                    .trim()
                    .parse()
                    .map_err(|_| "offset must be an integer".to_string())?;
                if value < 0 {
                    return Err("offset must be >= 0".to_string());
                }
                OffsetSpec::Offset(value)
            }
            StartMode::Timestamp => {
                OffsetSpec::Timestamp(decode::parse_timestamp_input(&self.timestamp)?)
            }
        };
        Ok(FetchRequest {
            topic: topic.to_string(),
            partition: self.partition,
            offset,
            limit: self.limit.clamp(1, 10_000),
            timeout_ms: 5_000,
            filter: {
                let filter = self.filter.trim();
                (!filter.is_empty()).then(|| filter.to_string())
            },
        })
    }
}

#[derive(Default)]
struct ProduceForm {
    topic: String,
    partition: Option<i32>,
    key: String,
    value: String,
    headers: String,
    confirmed: bool,
}

impl ProduceForm {
    fn build(&self) -> Result<ProduceRequest, String> {
        if self.topic.trim().is_empty() {
            return Err("select a topic".to_string());
        }
        let mut headers = Vec::new();
        for (line_number, line) in self.headers.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            let (key, value) = line
                .split_once('=')
                .or_else(|| line.split_once(':'))
                .ok_or_else(|| format!("header line {} must be key=value", line_number + 1))?;
            let key = key.trim();
            if key.is_empty() {
                return Err(format!("header line {} has an empty key", line_number + 1));
            }
            headers.push((key.to_string(), value.trim().to_string()));
        }
        Ok(ProduceRequest {
            topic: self.topic.clone(),
            partition: self.partition,
            key: {
                let key = self.key.trim();
                (!key.is_empty()).then(|| key.to_string())
            },
            value: self.value.clone(),
            headers,
            timeout_ms: 10_000,
        })
    }
}

struct ConnectionForm {
    id: Option<String>,
    name: String,
    bootstrap: String,
    security: SecurityProtocol,
    sasl: SaslMechanism,
    username: String,
    password: String,
    ca_path: String,
    skip_tls_verify: bool,
    read_only: bool,
}

impl Default for ConnectionForm {
    fn default() -> Self {
        Self {
            id: None,
            name: "Local Kafka".into(),
            bootstrap: "localhost:9092".into(),
            security: SecurityProtocol::Plaintext,
            sasl: SaslMechanism::Plain,
            username: String::new(),
            password: String::new(),
            ca_path: String::new(),
            skip_tls_verify: false,
            read_only: false,
        }
    }
}

impl ConnectionForm {
    fn from_profile(profile: &ClusterProfile, password: Option<&str>) -> Self {
        Self {
            id: Some(profile.id.clone()),
            name: profile.name.clone(),
            bootstrap: profile.bootstrap_servers.clone(),
            security: profile.security_protocol,
            sasl: profile.sasl_mechanism,
            username: profile.username.clone().unwrap_or_default(),
            password: password.unwrap_or_default().to_string(),
            ca_path: profile
                .ca_cert_path
                .as_ref()
                .map(|path| path.display().to_string())
                .unwrap_or_default(),
            skip_tls_verify: profile.skip_tls_verify,
            read_only: profile.read_only,
        }
    }

    fn to_profile(&self) -> Result<ClusterProfile, String> {
        let mut profile = ClusterProfile::new(self.name.trim(), self.bootstrap.trim());
        if let Some(id) = &self.id {
            profile.id = id.clone();
        }
        profile.security_protocol = self.security;
        profile.sasl_mechanism = self.sasl;
        profile.username = {
            let username = self.username.trim();
            (!username.is_empty()).then(|| username.to_string())
        };
        profile.ca_cert_path = {
            let path = self.ca_path.trim();
            (!path.is_empty()).then(|| PathBuf::from(path))
        };
        profile.skip_tls_verify = self.skip_tls_verify;
        profile.read_only = self.read_only;
        profile.save_password = false;
        profile.validate().map_err(|error| error.to_string())?;
        Ok(profile)
    }
}

pub struct KafkascopeApp {
    config: AppConfig,
    config_path: PathBuf,
    worker: WorkerHandle,

    status: Status,
    demo: bool,
    error: Option<String>,
    toast: Option<Toast>,

    view: View,
    active_name: String,
    active_target: String,
    read_only: bool,
    cluster: Option<ClusterInfo>,
    topics: Vec<TopicInfo>,
    topic_filter: String,
    selected_topic: Option<String>,
    topic_detail: Option<TopicDetail>,

    fetch_form: FetchForm,
    fetch_result: Option<FetchResult>,
    selected_message: Option<usize>,
    live_tail: bool,
    tail_inflight: bool,
    last_tail_at: Option<Instant>,

    groups: Vec<ConsumerGroupSummary>,
    group_filter: String,
    selected_group: Option<String>,
    group_lag: Option<GroupLag>,

    health: Option<HealthReport>,

    show_connection: bool,
    connection_form: ConnectionForm,
    connection_error: Option<String>,
    passwords: HashMap<String, String>,
    delete_target: Option<String>,

    show_produce: bool,
    produce_form: ProduceForm,
    produce_error: Option<String>,

    pending: Pending,
    applied_theme: Option<ThemeMode>,
    applied_scale: f32,
    screenshot: Option<ScreenshotPlan>,
    startup_view: Option<View>,
    startup_topic: Option<String>,
    startup_group: Option<String>,
    startup_select_message: Option<usize>,
    auto_select_topic: bool,
    auto_select_group: bool,
}

impl KafkascopeApp {
    pub fn new(cc: &eframe::CreationContext<'_>) -> Self {
        let (config, config_error) = match AppConfig::load() {
            Ok(config) => (config, None),
            Err(error) => (AppConfig::default(), Some(error.to_string())),
        };
        let arguments: Vec<String> = std::env::args().collect();
        let demo = arguments.iter().any(|argument| argument == "--demo");
        let screenshot_path = arguments
            .iter()
            .position(|argument| argument == "--screenshot")
            .and_then(|index| arguments.get(index + 1))
            .map(PathBuf::from);
        let screenshot_delay = arguments
            .iter()
            .position(|argument| argument == "--screenshot-delay")
            .and_then(|index| arguments.get(index + 1))
            .and_then(|value| value.parse().ok())
            .unwrap_or(2_500u64);
        let startup_view = arguments
            .iter()
            .position(|argument| argument == "--view")
            .and_then(|index| arguments.get(index + 1))
            .and_then(|value| match value.as_str() {
                "overview" => Some(View::Overview),
                "topics" => Some(View::Topics),
                "groups" => Some(View::Groups),
                "health" => Some(View::Health),
                _ => None,
            });
        let startup_topic = arguments
            .iter()
            .position(|argument| argument == "--topic")
            .and_then(|index| arguments.get(index + 1))
            .cloned();
        let startup_group = arguments
            .iter()
            .position(|argument| argument == "--group")
            .and_then(|index| arguments.get(index + 1))
            .cloned();
        let bootstrap = arguments
            .iter()
            .position(|argument| argument == "--bootstrap")
            .and_then(|index| arguments.get(index + 1))
            .cloned();
        let read_only = arguments.iter().any(|argument| argument == "--read-only");
        let startup_select_message = arguments
            .iter()
            .position(|argument| argument == "--select-message")
            .and_then(|index| arguments.get(index + 1))
            .and_then(|value| value.parse().ok());
        let mut app = Self {
            config_path: AppConfig::path(),
            worker: WorkerHandle::spawn(cc.egui_ctx.clone()),
            config,
            status: Status::Disconnected,
            demo: false,
            error: config_error,
            toast: None,
            view: View::Overview,
            active_name: String::new(),
            active_target: String::new(),
            read_only: false,
            cluster: None,
            topics: Vec::new(),
            topic_filter: String::new(),
            selected_topic: None,
            topic_detail: None,
            fetch_form: FetchForm::default(),
            fetch_result: None,
            selected_message: None,
            live_tail: false,
            tail_inflight: false,
            last_tail_at: None,
            groups: Vec::new(),
            group_filter: String::new(),
            selected_group: None,
            group_lag: None,
            health: None,
            show_connection: false,
            connection_form: ConnectionForm::default(),
            connection_error: None,
            passwords: HashMap::new(),
            delete_target: None,
            show_produce: false,
            produce_form: ProduceForm::default(),
            produce_error: None,
            pending: Pending::default(),
            applied_theme: None,
            applied_scale: 1.0,
            screenshot: screenshot_path.map(|path| ScreenshotPlan {
                path,
                started: Instant::now(),
                delay: Duration::from_millis(screenshot_delay),
                requested: false,
            }),
            startup_view,
            startup_topic,
            startup_group,
            startup_select_message,
            auto_select_topic: false,
            auto_select_group: false,
        };
        app.applied_scale = app.config.ui.font_scale.clamp(0.8, 1.6);
        if demo {
            app.start_demo();
        } else if let Some(bootstrap) = bootstrap {
            let mut profile = ClusterProfile::new("Quick connect", bootstrap);
            profile.read_only = read_only;
            app.connect_ephemeral(profile, None);
        }
        app
    }

    /// Connect without persisting a profile. Used by `--bootstrap`.
    fn connect_ephemeral(&mut self, profile: ClusterProfile, password: Option<String>) {
        if let Some(password) = &password {
            self.passwords.insert(profile.id.clone(), password.clone());
        }
        self.status = Status::Connecting;
        self.demo = false;
        self.error = None;
        self.active_name = profile.name.clone();
        self.active_target = profile.display_target();
        self.read_only = profile.read_only;
        self.pending.cluster = true;
        self.worker.send(Command::Connect { profile, password });
    }

    fn start_demo(&mut self) {
        self.status = Status::Connecting;
        self.demo = true;
        self.error = None;
        self.active_name = "Demo cluster".to_string();
        self.active_target = "in-memory sample data".to_string();
        self.read_only = false;
        self.pending = Pending {
            cluster: true,
            topics: true,
            groups: true,
            ..Default::default()
        };
        self.worker.send(Command::StartDemo { read_only: false });
    }

    fn connect(&mut self, profile: ClusterProfile, password: Option<String>) {
        if let Some(password) = &password {
            self.passwords.insert(profile.id.clone(), password.clone());
        }
        self.config.upsert_cluster(profile.clone());
        if let Err(error) = self.config.save() {
            self.set_toast(
                format!("Could not save connection: {error}"),
                Severity::Warning,
            );
        }
        self.status = Status::Connecting;
        self.demo = false;
        self.error = None;
        self.active_name = profile.name.clone();
        self.active_target = profile.display_target();
        self.read_only = profile.read_only;
        self.pending.cluster = true;
        self.worker.send(Command::Connect { profile, password });
    }

    fn connect_saved(&mut self, profile: &ClusterProfile) {
        let password = self.passwords.get(&profile.id).cloned();
        if profile.security_protocol.needs_sasl() && password.is_none() {
            self.open_edit_connection(profile);
            return;
        }
        self.connect(profile.clone(), password);
    }

    fn open_new_connection(&mut self) {
        self.connection_form = ConnectionForm::default();
        self.connection_error = None;
        self.show_connection = true;
    }

    fn open_edit_connection(&mut self, profile: &ClusterProfile) {
        self.connection_form = ConnectionForm::from_profile(
            profile,
            self.passwords.get(&profile.id).map(String::as_str),
        );
        self.connection_error = None;
        self.show_connection = true;
    }

    fn reset_session(&mut self) {
        self.status = Status::Disconnected;
        self.demo = false;
        self.cluster = None;
        self.topics.clear();
        self.selected_topic = None;
        self.topic_detail = None;
        self.fetch_result = None;
        self.selected_message = None;
        self.live_tail = false;
        self.tail_inflight = false;
        self.last_tail_at = None;
        self.groups.clear();
        self.selected_group = None;
        self.group_lag = None;
        self.health = None;
        self.show_produce = false;
        self.produce_error = None;
        self.pending.clear();
        self.view = View::Overview;
        self.active_name.clear();
        self.active_target.clear();
        self.read_only = false;
    }

    fn disconnect(&mut self) {
        self.worker.send(Command::Disconnect);
        self.reset_session();
    }

    fn refresh(&mut self) {
        if self.status != Status::Connected {
            return;
        }
        self.pending.cluster = true;
        self.pending.topics = true;
        self.pending.groups = true;
        self.worker.send(Command::ClusterInfo);
        self.worker.send(Command::Topics);
        self.worker.send(Command::Groups);
    }

    fn select_topic(&mut self, name: String) {
        if self.selected_topic.as_deref() == Some(name.as_str()) {
            return;
        }
        self.selected_topic = Some(name.clone());
        self.topic_detail = None;
        self.fetch_result = None;
        self.selected_message = None;
        self.live_tail = false;
        self.fetch_form = FetchForm {
            limit: self.config.ui.page_size,
            ..Default::default()
        };
        self.pending.detail = true;
        self.worker.send(Command::TopicDetail(name));
    }

    fn fetch_messages(&mut self) {
        let Some(topic) = self.selected_topic.clone() else {
            return;
        };
        match self.fetch_form.build(&topic) {
            Ok(request) => {
                self.pending.fetch = true;
                self.tail_inflight = false;
                self.worker.send(Command::Fetch(request));
            }
            Err(error) => self.set_toast(error, Severity::Warning),
        }
    }

    fn tick_live_tail(&mut self, ctx: &egui::Context) {
        if !self.live_tail || self.status != Status::Connected || self.pending.fetch {
            if self.live_tail {
                ctx.request_repaint_after(Duration::from_millis(250));
            }
            return;
        }
        let Some(topic) = self.selected_topic.clone() else {
            return;
        };
        let due = self
            .last_tail_at
            .is_none_or(|at| at.elapsed() >= TAIL_INTERVAL);
        if !due {
            ctx.request_repaint_after(Duration::from_millis(250));
            return;
        }
        let offset = self
            .fetch_result
            .as_ref()
            .and_then(FetchResult::next_offset)
            .map(OffsetSpec::Offset)
            .unwrap_or(OffsetSpec::End);
        let request = FetchRequest {
            topic,
            partition: self.fetch_form.partition,
            offset,
            limit: 200,
            timeout_ms: 1_500,
            filter: {
                let filter = self.fetch_form.filter.trim();
                (!filter.is_empty()).then(|| filter.to_string())
            },
        };
        self.tail_inflight = true;
        self.pending.fetch = true;
        self.last_tail_at = Some(Instant::now());
        self.worker.send(Command::Fetch(request));
        ctx.request_repaint_after(Duration::from_millis(500));
    }

    fn drain_events(&mut self) {
        while let Some(event) = self.worker.try_recv() {
            match event {
                Event::Connected { demo } => {
                    self.status = Status::Connected;
                    self.demo = demo;
                    self.error = None;
                    self.pending = Pending {
                        cluster: true,
                        topics: true,
                        groups: true,
                        ..Default::default()
                    };
                    self.worker.send(Command::ClusterInfo);
                    self.worker.send(Command::Topics);
                    self.worker.send(Command::Groups);
                    let mut health_requested = false;
                    if let Some(view) = self.startup_view.take() {
                        self.view = view;
                        match view {
                            View::Topics => self.auto_select_topic = true,
                            View::Groups => self.auto_select_group = true,
                            View::Health => {
                                self.run_health();
                                health_requested = true;
                            }
                            _ => {}
                        }
                    }
                    // Demo mode loads instantly, so show a populated health
                    // panel instead of an empty overview.
                    if demo && !health_requested && self.health.is_none() {
                        self.run_health();
                    }
                    self.set_toast(
                        if demo {
                            "Demo cluster ready".to_string()
                        } else {
                            format!("Connected to {}", self.active_name)
                        },
                        Severity::Info,
                    );
                }
                Event::Disconnected => self.reset_session(),
                Event::ClusterInfo(info) => {
                    self.cluster = Some(info);
                    self.pending.cluster = false;
                }
                Event::Topics(topics) => {
                    self.topics = topics;
                    self.pending.topics = false;
                    if let Some(selected) = &self.selected_topic
                        && !self.topics.iter().any(|topic| &topic.name == selected)
                    {
                        self.selected_topic = None;
                        self.topic_detail = None;
                        self.fetch_result = None;
                        self.selected_message = None;
                    }
                    if self.auto_select_topic {
                        self.auto_select_topic = false;
                        let preferred = self.startup_topic.take();
                        let target = preferred
                            .filter(|name| self.topics.iter().any(|topic| &topic.name == name))
                            .or_else(|| {
                                self.topics
                                    .iter()
                                    .find(|topic| !topic.internal)
                                    .map(|topic| topic.name.clone())
                            });
                        if let Some(name) = target {
                            self.select_topic(name);
                        }
                    }
                }
                Event::TopicDetail(detail) => {
                    self.pending.detail = false;
                    if self.selected_topic.as_deref() == Some(detail.info.name.as_str()) {
                        if self.fetch_form.partition >= detail.info.partitions.len() as i32 {
                            self.fetch_form.partition = 0;
                        }
                        self.topic_detail = Some(detail);
                        if self.fetch_result.is_none() && !self.pending.fetch {
                            self.fetch_messages();
                        }
                    }
                }
                Event::Fetched(result) => {
                    let was_tail = self.tail_inflight;
                    self.tail_inflight = false;
                    self.pending.fetch = false;
                    self.last_tail_at = Some(Instant::now());
                    if was_tail {
                        self.merge_tail(result);
                    } else {
                        let count = result.messages.len();
                        self.fetch_result = Some(result);
                        self.selected_message = self
                            .startup_select_message
                            .take()
                            .filter(|index| *index < count);
                    }
                }
                Event::Groups(groups) => {
                    self.groups = groups;
                    self.pending.groups = false;
                    if let Some(selected) = &self.selected_group
                        && !self.groups.iter().any(|group| &group.name == selected)
                    {
                        self.selected_group = None;
                        self.group_lag = None;
                    }
                    if self.auto_select_group {
                        self.auto_select_group = false;
                        let preferred = self.startup_group.take();
                        let target = preferred
                            .filter(|name| self.groups.iter().any(|group| &group.name == name))
                            .or_else(|| self.groups.first().map(|group| group.name.clone()));
                        if let Some(group) = target {
                            self.selected_group = Some(group.clone());
                            self.group_lag = None;
                            self.pending.lag = true;
                            self.worker.send(Command::GroupLag(group));
                        }
                    }
                }
                Event::GroupLag(lag) => {
                    self.pending.lag = false;
                    if self.selected_group.as_deref() == Some(lag.group.as_str()) {
                        self.group_lag = Some(lag);
                    }
                }
                Event::Produced(result) => {
                    self.pending.produce = false;
                    self.produce_error = None;
                    self.show_produce = false;
                    self.produce_form.confirmed = false;
                    self.set_toast(
                        format!(
                            "Produced to partition {} at offset {}",
                            result.partition, result.offset
                        ),
                        Severity::Info,
                    );
                    if self.fetch_result.is_some() && !self.live_tail {
                        self.fetch_messages();
                    }
                }
                Event::Health(report) => {
                    self.health = Some(report);
                    self.pending.health = false;
                }
                Event::Error { operation, message } => {
                    self.pending.clear();
                    self.tail_inflight = false;
                    let text = format!("{operation}: {message}");
                    if operation == "connect" {
                        self.status = Status::Disconnected;
                        self.show_connection = true;
                        self.demo = false;
                    }
                    if operation == "produce message" {
                        self.produce_error = Some(message.clone());
                    }
                    self.error = Some(text.clone());
                    self.set_toast(text, Severity::Critical);
                }
            }
        }
    }

    fn merge_tail(&mut self, result: FetchResult) {
        let max = self.config.ui.max_live_messages.max(100);
        let Some(existing) = self.fetch_result.as_mut() else {
            self.fetch_result = Some(result);
            return;
        };
        if existing.topic != result.topic || existing.partition != result.partition {
            self.fetch_result = Some(result);
            return;
        }
        existing.messages.extend(result.messages);
        existing.messages.sort_by(|a, b| {
            a.partition
                .cmp(&b.partition)
                .then_with(|| a.offset.cmp(&b.offset))
        });
        existing
            .messages
            .dedup_by(|a, b| a.partition == b.partition && a.offset == b.offset);
        if existing.messages.len() > max {
            let drain = existing.messages.len() - max;
            existing.messages.drain(0..drain);
        }
        existing.last_offset = result.last_offset;
        existing.has_more = result.has_more;
        existing.high_watermark = result.high_watermark;
        existing.low_watermark = result.low_watermark;
        existing.scanned += result.scanned;
        existing.elapsed_ms = result.elapsed_ms;
        if let Some(selected) = self.selected_message
            && selected >= existing.messages.len()
        {
            self.selected_message = None;
        }
    }

    fn set_toast(&mut self, text: impl Into<String>, severity: Severity) {
        self.toast = Some(Toast {
            text: text.into(),
            severity,
            at: Instant::now(),
        });
    }

    fn selected_message(&self) -> Option<&KafkaMessage> {
        let index = self.selected_message?;
        self.fetch_result.as_ref()?.messages.get(index)
    }

    fn export_messages(&mut self) {
        let Some(result) = &self.fetch_result else {
            return;
        };
        if result.messages.is_empty() {
            self.set_toast("Nothing to export", Severity::Warning);
            return;
        }
        let default_name = format!(
            "{}-p{}-{}.jsonl",
            result.topic,
            result.partition,
            chrono::Utc::now().format("%Y%m%d-%H%M%S")
        );
        let Some(path) = rfd::FileDialog::new()
            .add_filter("JSON Lines", &["jsonl", "ndjson"])
            .set_file_name(default_name)
            .save_file()
        else {
            return;
        };
        let mut output = String::new();
        for message in &result.messages {
            match serde_json::to_string(message) {
                Ok(line) => {
                    output.push_str(&line);
                    output.push('\n');
                }
                Err(error) => {
                    self.set_toast(format!("Export failed: {error}"), Severity::Critical);
                    return;
                }
            }
        }
        match std::fs::write(&path, output) {
            Ok(()) => self.set_toast(
                format!("Exported {} messages", result.messages.len()),
                Severity::Info,
            ),
            Err(error) => self.set_toast(format!("Export failed: {error}"), Severity::Critical),
        }
    }

    fn run_health(&mut self) {
        if self.status != Status::Connected {
            return;
        }
        self.pending.health = true;
        self.worker.send(Command::Health);
    }

    fn open_produce(&mut self) {
        self.produce_form = ProduceForm {
            topic: self.selected_topic.clone().unwrap_or_default(),
            ..Default::default()
        };
        self.produce_error = None;
        self.show_produce = true;
    }

    fn send_produce(&mut self) {
        match self.produce_form.build() {
            Ok(request) => {
                self.pending.produce = true;
                self.produce_error = None;
                self.worker.send(Command::Produce(request));
            }
            Err(error) => self.produce_error = Some(error),
        }
    }

    fn save_config(&mut self) {
        match self.config.save() {
            Ok(()) => self.set_toast("Settings saved", Severity::Info),
            Err(error) => self.set_toast(
                format!("Could not save settings: {error}"),
                Severity::Critical,
            ),
        }
    }

    fn render(&mut self, ctx: &egui::Context) {
        if self.status == Status::Connected {
            self.render_connected(ctx);
        } else {
            self.render_welcome(ctx);
        }
        self.render_connection_dialog(ctx);
        self.render_produce_dialog(ctx);
        self.render_delete_dialog(ctx);
        self.render_error_banner(ctx);
        self.render_toast(ctx);
    }

    fn render_connected(&mut self, ctx: &egui::Context) {
        self.render_top_bar(ctx);
        self.render_sidebar(ctx);
        egui::CentralPanel::default().show(ctx, |ui| match self.view {
            View::Overview => self.render_overview(ui),
            View::Topics => self.render_topics(ui),
            View::Groups => self.render_groups(ui),
            View::Health => self.render_health(ui),
            View::Settings => self.render_settings(ui),
        });
    }

    fn render_welcome(&mut self, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            egui::ScrollArea::vertical().show(ui, |ui| {
                ui.add_space(34.0);
                ui.vertical_centered(|ui| {
                    let (rect, _) = ui.allocate_exact_size(Vec2::splat(64.0), egui::Sense::hover());
                    ui.painter()
                        .circle_filled(rect.center(), 30.0, theme::ACCENT);
                    ui.painter().text(
                        rect.center(),
                        Align2::CENTER_CENTER,
                        "K",
                        FontId::proportional(34.0),
                        Color32::from_rgb(0x0b, 0x0e, 0x13),
                    );
                    ui.add_space(12.0);
                    ui.label(RichText::new("Kafkascope").size(30.0).strong());
                    ui.label(
                        RichText::new(
                            "A fast, native Kafka workbench. No JVM. No browser. One binary.",
                        )
                        .color(theme::MUTED),
                    );
                    ui.add_space(16.0);
                    ui.horizontal(|ui| {
                        let demo = ui.add(
                            egui::Button::new(RichText::new("Try demo cluster").strong())
                                .fill(theme::ACCENT)
                                .min_size(Vec2::new(170.0, 34.0)),
                        );
                        if demo.clicked() {
                            self.start_demo();
                        }
                        if ui
                            .add(
                                egui::Button::new("New connection")
                                    .min_size(Vec2::new(150.0, 34.0)),
                            )
                            .clicked()
                        {
                            self.open_new_connection();
                        }
                    });
                    if self.status == Status::Connecting {
                        ui.add_space(10.0);
                        ui.horizontal(|ui| {
                            ui.add(egui::Spinner::new().size(14.0));
                            ui.label(RichText::new("Connecting…").color(theme::MUTED));
                        });
                    }
                });

                ui.add_space(28.0);
                ui.horizontal(|ui| {
                    ui.heading("Saved clusters");
                    ui.label(
                        RichText::new(format!("{}", self.config.clusters.len()))
                            .color(theme::MUTED),
                    );
                });
                ui.add_space(6.0);

                if self.config.clusters.is_empty() {
                    egui::Frame::default()
                        .fill(ui.visuals().faint_bg_color)
                        .corner_radius(egui::CornerRadius::same(10))
                        .inner_margin(egui::Margin::same(16))
                        .show(ui, |ui| {
                            ui.label(
                                RichText::new(
                                    "No connections yet. Try the demo cluster, or add your broker.",
                                )
                                .color(theme::MUTED),
                            );
                        });
                } else {
                    let clusters = self.config.clusters.clone();
                    for profile in clusters {
                        self.render_cluster_card(ui, &profile);
                        ui.add_space(6.0);
                    }
                }

                ui.add_space(24.0);
                ui.separator();
                ui.add_space(8.0);
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(format!("Kafkascope v{}", kafkascope_core::VERSION))
                            .small()
                            .color(theme::MUTED),
                    );
                    ui.separator();
                    ui.label(
                        RichText::new("Rust · egui · rdkafka")
                            .small()
                            .color(theme::MUTED),
                    );
                });
                ui.add_space(24.0);
            });
        });
    }

    fn render_cluster_card(&mut self, ui: &mut egui::Ui, profile: &ClusterProfile) {
        egui::Frame::default()
            .fill(ui.visuals().faint_bg_color)
            .stroke(Stroke::new(
                1.0_f32,
                ui.visuals().widgets.noninteractive.bg_stroke.color,
            ))
            .corner_radius(egui::CornerRadius::same(10))
            .inner_margin(egui::Margin::symmetric(14, 12))
            .show(ui, |ui| {
                ui.horizontal(|ui| {
                    ui.vertical(|ui| {
                        ui.horizontal(|ui| {
                            ui.strong(&profile.name);
                            if profile.security_protocol != SecurityProtocol::Plaintext {
                                badge(ui, profile.security_protocol.label(), theme::ACCENT);
                            }
                            if profile.read_only {
                                badge(ui, "READ ONLY", theme::WARNING);
                            }
                        });
                        ui.label(
                            RichText::new(profile.display_target())
                                .small()
                                .color(theme::MUTED),
                        );
                    });
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.small_button("Delete").clicked() {
                            self.delete_target = Some(profile.id.clone());
                        }
                        if ui.small_button("Edit").clicked() {
                            self.open_edit_connection(profile);
                        }
                        if ui
                            .add(
                                egui::Button::new("Connect")
                                    .fill(theme::ACCENT)
                                    .min_size(Vec2::new(82.0, 28.0)),
                            )
                            .clicked()
                        {
                            self.connect_saved(profile);
                        }
                    });
                });
            });
    }

    fn render_top_bar(&mut self, ctx: &egui::Context) {
        egui::TopBottomPanel::top("top_bar")
            .exact_height(54.0)
            .frame(
                egui::Frame::default()
                    .fill(ctx.style().visuals.panel_fill)
                    .inner_margin(egui::Margin::symmetric(14, 8)),
            )
            .show(ctx, |ui| {
                ui.horizontal(|ui| {
                    ui.label(RichText::new("Kafkascope").strong().size(16.0));
                    ui.separator();
                    ui.label(RichText::new(&self.active_name).strong());
                    ui.label(
                        RichText::new(&self.active_target)
                            .small()
                            .color(theme::MUTED),
                    );
                    if self.demo {
                        badge(ui, "DEMO", theme::ACCENT);
                    }
                    if self.read_only {
                        badge(ui, "READ ONLY", theme::WARNING);
                    }
                    if self.pending.any() {
                        ui.add(egui::Spinner::new().size(14.0));
                    }
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.button("Disconnect").clicked() {
                            self.disconnect();
                        }
                        if ui
                            .add_enabled(!self.read_only, egui::Button::new("Produce"))
                            .clicked()
                        {
                            self.open_produce();
                        }
                        if ui.button("Refresh").clicked() {
                            self.refresh();
                        }
                        if ui.button("Health").clicked() {
                            self.view = View::Health;
                            if self.health.is_none() {
                                self.run_health();
                            }
                        }
                    });
                });
            });
    }

    fn render_sidebar(&mut self, ctx: &egui::Context) {
        egui::SidePanel::left("sidebar")
            .resizable(false)
            .exact_width(212.0)
            .frame(
                egui::Frame::default()
                    .fill(ctx.style().visuals.panel_fill)
                    .inner_margin(egui::Margin::symmetric(10, 12)),
            )
            .show(ctx, |ui| {
                ui.add_space(4.0);
                let item = |ui: &mut egui::Ui, selected: bool, label: String| {
                    ui.add_sized(
                        [ui.available_width(), 32.0],
                        egui::Button::selectable(selected, RichText::new(label).size(14.0)),
                    )
                };
                if item(ui, self.view == View::Overview, "Overview".into()).clicked() {
                    self.view = View::Overview;
                }
                if item(
                    ui,
                    self.view == View::Topics,
                    format!("Topics   {}", self.topics.len()),
                )
                .clicked()
                {
                    self.view = View::Topics;
                }
                if item(
                    ui,
                    self.view == View::Groups,
                    format!("Consumer groups   {}", self.groups.len()),
                )
                .clicked()
                {
                    self.view = View::Groups;
                }
                if item(ui, self.view == View::Health, "Health".into()).clicked() {
                    self.view = View::Health;
                }
                ui.add_space(10.0);
                ui.separator();
                ui.add_space(6.0);
                if item(ui, self.view == View::Settings, "Settings".into()).clicked() {
                    self.view = View::Settings;
                }

                ui.with_layout(egui::Layout::bottom_up(egui::Align::LEFT), |ui| {
                    ui.label(
                        RichText::new(format!("v{}", kafkascope_core::VERSION))
                            .small()
                            .color(theme::MUTED),
                    );
                    ui.label(
                        RichText::new(if self.demo { "demo" } else { "live cluster" })
                            .small()
                            .color(theme::MUTED),
                    );
                });
            });
    }

    fn render_overview(&mut self, ui: &mut egui::Ui) {
        ui.add_space(4.0);
        ui.heading("Overview");
        ui.label(
            RichText::new(&self.active_target)
                .small()
                .color(theme::MUTED),
        );
        ui.add_space(12.0);

        let brokers = self
            .cluster
            .as_ref()
            .map_or(0, |cluster| cluster.brokers.len());
        let partitions = self
            .cluster
            .as_ref()
            .map_or(0, |cluster| cluster.partition_count);
        let findings = self
            .health
            .as_ref()
            .map_or(0, |health| health.findings.len());
        let (findings_value, findings_hint, findings_color) = match &self.health {
            Some(health) => (
                findings.to_string(),
                health.worst_severity().map(Severity::label).unwrap_or("ok"),
                health
                    .worst_severity()
                    .map(theme::severity_color)
                    .unwrap_or(theme::SUCCESS),
            ),
            None => ("—".to_string(), "not checked", theme::MUTED),
        };

        ui.horizontal_wrapped(|ui| {
            stat_card(
                ui,
                "Brokers",
                brokers.to_string(),
                "metadata",
                theme::ACCENT,
            );
            stat_card(
                ui,
                "Topics",
                self.topics.len().to_string(),
                "non-internal included",
                theme::ACCENT,
            );
            stat_card(
                ui,
                "Partitions",
                partitions.to_string(),
                "cluster total",
                theme::ACCENT,
            );
            stat_card(
                ui,
                "Groups",
                self.groups.len().to_string(),
                "consumer groups",
                theme::ACCENT,
            );
            stat_card(
                ui,
                "Findings",
                findings_value,
                findings_hint,
                findings_color,
            );
        });
        ui.add_space(16.0);

        ui.horizontal(|ui| {
            ui.heading("Brokers");
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                if ui.button("Run health check").clicked() {
                    self.run_health();
                }
            });
        });
        ui.add_space(4.0);
        if let Some(cluster) = &self.cluster {
            if cluster.brokers.is_empty() {
                ui.label(RichText::new("No brokers reported").color(theme::MUTED));
            } else {
                TableBuilder::new(ui)
                    .striped(true)
                    .column(Column::initial(70.0))
                    .column(Column::remainder())
                    .column(Column::initial(110.0))
                    .header(20.0, |mut header| {
                        header.col(|ui| {
                            ui.strong("ID");
                        });
                        header.col(|ui| {
                            ui.strong("Host");
                        });
                        header.col(|ui| {
                            ui.strong("Port");
                        });
                    })
                    .body(|body| {
                        body.rows(22.0, cluster.brokers.len(), |mut row| {
                            let broker = &cluster.brokers[row.index()];
                            row.col(|ui| {
                                ui.monospace(broker.id.to_string());
                            });
                            row.col(|ui| {
                                ui.label(&broker.host);
                            });
                            row.col(|ui| {
                                ui.monospace(broker.port.to_string());
                            });
                        });
                    });
            }
        }
        ui.add_space(16.0);

        ui.horizontal(|ui| {
            ui.heading("Quick actions");
            if ui.button("Produce message").clicked() {
                self.open_produce();
            }
            if ui.button("Inspect consumer groups").clicked() {
                self.view = View::Groups;
            }
            if ui.button("Browse topics").clicked() {
                self.view = View::Topics;
            }
        });

        if let Some(health) = &self.health {
            ui.add_space(14.0);
            ui.heading("Latest health check");
            ui.label(
                RichText::new(format!(
                    "{} topics · {} groups · {} ms",
                    health.checked_topics, health.checked_groups, health.elapsed_ms
                ))
                .small()
                .color(theme::MUTED),
            );
            ui.add_space(4.0);
            for finding in health.findings.iter().take(5) {
                render_finding(ui, finding);
            }
        }
    }

    fn render_topics(&mut self, ui: &mut egui::Ui) {
        ui.add_space(4.0);
        ui.horizontal(|ui| {
            ui.heading("Topics");
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                if ui.button("Refresh").clicked() {
                    self.pending.topics = true;
                    self.worker.send(Command::Topics);
                }
            });
        });
        ui.add_space(6.0);

        let available_height = ui.available_height();
        egui::SidePanel::left("topic_list")
            .resizable(true)
            .default_width(250.0)
            .min_width(190.0)
            .frame(egui::Frame::default().inner_margin(egui::Margin::symmetric(0, 4)))
            .show_inside(ui, |ui| {
                ui.add(
                    egui::TextEdit::singleline(&mut self.topic_filter)
                        .hint_text("Filter topics")
                        .desired_width(f32::INFINITY),
                );
                ui.add_space(4.0);
                let filter = self.topic_filter.to_lowercase();
                let mut clicked = None;
                egui::ScrollArea::vertical()
                    .max_height((available_height - 60.0).max(120.0))
                    .show(ui, |ui| {
                        for topic in &self.topics {
                            if !filter.is_empty() && !topic.name.to_lowercase().contains(&filter) {
                                continue;
                            }
                            let selected = self.selected_topic.as_deref() == Some(&topic.name);
                            let label = format!("{}  ·  {}p", topic.name, topic.partitions.len());
                            let response = ui.add_sized(
                                [ui.available_width(), 26.0],
                                egui::Button::selectable(selected, RichText::new(label).size(13.0)),
                            );
                            if response.clicked() {
                                clicked = Some(topic.name.clone());
                            }
                            if topic.internal {
                                response.on_hover_text("Internal topic");
                            }
                        }
                        if self.topics.is_empty() && !self.pending.topics {
                            ui.label(RichText::new("No topics").color(theme::MUTED));
                        }
                    });
                if let Some(name) = clicked {
                    self.select_topic(name);
                }
            });

        egui::CentralPanel::default()
            .frame(egui::Frame::default().inner_margin(egui::Margin::symmetric(12, 6)))
            .show_inside(ui, |ui| {
                if self.pending.detail {
                    ui.add_space(40.0);
                    ui.vertical_centered(|ui| {
                        ui.add(egui::Spinner::new());
                        ui.label(RichText::new("Loading topic…").color(theme::MUTED));
                    });
                    return;
                }
                let Some(detail) = self.topic_detail.clone() else {
                    ui.add_space(40.0);
                    ui.vertical_centered(|ui| {
                        ui.label(
                            RichText::new("Select a topic to browse partitions and messages")
                                .color(theme::MUTED),
                        );
                    });
                    return;
                };
                self.render_topic_detail(ui, &detail);
            });
    }

    fn render_topic_detail(&mut self, ui: &mut egui::Ui, detail: &TopicDetail) {
        let info = &detail.info;
        ui.add_space(3.0);
        ui.horizontal(|ui| {
            ui.heading(&info.name);
            badge(
                ui,
                &format!("{} partitions", info.partitions.len()),
                theme::ACCENT,
            );
            badge(ui, &format!("RF {}", info.replication_factor), theme::MUTED);
            if let Some(total) = info.total_messages() {
                badge(
                    ui,
                    &format!("{} messages", decode::human_count(total)),
                    theme::ACCENT,
                );
            }
            if info.internal {
                badge(ui, "internal", theme::WARNING);
            }
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                if ui.button("Refresh topic").clicked()
                    && let Some(topic) = &self.selected_topic
                {
                    self.pending.detail = true;
                    self.worker.send(Command::TopicDetail(topic.clone()));
                }
            });
        });
        ui.add_space(6.0);

        let mut clicked_partition = None;
        let max_partition_rows = info.partitions.len().min(8);
        TableBuilder::new(ui)
            .id_salt("partitions")
            .striped(true)
            .sense(egui::Sense::click())
            .column(Column::initial(50.0))
            .column(Column::initial(60.0))
            .column(Column::initial(130.0))
            .column(Column::initial(130.0))
            .column(Column::initial(90.0))
            .column(Column::initial(90.0))
            .column(Column::remainder())
            .header(20.0, |mut header| {
                for label in ["P", "Leader", "Replicas", "ISR", "Low", "High", "Messages"] {
                    header.col(|ui| {
                        ui.strong(label);
                    });
                }
            })
            .body(|body| {
                body.rows(20.0, max_partition_rows, |mut row| {
                    let partition = &info.partitions[row.index()];
                    row.set_selected(self.fetch_form.partition == partition.id);
                    row.col(|ui| {
                        ui.monospace(partition.id.to_string());
                    });
                    row.col(|ui| {
                        ui.monospace(
                            partition
                                .leader
                                .map(|leader| leader.to_string())
                                .unwrap_or_else(|| "—".into()),
                        );
                    });
                    row.col(|ui| {
                        ui.monospace(join_ids(&partition.replicas));
                    });
                    row.col(|ui| {
                        let color = if partition.is_under_replicated() {
                            theme::WARNING
                        } else {
                            theme::MUTED
                        };
                        ui.label(
                            RichText::new(join_ids(&partition.isr))
                                .monospace()
                                .color(color),
                        );
                    });
                    row.col(|ui| {
                        ui.monospace(
                            partition
                                .low_watermark
                                .map(|value| value.to_string())
                                .unwrap_or_else(|| "—".into()),
                        );
                    });
                    row.col(|ui| {
                        ui.monospace(
                            partition
                                .high_watermark
                                .map(|value| value.to_string())
                                .unwrap_or_else(|| "—".into()),
                        );
                    });
                    row.col(|ui| {
                        ui.monospace(
                            partition
                                .message_count()
                                .map(decode::human_count)
                                .unwrap_or_else(|| "—".into()),
                        );
                    });
                    if row.response().clicked() {
                        clicked_partition = Some(partition.id);
                    }
                });
            });
        if info.partitions.len() > max_partition_rows {
            ui.label(
                RichText::new(format!(
                    "Showing {max_partition_rows} of {} partitions",
                    info.partitions.len()
                ))
                .small()
                .color(theme::MUTED),
            );
        }
        if let Some(partition) = clicked_partition {
            self.fetch_form.partition = partition;
        }
        ui.add_space(8.0);
        ui.separator();
        ui.add_space(8.0);

        self.render_message_browser(ui, info);
    }

    fn render_message_browser(&mut self, ui: &mut egui::Ui, info: &TopicInfo) {
        ui.horizontal_wrapped(|ui| {
            ui.label(RichText::new("Partition").color(theme::MUTED));
            egui::ComboBox::from_id_salt("fetch_partition")
                .selected_text(self.fetch_form.partition.to_string())
                .width(70.0)
                .show_ui(ui, |ui| {
                    for partition in &info.partitions {
                        ui.selectable_value(
                            &mut self.fetch_form.partition,
                            partition.id,
                            partition.id.to_string(),
                        );
                    }
                });
            ui.separator();
            ui.label(RichText::new("Start").color(theme::MUTED));
            egui::ComboBox::from_id_salt("fetch_start")
                .selected_text(self.fetch_form.start.label())
                .width(120.0)
                .show_ui(ui, |ui| {
                    for mode in StartMode::ALL {
                        ui.selectable_value(&mut self.fetch_form.start, mode, mode.label());
                    }
                });
            match self.fetch_form.start {
                StartMode::Offset => {
                    ui.add(
                        egui::TextEdit::singleline(&mut self.fetch_form.offset)
                            .desired_width(90.0)
                            .hint_text("offset"),
                    );
                }
                StartMode::Timestamp => {
                    ui.add(
                        egui::TextEdit::singleline(&mut self.fetch_form.timestamp)
                            .desired_width(190.0)
                            .hint_text("RFC3339 or YYYY-MM-DD HH:MM:SS"),
                    );
                }
                _ => {}
            }
            ui.label(RichText::new("Limit").color(theme::MUTED));
            ui.add(
                egui::DragValue::new(&mut self.fetch_form.limit)
                    .range(1..=10_000)
                    .speed(10.0),
            );
            ui.separator();
            ui.add(
                egui::TextEdit::singleline(&mut self.fetch_form.filter)
                    .desired_width(190.0)
                    .hint_text("filter (substring or re:regex)"),
            );
            if ui.button("Fetch").clicked() {
                self.fetch_messages();
            }
            ui.toggle_value(&mut self.live_tail, "Live tail");
            if ui.button("Export").clicked() {
                self.export_messages();
            }
        });
        if self.live_tail {
            ui.label(
                RichText::new("Live tail polls the selected partition every 2 seconds")
                    .small()
                    .color(theme::MUTED),
            );
        }

        if let Some(result) = &self.fetch_result {
            ui.add_space(2.0);
            ui.horizontal(|ui| {
                ui.label(
                    RichText::new(format!(
                        "{} messages · scanned {} · {} · high {}",
                        result.messages.len(),
                        result.scanned,
                        decode::format_elapsed_ms(result.elapsed_ms),
                        result
                            .high_watermark
                            .map(decode::human_count)
                            .unwrap_or_else(|| "—".into())
                    ))
                    .small()
                    .color(theme::MUTED),
                );
                if result.has_more {
                    badge(ui, "more available", theme::WARNING);
                }
            });
        }
        ui.add_space(4.0);

        let message_count = self.fetch_result.as_ref().map_or(0, |r| r.messages.len());
        if self.pending.fetch && message_count == 0 {
            ui.add_space(24.0);
            ui.vertical_centered(|ui| {
                ui.add(egui::Spinner::new());
                ui.label(RichText::new("Fetching messages…").color(theme::MUTED));
            });
            return;
        }
        if message_count == 0 {
            ui.add_space(24.0);
            ui.vertical_centered(|ui| {
                ui.label(RichText::new("No messages matched").color(theme::MUTED));
                ui.label(
                    RichText::new("Try another offset, a larger limit, or clear the filter")
                        .small()
                        .color(theme::MUTED),
                );
            });
            return;
        }

        let selected = self.selected_message;
        let timestamp_local = self.config.ui.timestamp_local;
        let mut clicked = None;
        if let Some(result) = &self.fetch_result {
            TableBuilder::new(ui)
                .id_salt("messages")
                .striped(true)
                .resizable(true)
                .sense(egui::Sense::click())
                .column(Column::initial(80.0))
                .column(Column::initial(200.0))
                .column(Column::initial(180.0))
                .column(Column::remainder())
                .header(20.0, |mut header| {
                    for label in ["Offset", "Timestamp", "Key", "Value"] {
                        header.col(|ui| {
                            ui.strong(label);
                        });
                    }
                })
                .body(|body| {
                    body.rows(21.0, result.messages.len(), |mut row| {
                        let index = row.index();
                        let message = &result.messages[index];
                        row.set_selected(selected == Some(index));
                        row.col(|ui| {
                            ui.monospace(message.offset.to_string());
                        });
                        row.col(|ui| {
                            ui.add(
                                egui::Label::new(
                                    RichText::new(message.timestamp_display(timestamp_local))
                                        .small()
                                        .monospace(),
                                )
                                .truncate(),
                            );
                        });
                        row.col(|ui| {
                            ui.add(
                                egui::Label::new(
                                    RichText::new(decode::preview(message.key.as_deref(), 40))
                                        .monospace()
                                        .small(),
                                )
                                .truncate(),
                            );
                        });
                        row.col(|ui| {
                            ui.add(
                                egui::Label::new(
                                    RichText::new(decode::preview(message.value.as_deref(), 180))
                                        .monospace()
                                        .small(),
                                )
                                .truncate(),
                            );
                        });
                        if row.response().clicked() {
                            clicked = Some(index);
                        }
                    });
                });
        }
        if let Some(index) = clicked {
            self.selected_message = Some(index);
        }
        if self.selected_message.is_some() {
            self.render_message_window(ui.ctx());
        }
    }

    fn render_message_window(&mut self, ctx: &egui::Context) {
        let Some(message) = self.selected_message().cloned() else {
            return;
        };
        let pretty_json = self.config.ui.pretty_json;
        let timestamp_local = self.config.ui.timestamp_local;
        let mut open = true;

        egui::Window::new(format!(
            "Message · {} / p{} / offset {}",
            message.topic, message.partition, message.offset
        ))
        .id(egui::Id::new("message_window"))
        .open(&mut open)
        .collapsible(false)
        .resizable(false)
        .fixed_size([720.0, 460.0])
        .anchor(Align2::RIGHT_BOTTOM, [-24.0, -24.0])
        .show(ctx, |ui| {
            let mut value = decode::render_value(message.value.as_deref(), pretty_json);
            egui::ScrollArea::vertical()
                .id_salt("detail_scroll")
                .show(ui, |ui| {
                    ui.horizontal_top(|ui| {
                        ui.vertical(|ui| {
                            ui.set_max_width(330.0);
                            egui::Grid::new("message_meta")
                                .num_columns(2)
                                .spacing([12.0, 4.0])
                                .show(ui, |ui| {
                                    meta_row(ui, "Topic", &message.topic);
                                    ui.end_row();
                                    meta_row(ui, "Partition", &message.partition.to_string());
                                    ui.end_row();
                                    meta_row(ui, "Offset", &message.offset.to_string());
                                    ui.end_row();
                                    meta_row(
                                        ui,
                                        "Timestamp",
                                        &message.timestamp_display(timestamp_local),
                                    );
                                    ui.end_row();
                                    meta_row(
                                        ui,
                                        "Key size",
                                        &message
                                            .key
                                            .as_ref()
                                            .map(|key| decode::human_bytes(key.len() as u64))
                                            .unwrap_or_else(|| "—".into()),
                                    );
                                    ui.end_row();
                                    meta_row(
                                        ui,
                                        "Value size",
                                        &message
                                            .value
                                            .as_ref()
                                            .map(|value| decode::human_bytes(value.len() as u64))
                                            .unwrap_or_else(|| "—".into()),
                                    );
                                    ui.end_row();
                                });

                            if let Some(key) = &message.key {
                                ui.add_space(8.0);
                                let mut key_text = decode::render_value(Some(key), pretty_json);
                                ui.horizontal(|ui| {
                                    ui.strong("Key");
                                    if ui.small_button("Copy").clicked() {
                                        ui.ctx().copy_text(key_text.clone());
                                    }
                                });
                                ui.add(
                                    egui::TextEdit::multiline(&mut key_text)
                                        .code_editor()
                                        .desired_width(f32::INFINITY)
                                        .desired_rows(2)
                                        .interactive(false),
                                );
                            }

                            if !message.headers.is_empty() {
                                ui.add_space(8.0);
                                ui.strong("Headers");
                                egui::Grid::new("message_headers")
                                    .num_columns(2)
                                    .spacing([12.0, 3.0])
                                    .show(ui, |ui| {
                                        for header in &message.headers {
                                            ui.label(
                                                RichText::new(&header.key).monospace().small(),
                                            );
                                            ui.add(
                                                egui::Label::new(
                                                    RichText::new(decode::preview(
                                                        Some(&header.value),
                                                        80,
                                                    ))
                                                    .monospace()
                                                    .small(),
                                                )
                                                .truncate(),
                                            );
                                            ui.end_row();
                                        }
                                    });
                            }
                        });
                        ui.separator();
                        ui.vertical(|ui| {
                            ui.horizontal(|ui| {
                                ui.strong("Value");
                                if ui.small_button("Copy").clicked() {
                                    ui.ctx().copy_text(value.clone());
                                }
                            });
                            ui.add(
                                egui::TextEdit::multiline(&mut value)
                                    .code_editor()
                                    .desired_width(f32::INFINITY)
                                    .desired_rows(8)
                                    .interactive(false),
                            );
                        });
                    });
                });
        });
        if !open {
            self.selected_message = None;
        }
    }

    fn render_groups(&mut self, ui: &mut egui::Ui) {
        ui.add_space(4.0);
        ui.horizontal(|ui| {
            ui.heading("Consumer groups");
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                if ui.button("Refresh").clicked() {
                    self.pending.groups = true;
                    self.worker.send(Command::Groups);
                }
            });
        });
        ui.add_space(6.0);
        ui.add(
            egui::TextEdit::singleline(&mut self.group_filter)
                .hint_text("Filter groups")
                .desired_width(260.0),
        );
        ui.add_space(4.0);

        let filter = self.group_filter.to_lowercase();
        let groups: Vec<&ConsumerGroupSummary> = self
            .groups
            .iter()
            .filter(|group| filter.is_empty() || group.name.to_lowercase().contains(&filter))
            .collect();
        let mut clicked = None;
        TableBuilder::new(ui)
            .id_salt("groups")
            .striped(true)
            .sense(egui::Sense::click())
            .column(Column::initial(260.0))
            .column(Column::initial(90.0))
            .column(Column::initial(150.0))
            .column(Column::initial(80.0))
            .column(Column::remainder())
            .header(20.0, |mut header| {
                for label in ["Group", "State", "Protocol", "Members", ""] {
                    header.col(|ui| {
                        ui.strong(label);
                    });
                }
            })
            .body(|body| {
                body.rows(22.0, groups.len(), |mut row| {
                    let group = groups[row.index()];
                    row.set_selected(self.selected_group.as_deref() == Some(group.name.as_str()));
                    row.col(|ui| {
                        ui.label(RichText::new(&group.name).monospace());
                    });
                    row.col(|ui| {
                        ui.label(
                            RichText::new(&group.state)
                                .color(theme::status_color(&group.state))
                                .strong(),
                        );
                    });
                    row.col(|ui| {
                        ui.label(RichText::new(&group.protocol).color(theme::MUTED));
                    });
                    row.col(|ui| {
                        ui.monospace(group.members.to_string());
                    });
                    row.col(|ui| {
                        ui.label(
                            RichText::new("click to inspect")
                                .small()
                                .color(theme::MUTED),
                        );
                    });
                    if row.response().clicked() {
                        clicked = Some(group.name.clone());
                    }
                });
            });

        if groups.is_empty() && !self.pending.groups {
            ui.add_space(12.0);
            ui.label(RichText::new("No consumer groups found").color(theme::MUTED));
        }

        if let Some(group) = clicked {
            self.selected_group = Some(group.clone());
            self.group_lag = None;
            self.pending.lag = true;
            self.worker.send(Command::GroupLag(group));
        }

        ui.add_space(10.0);
        ui.separator();
        ui.add_space(8.0);
        if self.pending.lag {
            ui.horizontal(|ui| {
                ui.add(egui::Spinner::new().size(14.0));
                ui.label(RichText::new("Computing committed offsets and lag…").color(theme::MUTED));
            });
            return;
        }
        let Some(lag) = self.group_lag.clone() else {
            ui.label(
                RichText::new("Select a group to inspect committed offsets and lag")
                    .color(theme::MUTED),
            );
            return;
        };

        ui.horizontal_wrapped(|ui| {
            stat_card(
                ui,
                "State",
                lag.state.clone(),
                &lag.group,
                theme::status_color(&lag.state),
            );
            stat_card(
                ui,
                "Total lag",
                decode::human_count(lag.total_lag),
                "messages behind",
                if lag.total_lag >= 100_000 {
                    theme::CRITICAL
                } else if lag.total_lag >= 10_000 {
                    theme::WARNING
                } else {
                    theme::SUCCESS
                },
            );
            stat_card(
                ui,
                "Members",
                lag.members.len().to_string(),
                "active consumers",
                theme::ACCENT,
            );
            stat_card(
                ui,
                "Partitions",
                lag.partitions.len().to_string(),
                &format!("{} ms", lag.elapsed_ms),
                theme::ACCENT,
            );
        });
        ui.add_space(10.0);

        if !lag.members.is_empty() {
            ui.strong("Members");
            TableBuilder::new(ui)
                .id_salt("group_members")
                .striped(true)
                .column(Column::initial(170.0))
                .column(Column::initial(200.0))
                .column(Column::remainder())
                .column(Column::initial(90.0))
                .header(20.0, |mut header| {
                    for label in ["Member", "Client ID", "Host", "Parts"] {
                        header.col(|ui| {
                            ui.strong(label);
                        });
                    }
                })
                .body(|body| {
                    body.rows(20.0, lag.members.len(), |mut row| {
                        let member = &lag.members[row.index()];
                        row.col(|ui| {
                            ui.add(
                                egui::Label::new(RichText::new(&member.id).small().monospace())
                                    .truncate(),
                            );
                        });
                        row.col(|ui| {
                            ui.label(RichText::new(&member.client_id).small());
                        });
                        row.col(|ui| {
                            ui.label(
                                RichText::new(&member.client_host)
                                    .small()
                                    .color(theme::MUTED),
                            );
                        });
                        row.col(|ui| {
                            ui.monospace(member.assignments.len().to_string());
                        });
                    });
                });
            ui.add_space(8.0);
        }

        ui.strong("Partition lag");
        TableBuilder::new(ui)
            .id_salt("group_lag")
            .striped(true)
            .column(Column::initial(220.0))
            .column(Column::initial(80.0))
            .column(Column::initial(120.0))
            .column(Column::initial(120.0))
            .column(Column::remainder())
            .header(20.0, |mut header| {
                for label in ["Topic", "P", "Committed", "High", "Lag"] {
                    header.col(|ui| {
                        ui.strong(label);
                    });
                }
            })
            .body(|body| {
                body.rows(20.0, lag.partitions.len(), |mut row| {
                    let partition = &lag.partitions[row.index()];
                    row.col(|ui| {
                        ui.label(RichText::new(&partition.topic).monospace().small());
                    });
                    row.col(|ui| {
                        ui.monospace(partition.partition.to_string());
                    });
                    row.col(|ui| {
                        ui.monospace(
                            partition
                                .committed
                                .map(decode::human_count)
                                .unwrap_or_else(|| "—".into()),
                        );
                    });
                    row.col(|ui| {
                        ui.monospace(
                            partition
                                .high_watermark
                                .map(decode::human_count)
                                .unwrap_or_else(|| "—".into()),
                        );
                    });
                    row.col(|ui| {
                        let color = match partition.lag {
                            Some(lag) if lag >= 100_000 => theme::CRITICAL,
                            Some(lag) if lag >= 10_000 => theme::WARNING,
                            Some(0) => theme::SUCCESS,
                            Some(_) => ui.visuals().text_color(),
                            None => theme::MUTED,
                        };
                        ui.label(
                            RichText::new(
                                partition
                                    .lag
                                    .map(decode::human_count)
                                    .unwrap_or_else(|| "—".into()),
                            )
                            .monospace()
                            .color(color),
                        );
                    });
                });
            });
    }

    fn render_health(&mut self, ui: &mut egui::Ui) {
        ui.add_space(4.0);
        ui.horizontal(|ui| {
            ui.heading("Health");
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                ui.add_enabled_ui(!self.pending.health, |ui| {
                    if ui.button("Run health check").clicked() {
                        self.run_health();
                    }
                });
            });
        });
        ui.label(
            RichText::new(
                "Rule-based checks: broker count, offline/under-replicated partitions, group state and lag. No payloads leave this machine.",
            )
            .small()
            .color(theme::MUTED),
        );
        ui.add_space(10.0);

        if self.pending.health {
            ui.horizontal(|ui| {
                ui.add(egui::Spinner::new().size(14.0));
                ui.label(RichText::new("Checking cluster…").color(theme::MUTED));
            });
            return;
        }
        let Some(report) = &self.health else {
            ui.label(RichText::new("No health check has run yet").color(theme::MUTED));
            return;
        };

        let critical = report
            .findings
            .iter()
            .filter(|finding| finding.severity == Severity::Critical)
            .count();
        let warning = report
            .findings
            .iter()
            .filter(|finding| finding.severity == Severity::Warning)
            .count();
        let info = report
            .findings
            .iter()
            .filter(|finding| finding.severity == Severity::Info)
            .count();
        ui.horizontal_wrapped(|ui| {
            stat_card(
                ui,
                "Critical",
                critical.to_string(),
                "needs attention",
                theme::CRITICAL,
            );
            stat_card(
                ui,
                "Warnings",
                warning.to_string(),
                "worth checking",
                theme::WARNING,
            );
            stat_card(ui, "Info", info.to_string(), "observations", theme::ACCENT);
            stat_card(
                ui,
                "Elapsed",
                format!("{} ms", report.elapsed_ms),
                &format!(
                    "{} topics · {} groups",
                    report.checked_topics, report.checked_groups
                ),
                theme::ACCENT,
            );
        });
        ui.add_space(12.0);
        for finding in &report.findings {
            render_finding(ui, finding);
        }
    }

    fn render_settings(&mut self, ui: &mut egui::Ui) {
        ui.add_space(4.0);
        ui.heading("Settings");
        ui.add_space(8.0);
        egui::Grid::new("settings")
            .num_columns(2)
            .spacing([24.0, 12.0])
            .show(ui, |ui| {
                ui.label("Theme");
                egui::ComboBox::from_id_salt("theme")
                    .selected_text(self.config.ui.theme.label())
                    .show_ui(ui, |ui| {
                        for theme in ThemeMode::ALL {
                            ui.selectable_value(&mut self.config.ui.theme, theme, theme.label());
                        }
                    });
                ui.end_row();

                ui.label("Font scale");
                ui.add(egui::Slider::new(&mut self.config.ui.font_scale, 0.8..=1.5).step_by(0.05));
                ui.end_row();

                ui.label("Timestamps");
                ui.checkbox(&mut self.config.ui.timestamp_local, "Show in local time");
                ui.end_row();

                ui.label("Message value");
                ui.checkbox(&mut self.config.ui.pretty_json, "Pretty-print JSON");
                ui.end_row();

                ui.label("Default fetch size");
                ui.add(
                    egui::DragValue::new(&mut self.config.ui.page_size)
                        .range(10..=10_000)
                        .speed(10.0),
                );
                ui.end_row();

                ui.label("Live tail buffer");
                ui.add(
                    egui::DragValue::new(&mut self.config.ui.max_live_messages)
                        .range(100..=100_000)
                        .speed(100.0),
                );
                ui.end_row();

                ui.label("Produce");
                ui.checkbox(
                    &mut self.config.ui.confirm_produce,
                    "Require confirmation before writing",
                );
                ui.end_row();
            });
        ui.add_space(14.0);
        ui.horizontal(|ui| {
            if ui
                .add(egui::Button::new("Save settings").fill(theme::ACCENT))
                .clicked()
            {
                self.save_config();
            }
            if ui.button("Reset to defaults").clicked() {
                self.config.ui = Default::default();
            }
        });
        ui.add_space(18.0);
        ui.separator();
        ui.add_space(8.0);
        ui.strong("Config file");
        ui.horizontal(|ui| {
            ui.add(
                egui::Label::new(
                    RichText::new(self.config_path.display().to_string())
                        .monospace()
                        .small(),
                )
                .truncate(),
            );
            if ui.small_button("Copy path").clicked() {
                ui.ctx().copy_text(self.config_path.display().to_string());
            }
        });
        ui.add_space(6.0);
        ui.label(
            RichText::new(
                "Passwords are kept in memory for this session and never written to disk.",
            )
            .small()
            .color(theme::MUTED),
        );
        ui.add_space(12.0);
        ui.separator();
        ui.add_space(8.0);
        ui.strong("About");
        ui.label(
            RichText::new(format!(
                "Kafkascope v{} · MIT · built with Rust, egui and rdkafka",
                kafkascope_core::VERSION
            ))
            .small()
            .color(theme::MUTED),
        );
    }

    fn render_connection_dialog(&mut self, ctx: &egui::Context) {
        if !self.show_connection {
            return;
        }
        let mut open = self.show_connection;
        let title = if self.connection_form.id.is_some() {
            "Edit connection"
        } else {
            "New connection"
        };
        let mut connect_clicked = false;
        let mut save_clicked = false;
        egui::Window::new(title)
            .open(&mut open)
            .collapsible(false)
            .resizable(false)
            .default_width(480.0)
            .anchor(Align2::CENTER_CENTER, [0.0, 0.0])
            .show(ctx, |ui| {
                egui::Grid::new("connection_form")
                    .num_columns(2)
                    .spacing([14.0, 8.0])
                    .show(ui, |ui| {
                        ui.label("Name");
                        ui.add(
                            egui::TextEdit::singleline(&mut self.connection_form.name)
                                .desired_width(320.0),
                        );
                        ui.end_row();

                        ui.label("Bootstrap servers");
                        ui.add(
                            egui::TextEdit::singleline(&mut self.connection_form.bootstrap)
                                .desired_width(320.0)
                                .hint_text("host1:9092,host2:9092"),
                        );
                        ui.end_row();

                        ui.label("Security");
                        egui::ComboBox::from_id_salt("security_protocol")
                            .selected_text(self.connection_form.security.label())
                            .width(320.0)
                            .show_ui(ui, |ui| {
                                for protocol in SecurityProtocol::ALL {
                                    ui.selectable_value(
                                        &mut self.connection_form.security,
                                        protocol,
                                        protocol.label(),
                                    );
                                }
                            });
                        ui.end_row();

                        if self.connection_form.security.needs_sasl() {
                            ui.label("SASL mechanism");
                            egui::ComboBox::from_id_salt("sasl_mechanism")
                                .selected_text(self.connection_form.sasl.label())
                                .width(320.0)
                                .show_ui(ui, |ui| {
                                    for mechanism in SaslMechanism::ALL {
                                        ui.selectable_value(
                                            &mut self.connection_form.sasl,
                                            mechanism,
                                            mechanism.label(),
                                        );
                                    }
                                });
                            ui.end_row();

                            ui.label("Username");
                            ui.add(
                                egui::TextEdit::singleline(&mut self.connection_form.username)
                                    .desired_width(320.0),
                            );
                            ui.end_row();

                            ui.label("Password");
                            ui.add(
                                egui::TextEdit::singleline(&mut self.connection_form.password)
                                    .password(true)
                                    .desired_width(320.0)
                                    .hint_text("kept in memory only"),
                            );
                            ui.end_row();
                        }

                        if self.connection_form.security.needs_tls() {
                            ui.label("CA certificate");
                            ui.horizontal(|ui| {
                                ui.add(
                                    egui::TextEdit::singleline(&mut self.connection_form.ca_path)
                                        .desired_width(240.0)
                                        .hint_text("optional PEM path"),
                                );
                                if ui.button("Browse…").clicked()
                                    && let Some(path) = rfd::FileDialog::new().pick_file()
                                {
                                    self.connection_form.ca_path =
                                        path.display().to_string();
                                }
                            });
                            ui.end_row();

                            ui.label("TLS verification");
                            ui.checkbox(
                                &mut self.connection_form.skip_tls_verify,
                                "Skip certificate verification (insecure)",
                            );
                            ui.end_row();
                        }

                        ui.label("Access");
                        ui.checkbox(
                            &mut self.connection_form.read_only,
                            "Read-only (disable produce)",
                        );
                        ui.end_row();
                    });

                if let Some(error) = &self.connection_error {
                    ui.add_space(6.0);
                    ui.label(RichText::new(error).color(theme::CRITICAL).small());
                }
                ui.add_space(10.0);
                ui.horizontal(|ui| {
                    if ui
                        .add(egui::Button::new("Connect").fill(theme::ACCENT))
                        .clicked()
                    {
                        connect_clicked = true;
                    }
                    if ui.button("Save without connecting").clicked() {
                        save_clicked = true;
                    }
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.button("Cancel").clicked() {
                            self.show_connection = false;
                        }
                    });
                });
                ui.add_space(2.0);
                ui.label(
                    RichText::new(
                        "Passwords are never written to config.toml; they live in memory for this session.",
                    )
                    .small()
                    .color(theme::MUTED),
                );
            });
        if !open {
            self.show_connection = false;
        }

        if connect_clicked {
            match self.connection_form.to_profile() {
                Ok(profile) => {
                    let password = if profile.security_protocol.needs_sasl() {
                        Some(self.connection_form.password.clone())
                    } else {
                        None
                    };
                    self.connection_error = None;
                    self.show_connection = false;
                    self.connect(profile, password);
                }
                Err(error) => self.connection_error = Some(error),
            }
        } else if save_clicked {
            match self.connection_form.to_profile() {
                Ok(profile) => {
                    if profile.security_protocol.needs_sasl()
                        && !self.connection_form.password.is_empty()
                    {
                        self.passwords
                            .insert(profile.id.clone(), self.connection_form.password.clone());
                    }
                    self.config.upsert_cluster(profile);
                    self.save_config();
                    self.show_connection = false;
                }
                Err(error) => self.connection_error = Some(error),
            }
        }
    }

    fn render_produce_dialog(&mut self, ctx: &egui::Context) {
        if !self.show_produce {
            return;
        }
        let mut open = self.show_produce;
        let mut send_clicked = false;
        egui::Window::new("Produce message")
            .open(&mut open)
            .collapsible(false)
            .resizable(true)
            .default_width(560.0)
            .anchor(Align2::CENTER_CENTER, [0.0, 0.0])
            .show(ctx, |ui| {
                if self.read_only {
                    ui.label(
                        RichText::new("This cluster is in read-only mode; producing is disabled.")
                            .color(theme::WARNING),
                    );
                }
                egui::Grid::new("produce_form")
                    .num_columns(2)
                    .spacing([14.0, 8.0])
                    .show(ui, |ui| {
                        ui.label("Topic");
                        egui::ComboBox::from_id_salt("produce_topic")
                            .selected_text(if self.produce_form.topic.is_empty() {
                                "select…"
                            } else {
                                &self.produce_form.topic
                            })
                            .width(380.0)
                            .show_ui(ui, |ui| {
                                for topic in &self.topics {
                                    ui.selectable_value(
                                        &mut self.produce_form.topic,
                                        topic.name.clone(),
                                        &topic.name,
                                    );
                                }
                            });
                        ui.end_row();

                        ui.label("Partition");
                        let partitions = self
                            .topic_detail
                            .as_ref()
                            .filter(|detail| detail.info.name == self.produce_form.topic)
                            .map(|detail| detail.info.partitions.clone())
                            .unwrap_or_default();
                        egui::ComboBox::from_id_salt("produce_partition")
                            .selected_text(match self.produce_form.partition {
                                Some(partition) => partition.to_string(),
                                None => "Auto".to_string(),
                            })
                            .width(140.0)
                            .show_ui(ui, |ui| {
                                ui.selectable_value(&mut self.produce_form.partition, None, "Auto");
                                for partition in &partitions {
                                    ui.selectable_value(
                                        &mut self.produce_form.partition,
                                        Some(partition.id),
                                        partition.id.to_string(),
                                    );
                                }
                            });
                        ui.end_row();

                        ui.label("Key");
                        ui.add(
                            egui::TextEdit::singleline(&mut self.produce_form.key)
                                .desired_width(380.0)
                                .hint_text("optional"),
                        );
                        ui.end_row();

                        ui.label("Headers");
                        ui.add(
                            egui::TextEdit::multiline(&mut self.produce_form.headers)
                                .desired_width(380.0)
                                .desired_rows(2)
                                .hint_text("key=value per line"),
                        );
                        ui.end_row();
                    });
                ui.add_space(6.0);
                ui.strong("Value");
                ui.add(
                    egui::TextEdit::multiline(&mut self.produce_form.value)
                        .code_editor()
                        .desired_width(f32::INFINITY)
                        .desired_rows(10)
                        .hint_text(r#"{"hello":"kafka"}"#),
                );
                if let Some(error) = &self.produce_error {
                    ui.add_space(4.0);
                    ui.label(RichText::new(error).color(theme::CRITICAL).small());
                }
                ui.add_space(8.0);
                if self.config.ui.confirm_produce {
                    ui.checkbox(
                        &mut self.produce_form.confirmed,
                        "I understand this writes a message to the cluster",
                    );
                }
                ui.add_space(6.0);
                ui.horizontal(|ui| {
                    let can_send = !self.read_only
                        && !self.pending.produce
                        && (!self.config.ui.confirm_produce || self.produce_form.confirmed);
                    if ui
                        .add_enabled(
                            can_send,
                            egui::Button::new(if self.pending.produce {
                                "Sending…"
                            } else {
                                "Send"
                            })
                            .fill(theme::ACCENT),
                        )
                        .clicked()
                    {
                        send_clicked = true;
                    }
                    if self.pending.produce {
                        ui.add(egui::Spinner::new().size(14.0));
                    }
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.button("Cancel").clicked() {
                            self.show_produce = false;
                        }
                    });
                });
            });
        if !open {
            self.show_produce = false;
        }
        if send_clicked {
            self.send_produce();
        }
    }

    fn render_delete_dialog(&mut self, ctx: &egui::Context) {
        let Some(id) = self.delete_target.clone() else {
            return;
        };
        let name = self
            .config
            .find_cluster(&id)
            .map(|profile| profile.name.clone())
            .unwrap_or_else(|| id.clone());
        let mut confirmed = false;
        egui::Window::new("Delete connection")
            .collapsible(false)
            .resizable(false)
            .anchor(Align2::CENTER_CENTER, [0.0, 0.0])
            .show(ctx, |ui| {
                ui.label(format!("Remove “{name}” from saved connections?"));
                ui.add_space(8.0);
                ui.horizontal(|ui| {
                    if ui
                        .add(egui::Button::new("Delete").fill(theme::CRITICAL))
                        .clicked()
                    {
                        confirmed = true;
                    }
                    if ui.button("Cancel").clicked() {
                        self.delete_target = None;
                    }
                });
            });
        if confirmed {
            self.config.remove_cluster(&id);
            self.passwords.remove(&id);
            self.delete_target = None;
            self.save_config();
        }
    }

    fn render_error_banner(&mut self, ctx: &egui::Context) {
        let Some(error) = &self.error else {
            return;
        };
        let mut dismiss = false;
        egui::Area::new(egui::Id::new("error_banner"))
            .anchor(Align2::CENTER_TOP, [0.0, 64.0])
            .show(ctx, |ui| {
                egui::Frame::default()
                    .fill(theme::CRITICAL.gamma_multiply(0.16))
                    .stroke(Stroke::new(1.0_f32, theme::CRITICAL.gamma_multiply(0.6)))
                    .corner_radius(egui::CornerRadius::same(8))
                    .inner_margin(egui::Margin::symmetric(12, 8))
                    .show(ui, |ui| {
                        ui.horizontal(|ui| {
                            ui.label(RichText::new("⚠").color(theme::CRITICAL).strong());
                            ui.add(
                                egui::Label::new(
                                    RichText::new(error).small().color(theme::CRITICAL),
                                )
                                .truncate(),
                            );
                            if ui.small_button("Dismiss").clicked() {
                                dismiss = true;
                            }
                        });
                    });
            });
        if dismiss {
            self.error = None;
        }
    }

    fn render_toast(&mut self, ctx: &egui::Context) {
        let Some(toast) = &self.toast else {
            return;
        };
        if toast.at.elapsed() > Duration::from_secs(6) {
            self.toast = None;
            return;
        }
        let color = theme::severity_color(toast.severity);
        egui::Area::new(egui::Id::new("toast"))
            .anchor(Align2::RIGHT_BOTTOM, [-18.0, -18.0])
            .show(ctx, |ui| {
                egui::Frame::default()
                    .fill(ui.visuals().window_fill)
                    .stroke(Stroke::new(1.0_f32, color.gamma_multiply(0.7)))
                    .corner_radius(egui::CornerRadius::same(8))
                    .inner_margin(egui::Margin::symmetric(12, 8))
                    .show(ui, |ui| {
                        ui.label(RichText::new(&toast.text).small().color(color));
                    });
            });
        ctx.request_repaint_after(Duration::from_millis(500));
    }
    fn handle_screenshot(&mut self, ctx: &egui::Context) {
        let Some(path) = self.screenshot.as_ref().map(|plan| plan.path.clone()) else {
            return;
        };
        let (requested, ready) = {
            let plan = self.screenshot.as_ref().expect("checked above");
            (plan.requested, plan.started.elapsed() >= plan.delay)
        };
        if !requested {
            if ready {
                ctx.send_viewport_cmd(egui::ViewportCommand::Screenshot(egui::UserData::default()));
                if let Some(plan) = &mut self.screenshot {
                    plan.requested = true;
                }
            }
            ctx.request_repaint_after(Duration::from_millis(100));
            return;
        }
        let image = ctx.input(|input| {
            input.events.iter().find_map(|event| match event {
                egui::Event::Screenshot { image, .. } => Some(image.clone()),
                _ => None,
            })
        });
        let Some(image) = image else {
            ctx.request_repaint_after(Duration::from_millis(100));
            return;
        };
        let rgba: Vec<u8> = image
            .pixels
            .iter()
            .flat_map(egui::Color32::to_array)
            .collect();
        match image::save_buffer(
            &path,
            &rgba,
            image.size[0] as u32,
            image.size[1] as u32,
            image::ColorType::Rgba8,
        ) {
            Ok(()) => tracing::info!(path = %path.display(), "screenshot saved"),
            Err(error) => tracing::error!(%error, "failed to save screenshot"),
        }
        self.screenshot = None;
        ctx.send_viewport_cmd(egui::ViewportCommand::Close);
    }
}

impl eframe::App for KafkascopeApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.drain_events();

        if self.applied_theme != Some(self.config.ui.theme) {
            theme::apply(ctx, self.config.ui.theme);
            self.applied_theme = Some(self.config.ui.theme);
            ctx.request_repaint();
        }
        let scale = self.config.ui.font_scale.clamp(0.8, 1.6);
        if (self.applied_scale - scale).abs() > 0.001 {
            ctx.set_zoom_factor(scale);
            self.applied_scale = scale;
            ctx.request_repaint();
        }

        if ctx.input(|input| input.key_pressed(egui::Key::Escape)) {
            self.show_connection = false;
            self.show_produce = false;
            self.delete_target = None;
        }
        if self.status == Status::Connected
            && ctx.input(|input| {
                input.key_pressed(egui::Key::F5)
                    || (input.modifiers.command && input.key_pressed(egui::Key::R))
            })
        {
            self.refresh();
        }

        self.tick_live_tail(ctx);
        self.render(ctx);
        self.handle_screenshot(ctx);
    }
}

fn badge(ui: &mut egui::Ui, text: &str, color: Color32) {
    egui::Frame::default()
        .fill(color.gamma_multiply(0.16))
        .corner_radius(egui::CornerRadius::same(4))
        .inner_margin(egui::Margin::symmetric(6, 2))
        .show(ui, |ui| {
            ui.label(RichText::new(text).size(11.0).strong().color(color));
        });
}

fn stat_card(ui: &mut egui::Ui, label: &str, value: String, hint: &str, color: Color32) {
    egui::Frame::default()
        .fill(ui.visuals().faint_bg_color)
        .stroke(Stroke::new(
            1.0_f32,
            ui.visuals().widgets.noninteractive.bg_stroke.color,
        ))
        .corner_radius(egui::CornerRadius::same(10))
        .inner_margin(egui::Margin::symmetric(14, 11))
        .show(ui, |ui| {
            ui.set_min_width(146.0);
            ui.label(RichText::new(label).small().color(theme::MUTED));
            ui.label(RichText::new(value).size(23.0).strong().color(color));
            ui.label(RichText::new(hint).small().color(theme::MUTED));
        });
}

fn render_finding(ui: &mut egui::Ui, finding: &kafkascope_core::model::HealthFinding) {
    let color = theme::severity_color(finding.severity);
    egui::Frame::default()
        .fill(ui.visuals().faint_bg_color)
        .stroke(Stroke::new(1.0_f32, color.gamma_multiply(0.35)))
        .corner_radius(egui::CornerRadius::same(8))
        .inner_margin(egui::Margin::symmetric(12, 9))
        .show(ui, |ui| {
            ui.horizontal(|ui| {
                badge(ui, finding.severity.label(), color);
                ui.strong(&finding.title);
                if let Some(target) = &finding.target {
                    ui.label(
                        RichText::new(target)
                            .small()
                            .monospace()
                            .color(theme::MUTED),
                    );
                }
            });
            ui.label(RichText::new(&finding.detail).small().color(theme::MUTED));
        });
    ui.add_space(6.0);
}

fn meta_row(ui: &mut egui::Ui, label: &str, value: &str) {
    ui.label(RichText::new(label).small().color(theme::MUTED));
    ui.label(RichText::new(value).small().monospace());
}

fn join_ids(ids: &[i32]) -> String {
    if ids.is_empty() {
        "—".to_string()
    } else {
        ids.iter().map(i32::to_string).collect::<Vec<_>>().join(",")
    }
}
