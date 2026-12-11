use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;

use kafkascope_core::backend::{Backend, BackendError};
use kafkascope_core::config::{ClusterProfile, ConnectionConfig};
use kafkascope_core::demo::DemoBackend;
use kafkascope_core::model::{
    ClusterInfo, ConsumerGroupSummary, FetchRequest, FetchResult, GroupLag, HealthReport,
    ProduceRequest, ProduceResult, TopicDetail, TopicInfo,
};

/// Commands sent from the UI thread to the Kafka worker.
pub enum Command {
    Connect {
        profile: ClusterProfile,
        password: Option<String>,
    },
    StartDemo {
        read_only: bool,
    },
    Disconnect,
    ClusterInfo,
    Topics,
    TopicDetail(String),
    Fetch(FetchRequest),
    Groups,
    GroupLag(String),
    Produce(ProduceRequest),
    Health,
    Shutdown,
}

/// Events sent back to the UI. Every event triggers a repaint.
#[derive(Debug)]
pub enum Event {
    Connected { demo: bool },
    Disconnected,
    ClusterInfo(ClusterInfo),
    Topics(Vec<TopicInfo>),
    TopicDetail(TopicDetail),
    Fetched(FetchResult),
    Groups(Vec<ConsumerGroupSummary>),
    GroupLag(GroupLag),
    Produced(ProduceResult),
    Health(HealthReport),
    Error { operation: String, message: String },
}

pub struct WorkerHandle {
    tx: Sender<Command>,
    rx: Receiver<Event>,
    thread: Option<thread::JoinHandle<()>>,
}

impl WorkerHandle {
    pub fn spawn(ctx: egui::Context) -> Self {
        let (tx, command_rx) = mpsc::channel();
        let (event_tx, event_rx) = mpsc::channel();
        let thread = thread::Builder::new()
            .name("kafkascope-kafka".to_string())
            .spawn(move || worker_loop(command_rx, event_tx, ctx))
            .expect("failed to spawn Kafka worker");
        Self {
            tx,
            rx: event_rx,
            thread: Some(thread),
        }
    }

    pub fn send(&self, command: Command) {
        if self.tx.send(command).is_err() {
            tracing::warn!("Kafka worker is not running");
        }
    }

    pub fn try_recv(&self) -> Option<Event> {
        self.rx.try_recv().ok()
    }
}

impl Drop for WorkerHandle {
    fn drop(&mut self) {
        let _ = self.tx.send(Command::Shutdown);
        // Do not join: a blocking Kafka call may take several seconds, and the
        // process is exiting anyway. Dropping the handle detaches the thread.
        self.thread.take();
    }
}

fn worker_loop(command_rx: Receiver<Command>, event_tx: Sender<Event>, ctx: egui::Context) {
    let mut backend: Option<Box<dyn Backend>> = None;

    while let Ok(command) = command_rx.recv() {
        let event = match command {
            Command::Connect { profile, password } => {
                let name = profile.name.clone();
                match ConnectionConfig::new(profile, password).open_backend() {
                    Ok(kafka) => {
                        tracing::info!(cluster = %name, "connected");
                        backend = Some(Box::new(kafka));
                        Some(Event::Connected { demo: false })
                    }
                    Err(error) => Some(Event::Error {
                        operation: "connect".to_string(),
                        message: error.to_string(),
                    }),
                }
            }
            Command::StartDemo { read_only } => {
                backend = Some(Box::new(DemoBackend::with_read_only(read_only)));
                Some(Event::Connected { demo: true })
            }
            Command::Disconnect => {
                backend = None;
                Some(Event::Disconnected)
            }
            Command::ClusterInfo => Some(call(
                &mut backend,
                "load cluster info",
                |b| b.cluster_info(),
                Event::ClusterInfo,
            )),
            Command::Topics => Some(call(
                &mut backend,
                "load topics",
                |b| b.topics(),
                Event::Topics,
            )),
            Command::TopicDetail(topic) => Some(call(
                &mut backend,
                "load topic",
                |b| b.topic_detail(&topic),
                Event::TopicDetail,
            )),
            Command::Fetch(request) => Some(call(
                &mut backend,
                "fetch messages",
                |b| b.fetch_messages(&request),
                Event::Fetched,
            )),
            Command::Groups => Some(call(
                &mut backend,
                "load consumer groups",
                |b| b.groups(),
                Event::Groups,
            )),
            Command::GroupLag(group) => Some(call(
                &mut backend,
                "load consumer group lag",
                |b| b.group_lag(&group),
                Event::GroupLag,
            )),
            Command::Produce(request) => Some(call(
                &mut backend,
                "produce message",
                |b| b.produce(&request),
                Event::Produced,
            )),
            Command::Health => Some(call(
                &mut backend,
                "run health check",
                |b| b.health(),
                Event::Health,
            )),
            Command::Shutdown => break,
        };

        if let Some(event) = event {
            if event_tx.send(event).is_err() {
                break;
            }
            ctx.request_repaint();
        }
    }
}

fn call<T>(
    backend: &mut Option<Box<dyn Backend>>,
    operation: &str,
    call: impl FnOnce(&mut dyn Backend) -> Result<T, BackendError>,
    map: impl FnOnce(T) -> Event,
) -> Event {
    let Some(backend) = backend.as_mut() else {
        return Event::Error {
            operation: operation.to_string(),
            message: "not connected".to_string(),
        };
    };
    match call(backend.as_mut()) {
        Ok(value) => map(value),
        Err(error) => {
            tracing::warn!(operation, %error, "Kafka operation failed");
            Event::Error {
                operation: operation.to_string(),
                message: error.to_string(),
            }
        }
    }
}
