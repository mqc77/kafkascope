use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use directories::BaseDirs;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::kafka::KafkaBackend;

/// How Kafkascope talks to the cluster.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SecurityProtocol {
    #[default]
    Plaintext,
    Ssl,
    SaslPlaintext,
    SaslSsl,
}

impl SecurityProtocol {
    pub const ALL: [Self; 4] = [
        Self::Plaintext,
        Self::Ssl,
        Self::SaslPlaintext,
        Self::SaslSsl,
    ];

    pub fn label(self) -> &'static str {
        match self {
            Self::Plaintext => "PLAINTEXT",
            Self::Ssl => "SSL",
            Self::SaslPlaintext => "SASL_PLAINTEXT",
            Self::SaslSsl => "SASL_SSL",
        }
    }

    pub fn as_kafka(self) -> &'static str {
        self.label()
    }

    pub fn needs_sasl(self) -> bool {
        matches!(self, Self::SaslPlaintext | Self::SaslSsl)
    }

    pub fn needs_tls(self) -> bool {
        matches!(self, Self::Ssl | Self::SaslSsl)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SaslMechanism {
    #[default]
    Plain,
    ScramSha256,
    ScramSha512,
}

impl SaslMechanism {
    pub const ALL: [Self; 3] = [Self::Plain, Self::ScramSha256, Self::ScramSha512];

    pub fn label(self) -> &'static str {
        match self {
            Self::Plain => "PLAIN",
            Self::ScramSha256 => "SCRAM-SHA-256",
            Self::ScramSha512 => "SCRAM-SHA-512",
        }
    }

    pub fn as_kafka(self) -> &'static str {
        self.label()
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThemeMode {
    #[default]
    Dark,
    Light,
    System,
}

impl ThemeMode {
    pub const ALL: [Self; 3] = [Self::Dark, Self::Light, Self::System];

    pub fn label(self) -> &'static str {
        match self {
            Self::Dark => "Dark",
            Self::Light => "Light",
            Self::System => "Follow system",
        }
    }
}

/// A persisted connection profile. Passwords never live in this struct.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterProfile {
    pub id: String,
    pub name: String,
    pub bootstrap_servers: String,
    #[serde(default)]
    pub security_protocol: SecurityProtocol,
    #[serde(default)]
    pub sasl_mechanism: SaslMechanism,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub ca_cert_path: Option<PathBuf>,
    #[serde(default)]
    pub skip_tls_verify: bool,
    /// Disables every write operation (produce, future admin actions).
    #[serde(default)]
    pub read_only: bool,
    /// Ask the OS keychain to remember the password. v0.1 stores it for the
    /// session only; the flag is persisted so future versions can migrate.
    #[serde(default)]
    pub save_password: bool,
}

impl ClusterProfile {
    pub fn new(name: impl Into<String>, bootstrap_servers: impl Into<String>) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            name: name.into(),
            bootstrap_servers: bootstrap_servers.into(),
            security_protocol: SecurityProtocol::Plaintext,
            sasl_mechanism: SaslMechanism::Plain,
            username: None,
            ca_cert_path: None,
            skip_tls_verify: false,
            read_only: false,
            save_password: false,
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.name.trim().is_empty() {
            bail!("connection name cannot be empty");
        }
        if self.bootstrap_servers.trim().is_empty() {
            bail!("bootstrap servers cannot be empty");
        }
        if self.bootstrap_servers.contains(char::is_whitespace) {
            bail!("bootstrap servers must be a comma-separated host:port list without spaces");
        }
        if self.security_protocol.needs_sasl()
            && self
                .username
                .as_deref()
                .map(str::trim)
                .unwrap_or_default()
                .is_empty()
        {
            bail!("SASL requires a username");
        }
        Ok(())
    }

    pub fn display_target(&self) -> String {
        if self.security_protocol == SecurityProtocol::Plaintext {
            self.bootstrap_servers.clone()
        } else {
            format!(
                "{} · {}",
                self.bootstrap_servers,
                self.security_protocol.label()
            )
        }
    }
}

/// Runtime connection input: profile + password from the session/keychain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionConfig {
    pub profile: ClusterProfile,
    pub password: Option<String>,
}

impl ConnectionConfig {
    pub fn new(profile: ClusterProfile, password: Option<String>) -> Self {
        Self { profile, password }
    }

    pub fn open_backend(&self) -> Result<KafkaBackend, crate::BackendError> {
        KafkaBackend::connect(&self.profile, self.password.as_deref())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UiSettings {
    #[serde(default)]
    pub theme: ThemeMode,
    #[serde(default = "default_page_size")]
    pub page_size: usize,
    #[serde(default)]
    pub timestamp_local: bool,
    #[serde(default = "default_true")]
    pub pretty_json: bool,
    #[serde(default = "default_live_messages")]
    pub max_live_messages: usize,
    #[serde(default = "default_true")]
    pub confirm_produce: bool,
    #[serde(default = "default_font_scale")]
    pub font_scale: f32,
}

impl Default for UiSettings {
    fn default() -> Self {
        Self {
            theme: ThemeMode::Dark,
            page_size: default_page_size(),
            timestamp_local: false,
            pretty_json: true,
            max_live_messages: default_live_messages(),
            confirm_produce: true,
            font_scale: default_font_scale(),
        }
    }
}

fn default_page_size() -> usize {
    200
}
fn default_live_messages() -> usize {
    2_000
}
fn default_font_scale() -> f32 {
    1.0
}
fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AppConfig {
    #[serde(default)]
    pub clusters: Vec<ClusterProfile>,
    #[serde(default)]
    pub ui: UiSettings,
}

impl AppConfig {
    pub fn path() -> PathBuf {
        if let Some(path) = std::env::var_os("KAFKASCOPE_CONFIG") {
            return PathBuf::from(path);
        }
        BaseDirs::new()
            .map(|dirs| dirs.config_dir().join("kafkascope").join("config.toml"))
            .unwrap_or_else(|| PathBuf::from("kafkascope.toml"))
    }

    pub fn load() -> Result<Self> {
        Self::load_from(&Self::path())
    }

    pub fn load_from(path: &Path) -> Result<Self> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed to read config at {}", path.display()))?;
        toml::from_str(&raw).with_context(|| format!("invalid config at {}", path.display()))
    }

    pub fn save(&self) -> Result<()> {
        self.save_to(&Self::path())
    }

    pub fn save_to(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).with_context(|| {
                format!("failed to create config directory {}", parent.display())
            })?;
        }
        let raw = toml::to_string_pretty(self).context("failed to serialize config")?;
        // Write-then-rename keeps a partially written config from corrupting
        // the next start. Windows can refuse to replace an existing file, so
        // fall back to a direct write.
        let tmp = path.with_extension("toml.tmp");
        fs::write(&tmp, &raw)
            .with_context(|| format!("failed to write temporary config {}", tmp.display()))?;
        if fs::rename(&tmp, path).is_err() {
            fs::write(path, &raw)
                .with_context(|| format!("failed to write config {}", path.display()))?;
            let _ = fs::remove_file(&tmp);
        }
        Ok(())
    }

    pub fn find_cluster(&self, id: &str) -> Option<&ClusterProfile> {
        self.clusters.iter().find(|cluster| cluster.id == id)
    }

    pub fn upsert_cluster(&mut self, profile: ClusterProfile) {
        if let Some(existing) = self
            .clusters
            .iter_mut()
            .find(|cluster| cluster.id == profile.id)
        {
            *existing = profile;
        } else {
            self.clusters.push(profile);
        }
    }

    pub fn remove_cluster(&mut self, id: &str) -> Option<ClusterProfile> {
        let index = self.clusters.iter().position(|cluster| cluster.id == id)?;
        Some(self.clusters.remove(index))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_config() {
        let mut config = AppConfig::default();
        let mut profile = ClusterProfile::new("local", "localhost:9092");
        profile.security_protocol = SecurityProtocol::SaslSsl;
        profile.username = Some("alice".into());
        config.upsert_cluster(profile.clone());

        let raw = toml::to_string_pretty(&config).unwrap();
        let parsed: AppConfig = toml::from_str(&raw).unwrap();
        assert_eq!(parsed.clusters.len(), 1);
        assert_eq!(parsed.clusters[0], profile);
        assert_eq!(parsed.ui.page_size, 200);
    }

    #[test]
    fn validation_rejects_missing_fields() {
        let mut profile = ClusterProfile::new("", "localhost:9092");
        assert!(profile.validate().is_err());
        profile.name = "local".into();
        profile.bootstrap_servers = " ".into();
        assert!(profile.validate().is_err());
        profile.bootstrap_servers = "localhost:9092,localhost:9093".into();
        assert!(profile.validate().is_ok());
        profile.security_protocol = SecurityProtocol::SaslPlaintext;
        assert!(profile.validate().is_err());
        profile.username = Some("alice".into());
        assert!(profile.validate().is_ok());
    }

    #[test]
    fn save_and_load_from_custom_path() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nested").join("config.toml");
        let mut config = AppConfig::default();
        config.upsert_cluster(ClusterProfile::new("demo", "localhost:9092"));
        config.save_to(&path).unwrap();
        let loaded = AppConfig::load_from(&path).unwrap();
        assert_eq!(loaded.clusters.len(), 1);
        assert_eq!(loaded.clusters[0].name, "demo");
    }

    #[test]
    fn upsert_replaces_existing() {
        let mut config = AppConfig::default();
        let mut profile = ClusterProfile::new("demo", "localhost:9092");
        config.upsert_cluster(profile.clone());
        profile.name = "renamed".into();
        config.upsert_cluster(profile.clone());
        assert_eq!(config.clusters.len(), 1);
        assert_eq!(config.find_cluster(&profile.id).unwrap().name, "renamed");
        assert!(config.remove_cluster(&profile.id).is_some());
        assert!(config.clusters.is_empty());
    }
}
