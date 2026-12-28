use std::any::Any;
use std::fmt;
use std::str::FromStr;

use datafusion::common::DataFusionError;
use datafusion::common::config::{ConfigEntry, ConfigExtension, ExtensionOptions};
use datafusion::prelude::SessionConfig;
use metalake_errors::{Cause, InvalidSessionOptionValue, SessionOptionNotFound};
use metalake_errors_transport::{codec::datafusion::tunnel, report::Report};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Engine {
    Local,
    Cluster,
    Auto,
}

impl fmt::Display for Engine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Engine::Local => "local",
            Engine::Cluster => "cluster",
            Engine::Auto => "auto",
        })
    }
}

impl FromStr for Engine {
    type Err = DataFusionError;

    fn from_str(value: &str) -> datafusion::common::Result<Self> {
        match value.to_ascii_lowercase().as_str() {
            "local" => Ok(Engine::Local),
            "cluster" => Ok(Engine::Cluster),
            "auto" => Ok(Engine::Auto),
            _ => Err(tunnel(Report::new(
                InvalidSessionOptionValue::new("metalake.engine", value).unsupported_value(),
            ))),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MetaLakeOptions {
    pub author: Option<String>,
    pub message: Option<String>,
    pub app: Option<String>,
    pub app_version: Option<u64>,
    pub engine: Option<Engine>,
    pub engine_threshold: Option<u64>,
    pub engine_shuffle_threshold: Option<u64>,
}

impl ConfigExtension for MetaLakeOptions {
    const PREFIX: &'static str = "metalake";
}

impl ExtensionOptions for MetaLakeOptions {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn cloned(&self) -> Box<dyn ExtensionOptions> {
        Box::new(self.clone())
    }

    fn set(&mut self, key: &str, value: &str) -> datafusion::common::Result<()> {
        let text = || Some(value.to_string());
        match key {
            "author" => self.author = text(),
            "message" => self.message = text(),
            "app" => self.app = text(),
            "app_version" => {
                let version = value.parse().map_err(|e| {
                    tunnel(Report::new(
                        InvalidSessionOptionValue::new(key, value)
                            .cause(Cause::of(e))
                            .unsupported_value(),
                    ))
                })?;
                self.app_version = Some(version);
            }
            "engine" => self.engine = Some(value.parse()?),
            "engine.threshold" => self.engine_threshold = Some(bytes(key, value)?),
            "engine.shuffle_threshold" => self.engine_shuffle_threshold = Some(bytes(key, value)?),
            _ => {
                return Err(tunnel(Report::new(SessionOptionNotFound::new(key))));
            }
        }
        Ok(())
    }

    fn entries(&self) -> Vec<ConfigEntry> {
        let entry = |name: &str, value: Option<String>, description| ConfigEntry {
            key: format!("{}.{name}", Self::PREFIX),
            value,
            description,
        };
        vec![
            entry("author", self.author.clone(), "Who commits."),
            entry("message", self.message.clone(), "What the commit says."),
            entry(
                "app",
                self.app.clone(),
                "A writer's id, for a commit that applies once.",
            ),
            entry(
                "app_version",
                self.app_version.map(|v| v.to_string()),
                "A version the writer never repeats for different data.",
            ),
            entry(
                "engine",
                self.engine.map(|e| e.to_string()),
                "Where statements run: local, cluster or auto.",
            ),
            entry(
                "engine.threshold",
                self.engine_threshold.map(|v| v.to_string()),
                "With auto: the bytes read, after pruning, from which a statement goes to the cluster.",
            ),
            entry(
                "engine.shuffle_threshold",
                self.engine_shuffle_threshold.map(|v| v.to_string()),
                "The same, for a statement that shuffles.",
            ),
        ]
    }
}

fn bytes(key: &str, value: &str) -> datafusion::common::Result<u64> {
    value.parse().map_err(|e| {
        tunnel(Report::new(
            InvalidSessionOptionValue::new(key, value)
                .cause(Cause::of(e))
                .unsupported_value(),
        ))
    })
}

impl MetaLakeOptions {
    pub fn register(mut config: SessionConfig) -> SessionConfig {
        if config.options().extensions.get::<MetaLakeOptions>().is_none() {
            config.options_mut().extensions.insert(MetaLakeOptions::default());
        }
        config
    }

    pub fn commit(
        mut config: SessionConfig,
        author: Option<String>,
        message: Option<String>,
        idempotent: Option<(String, i64)>,
    ) -> SessionConfig {
        let mut options = config
            .options()
            .extensions
            .get::<MetaLakeOptions>()
            .cloned()
            .unwrap_or_default();
        options.author = author;
        options.message = message;
        options.app_version = idempotent
            .as_ref()
            .map(|(_, version)| u64::try_from(*version).unwrap_or(0));
        options.app = idempotent.map(|(app, _)| app);
        config.options_mut().extensions.insert(options);
        config
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn options_entries_round_trip() {
        let sent = MetaLakeOptions {
            author: Some("ana".into()),
            message: Some("two rows".into()),
            app: Some("loader".into()),
            app_version: Some(7),
            engine: Some(Engine::Auto),
            engine_threshold: Some(1 << 20),
            engine_shuffle_threshold: Some(0),
        };
        let mut here = MetaLakeOptions::register(SessionConfig::new());
        here.options_mut().extensions.insert(sent.clone());
        let mut there = MetaLakeOptions::register(SessionConfig::new());
        for entry in here.options().entries() {
            if let (true, Some(value)) = (entry.key.starts_with("metalake."), entry.value) {
                there.options_mut().set(&entry.key, &value).unwrap();
            }
        }
        assert_eq!(there.options().extensions.get::<MetaLakeOptions>(), Some(&sent));
    }

    #[test]
    fn commit_keeps_engine() {
        let mut config = MetaLakeOptions::register(SessionConfig::new());
        config.options_mut().set("metalake.engine", "cluster").unwrap();
        let config = MetaLakeOptions::commit(config, Some("ana".into()), None, None);
        let options = config.options().extensions.get::<MetaLakeOptions>().unwrap();
        assert_eq!(
            (options.engine, options.author.as_deref()),
            (Some(Engine::Cluster), Some("ana"))
        );
    }
}
