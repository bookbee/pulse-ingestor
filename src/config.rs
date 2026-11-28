//! Configuration, read from the environment.
//!
//! Mirrors `.env.example`. Following `pulse-gateway`'s convention: **no silent
//! defaults for anything that is part of the cross-repo contract**, and every
//! missing or malformed variable is collected so startup reports all of them at
//! once instead of one per restart.
//!
//! Tunables that are nobody else's business (batch sizing, log level) do have
//! defaults. Topic names, bucket and broker list do not — a wrong value there
//! is a silent integration failure, and a wrong *default* is worse, because it
//! looks like it worked.

use std::env;
use std::num::NonZeroU64;

use crate::consumers::{ConsumerDef, Defaults, seeds};
use crate::kafka::KafkaConnection;
use crate::kafka_security::KafkaSecurity;
use crate::pipeline::DEFAULT_MAX_FILE_BYTES;

/// Reads one variable by name; `None` when it is unset.
///
/// The parsers take this instead of calling `std::env` directly, so tests can
/// pass a map rather than mutating the process environment. That environment is
/// global, tests run on parallel threads, and setting a variable in one of them
/// is a data race (it is `unsafe` from edition 2024).
pub(crate) type Lookup<'a> = &'a dyn Fn(&str) -> Option<String>;

/// A credential. Its `Debug` and `Display` print `***`, so it cannot leak into
/// a log line through `{:?}` on a containing struct.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    /// Wrap a credential read from somewhere other than the environment.
    #[must_use]
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// The value itself, for the one place that must send it.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("***")
    }
}

impl std::fmt::Display for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("***")
    }
}

/// Read a secret from `key` or from the file named by `file_key`; setting both
/// is ambiguous and reported. The file form keeps the value out of the process
/// environment, which is what mounted Kubernetes secrets want. A trailing
/// newline in the file is dropped; anything else is kept verbatim.
pub(crate) fn read_secret(
    lookup: Lookup<'_>,
    key: &str,
    file_key: &str,
    problems: &mut Vec<String>,
) -> Option<Secret> {
    let direct = lookup(key).filter(|s| !s.trim().is_empty());
    let file = lookup(file_key).filter(|s| !s.trim().is_empty());
    match (direct, file) {
        (Some(_), Some(_)) => {
            problems.push(format!("{key} and {file_key} are both set; set one"));
            None
        }
        (Some(v), None) => Some(Secret(v)),
        (None, Some(path)) => match std::fs::read_to_string(path.trim()) {
            Ok(raw) => Some(Secret(raw.trim_end_matches(['\r', '\n']).to_owned())),
            Err(e) => {
                problems.push(format!(
                    "{file_key}: cannot read {}: {}",
                    path.trim(),
                    e.kind()
                ));
                None
            }
        },
        (None, None) => None,
    }
}

/// Default ops-server address: every interface, port 8081 (the port the
/// `udp-gnome` prototype used; registered in `pulse-infra`'s stack contract).
const DEFAULT_OPS_ADDR: std::net::SocketAddr =
    std::net::SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED), 8081);

/// Default fixed offset-range width. A constant rather than a runtime
/// `NonZeroU64::new(..)` so that no `expect` is needed outside tests.
const DEFAULT_BATCH_OFFSET_RANGE: NonZeroU64 = match NonZeroU64::new(10_000) {
    Some(n) => n,
    None => NonZeroU64::MIN,
};

/// The shortest API key accepted.
const MIN_API_KEY_LEN: usize = 16;

/// Everything the ingestor needs to run.
///
/// Consumers themselves are runtime definitions ([`crate::consumers`]). The
/// topic, bucket and batch settings here are the **seeds** written to a store
/// that has never been written, and the defaults the API fills in.
#[derive(Debug, Clone)]
pub struct Config {
    /// Brokers and their security.
    pub kafka: KafkaConnection,
    /// The compacted topic holding consumer definitions.
    pub consumers_topic: String,
    /// Seed topics, in contract order: events, signals, logs.
    pub topics: Topics,
    /// Fixed offset-range width. See [`crate::batching`] for why it is fixed.
    pub batch_offset_range: NonZeroU64,
    /// How long to wait before flushing a partial trailing batch.
    pub batch_max_idle_ms: u64,
    /// The longest a consumed record waits before its partial range is
    /// uploaded, even while records keep arriving.
    pub batch_max_age_ms: u64,
    /// Split a range into parts above this many (estimated) bytes.
    pub batch_max_file_bytes: NonZeroU64,
    /// GCS staging bucket.
    pub gcs_bucket: String,
    /// Where `/livez`, `/readyz`, `/metrics` and `/v1/consumers` are served.
    pub ops_addr: std::net::SocketAddr,
    /// The key the consumer API requires in `X-API-Key`.
    pub api_key: Secret,
    /// How long stopping consumers may take before their final uploads are
    /// abandoned. See [`crate::supervisor`], "Stopping is bounded".
    pub stop_timeout_ms: u64,
    /// `host:port` of a GCS emulator, when running against the local stack.
    /// `None` means talk to real GCS — which is unverified locally, see
    /// `pulse-infra/docs/divergences.md`.
    pub storage_emulator_host: Option<String>,
}

/// The three ingestion topics.
#[derive(Debug, Clone)]
pub struct Topics {
    pub events: String,
    pub signals: String,
    pub logs: String,
}

impl Topics {
    /// All three, for subscribing in one call.
    #[must_use]
    pub fn all(&self) -> [&str; 3] {
        [&self.events, &self.signals, &self.logs]
    }
}

/// Every problem found while loading configuration.
///
/// Deliberately a list: reporting one missing variable per startup attempt
/// wastes an afternoon on a service with a dozen required settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError {
    pub problems: Vec<String>,
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(
            f,
            "invalid configuration ({} problem(s)):",
            self.problems.len()
        )?;
        for p in &self.problems {
            writeln!(f, "  - {p}")?;
        }
        write!(f, "see .env.example for the full set")
    }
}

impl std::error::Error for ConfigError {}

impl Config {
    /// What the API fills in when a create request leaves a field out.
    #[must_use]
    pub fn defaults(&self) -> Defaults {
        Defaults {
            bucket: self.gcs_bucket.clone(),
            range_size: self.batch_offset_range,
            max_file_bytes: self.batch_max_file_bytes,
            max_age_ms: self.batch_max_age_ms,
            idle_ms: self.batch_max_idle_ms,
        }
    }

    /// The definitions written to a store that has never been written.
    #[must_use]
    pub fn seeds(&self) -> Vec<ConsumerDef> {
        seeds(&self.topics.all(), &self.defaults())
    }

    /// Load from the process environment.
    ///
    /// Does not read a `.env` file: that is the binary's job, before calling
    /// this, so tests and containers can supply the environment directly.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(&|key| env::var(key).ok())
    }

    /// Load from any source of variables; [`Config::from_env`] passes the
    /// process environment.
    fn from_lookup(lookup: Lookup<'_>) -> Result<Self, ConfigError> {
        let mut problems = Vec::new();

        let bootstrap_servers = required(lookup, "KAFKA_BOOTSTRAP_SERVERS", &mut problems);
        let kafka_security = KafkaSecurity::from_lookup(lookup, &mut problems);
        let events = required(lookup, "KAFKA_TOPIC_EVENTS", &mut problems);
        let signals = required(lookup, "KAFKA_TOPIC_SIGNALS", &mut problems);
        let logs = required(lookup, "KAFKA_TOPIC_LOGS", &mut problems);
        let consumers_topic = required(lookup, "CONSUMERS_TOPIC", &mut problems);
        let gcs_bucket = required(lookup, "GCS_BUCKET", &mut problems);
        if lookup("KAFKA_CONSUMER_GROUP").is_some() {
            problems.push(
                "KAFKA_CONSUMER_GROUP is no longer used: each consumer has its own group, \
                 pulse-ingestor-<id>. Remove it"
                    .to_owned(),
            );
        }
        let before = problems.len();
        let api_key = read_secret(lookup, "API_KEY", "API_KEY_FILE", &mut problems);
        match &api_key {
            None if problems.len() == before => {
                problems.push("API_KEY or API_KEY_FILE is required".to_owned());
            }
            Some(k) if k.expose().len() < MIN_API_KEY_LEN => problems.push(format!(
                "API_KEY must be at least {MIN_API_KEY_LEN} characters"
            )),
            _ => {}
        }

        let batch_offset_range = parse_non_zero(
            lookup,
            "BATCH_OFFSET_RANGE",
            DEFAULT_BATCH_OFFSET_RANGE,
            &mut problems,
        );
        let batch_max_idle_ms = parse_or(lookup, "BATCH_MAX_IDLE_MS", 30_000, &mut problems);
        let batch_max_age_ms = parse_or(lookup, "BATCH_MAX_AGE_MS", 300_000, &mut problems);
        let batch_max_file_bytes = parse_non_zero(
            lookup,
            "BATCH_MAX_FILE_BYTES",
            DEFAULT_MAX_FILE_BYTES,
            &mut problems,
        );
        let ops_addr = parse_or(lookup, "OPS_ADDR", DEFAULT_OPS_ADDR, &mut problems);
        let stop_timeout_ms = parse_or(lookup, "STOP_TIMEOUT_MS", 25_000, &mut problems);

        let storage_emulator_host =
            lookup("STORAGE_EMULATOR_HOST").filter(|v| !v.trim().is_empty());

        if !problems.is_empty() {
            return Err(ConfigError { problems });
        }

        Ok(Self {
            kafka: KafkaConnection {
                bootstrap_servers: bootstrap_servers.unwrap_or_default(),
                security: kafka_security,
            },
            consumers_topic: consumers_topic.unwrap_or_default(),
            topics: Topics {
                events: events.unwrap_or_default(),
                signals: signals.unwrap_or_default(),
                logs: logs.unwrap_or_default(),
            },
            batch_offset_range,
            batch_max_idle_ms,
            batch_max_age_ms,
            batch_max_file_bytes,
            ops_addr,
            stop_timeout_ms,
            api_key: api_key.unwrap_or_else(|| Secret(String::new())),
            gcs_bucket: gcs_bucket.unwrap_or_default(),
            storage_emulator_host,
        })
    }
}

fn required(lookup: Lookup<'_>, key: &str, problems: &mut Vec<String>) -> Option<String> {
    match lookup(key) {
        Some(v) if !v.trim().is_empty() => Some(v),
        Some(_) => {
            problems.push(format!("{key} is set but empty"));
            None
        }
        None => {
            problems.push(format!("{key} is required and not set"));
            None
        }
    }
}

fn parse_or<T>(lookup: Lookup<'_>, key: &str, default: T, problems: &mut Vec<String>) -> T
where
    T: std::str::FromStr + Copy,
{
    match lookup(key) {
        None => default,
        Some(raw) => match raw.trim().parse::<T>() {
            Ok(v) => v,
            Err(_) => {
                problems.push(format!("{key}={raw:?} is not valid"));
                default
            }
        },
    }
}

fn parse_non_zero(
    lookup: Lookup<'_>,
    key: &str,
    fallback: NonZeroU64,
    problems: &mut Vec<String>,
) -> NonZeroU64 {
    match lookup(key) {
        None => fallback,
        Some(raw) => match raw.trim().parse::<u64>() {
            Ok(0) => {
                problems.push(format!(
                    "{key} must be greater than 0 (offset ranges cannot be empty)"
                ));
                fallback
            }
            Ok(v) => NonZeroU64::new(v).unwrap_or(fallback),
            Err(_) => {
                problems.push(format!("{key}={raw:?} is not a valid number"));
                fallback
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    // Every test reads from its own map through a `Lookup`, never from the
    // process environment. The environment is global and tests run on parallel
    // threads, so mutating it from a test is a data race.

    fn vars(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    fn load(pairs: &[(&str, &str)]) -> Result<Config, ConfigError> {
        let map = vars(pairs);
        Config::from_lookup(&|k| map.get(k).cloned())
    }

    const COMPLETE: &[(&str, &str)] = &[
        ("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
        ("KAFKA_TOPIC_EVENTS", "ingestion-events"),
        ("KAFKA_TOPIC_SIGNALS", "ingestion-signals"),
        ("KAFKA_TOPIC_LOGS", "ingestion-logs"),
        ("CONSUMERS_TOPIC", "pulse-ingestor-consumers"),
        ("GCS_BUCKET", "pulse-staging-local"),
        ("API_KEY", "local-dev-key-0123456789"),
    ];

    #[test]
    fn missing_required_key_is_reported_by_name() {
        let mut problems = Vec::new();
        let got = required(&|_| None, "PULSE_TEST_DEFINITELY_UNSET_KEY", &mut problems);
        assert!(got.is_none());
        assert_eq!(problems.len(), 1);
        assert!(problems[0].contains("PULSE_TEST_DEFINITELY_UNSET_KEY"));
        assert!(problems[0].contains("required"));
    }

    #[test]
    fn unparsable_number_is_reported_and_falls_back() {
        let mut problems = Vec::new();
        let map = vars(&[("PULSE_TEST_BAD_NUMBER", "not-a-number")]);
        let got: u64 = parse_or(
            &|k| map.get(k).cloned(),
            "PULSE_TEST_BAD_NUMBER",
            42,
            &mut problems,
        );

        assert_eq!(
            got, 42,
            "falls back so the error list stays the failure path"
        );
        assert_eq!(problems.len(), 1);
        assert!(problems[0].contains("is not valid"));
    }

    #[test]
    fn absent_optional_number_uses_its_default_silently() {
        let mut problems = Vec::new();
        let got: u64 = parse_or(&|_| None, "PULSE_TEST_ANOTHER_UNSET_KEY", 7, &mut problems);
        assert_eq!(got, 7);
        assert!(problems.is_empty(), "a default is not a problem");
    }

    #[test]
    fn zero_offset_range_is_rejected() {
        let mut problems = Vec::new();
        let map = vars(&[("PULSE_TEST_ZERO_RANGE", "0")]);
        let got = parse_non_zero(
            &|k| map.get(k).cloned(),
            "PULSE_TEST_ZERO_RANGE",
            DEFAULT_BATCH_OFFSET_RANGE,
            &mut problems,
        );

        assert_eq!(got.get(), 10_000);
        assert_eq!(problems.len(), 1);
        assert!(
            problems[0].contains("greater than 0"),
            "a zero range would divide by zero and name every object identically"
        );
    }

    #[test]
    fn all_problems_are_collected_not_just_the_first() {
        let mut problems = Vec::new();
        let _ = required(&|_| None, "PULSE_TEST_UNSET_ONE", &mut problems);
        let _ = required(&|_| None, "PULSE_TEST_UNSET_TWO", &mut problems);
        let _ = required(&|_| None, "PULSE_TEST_UNSET_THREE", &mut problems);
        assert_eq!(
            problems.len(),
            3,
            "one restart per missing var is not a workflow"
        );
    }

    #[test]
    fn a_complete_environment_loads_with_defaults_for_tunables() {
        let config = load(COMPLETE).expect("a complete environment should load");
        assert_eq!(config.topics.events, "ingestion-events");
        assert_eq!(config.batch_offset_range, DEFAULT_BATCH_OFFSET_RANGE);
        assert_eq!(config.batch_max_idle_ms, 30_000);
        assert_eq!(config.batch_max_age_ms, 300_000);
        assert_eq!(config.ops_addr.to_string(), "0.0.0.0:8081");
        assert_eq!(config.storage_emulator_host, None);
        assert_eq!(config.batch_max_file_bytes, DEFAULT_MAX_FILE_BYTES);
        assert_eq!(config.consumers_topic, "pulse-ingestor-consumers");
        assert_eq!(
            config.stop_timeout_ms, 25_000,
            "inside Kubernetes' default 30 s grace period"
        );
    }

    #[test]
    fn the_seeds_are_the_three_topics_with_the_configured_defaults() {
        let mut pairs = COMPLETE.to_vec();
        pairs.push(("BATCH_MAX_FILE_BYTES", "2097152"));
        let config = load(&pairs).unwrap();
        let seeds = config.seeds();
        let ids: Vec<&str> = seeds.iter().map(|d| d.id.as_str()).collect();
        assert_eq!(
            ids,
            ["ingestion-events", "ingestion-signals", "ingestion-logs"]
        );
        assert!(seeds.iter().all(|d| d.max_file_bytes.get() == 2_097_152));
        assert!(seeds.iter().all(|d| d.bucket == "pulse-staging-local"));
    }

    #[test]
    fn the_old_group_setting_is_reported_rather_than_ignored() {
        let mut pairs = COMPLETE.to_vec();
        pairs.push(("KAFKA_CONSUMER_GROUP", "pulse-ingestor-local"));
        let err = load(&pairs).unwrap_err();
        assert!(err.problems[0].contains("pulse-ingestor-<id>"));
    }

    #[test]
    fn a_short_api_key_is_rejected() {
        let pairs: Vec<_> = COMPLETE
            .iter()
            .map(|(k, v)| {
                if *k == "API_KEY" {
                    (*k, "short")
                } else {
                    (*k, *v)
                }
            })
            .collect();
        let err = load(&pairs).unwrap_err();
        assert!(err.problems[0].contains("at least 16"));
    }

    #[test]
    fn an_empty_environment_reports_every_required_key_at_once() {
        let err = load(&[]).expect_err("nothing set must not load");
        assert_eq!(err.problems.len(), COMPLETE.len());
    }

    #[test]
    fn a_blank_emulator_host_means_real_gcs() {
        let mut pairs = COMPLETE.to_vec();
        pairs.push(("STORAGE_EMULATOR_HOST", "  "));
        let config = load(&pairs).expect("should load");
        assert_eq!(config.storage_emulator_host, None);
    }

    #[test]
    fn error_display_lists_every_problem() {
        let err = ConfigError {
            problems: vec!["A is required".into(), "B is required".into()],
        };
        let text = err.to_string();
        assert!(text.contains("2 problem(s)"));
        assert!(text.contains("A is required"));
        assert!(text.contains("B is required"));
    }

    #[test]
    fn topics_subscribe_in_contract_order() {
        let t = Topics {
            events: "ingestion-events".into(),
            signals: "ingestion-signals".into(),
            logs: "ingestion-logs".into(),
        };
        assert_eq!(
            t.all(),
            ["ingestion-events", "ingestion-signals", "ingestion-logs"]
        );
    }
}
