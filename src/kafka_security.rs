//! Kafka connection security: TLS and SASL, applied to the consumer.
//!
//! Adapted from the `udp-gnome` prototype. Locally every broker is PLAINTEXT, so
//! the default is `plaintext` and nothing here is exercised against a real
//! broker until the dev deployment. What *is* tested here is the mapping from
//! environment to librdkafka keys, and that misconfiguration is reported at
//! startup rather than as an unexplained connection failure.
//!
//! # No Kerberos
//!
//! SASL `PLAIN` and `SCRAM-SHA-256/512` are built into librdkafka (SCRAM needs
//! OpenSSL, which the `ssl-vendored` feature compiles in). `GSSAPI` would need
//! the system Cyrus SASL library, which is why the old `kafka-tls` feature no
//! longer built. It is rejected here rather than half-supported.

use std::path::PathBuf;

use crate::config::{Lookup, Secret, read_secret};

/// librdkafka's `security.protocol`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Protocol {
    Plaintext,
    Ssl,
    SaslPlaintext,
    SaslSsl,
}

impl Protocol {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Plaintext => "plaintext",
            Self::Ssl => "ssl",
            Self::SaslPlaintext => "sasl_plaintext",
            Self::SaslSsl => "sasl_ssl",
        }
    }

    const fn uses_sasl(self) -> bool {
        matches!(self, Self::SaslPlaintext | Self::SaslSsl)
    }
}

/// SASL credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sasl {
    pub mechanism: String,
    pub username: String,
    pub password: Secret,
}

/// PEM file locations for TLS. All optional: with none set, librdkafka uses
/// the system trust store.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SslFiles {
    pub ca: Option<PathBuf>,
    pub cert: Option<PathBuf>,
    pub key: Option<PathBuf>,
}

/// How the consumer authenticates to and encrypts traffic with the brokers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaSecurity {
    pub protocol: Protocol,
    pub sasl: Option<Sasl>,
    pub ssl: SslFiles,
}

impl Default for KafkaSecurity {
    fn default() -> Self {
        Self {
            protocol: Protocol::Plaintext,
            sasl: None,
            ssl: SslFiles::default(),
        }
    }
}

const MECHANISMS: [&str; 3] = ["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"];

const PROTOCOL: &str = "KAFKA_SECURITY_PROTOCOL";
const MECHANISM: &str = "KAFKA_SASL_MECHANISM";
const USERNAME: &str = "KAFKA_SASL_USERNAME";
const PASSWORD: &str = "KAFKA_SASL_PASSWORD";
const PASSWORD_FILE: &str = "KAFKA_SASL_PASSWORD_FILE";

impl KafkaSecurity {
    /// Read the security settings, adding every problem found to `problems`.
    ///
    /// Returns the plaintext default alongside any problems, so the caller can
    /// keep collecting errors from other settings before failing.
    pub(crate) fn from_lookup(lookup: Lookup<'_>, problems: &mut Vec<String>) -> Self {
        let val = |k: &str| {
            lookup(k)
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
        };

        let protocol = match val(PROTOCOL).map(|s| s.to_ascii_lowercase()).as_deref() {
            None | Some("plaintext") => Protocol::Plaintext,
            Some("ssl") => Protocol::Ssl,
            Some("sasl_plaintext") => Protocol::SaslPlaintext,
            Some("sasl_ssl") => Protocol::SaslSsl,
            Some(other) => {
                problems.push(format!(
                    "{PROTOCOL}={other:?} is not one of plaintext, ssl, sasl_plaintext, sasl_ssl"
                ));
                return Self::default();
            }
        };

        let mechanism = val(MECHANISM);
        let sasl = if protocol.uses_sasl() {
            match &mechanism {
                None => problems.push(format!("{MECHANISM} is required with {PROTOCOL}=sasl_*")),
                Some(m) if !MECHANISMS.contains(&m.as_str()) => problems.push(format!(
                    "{MECHANISM}={m:?} is not one of {} (GSSAPI/Kerberos is not supported)",
                    MECHANISMS.join(", ")
                )),
                Some(_) => {}
            }
            let username = val(USERNAME);
            if username.is_none() {
                problems.push(format!("{USERNAME} is required with {PROTOCOL}=sasl_*"));
            }
            // Only "missing" when read_secret found nothing wrong: if both keys
            // were set or the file was unreadable, that is the problem to report.
            let before = problems.len();
            let password = read_secret(lookup, PASSWORD, PASSWORD_FILE, problems);
            if password.is_none() && problems.len() == before {
                problems.push(format!(
                    "{PASSWORD} or {PASSWORD_FILE} is required with {PROTOCOL}=sasl_*"
                ));
            }
            match (mechanism, username, password) {
                (Some(mechanism), Some(username), Some(password)) => Some(Sasl {
                    mechanism,
                    username,
                    password,
                }),
                _ => None,
            }
        } else {
            if mechanism.is_some() {
                problems.push(format!(
                    "{MECHANISM} is set but {PROTOCOL} is not sasl_plaintext or sasl_ssl"
                ));
            }
            None
        };

        Self {
            protocol,
            sasl,
            ssl: SslFiles {
                ca: val("KAFKA_SSL_CA_LOCATION").map(PathBuf::from),
                cert: val("KAFKA_SSL_CERT_LOCATION").map(PathBuf::from),
                key: val("KAFKA_SSL_KEY_LOCATION").map(PathBuf::from),
            },
        }
    }

    /// Set the librdkafka security keys on `cfg`.
    pub fn apply(&self, cfg: &mut rdkafka::ClientConfig) {
        cfg.set("security.protocol", self.protocol.as_str());
        if let Some(s) = &self.sasl {
            cfg.set("sasl.mechanism", &s.mechanism)
                .set("sasl.username", &s.username)
                .set("sasl.password", s.password.expose());
        }
        for (key, path) in [
            ("ssl.ca.location", &self.ssl.ca),
            ("ssl.certificate.location", &self.ssl.cert),
            ("ssl.key.location", &self.ssl.key),
        ] {
            if let Some(p) = path {
                cfg.set(key, p.to_string_lossy());
            }
        }
    }

    /// The protocol, for the startup log line. Never includes credentials.
    #[must_use]
    pub const fn describe(&self) -> &'static str {
        self.protocol.as_str()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn load(pairs: &[(&str, &str)]) -> (KafkaSecurity, Vec<String>) {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        let mut problems = Vec::new();
        let sec = KafkaSecurity::from_lookup(&|k| map.get(k).cloned(), &mut problems);
        (sec, problems)
    }

    fn applied(sec: &KafkaSecurity) -> rdkafka::ClientConfig {
        let mut cfg = rdkafka::ClientConfig::new();
        sec.apply(&mut cfg);
        cfg
    }

    #[test]
    fn default_is_plaintext_with_no_other_keys() {
        let (sec, problems) = load(&[]);
        assert!(problems.is_empty());
        let cfg = applied(&sec);
        assert_eq!(cfg.get("security.protocol"), Some("plaintext"));
        assert_eq!(cfg.get("sasl.username"), None);
        assert_eq!(cfg.get("ssl.ca.location"), None);
    }

    #[test]
    fn sasl_ssl_with_scram_maps_every_key() {
        let (sec, problems) = load(&[
            (PROTOCOL, "SASL_SSL"),
            (MECHANISM, "SCRAM-SHA-512"),
            (USERNAME, "u"),
            (PASSWORD, "p"),
            ("KAFKA_SSL_CA_LOCATION", "/ca.pem"),
        ]);
        assert!(problems.is_empty(), "{problems:?}");
        let cfg = applied(&sec);
        assert_eq!(cfg.get("security.protocol"), Some("sasl_ssl"));
        assert_eq!(cfg.get("sasl.mechanism"), Some("SCRAM-SHA-512"));
        assert_eq!(cfg.get("sasl.username"), Some("u"));
        assert_eq!(cfg.get("sasl.password"), Some("p"));
        assert_eq!(cfg.get("ssl.ca.location"), Some("/ca.pem"));
    }

    #[test]
    fn mutual_tls_files_are_mapped() {
        let (sec, problems) = load(&[
            (PROTOCOL, "ssl"),
            ("KAFKA_SSL_CERT_LOCATION", "/c.pem"),
            ("KAFKA_SSL_KEY_LOCATION", "/k.pem"),
        ]);
        assert!(problems.is_empty());
        let cfg = applied(&sec);
        assert_eq!(cfg.get("ssl.certificate.location"), Some("/c.pem"));
        assert_eq!(cfg.get("ssl.key.location"), Some("/k.pem"));
    }

    #[test]
    fn the_password_file_is_read_verbatim_minus_the_trailing_newline() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("pw");
        std::fs::write(&file, "p=a#b c\n").unwrap();
        let path = file.to_string_lossy().to_string();
        let (sec, problems) = load(&[
            (PROTOCOL, "sasl_plaintext"),
            (MECHANISM, "PLAIN"),
            (USERNAME, "u"),
            (PASSWORD_FILE, &path),
        ]);
        assert!(problems.is_empty(), "{problems:?}");
        assert_eq!(applied(&sec).get("sasl.password"), Some("p=a#b c"));
    }

    #[test]
    fn missing_sasl_settings_are_all_reported_together() {
        let (_, problems) = load(&[(PROTOCOL, "sasl_ssl")]);
        assert_eq!(problems.len(), 3, "{problems:?}");
        for key in [MECHANISM, USERNAME, PASSWORD] {
            assert!(
                problems.iter().any(|p| p.contains(key)),
                "{key} missing from {problems:?}"
            );
        }
    }

    #[test]
    fn both_password_and_password_file_is_ambiguous() {
        let (_, problems) = load(&[
            (PROTOCOL, "sasl_ssl"),
            (MECHANISM, "PLAIN"),
            (USERNAME, "u"),
            (PASSWORD, "p"),
            (PASSWORD_FILE, "/pw"),
        ]);
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].contains("both"));
    }

    #[test]
    fn a_mechanism_without_a_sasl_protocol_is_rejected() {
        let (_, problems) = load(&[(PROTOCOL, "ssl"), (MECHANISM, "PLAIN")]);
        assert_eq!(problems.len(), 1);
        assert!(problems[0].contains(MECHANISM));
    }

    #[test]
    fn unknown_protocols_and_kerberos_are_rejected() {
        let (_, problems) = load(&[(PROTOCOL, "tls")]);
        assert!(problems[0].contains(PROTOCOL));

        let (_, problems) = load(&[
            (PROTOCOL, "sasl_ssl"),
            (MECHANISM, "GSSAPI"),
            (USERNAME, "u"),
            (PASSWORD, "p"),
        ]);
        assert_eq!(problems.len(), 1);
        assert!(problems[0].contains("GSSAPI"));
    }

    #[test]
    fn debug_output_never_contains_the_password() {
        let (sec, _) = load(&[
            (PROTOCOL, "sasl_ssl"),
            (MECHANISM, "PLAIN"),
            (USERNAME, "u"),
            (PASSWORD, "supersecretpw"),
        ]);
        assert!(!format!("{sec:?}").contains("supersecretpw"));
    }
}
