use std::collections::{HashMap, HashSet};
use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub state_file: Option<StateFileConfig>,
    #[serde(default)]
    pub api: Option<ApiConfig>,
    #[serde(default)]
    pub panel: Option<PanelConfig>,
    #[serde(default)]
    pub total_quota: Option<ByteSize>,
    #[serde(default)]
    pub accounting: Accounting,
    /// Single-user shorthand: top-level rules become a user named
    /// "default". Mutually exclusive with `users`.
    #[serde(default)]
    pub rules: Vec<Rule>,
    #[serde(default)]
    pub users: Vec<UserConfig>,
    #[serde(skip)]
    pub single_user: bool,
}

impl Config {
    pub fn panel(&self) -> Option<&PanelConfig> {
        self.panel.as_ref().filter(|panel| panel.enabled)
    }
}

/// Optional usage persistence. Omitting the whole section keeps counters
/// in memory only, so they reset on restart.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StateFileConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_state_path")]
    pub path: PathBuf,
    #[serde(default = "default_flush_secs")]
    pub flush_secs: u64,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiConfig {
    pub listen: SocketAddr,
    #[serde(default)]
    pub token: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PanelConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_panel_listen")]
    pub listen: SocketAddr,
    #[serde(default)]
    pub token: String,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
    #[serde(default = "default_panel_path")]
    pub path: PathBuf,
}

impl PanelConfig {
    pub fn has_token(&self) -> bool {
        !self.token.is_empty()
    }

    pub fn has_login(&self) -> bool {
        !self.username.is_empty() && !self.password.is_empty()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Accounting {
    #[serde(default)]
    pub mode: Mode,
    #[serde(default)]
    pub metering: Metering,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote: Option<RemoteConfig>,
}

impl Accounting {
    pub fn active_remote(&self) -> Option<&RemoteConfig> {
        self.remote.as_ref().filter(|_| self.mode == Mode::Remote)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    #[default]
    Offline,
    Remote,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Metering {
    #[default]
    Max,
    Sum,
    Download,
}

impl Metering {
    pub fn bill(self, upload: u64, download: u64) -> u64 {
        match self {
            Metering::Max => upload.max(download),
            Metering::Sum => upload.saturating_add(download),
            Metering::Download => download,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Provider {
    Volcengine,
}

#[derive(Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteConfig {
    pub provider: Provider,
    #[serde(default)]
    pub access_key: String,
    #[serde(default)]
    pub secret_key: String,
    #[serde(default)]
    pub regions: Vec<String>,
    #[serde(default = "default_sync_secs")]
    pub interval_secs: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub packages: Vec<String>,
}

impl fmt::Debug for RemoteConfig {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("RemoteConfig")
            .field("provider", &self.provider)
            .field("access_key", &self.access_key)
            .field("secret_key", &"<redacted>")
            .field("regions", &self.regions)
            .field("interval_secs", &self.interval_secs)
            .field("packages", &self.packages)
            .finish()
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct UserConfig {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota: Option<ByteSize>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub packages: Vec<String>,
    pub rules: Vec<Rule>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Rule {
    pub listen: SocketAddr,
    pub target: String,
    /// Backup targets tried in priority order when the target above is
    /// unreachable. Accepts a single string or a list of strings.
    #[serde(
        default,
        deserialize_with = "string_or_strings",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub fallback: Vec<String>,
    #[serde(default, skip_serializing_if = "FallbackOptions::is_default")]
    pub fallback_options: FallbackOptions,
    /// Health check interval (seconds) for rules with fallbacks; also the
    /// retry cooldown for UDP-only rules, which cannot be probed.
    #[serde(
        default = "default_check_secs",
        skip_serializing_if = "is_default_check_secs"
    )]
    pub check_secs: u64,
    #[serde(default, skip_serializing_if = "Protocol::is_both")]
    pub protocol: Protocol,
    #[serde(default = "default_true", skip_serializing_if = "is_true")]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct FallbackOptions {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub race_delay_ms: Option<std::num::NonZeroU16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recovery_successes: Option<std::num::NonZeroU8>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub separate_health: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub keep_udp_sessions: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub udp_trial: bool,
}

impl FallbackOptions {
    fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

fn string_or_strings<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<String>, D::Error> {
    struct Visitor;

    impl<'de> serde::de::Visitor<'de> for Visitor {
        type Value = Vec<String>;

        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a target string or a list of target strings")
        }

        fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Vec<String>, E> {
            Ok(vec![v.to_owned()])
        }

        fn visit_seq<A: serde::de::SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> Result<Vec<String>, A::Error> {
            let mut targets = Vec::new();
            while let Some(target) = seq.next_element()? {
                targets.push(target);
            }
            Ok(targets)
        }
    }

    deserializer.deserialize_any(Visitor)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Protocol {
    #[default]
    Both,
    Tcp,
    Udp,
}

impl fmt::Display for Protocol {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Protocol::Both => "tcp+udp",
            Protocol::Tcp => "tcp",
            Protocol::Udp => "udp",
        })
    }
}

impl Protocol {
    pub fn tcp(self) -> bool {
        matches!(self, Protocol::Both | Protocol::Tcp)
    }

    pub fn udp(self) -> bool {
        matches!(self, Protocol::Both | Protocol::Udp)
    }

    fn is_both(&self) -> bool {
        matches!(self, Protocol::Both)
    }
}

/// Accepts an IP literal with port, or a `host:port` shape whose hostname is
/// resolved at connect time (see `dns::resolve`).
fn check_target(target: &str) -> Result<(), String> {
    if target.parse::<SocketAddr>().is_ok() {
        return Ok(());
    }
    crate::dns::split_target(target).map(|_| ())
}

fn default_state_path() -> PathBuf {
    PathBuf::from("state.db")
}

fn default_flush_secs() -> u64 {
    10
}

fn default_true() -> bool {
    true
}

fn is_true(value: &bool) -> bool {
    *value
}

fn default_check_secs() -> u64 {
    10
}

fn is_default_check_secs(secs: &u64) -> bool {
    *secs == default_check_secs()
}

fn default_panel_listen() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 8888))
}

fn default_panel_path() -> PathBuf {
    PathBuf::from("panel.json")
}

fn default_sync_secs() -> u64 {
    600
}

const MIN_SYNC_SECS: u64 = 60;

/// A byte count that deserializes from either a plain integer (bytes) or a
/// human-readable string like "500MB" / "10GB" / "1.5TB" (1024-based).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteSize(pub u64);

impl<'de> Deserialize<'de> for ByteSize {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;

        impl serde::de::Visitor<'_> for Visitor {
            type Value = ByteSize;

            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a byte count (integer) or a size string like \"10GB\"")
            }

            fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<ByteSize, E> {
                Ok(ByteSize(v))
            }

            fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<ByteSize, E> {
                u64::try_from(v)
                    .map(ByteSize)
                    .map_err(|_| E::custom("byte size cannot be negative"))
            }

            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<ByteSize, E> {
                parse_size(v).map(ByteSize).map_err(E::custom)
            }
        }

        deserializer.deserialize_any(Visitor)
    }
}

impl Serialize for ByteSize {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        const UNITS: [(u64, &str); 4] = [
            (1 << 40, "TB"),
            (1 << 30, "GB"),
            (1 << 20, "MB"),
            (1 << 10, "KB"),
        ];
        match UNITS
            .iter()
            .find(|(size, _)| self.0 != 0 && self.0.is_multiple_of(*size))
        {
            Some((size, unit)) => serializer.collect_str(&format_args!("{}{unit}", self.0 / size)),
            None => serializer.serialize_u64(self.0),
        }
    }
}

/// Parses "1024", "500MB", "10 GiB", "1.5TB" etc. into bytes (1024-based).
pub fn parse_size(s: &str) -> Result<u64, String> {
    let s = s.trim();
    let split = s
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(s.len());
    let (num, unit) = s.split_at(split);
    let num: f64 = num.parse().map_err(|_| format!("invalid size: {s:?}"))?;
    let unit = unit.trim().to_ascii_uppercase();
    let mult: u64 = match unit.as_str() {
        "" | "B" => 1,
        "K" | "KB" | "KIB" => 1 << 10,
        "M" | "MB" | "MIB" => 1 << 20,
        "G" | "GB" | "GIB" => 1 << 30,
        "T" | "TB" | "TIB" => 1u64 << 40,
        _ => return Err(format!("unknown size unit {unit:?} in {s:?}")),
    };
    let bytes = num * mult as f64;
    if !bytes.is_finite() || bytes < 0.0 || bytes > u64::MAX as f64 {
        return Err(format!("size out of range: {s:?}"));
    }
    Ok(bytes as u64)
}

pub fn format_size(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        return format!("{bytes}B");
    }
    format!("{value:.2}{}", UNITS[unit])
}

pub fn check(config: Config) -> Result<Config, String> {
    finalize(config)
}

pub fn parse(raw: &str, path: &Path) -> Result<Config, String> {
    let ext = path.extension().and_then(|e| e.to_str()).unwrap_or("");
    let config: Config = if ext.eq_ignore_ascii_case("yaml") || ext.eq_ignore_ascii_case("yml") {
        serde_yaml_ng::from_str(raw)
            .map_err(|e| format!("invalid config {}: {e}", path.display()))?
    } else {
        // JSON5: a JSON superset with comments, trailing commas, unquoted
        // keys, and single-quoted strings.
        json5::from_str(raw).map_err(|e| format!("invalid config {}: {e}", path.display()))?
    };
    finalize(config)
}

/// Folds the single-user shorthand into `users`, then validates.
fn finalize(mut config: Config) -> Result<Config, String> {
    if !config.rules.is_empty() {
        if !config.users.is_empty() {
            return Err("top-level rules and users cannot both be set".into());
        }
        config.users.push(UserConfig {
            name: "default".into(),
            quota: None,
            packages: Vec::new(),
            rules: std::mem::take(&mut config.rules),
        });
        config.single_user = true;
    }
    validate(&config)?;
    Ok(config)
}

fn validate(config: &Config) -> Result<(), String> {
    if config.users.is_empty() && config.panel().is_none() {
        return Err("config has no users or rules; add some or enable the panel".into());
    }
    if config.single_user && config.users.len() > 1 {
        return Err("single-user mode allows only one user".into());
    }
    if let Some(state) = &config.state_file
        && state.flush_secs == 0
    {
        return Err("state_file flush_secs must be at least 1".into());
    }

    let mut names = HashSet::new();
    let mut tcp_listens = HashSet::new();
    let mut udp_listens = HashSet::new();
    if let Some(api) = &config.api {
        tcp_listens.insert(api.listen);
    }
    if let Some(panel) = config.panel() {
        if panel.username.is_empty() != panel.password.is_empty() {
            return Err("panel username and password must be set together".into());
        }
        if !tcp_listens.insert(panel.listen) {
            return Err(format!("duplicate TCP listen address {}", panel.listen));
        }
    }

    for user in &config.users {
        if user.name.is_empty() {
            return Err("user name cannot be empty".into());
        }
        if !names.insert(&user.name) {
            return Err(format!("duplicate user name {:?}", user.name));
        }
        for rule in &user.rules {
            if !rule.enabled {
                continue;
            }
            if rule.target.is_empty() {
                return Err(format!("user {:?}: rule target cannot be empty", user.name));
            }
            if rule.fallback.iter().any(String::is_empty) {
                return Err(format!(
                    "user {:?}: rule fallback target cannot be empty",
                    user.name
                ));
            }
            for target in std::iter::once(&rule.target).chain(&rule.fallback) {
                check_target(target).map_err(|e| format!("user {:?}: {e}", user.name))?;
            }
            if rule.check_secs == 0 {
                return Err(format!(
                    "user {:?}: rule check_secs must be at least 1",
                    user.name
                ));
            }
            if rule.tag.as_deref() == Some("") {
                return Err(format!("user {:?}: rule tag cannot be empty", user.name));
            }
            if rule.protocol.tcp() && !tcp_listens.insert(rule.listen) {
                return Err(format!("duplicate TCP listen address {}", rule.listen));
            }
            if rule.protocol.udp() && !udp_listens.insert(rule.listen) {
                return Err(format!("duplicate UDP listen address {}", rule.listen));
            }
        }
    }

    validate_accounting(config)
}

fn validate_accounting(config: &Config) -> Result<(), String> {
    let accounting = &config.accounting;
    let mut packages = HashSet::new();
    let shared = accounting.remote.iter().flat_map(|remote| &remote.packages);
    let owned = config.users.iter().flat_map(|user| &user.packages);
    for id in shared.chain(owned) {
        if id.trim().is_empty() {
            return Err("traffic package id cannot be empty".into());
        }
        if !packages.insert(id) {
            return Err(format!("traffic package {id:?} is listed more than once"));
        }
    }
    if let Some(remote) = &accounting.remote {
        if remote.interval_secs < MIN_SYNC_SECS {
            return Err(format!(
                "remote interval_secs must be at least {MIN_SYNC_SECS}"
            ));
        }
        if remote.regions.iter().any(|region| region.trim().is_empty()) {
            return Err("remote region cannot be empty".into());
        }
    }
    if accounting.mode == Mode::Remote {
        let Some(remote) = &accounting.remote else {
            return Err("remote accounting needs a remote section".into());
        };
        if remote.access_key.is_empty() || remote.secret_key.is_empty() {
            return Err("remote accounting needs access_key and secret_key".into());
        }
        if remote.regions.is_empty() {
            return Err("remote accounting needs at least one region".into());
        }
    }
    Ok(())
}

/// Returns the effective quota (bytes) per user: an explicit `quota` wins;
/// users without one split `total_quota` evenly. With neither, the user is
/// unlimited (`None`): usage is tracked but never enforced.
pub fn resolve_quotas(config: &Config) -> HashMap<String, Option<u64>> {
    let unset = config.users.iter().filter(|u| u.quota.is_none()).count() as u64;
    let share = config
        .total_quota
        .filter(|_| unset > 0)
        .map(|ByteSize(total)| total / unset);

    config
        .users
        .iter()
        .map(|u| (u.name.clone(), u.quota.map(|q| q.0).or(share)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn load(path: &Path) -> Result<Config, String> {
        parse(&std::fs::read_to_string(path).unwrap(), path)
    }

    fn parse_config(json: &str) -> Result<Config, String> {
        let config: Config = json5::from_str(json).map_err(|e| e.to_string())?;
        finalize(config)
    }

    #[test]
    fn parse_size_variants() {
        assert_eq!(parse_size("1024").unwrap(), 1024);
        assert_eq!(parse_size("1KB").unwrap(), 1024);
        assert_eq!(parse_size("500MB").unwrap(), 500 << 20);
        assert_eq!(parse_size("10GB").unwrap(), 10 << 30);
        assert_eq!(parse_size("10 GiB").unwrap(), 10 << 30);
        assert_eq!(parse_size("1tb").unwrap(), 1 << 40);
        assert_eq!(
            parse_size("1.5GB").unwrap(),
            (1.5 * (1u64 << 30) as f64) as u64
        );
        assert!(parse_size("10XB").is_err());
        assert!(parse_size("abc").is_err());
        assert!(parse_size("").is_err());
    }

    #[test]
    fn format_size_auto_units() {
        assert_eq!(format_size(0), "0B");
        assert_eq!(format_size(413), "413B");
        assert_eq!(format_size(11568), "11.30KB");
        assert_eq!(format_size(52428800), "50.00MB");
        assert_eq!(format_size(875099586560), "815.00GB");
        assert_eq!(format_size(52417232), "49.99MB");
        assert_eq!(format_size(2 << 40), "2.00TB");
    }

    #[test]
    fn quota_from_number_or_string() {
        let config = parse_config(
            r#"{
                "users": [
                    {"name": "a", "quota": 1048576, "rules": [{"listen": "0.0.0.0:1", "target": "x:1"}]},
                    {"name": "b", "quota": "1MB", "rules": [{"listen": "0.0.0.0:2", "target": "x:1"}]}
                ]
            }"#,
        )
        .unwrap();
        let quotas = resolve_quotas(&config);
        assert_eq!(quotas["a"], Some(1 << 20));
        assert_eq!(quotas["b"], Some(1 << 20));
    }

    #[test]
    fn total_quota_split_evenly_among_unset() {
        let config = parse_config(
            r#"{
                "total_quota": "100GB",
                "users": [
                    {"name": "a", "quota": "30GB", "rules": [{"listen": "0.0.0.0:1", "target": "x:1"}]},
                    {"name": "b", "rules": [{"listen": "0.0.0.0:2", "target": "x:1"}]},
                    {"name": "c", "rules": [{"listen": "0.0.0.0:3", "target": "x:1"}]}
                ]
            }"#,
        )
        .unwrap();
        let quotas = resolve_quotas(&config);
        assert_eq!(quotas["a"], Some(30u64 << 30));
        assert_eq!(quotas["b"], Some(50u64 << 30));
        assert_eq!(quotas["c"], Some(50u64 << 30));
    }

    #[test]
    fn missing_quota_and_total_means_unlimited() {
        let config = parse_config(
            r#"{
                "users": [
                    {"name": "a", "rules": [{"listen": "0.0.0.0:1", "target": "x:1"}]},
                    {"name": "b", "quota": "1MB", "rules": [{"listen": "0.0.0.0:2", "target": "x:1"}]}
                ]
            }"#,
        )
        .unwrap();
        let quotas = resolve_quotas(&config);
        assert_eq!(quotas["a"], None);
        assert_eq!(quotas["b"], Some(1 << 20));
    }

    #[test]
    fn duplicate_user_name_is_error() {
        let err = parse_config(
            r#"{
                "total_quota": 1,
                "users": [
                    {"name": "a", "rules": [{"listen": "0.0.0.0:1", "target": "x:1"}]},
                    {"name": "a", "rules": [{"listen": "0.0.0.0:2", "target": "x:1"}]}
                ]
            }"#,
        )
        .unwrap_err();
        assert!(err.contains("duplicate user"), "{err}");
    }

    #[test]
    fn duplicate_listen_conflicts_by_protocol() {
        // Same port on tcp and udp is fine.
        parse_config(
            r#"{
                "total_quota": 1,
                "users": [
                    {"name": "a", "rules": [{"listen": "0.0.0.0:1", "target": "x:1", "protocol": "tcp"}]},
                    {"name": "b", "rules": [{"listen": "0.0.0.0:1", "target": "x:1", "protocol": "udp"}]}
                ]
            }"#,
        )
        .unwrap();
        // Default protocol "both" collides with an existing tcp listener.
        let err = parse_config(
            r#"{
                "total_quota": 1,
                "users": [
                    {"name": "a", "rules": [{"listen": "0.0.0.0:1", "target": "x:1", "protocol": "tcp"}]},
                    {"name": "b", "rules": [{"listen": "0.0.0.0:1", "target": "x:1"}]}
                ]
            }"#,
        )
        .unwrap_err();
        assert!(err.contains("duplicate TCP"), "{err}");
    }

    #[test]
    fn rule_tag_parses_and_defaults_none() {
        let config = parse_config(
            r#"{
                "total_quota": 1,
                "users": [
                    {"name": "a", "rules": [
                        {"listen": "0.0.0.0:1", "target": "x:1", "tag": "web"},
                        {"listen": "0.0.0.0:2", "target": "x:1"}
                    ]}
                ]
            }"#,
        )
        .unwrap();
        assert_eq!(config.users[0].rules[0].tag.as_deref(), Some("web"));
        assert_eq!(config.users[0].rules[1].tag, None);
    }

    #[test]
    fn empty_rule_tag_is_error() {
        let err = parse_config(
            r#"{
                "total_quota": 1,
                "users": [
                    {"name": "a", "rules": [{"listen": "0.0.0.0:1", "target": "x:1", "tag": ""}]}
                ]
            }"#,
        )
        .unwrap_err();
        assert!(err.contains("tag cannot be empty"), "{err}");
    }

    #[test]
    fn disabled_rules_do_not_conflict() {
        parse_config(
            r#"{
                "total_quota": 1,
                "users": [
                    {"name": "a", "rules": [{"listen": "0.0.0.0:1", "target": "x:1", "enabled": false}]},
                    {"name": "b", "rules": [{"listen": "0.0.0.0:1", "target": "x:1"}]}
                ]
            }"#,
        )
        .unwrap();
    }

    #[test]
    fn fallback_options_roundtrip_and_defaults_stay_implicit() {
        let json = r#"{"rules":[{"listen":"127.0.0.1:1","target":"a:1","fallback":"b:1","fallback_options":{"race_delay_ms":500,"separate_health":true,"keep_udp_sessions":true,"udp_trial":true,"recovery_successes":2}},{"listen":"127.0.0.1:2","target":"a:1"}]}"#;
        let config = parse_config(json).unwrap();
        let rules = serde_json::to_value(&config.users[0].rules).unwrap();
        assert_eq!(
            rules[0]["fallback_options"],
            serde_json::from_str::<serde_json::Value>(json).unwrap()["rules"][0]["fallback_options"]
        );
        assert!(rules[1].get("fallback_options").is_none());
        assert!(parse_config(&json.replace("successes\":2", "successes\":0")).is_err());
    }

    #[test]
    fn fallback_accepts_string_or_list() {
        let config = parse_config(
            r#"{
                "rules": [
                    {"listen": "0.0.0.0:1", "target": "x:1", "fallback": "y:1"},
                    {"listen": "0.0.0.0:2", "target": "x:1", "fallback": ["y:1", "z:1"]},
                    {"listen": "0.0.0.0:3", "target": "x:1"}
                ]
            }"#,
        )
        .unwrap();
        let rules = &config.users[0].rules;
        assert_eq!(rules[0].fallback, vec!["y:1"]);
        assert_eq!(rules[1].fallback, vec!["y:1", "z:1"]);
        assert!(rules[2].fallback.is_empty());
        assert_eq!(rules[0].check_secs, 10);
    }

    #[test]
    fn malformed_target_is_error() {
        for (target, want) in [
            ("example.com", "missing a port"),
            ("example.com:99999", "invalid port"),
        ] {
            let err = parse_config(&format!(
                r#"{{"rules": [{{"listen": "0.0.0.0:1", "target": "{target}"}}]}}"#,
            ))
            .unwrap_err();
            assert!(err.contains(want), "{err}");
        }
        // Domains and IP literals both pass.
        parse_config(
            r#"{"rules": [{"listen": "0.0.0.0:1", "target": "example.com:80", "fallback": "[::1]:80"}]}"#,
        )
        .unwrap();
    }

    #[test]
    fn empty_fallback_entry_is_error() {
        let err = parse_config(
            r#"{"rules": [{"listen": "0.0.0.0:1", "target": "x:1", "fallback": ["y:1", ""]}]}"#,
        )
        .unwrap_err();
        assert!(err.contains("fallback target cannot be empty"), "{err}");
    }

    #[test]
    fn zero_check_secs_is_error() {
        let err = parse_config(
            r#"{"rules": [{"listen": "0.0.0.0:1", "target": "x:1", "check_secs": 0}]}"#,
        )
        .unwrap_err();
        assert!(err.contains("check_secs"), "{err}");
    }

    #[test]
    fn top_level_rules_make_default_user() {
        let config =
            parse_config(r#"{"rules": [{"listen": "0.0.0.0:1", "target": "x:1"}]}"#).unwrap();
        assert_eq!(config.users.len(), 1);
        assert_eq!(config.users[0].name, "default");
        assert_eq!(config.users[0].rules.len(), 1);
        assert!(config.single_user);
        // Without quota/total_quota the implicit user is unlimited.
        assert_eq!(resolve_quotas(&config)["default"], None);

        // total_quota becomes the implicit user's quota.
        let config = parse_config(
            r#"{"total_quota": "1MB", "rules": [{"listen": "0.0.0.0:1", "target": "x:1"}]}"#,
        )
        .unwrap();
        assert_eq!(resolve_quotas(&config)["default"], Some(1 << 20));
    }

    #[test]
    fn state_file_defaults_to_none() {
        let config =
            parse_config(r#"{"rules": [{"listen": "0.0.0.0:1", "target": "x:1"}]}"#).unwrap();
        assert!(config.state_file.is_none());
    }

    #[test]
    fn empty_state_file_section_uses_defaults() {
        let config = parse_config(
            r#"{"state_file": {}, "rules": [{"listen": "0.0.0.0:1", "target": "x:1"}]}"#,
        )
        .unwrap();
        let state = config.state_file.unwrap();
        assert!(state.enabled);
        assert_eq!(state.path, PathBuf::from("state.db"));
        assert_eq!(state.flush_secs, 10);
    }

    #[test]
    fn state_file_disabled_and_zero_flush_secs() {
        let config = parse_config(
            r#"{"state_file": {"enabled": false}, "rules": [{"listen": "0.0.0.0:1", "target": "x:1"}]}"#,
        )
        .unwrap();
        assert!(!config.state_file.unwrap().enabled);

        let err = parse_config(
            r#"{"state_file": {"flush_secs": 0}, "rules": [{"listen": "0.0.0.0:1", "target": "x:1"}]}"#,
        )
        .unwrap_err();
        assert!(err.contains("flush_secs"), "{err}");
    }

    #[test]
    fn top_level_rules_and_users_conflict() {
        let err = parse_config(
            r#"{
                "rules": [{"listen": "0.0.0.0:1", "target": "x:1"}],
                "users": [{"name": "a", "rules": [{"listen": "0.0.0.0:2", "target": "x:1"}]}]
            }"#,
        )
        .unwrap_err();
        assert!(err.contains("cannot both be set"), "{err}");
    }

    #[test]
    fn empty_config_is_error() {
        let err = parse_config(r#"{}"#).unwrap_err();
        assert!(err.contains("no users or rules"), "{err}");
        let err = parse_config(r#"{"panel": {"token": "t", "username": "u", "password": "p"}}"#)
            .unwrap_err();
        assert!(err.contains("no users or rules"), "{err}");
    }

    #[test]
    fn enabled_panel_allows_empty_users() {
        let config = parse_config(
            r#"{"panel": {"enabled": true, "token": "t", "username": "u", "password": "p"}}"#,
        )
        .unwrap();
        assert!(config.users.is_empty());
        assert!(config.panel().is_some());
    }

    #[test]
    fn yaml_config_parses() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        std::fs::write(
            &path,
            r#"
total_quota: 100GB
api:
  listen: 127.0.0.1:7070
  token: changeme
users:
  - name: a
    quota: 1048576
    rules:
      - listen: 0.0.0.0:1
        target: x:1
        fallback:
          - y:1
          - z:1
        tag: web
  - name: b
    quota: 1MB
    rules:
      - listen: 0.0.0.0:2
        target: x:1
        protocol: udp
        enabled: false
"#,
        )
        .unwrap();
        let config = load(&path).unwrap();
        let quotas = resolve_quotas(&config);
        assert_eq!(quotas["a"], Some(1 << 20));
        assert_eq!(quotas["b"], Some(1 << 20));
        assert_eq!(config.users[0].rules[0].tag.as_deref(), Some("web"));
        assert_eq!(config.users[0].rules[0].fallback, vec!["y:1", "z:1"]);
        assert_eq!(config.users[1].rules[0].protocol, Protocol::Udp);
        assert!(!config.users[1].rules[0].enabled);
    }

    #[test]
    fn load_dispatches_on_extension() {
        let dir = tempfile::tempdir().unwrap();
        let json = r#"{"total_quota": 1, "users": [{"name": "a", "rules": [{"listen": "0.0.0.0:1", "target": "x:1"}]}]}"#;

        // JSON content under a .json name parses; the same content under a
        // .yml name also parses (YAML is a superset of JSON).
        for name in ["config.json", "config.yml"] {
            let path = dir.path().join(name);
            std::fs::write(&path, json).unwrap();
            load(&path).unwrap();
        }

        // YAML-only syntax is rejected when the file is not .yaml/.yml.
        let yaml = "total_quota: 1\nusers:\n  - name: a\n    rules:\n      - listen: 0.0.0.0:1\n        target: x:1\n";
        let bad = dir.path().join("config.conf");
        std::fs::write(&bad, yaml).unwrap();
        assert!(load(&bad).unwrap_err().contains("invalid config"));
        let good = dir.path().join("config.yaml");
        std::fs::write(&good, yaml).unwrap();
        load(&good).unwrap();
    }

    #[test]
    fn json5_syntax_is_accepted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.json");
        std::fs::write(
            &path,
            r#"{
                // line comment
                total_quota: '1MB', /* block comment */
                rules: [
                    {listen: "0.0.0.0:1", target: "x:1"},
                ],
            }"#,
        )
        .unwrap();
        let config = load(&path).unwrap();
        assert_eq!(config.total_quota, Some(ByteSize(1 << 20)));
    }

    const RULE: &str = r#""rules": [{"listen": "0.0.0.0:1", "target": "x:1"}]"#;

    #[test]
    fn panel_is_off_unless_explicitly_enabled() {
        let config = parse_config(&format!("{{{RULE}}}")).unwrap();
        assert!(config.panel().is_none());

        let config = parse_config(&format!(r#"{{"panel": {{}}, {RULE}}}"#)).unwrap();
        assert!(config.panel().is_none());
        assert_eq!(
            config.panel.unwrap().listen,
            "127.0.0.1:8888".parse().unwrap()
        );

        let config = parse_config(&format!(
            r#"{{"panel": {{"enabled": true, "token": "t", "username": "u", "password": "p"}}, {RULE}}}"#
        ))
        .unwrap();
        let panel = config.panel().unwrap();
        assert_eq!(panel.listen, "127.0.0.1:8888".parse().unwrap());
        assert_eq!(panel.token, "t");
        assert_eq!(panel.path, PathBuf::from("panel.json"));
    }

    #[test]
    fn panel_takes_a_token_credentials_both_or_neither() {
        for (panel, token, login) in [
            (r#"{"enabled": true}"#, false, false),
            (
                r#"{"enabled": true, "token": "", "username": "", "password": ""}"#,
                false,
                false,
            ),
            (r#"{"enabled": true, "token": "t"}"#, true, false),
            (
                r#"{"enabled": true, "username": "u", "password": "p"}"#,
                false,
                true,
            ),
            (
                r#"{"enabled": true, "token": "t", "username": "u", "password": "p"}"#,
                true,
                true,
            ),
        ] {
            let config = parse_config(&format!(r#"{{"panel": {panel}, {RULE}}}"#)).unwrap();
            let panel = config.panel().unwrap();
            assert_eq!((panel.has_token(), panel.has_login()), (token, login));
        }
        for panel in [
            r#"{"enabled": true, "token": "t", "password": "p"}"#,
            r#"{"enabled": true, "username": "u", "password": ""}"#,
        ] {
            let err = parse_config(&format!(r#"{{"panel": {panel}, {RULE}}}"#)).unwrap_err();
            assert!(err.contains("set together"), "{panel}: {err}");
        }
    }

    #[test]
    fn panel_listen_conflicts_only_when_enabled() {
        let config = |enabled: bool, api: &str| {
            parse_config(&format!(
                r#"{{
                    "api": {{"listen": "{api}"}},
                    "panel": {{"enabled": {enabled}, "listen": "127.0.0.1:1", "token": "t", "username": "u", "password": "p"}},
                    "rules": [{{"listen": "127.0.0.1:1", "target": "x:1", "protocol": "udp"}}]
                }}"#
            ))
        };
        config(true, "127.0.0.1:2").unwrap();
        config(false, "127.0.0.1:1").unwrap();
        let err = config(true, "127.0.0.1:1").unwrap_err();
        assert!(err.contains("duplicate TCP"), "{err}");

        let err = parse_config(
            r#"{
                "panel": {"enabled": true, "listen": "127.0.0.1:1", "token": "t", "username": "u", "password": "p"},
                "rules": [{"listen": "127.0.0.1:1", "target": "x:1"}]
            }"#,
        )
        .unwrap_err();
        assert!(err.contains("duplicate TCP"), "{err}");
    }

    #[test]
    fn byte_size_serializes_to_exact_unit_or_bytes() {
        let json = |bytes: u64| serde_json::to_string(&ByteSize(bytes)).unwrap();
        assert_eq!(json(30 << 30), r#""30GB""#);
        assert_eq!(json(1 << 40), r#""1TB""#);
        assert_eq!(json(1536), "1536");
        assert_eq!(json(2048), r#""2KB""#);
        assert_eq!(json(0), "0");
    }

    #[test]
    fn users_round_trip_through_json() {
        let source = r#"{
            "users": [
                {"name": "a", "quota": 1536, "rules": [
                    {"listen": "0.0.0.0:1", "target": "x:1", "fallback": ["y:1", "z:1"], "check_secs": 3, "tag": "web"},
                    {"listen": "0.0.0.0:2", "target": "x:1", "protocol": "udp", "enabled": false}
                ]},
                {"name": "b", "quota": "30GB", "rules": [{"listen": "0.0.0.0:3", "target": "x:1"}]}
            ]
        }"#;
        let config = parse_config(source).unwrap();
        let json = serde_json::to_string(&config.users).unwrap();
        let users: Vec<UserConfig> = serde_json::from_str(&json).unwrap();
        assert_eq!(serde_json::to_string(&users).unwrap(), json);
        assert_eq!(users[0].quota, Some(ByteSize(1536)));
        assert_eq!(users[1].quota, Some(ByteSize(30 << 30)));
        let rules = &users[0].rules;
        assert_eq!(rules[0].fallback, vec!["y:1", "z:1"]);
        assert_eq!(rules[0].check_secs, 3);
        assert_eq!(rules[0].tag.as_deref(), Some("web"));
        assert_eq!(rules[1].protocol, Protocol::Udp);
        assert!(!rules[1].enabled);
        assert_eq!(users[1].rules[0].check_secs, 10);
        assert!(!json.contains("check_secs\":10"), "{json}");
        assert!(json.contains(r#""quota":1536"#), "{json}");
    }

    #[test]
    fn check_validates_an_edited_config() {
        let config = parse_config(&format!(
            r#"{{"panel": {{"enabled": true, "listen": "127.0.0.1:9", "token": "t", "username": "u", "password": "p"}}, {RULE}}}"#
        ))
        .unwrap();
        let users = |listen: &str| -> Vec<UserConfig> {
            serde_json::from_str(&format!(
                r#"[{{"name": "a", "rules": [{{"listen": "{listen}", "target": "x:1"}}]}}]"#
            ))
            .unwrap()
        };
        let edited = check(Config {
            total_quota: Some(ByteSize(5)),
            users: users("127.0.0.1:2"),
            ..config.clone()
        })
        .unwrap();
        assert_eq!(edited.users[0].name, "a");
        assert_eq!(edited.panel, config.panel);
        assert_eq!(resolve_quotas(&edited)["a"], Some(5));

        let err = check(Config {
            users: users("127.0.0.1:9"),
            ..config.clone()
        })
        .unwrap_err();
        assert!(err.contains("duplicate TCP"), "{err}");
        let emptied = check(Config {
            users: Vec::new(),
            ..config.clone()
        })
        .unwrap();
        assert!(emptied.users.is_empty());
        let err = check(Config {
            users: Vec::new(),
            panel: None,
            ..config
        })
        .unwrap_err();
        assert!(err.contains("no users or rules"), "{err}");
    }

    #[test]
    fn single_user_mode_holds_one_user() {
        let config = parse_config(
            r#"{"users": [{"name": "a", "rules": [{"listen": "0.0.0.0:1", "target": "x:1"}]}]}"#,
        )
        .unwrap();
        assert!(!config.single_user);
        let users = config.users.clone();
        let single = check(Config {
            single_user: true,
            ..config.clone()
        })
        .unwrap();
        assert!(single.single_user);
        let err = check(Config {
            single_user: true,
            users: [users.clone(), users].concat(),
            ..config
        })
        .unwrap_err();
        assert!(err.contains("only one user"), "{err}");
    }

    #[test]
    fn accounting_defaults_to_offline_max() {
        let config = parse_config(&format!("{{{RULE}}}")).unwrap();
        assert_eq!(config.accounting, Accounting::default());
        assert_eq!(config.accounting.mode, Mode::Offline);
        assert_eq!(config.accounting.metering, Metering::Max);
        assert!(config.accounting.active_remote().is_none());
    }

    #[test]
    fn remote_accounting_parses() {
        let config = parse_config(
            r#"{
                "accounting": {
                    "mode": "remote",
                    "metering": "sum",
                    "remote": {
                        "provider": "volcengine",
                        "access_key": "ak",
                        "secret_key": "sk",
                        "regions": ["cn-shanghai"],
                        "packages": ["tfp-a"]
                    }
                },
                "users": [{"name": "a", "packages": ["tfp-b"], "rules": [{"listen": "0.0.0.0:1", "target": "x:1"}]}]
            }"#,
        )
        .unwrap();
        let remote = config.accounting.active_remote().unwrap();
        assert_eq!(remote.provider, Provider::Volcengine);
        assert_eq!(remote.interval_secs, 600);
        assert_eq!(remote.packages, ["tfp-a"]);
        assert_eq!(config.users[0].packages, ["tfp-b"]);
        assert_eq!(config.accounting.metering, Metering::Sum);
        assert!(!format!("{remote:?}").contains("sk\""), "{remote:?}");
    }

    #[test]
    fn remote_accounting_is_validated() {
        let remote = |mode: &str, remote: &str, user_packages: &str| {
            parse_config(&format!(
                r#"{{
                    "accounting": {{"mode": "{mode}"{remote}}},
                    "users": [{{"name": "a", "packages": [{user_packages}], "rules": [{{"listen": "0.0.0.0:1", "target": "x:1"}}]}}]
                }}"#
            ))
        };
        let full = r#", "remote": {"provider": "volcengine", "access_key": "ak", "secret_key": "sk", "regions": ["cn-shanghai"], "packages": ["p1"]}"#;
        remote("remote", full, r#""p2""#).unwrap();
        remote("offline", "", r#""p2""#).unwrap();
        for (mode, section, packages, want) in [
            ("remote", "", "", "needs a remote section"),
            (
                "remote",
                r#", "remote": {"provider": "volcengine", "regions": ["cn-shanghai"]}"#,
                "",
                "access_key and secret_key",
            ),
            (
                "remote",
                r#", "remote": {"provider": "volcengine", "access_key": "ak", "secret_key": "sk"}"#,
                "",
                "at least one region",
            ),
            (
                "offline",
                r#", "remote": {"provider": "volcengine", "interval_secs": 5}"#,
                "",
                "interval_secs",
            ),
            ("remote", full, r#""p1""#, "more than once"),
            ("offline", "", r#""""#, "cannot be empty"),
        ] {
            let err = remote(mode, section, packages).unwrap_err();
            assert!(err.contains(want), "{mode} {section}: {err}");
        }
    }

    #[test]
    fn metering_bills_by_mode() {
        assert_eq!(Metering::Max.bill(3, 5), 5);
        assert_eq!(Metering::Sum.bill(3, 5), 8);
        assert_eq!(Metering::Download.bill(3, 5), 5);
        assert_eq!(Metering::Download.bill(9, 5), 5);
        assert_eq!(Metering::Sum.bill(u64::MAX, 1), u64::MAX);
    }

    #[test]
    fn api_listen_conflicts_with_tcp_rule() {
        let err = parse_config(
            r#"{
                "total_quota": 1,
                "api": {"listen": "127.0.0.1:7070"},
                "users": [
                    {"name": "a", "rules": [{"listen": "127.0.0.1:7070", "target": "x:1"}]}
                ]
            }"#,
        )
        .unwrap_err();
        assert!(err.contains("duplicate TCP"), "{err}");
    }
}
