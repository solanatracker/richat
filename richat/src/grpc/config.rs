use {
    crate::config::ConfigAppsWorkers,
    richat_filter::config::ConfigLimits as ConfigFilterLimits,
    richat_shared::{
        config::{
            deserialize_affinity, deserialize_humansize_usize, deserialize_maybe_num_str,
            deserialize_num_str, deserialize_x_tokens_set,
        },
        transports::grpc::ConfigGrpcServer as ConfigAppGrpcServer,
    },
    serde::Deserialize,
    std::{collections::HashSet, time::Duration},
};

#[derive(Debug, Default, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ConfigAppsGrpc {
    pub server: ConfigAppGrpcServer,
    pub workers: ConfigAppsGrpcWorkers,
    pub stream: ConfigAppsGrpcStream,
    pub unary: ConfigAppsGrpcUnary,
    pub filter_limits: ConfigFilterLimits,
    #[serde(deserialize_with = "deserialize_x_tokens_set")]
    pub x_tokens: HashSet<Vec<u8>>,
    /// What `GetVersion` reports instead of this build's own details.
    pub version: Option<ConfigAppsGrpcVersion>,
}

/// A `GetVersion` answer in the layout of the Yellowstone gRPC plugin:
/// `{"version":{package,version,proto,solana,git,rustc,buildts},"extra":{hostname}}`.
#[derive(Debug, Clone, Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigAppsGrpcVersion {
    pub package: String,
    pub version: String,
    pub proto: String,
    pub solana: String,
    pub git: String,
    pub rustc: String,
    pub buildts: String,
    /// Reported as `extra.hostname`; the machine's own name when left out.
    #[serde(default, skip_serializing)]
    pub hostname: Option<String>,
}

impl ConfigAppsGrpcVersion {
    /// `machine_hostname` is used when the config names none.
    pub fn json(&self, machine_hostname: Option<String>) -> String {
        // Structs, not a map: the plugin writes these keys in this order.
        #[derive(serde::Serialize)]
        struct Extra {
            hostname: Option<String>,
        }
        #[derive(serde::Serialize)]
        struct Info<'a> {
            version: &'a ConfigAppsGrpcVersion,
            extra: Extra,
        }
        serde_json::to_string(&Info {
            version: self,
            extra: Extra {
                hostname: self.hostname.clone().or(machine_hostname),
            },
        })
        .expect("json serialization never fail")
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ConfigAppsGrpcWorkers {
    #[serde(flatten)]
    pub threads: ConfigAppsWorkers,
    #[serde(deserialize_with = "deserialize_num_str")]
    pub messages_cached_max: usize,
    /// Max size of encoded updates shared between clients, per worker and commitment
    #[serde(deserialize_with = "deserialize_humansize_usize")]
    pub encoded_cached_max: usize,
    #[serde(default, deserialize_with = "deserialize_maybe_num_str")]
    pub ticks_without_messages_max: Option<usize>,
}

impl Default for ConfigAppsGrpcWorkers {
    fn default() -> Self {
        Self {
            threads: ConfigAppsWorkers::default(),
            messages_cached_max: 16_384,
            encoded_cached_max: 64 * 1024 * 1024,
            ticks_without_messages_max: None,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ConfigAppsGrpcStream {
    #[serde(deserialize_with = "deserialize_humansize_usize")]
    pub messages_len_max: usize,
    #[serde(deserialize_with = "deserialize_num_str")]
    pub messages_max_per_tick: usize,
    #[serde(deserialize_with = "deserialize_humansize_usize")]
    pub messages_replay_len_max: usize,
    #[serde(with = "humantime_serde")]
    pub ping_interval: Duration,
}

impl Default for ConfigAppsGrpcStream {
    fn default() -> Self {
        Self {
            messages_len_max: 16 * 1024 * 1024,
            messages_max_per_tick: 100,
            messages_replay_len_max: 256 * 1024 * 1024,
            ping_interval: Duration::from_secs(15),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ConfigAppsGrpcUnary {
    pub enabled: bool,
    #[serde(deserialize_with = "deserialize_affinity")]
    pub affinity: Option<Vec<usize>>,
    #[serde(deserialize_with = "deserialize_num_str")]
    pub requests_queue_size: usize,
}

impl Default for ConfigAppsGrpcUnary {
    fn default() -> Self {
        Self {
            enabled: true,
            affinity: None,
            requests_queue_size: 100,
        }
    }
}
