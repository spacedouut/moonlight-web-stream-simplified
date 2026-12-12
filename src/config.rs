use std::{
    net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6},
    num::ParseIntError,
    str::FromStr,
};

use log::LevelFilter;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::api::bindings::RtcIceServer;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Config {
    #[serde(default)]
    pub data_storage: StorageConfig,
    #[serde(default)]
    pub webrtc: WebRtcConfig,
    #[serde(default)]
    pub web_server: WebServerConfig,
    #[serde(default)]
    pub moonlight: MoonlightConfig,
    #[serde(default)]
    pub log: LogConfig,
    #[serde(default)]
    pub forward_auth: ForwardAuthConfig,
}

// -- Forward Auth

/// Trust a user name header set by an authenticating reverse proxy
/// (Authelia, Authentik, Caddy `forward_auth`, ...).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ForwardAuthConfig {
    #[serde(default)]
    pub enabled: bool,
    /// Request header carrying the signed-in user name.
    #[serde(default = "default_forward_auth_user_header")]
    pub user_header: String,
    /// This user sees every host and assigns hosts to other users.
    #[serde(default)]
    pub admin_user: Option<String>,
}

impl Default for ForwardAuthConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            user_header: default_forward_auth_user_header(),
            admin_user: None,
        }
    }
}

fn default_forward_auth_user_header() -> String {
    "Remote-User".to_string()
}

// -- Log

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogConfig {
    pub level_filter: LevelFilter,
    pub file_path: Option<String>,
    #[serde(default = "default_dev_venator")]
    pub dev_venator: bool,
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            level_filter: default_level_filter(),
            file_path: None,
            dev_venator: default_dev_venator(),
        }
    }
}

fn default_level_filter() -> LevelFilter {
    LevelFilter::Info
}

fn default_dev_venator() -> bool {
    false
}

// -- Data Storage
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
#[serde(rename_all = "camelCase")]
pub enum StorageConfig {
    Json { path: String },
}

impl Default for StorageConfig {
    fn default() -> Self {
        StorageConfig::Json {
            path: "server/data.json".to_string(),
        }
    }
}

// -- WebRTC Config

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebRtcConfig {
    #[serde(default = "default_ice_servers")]
    pub ice_servers: Vec<RtcIceServer>,
    #[serde(default)]
    pub ice_server_script: Option<String>,
    #[serde(default)]
    pub port_range: Option<PortRange>,
    #[serde(default)]
    pub nat_1to1: Option<WebRtcNat1To1Mapping>,
    #[serde(default = "default_include_loopback_candidates")]
    pub include_loopback_candidates: bool,
    #[serde(default = "default_flex_fec")]
    pub flex_fec: bool,
}

impl Default for WebRtcConfig {
    fn default() -> Self {
        Self {
            ice_servers: default_ice_servers(),
            ice_server_script: None,
            port_range: None,
            nat_1to1: None,
            include_loopback_candidates: default_include_loopback_candidates(),
            flex_fec: default_flex_fec(),
        }
    }
}

fn default_flex_fec() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebRtcNat1To1Mapping {
    pub ips: Vec<String>,
    pub ice_candidate_type: WebRtcNat1To1IceCandidateType,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub enum WebRtcNat1To1IceCandidateType {
    #[serde(rename = "srflx")]
    Srflx,
    #[serde(rename = "host")]
    Host,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PortRange {
    pub min: u16,
    pub max: u16,
}

#[derive(Debug, Error)]
pub enum PortRangeFromStrError {
    #[error("the port range must be of format \"MIN:MAX\"")]
    Split,
    #[error("couldn't parse number: {0}")]
    ParseNumber(#[from] ParseIntError),
}

impl FromStr for PortRange {
    type Err = PortRangeFromStrError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (min, max) = s.split_once(":").ok_or(PortRangeFromStrError::Split)?;
        Ok(PortRange {
            min: min.parse().map_err(PortRangeFromStrError::ParseNumber)?,
            max: max.parse().map_err(PortRangeFromStrError::ParseNumber)?,
        })
    }
}

fn default_ice_servers() -> Vec<RtcIceServer> {
    vec![RtcIceServer {
        is_default: true,
        urls: vec![
            // Google
            "stun:stun.l.google.com:19302".to_string(),
            "stun:stun1.l.google.com:3478".to_string(),
        ],
        ..Default::default()
    }]
}
fn default_include_loopback_candidates() -> bool {
    true
}

// -- Web Server Config

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebServerConfig {
    #[serde(default = "default_bind_address")]
    pub bind_address: SocketAddr,
    pub certificate: Option<ConfigSsl>,
    #[serde(default)]
    pub url_path_prefix: String,
    /// Actix worker threads. Streaming is mostly asynchronous, so two are
    /// enough for normal use and avoid idle runtimes on machines that report many host CPUs.
    #[serde(default = "default_workers")]
    pub workers: usize,
    #[serde(default)]
    pub web_transport: Option<WebTransportConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebTransportConfig {
    /// UDP bind address for the QUIC endpoint
    #[serde(default = "default_web_transport_bind_address")]
    pub bind_address: SocketAddr,
    /// URL the browser connects to.
    #[serde(default)]
    pub public_url: Option<String>,
    /// Advertise the leaf certificate hash to browsers.
    #[serde(default)]
    pub advertise_certificate_hash: bool,
    /// Generate a short-lived self-signed certificate for the WebTransport
    /// endpoint and rotate it before it expires. Its hash is always advertised,
    /// which is how browsers trust it (`serverCertificateHashes` only accepts
    /// certificates valid for two weeks or less).
    #[serde(default = "default_web_transport_auto_certificate")]
    pub auto_certificate: bool,
    /// Video frames the relay may have in flight before it drops them and requests a keyframe
    #[serde(default = "default_web_transport_max_in_flight_video_frames")]
    pub max_in_flight_video_frames: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConfigSsl {
    pub private_key_pem: String,
    pub certificate_pem: String,
}

impl Default for WebServerConfig {
    fn default() -> Self {
        Self {
            bind_address: default_bind_address(),
            certificate: None,
            url_path_prefix: "".to_string(),
            workers: default_workers(),
            web_transport: None,
        }
    }
}

fn default_bind_address() -> SocketAddr {
    SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 8080))
}

fn default_workers() -> usize {
    std::thread::available_parallelism()
        .map_or(2, |workers| workers.get())
        .clamp(1, 2)
}

fn default_web_transport_bind_address() -> SocketAddr {
    SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, 4433, 0, 0))
}
pub(crate) fn default_web_transport_max_in_flight_video_frames() -> usize {
    32
}
fn default_web_transport_auto_certificate() -> bool {
    true
}
// -- Moonlight

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MoonlightConfig {
    #[serde(default = "default_moonlight_http_port")]
    pub default_http_port: u16,
    #[serde(default = "default_pair_device_name")]
    pub pair_device_name: String,
    #[serde(default = "default_audio_encryption")]
    pub audio_encryption: bool,
}

impl Default for MoonlightConfig {
    fn default() -> Self {
        Self {
            default_http_port: default_moonlight_http_port(),
            pair_device_name: default_pair_device_name(),
            audio_encryption: default_audio_encryption(),
        }
    }
}

fn default_moonlight_http_port() -> u16 {
    47989
}

fn default_pair_device_name() -> String {
    "roth".to_string()
}

fn default_audio_encryption() -> bool {
    true
}
