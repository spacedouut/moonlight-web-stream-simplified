//! Experimental WebTransport transport.
//!
//! The message stream uses `u32` big-endian length-prefixed frames with a
//! one-byte kind: `0` contains UTF-8 JSON and `1` contains the existing
//! WebSocket binary layout. Control packets use kind-1 frames for reliable
//! ordered delivery.
//! Video packets use unidirectional streams, while audio packets use
//! datagrams when they fit and unidirectional streams otherwise.
//! Ping datagrams (`PING` channel byte followed by a `u32` id) are echoed back
//! as datagrams so the measured RTT isn't queued behind stream data.
//!
//! Stream priorities: the message stream (control and stats) is sent before
//! audio, which is sent before video. When more than
//! `max_in_flight_video_frames` video frames are unacknowledged, the relay
//! resets them, drops frames until the next keyframe and requests one.

use std::{
    net::{SocketAddr, UdpSocket},
    sync::{Arc, RwLock as StdRwLock},
    time::{Duration, Instant},
};

use actix_web::{
    get,
    web::{Data, Json},
};
use bytes::{Buf, Bytes, BytesMut};
use futures::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use moonlight_common::stream::{
    proto::{
        audio::AudioStreamEvent,
        control::{
            ControlStreamEvent,
            packet::{ControlPacket, PacketDirection},
        },
        video::VideoStreamEvent,
    },
    tokio::MoonlightStreamEvent,
};
use rustls::{
    ServerConfig,
    crypto::CryptoProvider,
    pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, pem::PemObject},
    server::ResolvesServerCert,
    sign::CertifiedKey,
};
use sha2::{Digest, Sha256};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    select,
    sync::mpsc::{self, Sender, error::TrySendError},
    time::{interval, timeout},
};
use tracing::{Instrument, debug, debug_span, error, info, instrument, trace, warn};
use wtransport::{Connection, Endpoint, VarInt};

use crate::{
    api::{
        bindings::{
            StreamStatsClientboundMessage, StreamStatsServerboundMessage, WebSocketChannel,
            WebSocketClientboundMessage, WebSocketServerboundMessage, WebTransportConfigResponse,
        },
        stream::{
            create_control_packet_config, start_moonlight_stream,
            telemetry::{RelayClock, RelayTelemetry, video_frame_chunks},
        },
    },
    app::{App, AppError, auth::AuthUser},
    config::{WebTransportConfig, default_web_transport_max_in_flight_video_frames},
};

const MESSAGE_STREAM_PRIORITY: i32 = 2;
const AUDIO_STREAM_PRIORITY: i32 = 1;
const VIDEO_STREAM_PRIORITY: i32 = 0;
const PING_DATAGRAM_LEN: usize = 5;
const IDR_REQUEST_RETRY: Duration = Duration::from_secs(1);

enum Outgoing {
    Message(Bytes),
    Binary(Bytes),
}

enum Incoming {
    Message(WebSocketServerboundMessage),
    Binary(Bytes),
    Closed,
}

#[get("/host/stream/web_transport")]
#[instrument(skip(app))]
pub async fn web_transport_config(
    app: Data<App>,
    user: AuthUser,
) -> Result<Json<WebTransportConfigResponse>, AppError> {
    let Some(config) = app.config().web_server.web_transport.as_ref() else {
        return Err(AppError::WebTransportDisabled);
    };
    if app.web_transport_certificate().is_none() && app.config().web_server.certificate.is_none() {
        return Err(AppError::WebTransportDisabled);
    }
    let prefix = &app.config().web_server.url_path_prefix;
    let path = format!("{prefix}/api/host/stream/web_transport");
    let certificate_hash = if let Some(auto_certificate) = app.web_transport_certificate() {
        Some(auto_certificate.leaf_hash())
    } else if config.advertise_certificate_hash {
        app.config()
            .web_server
            .certificate
            .as_ref()
            .and_then(|certificate| certificate_hash_from_pem(&certificate.certificate_pem))
    } else {
        None
    };
    let ticket = if app.config().forward_auth.enabled {
        Some(app.issue_web_transport_ticket(user).await?)
    } else {
        None
    };
    Ok(Json(WebTransportConfigResponse {
        url: config.public_url.as_ref().map(|url| format!("{url}{path}")),
        port: config.bind_address.port(),
        certificate_hash,
        ticket,
    }))
}

fn certificate_hash_from_pem(path: &str) -> Option<String> {
    let mut certs = CertificateDer::pem_file_iter(path).ok()?;
    let cert = certs.next()?.ok()?;
    Some(hex::encode(Sha256::digest(cert.as_ref())))
}

/// Chrome only accepts a `serverCertificateHashes` match when the certificate
/// lives for two weeks or less, so the generated certificate gets ten days and
/// is swapped out halfway through.
const AUTO_CERTIFICATE_LIFETIME: time::Duration = time::Duration::days(10);
const AUTO_CERTIFICATE_RENEW: Duration = Duration::from_secs(5 * 24 * 60 * 60);
const AUTO_CERTIFICATE_RETRY: Duration = Duration::from_secs(60 * 60);

/// Self-signed certificate the WebTransport endpoint generates and rotates on
/// its own. Browsers trust it through `serverCertificateHashes`, advertised by
/// the config endpoint.
pub struct AutoCertificate {
    sans: Vec<String>,
    current: StdRwLock<CurrentCertificate>,
}

struct CurrentCertificate {
    certified_key: Arc<CertifiedKey>,
    leaf_hash: String,
    renew_at: Instant,
}

impl AutoCertificate {
    /// Generates the first certificate and spawns the rotation task.
    pub fn start(cfg: &WebTransportConfig) -> Result<Arc<Self>, anyhow::Error> {
        let mut sans = vec!["localhost".to_string()];
        if let Some(host) = cfg
            .public_url
            .as_deref()
            .and_then(|url| url.split("://").nth(1))
            .and_then(|rest| rest.split('/').next())
            .map(|authority| {
                authority
                    .strip_prefix('[')
                    .and_then(|rest| rest.split(']').next())
                    .unwrap_or_else(|| authority.split(':').next().unwrap_or(authority))
            })
            && !host.is_empty()
        {
            sans.push(host.to_string());
        }

        let certificate = Arc::new(Self {
            current: StdRwLock::new(Self::generate(&sans)?),
            sans,
        });
        info!("[Server]: Generated self-signed WebTransport certificate");

        tokio::spawn({
            let certificate = certificate.clone();
            async move {
                loop {
                    let Ok(delay) = certificate
                        .current
                        .read()
                        .map(|current| current.renew_at.saturating_duration_since(Instant::now()))
                    else {
                        error!("web transport certificate lock poisoned, stopping rotation");
                        break;
                    };
                    tokio::time::sleep(delay).await;
                    match Self::generate(&certificate.sans) {
                        Ok(next) => {
                            let Ok(mut current) = certificate.current.write() else {
                                error!(
                                    "web transport certificate lock poisoned, stopping rotation"
                                );
                                break;
                            };
                            *current = next;
                            info!("[Server]: Rotated WebTransport certificate");
                        }
                        Err(err) => {
                            error!(error = %err, "web transport certificate rotation failed");
                            let Ok(mut current) = certificate.current.write() else {
                                error!(
                                    "web transport certificate lock poisoned, stopping rotation"
                                );
                                break;
                            };
                            current.renew_at = Instant::now() + AUTO_CERTIFICATE_RETRY;
                        }
                    }
                }
            }
        });

        Ok(certificate)
    }

    fn generate(sans: &[String]) -> Result<CurrentCertificate, anyhow::Error> {
        let mut params = rcgen::CertificateParams::new(sans.to_vec())?;
        let now = time::OffsetDateTime::now_utc();
        params.not_before = now - time::Duration::minutes(5);
        params.not_after = now + AUTO_CERTIFICATE_LIFETIME;

        let key_pair = rcgen::KeyPair::generate()?;
        let cert = params.self_signed(&key_pair)?;
        let leaf = cert.der().clone();
        let private_key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_pair.serialize_der()));
        let signing_key = rustls::crypto::ring::sign::any_supported_type(&private_key)?;

        Ok(CurrentCertificate {
            certified_key: Arc::new(CertifiedKey::new(vec![leaf.clone()], signing_key)),
            leaf_hash: hex::encode(Sha256::digest(leaf.as_ref())),
            renew_at: Instant::now() + AUTO_CERTIFICATE_RENEW,
        })
    }

    /// SHA-256 of the current leaf certificate, for `serverCertificateHashes`.
    pub fn leaf_hash(&self) -> String {
        self.current
            .read()
            .map(|current| current.leaf_hash.clone())
            .unwrap_or_default()
    }

    /// TLS config that always serves the latest rotated certificate.
    pub fn tls_config(self: &Arc<Self>) -> ServerConfig {
        ServerConfig::builder_with_provider(
            CryptoProvider::get_default()
                .expect("no crypto provider installed")
                .clone(),
        )
        .with_safe_default_protocol_versions()
        .expect("failed to configure TLS protocol versions")
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(AutoCertificateResolver(self.clone())))
    }
}

#[derive(Debug)]
struct AutoCertificateResolver(Arc<AutoCertificate>);

impl std::fmt::Debug for AutoCertificate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AutoCertificate")
            .field("sans", &self.sans)
            .finish_non_exhaustive()
    }
}

impl ResolvesServerCert for AutoCertificateResolver {
    fn resolve(&self, _client_hello: rustls::server::ClientHello) -> Option<Arc<CertifiedKey>> {
        self.0
            .current
            .read()
            .ok()
            .map(|current| current.certified_key.clone())
    }
}

const MAX_FRAME: usize = 1 << 20;
const FRAME_READER_INITIAL_CAPACITY: usize = 4096;
const PARTIAL_FRAME_TIMEOUT: Duration = Duration::from_secs(5);
const QUIC_SEND_WINDOW: u64 = 2 * 1024 * 1024;
const QUIC_DATAGRAM_SEND_BUFFER_SIZE: usize = 64 * 1024;
const UDP_SOCKET_BUFFER_SIZE: usize = 2 * 1024 * 1024;

/// Buffered length-prefixed frame reader for the WebTransport message stream.
///
/// Coalesced input packets (e.g. high-rate mouse moves arriving in a single
/// QUIC STREAM frame) are parsed directly out of `buf` without extra reads,
/// timer registrations, or per-frame heap allocations.
struct FrameReader {
    buf: BytesMut,
}

impl FrameReader {
    fn new() -> Self {
        Self {
            buf: BytesMut::with_capacity(FRAME_READER_INITIAL_CAPACITY),
        }
    }

    async fn read_frame<R: AsyncRead + Unpin>(
        &mut self,
        stream: &mut R,
    ) -> Result<Option<Bytes>, AppError> {
        loop {
            if self.buf.len() >= 4 {
                let len =
                    u32::from_be_bytes([self.buf[0], self.buf[1], self.buf[2], self.buf[3]])
                        as usize;
                if len > MAX_FRAME {
                    warn!(length = len, "web transport frame exceeds maximum size");
                    return Err(AppError::StreamClosed);
                }
                let total = 4 + len;
                if self.buf.len() >= total {
                    self.buf.advance(4);
                    return Ok(Some(self.buf.split_to(len).freeze()));
                }
                self.buf.reserve(total - self.buf.len());
            } else if self.buf.capacity() - self.buf.len() < FRAME_READER_INITIAL_CAPACITY {
                self.buf.reserve(FRAME_READER_INITIAL_CAPACITY);
            }

            let read = if self.buf.is_empty() {
                stream
                    .read_buf(&mut self.buf)
                    .await
                    .map_err(|_| AppError::StreamClosed)?
            } else {
                timeout(PARTIAL_FRAME_TIMEOUT, stream.read_buf(&mut self.buf))
                    .await
                    .map_err(|_| AppError::StreamClosed)?
                    .map_err(|_| AppError::StreamClosed)?
            };
            if read == 0 {
                return if self.buf.is_empty() {
                    Ok(None)
                } else {
                    Err(AppError::StreamClosed)
                };
            }
        }
    }
}

fn build_transport_config() -> wtransport::quinn::TransportConfig {
    let mut transport = wtransport::quinn::TransportConfig::default();
    // BBR paces to bottleneck bandwidth and min-RTT instead of filling router
    // queues until packet loss like CUBIC.
    transport.congestion_controller_factory(Arc::new(
        wtransport::quinn::congestion::BbrConfig::default(),
    ));
    // Drain earlier equal-priority video streams to completion instead of
    // round-robin interleaving packets across concurrent frames.
    transport.send_fairness(false);
    // Bound QUIC-level send buffering for real-time video and stale datagrams.
    transport.send_window(QUIC_SEND_WINDOW);
    transport.datagram_send_buffer_size(QUIC_DATAGRAM_SEND_BUFFER_SIZE);
    transport.keep_alive_interval(Some(Duration::from_secs(3)));
    transport
}

fn bind_udp_socket(bind_address: SocketAddr) -> std::io::Result<UdpSocket> {
    let domain = match bind_address {
        SocketAddr::V4(_) => Domain::IPV4,
        SocketAddr::V6(_) => Domain::IPV6,
    };
    let socket = Socket::new(domain, Type::DGRAM, Some(Protocol::UDP))?;
    // Best-effort larger UDP buffers to absorb large keyframe bursts without
    // kernel-side drops (the OS may clamp to net.core.{r,w}mem_max).
    let _ = socket.set_send_buffer_size(UDP_SOCKET_BUFFER_SIZE);
    let _ = socket.set_recv_buffer_size(UDP_SOCKET_BUFFER_SIZE);
    socket.bind(&bind_address.into())?;
    Ok(UdpSocket::from(socket))
}

pub fn spawn_web_transport_server(
    app: Data<App>,
    mut tls: ServerConfig,
    cfg: &WebTransportConfig,
    url_path_prefix: &str,
) -> anyhow::Result<()> {
    tls.alpn_protocols = vec![b"h3".to_vec()];
    let path = format!("{url_path_prefix}/api/host/stream/web_transport");
    let socket = bind_udp_socket(cfg.bind_address)?;
    let server_config = wtransport::ServerConfig::builder()
        .with_bind_socket(socket)
        .with_custom_tls_and_transport(tls, build_transport_config())
        .build();
    let endpoint = Endpoint::server(server_config)?;
    info!(
        "[Server]: Running WebTransport server on {}",
        cfg.bind_address
    );
    tokio::spawn(async move {
        loop {
            let incoming = endpoint.accept().await;
            let app = app.clone();
            let path = path.clone();
            tokio::spawn(
                async move {
                    match incoming.await {
                        Ok(session_request) if path_matches(session_request.path(), &path) => {
                            // The forward-auth proxy isn't in front of this endpoint, so the
                            // user comes from a ticket minted by the (proxied) config endpoint.
                            let user = if app.config().forward_auth.enabled {
                                let ticket = query_param(session_request.path(), "ticket");
                                let user = match ticket {
                                    Some(ticket) => app.redeem_web_transport_ticket(ticket).await,
                                    None => None,
                                };
                                let Some(user) = user else {
                                    warn!("web transport session without a valid ticket");
                                    session_request.forbidden().await;
                                    return;
                                };
                                user
                            } else {
                                AuthUser::Unrestricted
                            };
                            match session_request.accept().await {
                                Ok(connection) => {
                                    if let Err(err) = handle_session(app, user, connection).await {
                                        error!(error = %err, "web transport session failed");
                                    }
                                }
                                Err(err) => error!(error = %err, "web transport accept failed"),
                            }
                        }
                        Ok(session_request) => session_request.not_found().await,
                        Err(err) => error!(error = %err, "web transport incoming session failed"),
                    }
                }
                .instrument(debug_span!("web transport handler")),
            );
        }
    });
    Ok(())
}

fn path_matches(request_path: &str, path: &str) -> bool {
    request_path
        .split_once('?')
        .map_or(request_path, |(path, _)| path)
        == path
}

fn query_param<'a>(request_path: &'a str, name: &str) -> Option<&'a str> {
    let (_, query) = request_path.split_once('?')?;
    query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .find(|(key, _)| *key == name)
        .map(|(_, value)| value)
}

async fn handle_session(
    app: Data<App>,
    user: AuthUser,
    connection: Connection,
) -> Result<(), AppError> {
    let (mut message_send, mut message_recv) =
        timeout(Duration::from_secs(10), connection.accept_bi())
            .await
            .map_err(|_| AppError::StreamClosed)?
            .map_err(|_| AppError::StreamClosed)?;
    message_send.set_priority(MESSAGE_STREAM_PRIORITY);
    let mut frame_reader = FrameReader::new();
    let request = frame_reader
        .read_frame(&mut message_recv)
        .await?
        .ok_or(AppError::StreamClosed)?;
    if request.first() != Some(&0) {
        warn!("web transport stream request was not a JSON frame");
        return Err(AppError::StreamClosed);
    }
    let request: WebSocketServerboundMessage =
        serde_json::from_slice(&request[1..]).map_err(|_| AppError::StreamClosed)?;
    let WebSocketServerboundMessage::Request(request) = request else {
        return Err(AppError::StreamClosed);
    };
    let (stream, response) = match start_moonlight_stream(&app, &user, &request).await {
        Ok(value) => value,
        Err(err) => {
            // Tell the client why the stream couldn't be started before
            // closing: a silent close would leave it with no reason at all.
            if let Ok(json) =
                serde_json::to_vec(&WebSocketClientboundMessage::Error(err.api_error_body()))
            {
                let mut frame = Vec::with_capacity(5 + json.len());
                frame.extend_from_slice(&((json.len() + 1) as u32).to_be_bytes());
                frame.push(0);
                frame.extend_from_slice(&json);
                let _ = message_send.write_all(&frame).await;
                let _ = message_send.finish().await;
            }
            return Err(err);
        }
    };

    let (sender, mut sender_rx) = mpsc::channel::<Outgoing>(512);
    tokio::spawn(
        async move {
            let mut header_buf = BytesMut::with_capacity(256);
            while let Some(outgoing) = sender_rx.recv().await {
                let (kind, bytes) = match outgoing {
                    Outgoing::Message(bytes) => (0, bytes),
                    Outgoing::Binary(bytes) => (1, bytes),
                };
                header_buf.reserve(5);
                header_buf.extend_from_slice(&((bytes.len() + 1) as u32).to_be_bytes());
                header_buf.extend_from_slice(&[kind]);
                let header = header_buf.split().freeze();
                if message_send
                    .quic_stream_mut()
                    .write_all_chunks(&mut [header, bytes])
                    .await
                    .is_err()
                {
                    break;
                }
            }
        }
        .instrument(debug_span!("web transport sender")),
    );
    if !send_message(&sender, WebSocketClientboundMessage::Response(response)) {
        return Err(AppError::StreamClosed);
    }

    let (incoming_tx, mut incoming_rx) = mpsc::channel::<Incoming>(256);
    let reader_tx = incoming_tx.clone();
    tokio::spawn(async move {
        loop {
            match frame_reader.read_frame(&mut message_recv).await {
                Ok(Some(frame)) => {
                    let Some((kind, payload)) = frame.split_first() else {
                        warn!("received empty web transport frame");
                        continue;
                    };
                    let incoming = match *kind {
                        0 => match serde_json::from_slice(payload) {
                            Ok(message) => Incoming::Message(message),
                            Err(err) => {
                                warn!(error = %err, "failed to deserialize web transport message");
                                continue;
                            }
                        },
                        1 => Incoming::Binary(frame.slice(1..)),
                        kind => {
                            warn!(kind, "received unknown web transport frame kind");
                            continue;
                        }
                    };
                    match reader_tx.try_send(incoming) {
                        Ok(()) => {}
                        Err(TrySendError::Full(_)) => {
                            warn!("web transport incoming queue is full");
                            let _ = reader_tx.send(Incoming::Closed).await;
                            break;
                        }
                        Err(TrySendError::Closed(_)) => break,
                    }
                }
                _ => {
                    let _ = reader_tx.send(Incoming::Closed).await;
                    break;
                }
            }
        }
    });

    let max_in_flight_video_frames = app
        .config()
        .web_server
        .web_transport
        .as_ref()
        .map_or_else(default_web_transport_max_in_flight_video_frames, |config| {
            config.max_in_flight_video_frames
        })
        .max(1);
    let mut video_sender = VideoSender::new(connection.clone(), max_in_flight_video_frames);
    let mut audio_streams = FuturesUnordered::new();
    let clock = RelayClock::new();
    let mut telemetry = RelayTelemetry::new();

    let control_config = create_control_packet_config();
    let mut relay_stats_ticker = interval(Duration::from_secs(1));
    let mut stream = stream;
    loop {
        if !stream.is_alive() {
            break;
        }
        select! {
            result = stream.drive() => {
                let event = result?;
                let data = match event {
                    MoonlightStreamEvent::Audio(AudioStreamEvent::OnFrame(frame)) => {
                        let mut buffer = BytesMut::with_capacity(1 + frame.buffer.len());
                        buffer.extend_from_slice(&[WebSocketChannel::AUDIO]);
                        buffer.extend_from_slice(&frame.buffer);
                        if connection.max_datagram_size().is_some_and(|max| buffer.len() <= max) {
                            if connection.send_datagram(buffer.freeze()).is_err() {
                                break;
                            }
                        } else if audio_streams.len() < 64 {
                            audio_streams.push(send_uni(connection.clone(), [buffer.freeze()], AUDIO_STREAM_PRIORITY));
                        }
                        continue;
                    }
                    MoonlightStreamEvent::Video(VideoStreamEvent::SignalIdr) => {
                        telemetry.on_host_idr_request();
                        if let Err(err) = stream.send_raw(ControlPacket::RequestIdr) {
                            warn!(error = %err, "failed to request idr");
                        }
                        continue;
                    }
                    MoonlightStreamEvent::Video(VideoStreamEvent::OnFrame(frame)) => {
                        let idr = frame.metadata().frame_type.serialize() == 2;
                        telemetry.on_frame(&frame.metadata(), frame.raw().len());
                        let outcome = video_sender.send(video_frame_chunks(frame, clock), idr);
                        if outcome.dropped_backlog {
                            telemetry.on_backlog_drop();
                        }
                        if outcome.request_idr {
                            telemetry.on_relay_idr_request();
                            if let Err(err) = stream.send_raw(ControlPacket::RequestIdr) {
                                warn!(error = %err, "failed to request idr after dropping video backlog");
                            }
                        }
                        continue;
                    }
                    MoonlightStreamEvent::Control(ControlStreamEvent::Packet(packet)) => {
                        let mut payload = [0; ControlPacket::MAX_SIZE];
                        let len = match packet.serialize(&control_config, &mut payload) {
                            Ok(len) => len,
                            Err(err) => {
                                warn!(error = %err, "failed to serialize web transport control packet");
                                continue;
                            }
                        };
                        let mut buffer = BytesMut::with_capacity(1 + len);
                        buffer.extend_from_slice(&[WebSocketChannel::CONTROL]);
                        buffer.extend_from_slice(&payload[..len]);
                        Outgoing::Binary(buffer.freeze())
                    }
                    _ => continue,
                };
                if !enqueue(&sender, data) {
                    break;
                }
            }
            _ = video_sender.pending.next(), if !video_sender.pending.is_empty() => {}
            _ = audio_streams.next(), if !audio_streams.is_empty() => {}
            _ = relay_stats_ticker.tick() => {
                let rtt = stream.estimated_rtt().ok().map(|rtt| (rtt.rtt, rtt.rtt_variance));
                let stats = telemetry.take(clock.now_us(), rtt, Some(video_sender.in_flight()));
                if !send_message(&sender, WebSocketClientboundMessage::Stats(StreamStatsClientboundMessage::RelayStats(stats))) {
                    break;
                }
            }
            incoming = incoming_rx.recv() => {
                match incoming {
                    Some(Incoming::Message(WebSocketServerboundMessage::Stats(StreamStatsServerboundMessage::Ping(id)))) => {
                        if !send_message(&sender, WebSocketClientboundMessage::Stats(StreamStatsClientboundMessage::Pong {
                            id,
                            relay_time_us: clock.now_us() as f64,
                        })) {
                            break;
                        }
                    }
                    Some(Incoming::Binary(bytes)) => {
                        if bytes.first() == Some(&WebSocketChannel::CONTROL)
                            && let Some(packet) = ControlPacket::deserialize(PacketDirection::ServerBound, &control_config, &bytes[1..])
                            && let Err(err) = stream.send_raw(packet)
                        {
                            warn!(error = %err, "failed to send control packet");
                        }
                    }
                    Some(Incoming::Closed) | None => break,
                    _ => {}
                }
            }
            datagram = connection.receive_datagram() => {
                let Ok(datagram) = datagram else {
                    break;
                };
                let payload = datagram.payload();
                if payload.len() == PING_DATAGRAM_LEN && payload[0] == WebSocketChannel::PING {
                    // Echo the ping and append the relay clock so the client can map frame timestamps.
                    let mut pong = [0; PING_DATAGRAM_LEN + 8];
                    pong[..PING_DATAGRAM_LEN].copy_from_slice(&payload[..]);
                    pong[PING_DATAGRAM_LEN..].copy_from_slice(&clock.now_us().to_be_bytes());
                    if connection.send_datagram(pong).is_err() {
                        break;
                    }
                }
            }
            _ = connection.closed() => break,
        }
    }
    let _ = stream.disconnect();
    connection.close(VarInt::from_u32(0), b"");
    Ok(())
}

struct SendOutcome {
    dropped_backlog: bool,
    request_idr: bool,
}

/// Sends each video frame on its own unidirectional stream. When too many
/// frames are unacknowledged, the backlog is reset instead of delivered late:
/// frames are dropped until the next keyframe, which the caller requests.
struct VideoSender {
    connection: Connection,
    max_in_flight: usize,
    pending: FuturesUnordered<BoxFuture<'static, ()>>,
    last_idr_request: Option<Instant>,
}

impl VideoSender {
    fn new(connection: Connection, max_in_flight: usize) -> Self {
        Self {
            connection,
            max_in_flight,
            pending: FuturesUnordered::new(),
            last_idr_request: None,
        }
    }

    fn in_flight(&self) -> u32 {
        self.pending.len() as u32
    }

    fn send(&mut self, frame: [Bytes; 2], idr: bool) -> SendOutcome {
        if idr {
            // Everything still in flight precedes this keyframe and is obsolete.
            self.pending.clear();
            self.last_idr_request = None;
        } else if self.last_idr_request.is_some() {
            return SendOutcome {
                dropped_backlog: false,
                request_idr: self.should_request_idr(),
            };
        }

        if self.pending.len() >= self.max_in_flight {
            debug!(
                max_in_flight = self.max_in_flight,
                "dropping web transport video backlog and requesting idr"
            );
            self.pending.clear();
            return SendOutcome {
                dropped_backlog: true,
                request_idr: self.should_request_idr(),
            };
        };

        self.pending.push(Box::pin(send_uni(
            self.connection.clone(),
            frame,
            VIDEO_STREAM_PRIORITY,
        )));
        SendOutcome {
            dropped_backlog: false,
            request_idr: false,
        }
    }

    fn should_request_idr(&mut self) -> bool {
        let now = Instant::now();
        if self
            .last_idr_request
            .is_some_and(|last| now.duration_since(last) < IDR_REQUEST_RETRY)
        {
            return false;
        }
        self.last_idr_request = Some(now);
        true
    }
}

// Dropping an unfinished send resets the QUIC stream so a truncated frame
// cannot be mistaken for a valid frame by the receiver.
struct PendingStream {
    stream: wtransport::SendStream,
    finished: bool,
}

impl Drop for PendingStream {
    fn drop(&mut self) {
        if !self.finished {
            let _ = self.stream.reset(VarInt::from_u32(0));
        }
    }
}

async fn send_uni<const N: usize>(connection: Connection, mut chunks: [Bytes; N], priority: i32) {
    let Ok(opening) = connection.open_uni().await else {
        return;
    };
    let Ok(stream) = opening.await else {
        return;
    };
    stream.set_priority(priority);
    let mut send = PendingStream {
        stream,
        finished: false,
    };
    if send
        .stream
        .quic_stream_mut()
        .write_all_chunks(&mut chunks)
        .await
        .is_ok()
    {
        send.finished = send.stream.finish().await.is_ok();
    }
}

fn enqueue(sender: &Sender<Outgoing>, out: Outgoing) -> bool {
    match sender.try_send(out) {
        Ok(()) => true,
        Err(TrySendError::Full(_)) => {
            warn!("web transport outgoing queue is full");
            false
        }
        Err(TrySendError::Closed(_)) => false,
    }
}

fn send_message(sender: &Sender<Outgoing>, message: WebSocketClientboundMessage) -> bool {
    trace!(message = ?message, "sending web transport message");
    if let Ok(bytes) = serde_json::to_vec(&message) {
        enqueue(sender, Outgoing::Message(bytes.into()))
    } else {
        warn!("failed to serialize web transport message");
        false
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    fn encode_frame(payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(4 + payload.len());
        out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        out.extend_from_slice(payload);
        out
    }

    #[tokio::test]
    async fn frame_reader_parses_coalesced_and_split_frames() {
        let (mut writer, mut reader_stream) = tokio::io::duplex(1024);
        let mut reader = FrameReader::new();

        // Coalesced frames in a single write
        let mut batch = encode_frame(b"\x01hello");
        batch.extend_from_slice(&encode_frame(b"\x00world"));
        writer.write_all(&batch).await.unwrap();

        assert_eq!(
            reader.read_frame(&mut reader_stream).await.unwrap(),
            Some(Bytes::from_static(b"\x01hello"))
        );
        assert_eq!(
            reader.read_frame(&mut reader_stream).await.unwrap(),
            Some(Bytes::from_static(b"\x00world"))
        );

        // Split across header and body writes
        let split = encode_frame(b"\x01abcdef");
        let write_task = tokio::spawn(async move {
            writer.write_all(&split[..2]).await.unwrap();
            tokio::task::yield_now().await;
            writer.write_all(&split[2..6]).await.unwrap();
            tokio::task::yield_now().await;
            writer.write_all(&split[6..]).await.unwrap();
            writer.shutdown().await.unwrap();
        });

        assert_eq!(
            reader.read_frame(&mut reader_stream).await.unwrap(),
            Some(Bytes::from_static(b"\x01abcdef"))
        );
        assert_eq!(reader.read_frame(&mut reader_stream).await.unwrap(), None);
        write_task.await.unwrap();
    }

    #[tokio::test]
    async fn frame_reader_rejects_oversized_and_truncated_frames() {
        let oversized_bytes = ((MAX_FRAME + 1) as u32).to_be_bytes();
        let mut oversized = oversized_bytes.as_slice();
        let mut reader = FrameReader::new();
        assert!(reader.read_frame(&mut oversized).await.is_err());

        let mut truncated: &[u8] = &[0, 0, 0, 10, 1, 2, 3];
        let mut reader = FrameReader::new();
        assert!(reader.read_frame(&mut truncated).await.is_err());
    }
}
