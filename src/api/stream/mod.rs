use moonlight_common::{
    ServerVersion,
    stream::proto::control::packet::{ControlPacketConfig, RawControlPacketType},
};

pub mod telemetry;
pub mod web_socket;
pub mod web_transport;

use std::sync::Arc;

use crate::{
    api::bindings::{WebSocketStreamRequest, WebSocketStreamResponse},
    app::{
        App, AppError,
        auth::AuthUser,
        host::{AppId, HostId},
    },
};
use moonlight_common::{
    crypto::rustcrypto::RustCryptoBackend,
    stream::{
        AesIv, AesKey, EncryptionFlags, MoonlightStreamSettings, StreamingConfig,
        audio::AudioConfig,
        control::ActiveGamepads,
        tokio::MoonlightStream,
        video::{ColorRange, ColorSpace, VideoCapabilities, VideoFormats},
    },
};
use tracing::info;

pub async fn start_moonlight_stream(
    app: &App,
    user: &AuthUser,
    request: &WebSocketStreamRequest,
) -> Result<(MoonlightStream, WebSocketStreamResponse), AppError> {
    let host = app
        .host(user, HostId(request.host_id))
        .await?
        .use_host()
        .await?;
    let app_id = AppId(request.app_id);

    let mut settings = MoonlightStreamSettings {
        width: request.width,
        height: request.height,
        fps: request.fps,
        fps_x100: request.fps * 100,
        bitrate: request.bitrate,
        packet_size: PACKET_SIZE,
        encryption_flags: host_encryption_flags(app),
        streaming_remotely: StreamingConfig::Auto,
        sops: true,
        hdr: request.hdr,
        supported_video_formats: VideoFormats::from_bits_retain(request.supported_codecs),
        color_space: ColorSpace::Rec709,
        color_range: ColorRange::Limited,
        local_audio_play_mode: request.local_audio_play_mode,
        audio_config: AudioConfig::STEREO,
        gamepads_attached: ActiveGamepads::empty(),
        gamepads_persist_after_disconnect: false,
        enable_mic: false,
    };

    let aes_key = AesKey::new_random(&RustCryptoBackend)?;
    let aes_iv = AesIv::new_random(&RustCryptoBackend)?;
    let (config, app_name) = host
        .start_stream(app_id, &mut settings, aes_key, aes_iv)
        .await?;
    info!(settings = ?settings, "starting stream");
    info!(config = ?config, "connecting to host");
    let stream = MoonlightStream::connect(
        config,
        settings,
        Arc::new(RustCryptoBackend),
        VideoCapabilities::default(),
    )
    .await
    .map_err(AppError::MoonlightStream)?;
    let audio_setup = stream.audio_setup();
    let video_setup = stream.video_setup();
    let response = WebSocketStreamResponse {
        video_codec: video_setup.format as u32,
        audio_sample_rate: audio_setup.sample_rate,
        audio_channel_count: audio_setup.channel_count,
        audio_streams: audio_setup.streams,
        audio_coupled_streams: audio_setup.coupled_streams,
        audio_samples_per_frame: audio_setup.samples_per_frame,
        audio_mapping: audio_setup.mapping,
        app_name,
    };
    Ok((stream, response))
}
pub mod webrtc;

fn host_encryption_flags(app: &App) -> EncryptionFlags {
    if app.config().moonlight.audio_encryption {
        EncryptionFlags::AUDIO
    } else {
        EncryptionFlags::empty()
    }
}

const PACKET_SIZE: u32 = 1392;

fn server_version() -> ServerVersion {
    ServerVersion::new(7, 0, 0, 0)
}
fn create_control_packet_config() -> ControlPacketConfig {
    let mut config =
        ControlPacketConfig::new(server_version(), true).expect("control packet config");

    config.web_state = Some(RawControlPacketType(0x7001));

    config
}
