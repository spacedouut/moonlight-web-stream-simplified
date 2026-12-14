use std::{
    fmt::{Debug, Formatter},
    sync::{
        Arc,
        atomic::{AtomicU16, Ordering},
    },
};

use actix_web::web::Bytes;
use moonlight_common::{
    crypto::rustcrypto::RustCryptoBackend,
    error::Error as MoonlightError,
    high::tokio::{MoonlightHost, broadcast_magic_packet},
    http::{
        ClientInfo,
        app_list::{AppListEndpoint, AppListRequest},
        box_art::{AppBoxArtEndpoint, AppBoxArtRequest},
        cancel::{CancelEndpoint, CancelRequest},
        client::async_client::RequestClient as _,
        launch::{ClientStreamRequest, LaunchEndpoint},
        pair::{PairPin, PairingCryptoBackend},
        resume::ResumeEndpoint,
        server_info::{ServerInfoEndpoint, ServerInfoRequest, ServerInfoResponse},
    },
    stream::{
        AesIv, AesKey, MoonlightStreamConfig, MoonlightStreamSettings, SunshineEncryption,
        proto::MoonlightStreamSetup,
    },
};
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, RwLock};

use crate::{
    api::bindings::{self, DetailedHost, HostState, PairStatus, UndetailedHost},
    app::storage::{StorageHost, StorageHostModify, StorageHostPairInfo},
    app::{AppError, AppInner, AppRef, RequestClient, auth::AuthUser},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct HostId(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AppId(pub u32);

impl From<AppId> for moonlight_common::AppId {
    fn from(value: AppId) -> Self {
        Self(value.0)
    }
}

pub struct App {
    pub id: AppId,
    pub title: String,
    pub is_hdr_supported: bool,
}

impl From<moonlight_common::App> for App {
    fn from(value: moonlight_common::App) -> Self {
        Self {
            id: AppId(value.id.0),
            title: value.title,
            is_hdr_supported: value.is_hdr_supported,
        }
    }
}

impl From<App> for bindings::App {
    fn from(value: App) -> Self {
        Self {
            app_id: value.id.0,
            title: value.title,
            is_hdr_supported: value.is_hdr_supported,
        }
    }
}

#[derive(Clone)]
pub(crate) struct AppImage {
    pub bytes: Bytes,
    pub etag: String,
}

pub(crate) struct HostClient {
    address: String,
    http_port: u16,
    https_port: AtomicU16,
    port_discovery: Mutex<()>,
    client_id: String,
    client: RequestClient,
    paired: bool,
    apps: RwLock<Vec<moonlight_common::App>>,
    launch_lock: Mutex<()>,
}

impl HostClient {
    fn new(host: StorageHost, client_id: String) -> Result<Self, MoonlightError> {
        let paired = host.pair_info.is_some();
        let client = match host.pair_info {
            Some(pair) => RequestClient::with_certificates(
                &pair.client_private_key,
                &pair.client_certificate,
                &pair.server_certificate,
            )?,
            None => RequestClient::with_defaults()?,
        };
        Ok(Self {
            address: host.address,
            http_port: host.http_port,
            https_port: AtomicU16::new(0),
            port_discovery: Mutex::default(),
            client_id,
            client,
            paired,
            apps: RwLock::default(),
            launch_lock: Mutex::default(),
        })
    }

    fn client_info(&self) -> ClientInfo {
        ClientInfo {
            unique_id: self.client_id.clone(),
            uuid: uuid::Uuid::new_v4(),
        }
    }

    fn endpoint_address(&self, port: u16) -> String {
        if self.address.parse::<std::net::Ipv6Addr>().is_ok() {
            format!("[{}]:{port}", self.address)
        } else {
            format!("{}:{port}", self.address)
        }
    }

    async fn http_server_info(&self) -> Result<ServerInfoResponse, MoonlightError> {
        self.client
            .send_http::<ServerInfoEndpoint>(
                self.client_info(),
                &self.endpoint_address(self.http_port),
                &ServerInfoRequest {},
            )
            .await
    }

    async fn https_address(&self) -> Result<String, MoonlightError> {
        if !self.paired {
            return Err(MoonlightError::Unauthenticated);
        }
        let mut port = self.https_port.load(Ordering::Relaxed);
        if port == 0 {
            let _discover = self.port_discovery.lock().await;
            port = self.https_port.load(Ordering::Relaxed);
            if port == 0 {
                port = self.http_server_info().await?.https_port;
                self.https_port.store(port, Ordering::Relaxed);
            }
        }
        Ok(self.endpoint_address(port))
    }

    async fn with_https<T>(
        &self,
        request: impl AsyncFnOnce(&RequestClient, ClientInfo, &str) -> Result<T, MoonlightError>,
    ) -> Result<T, MoonlightError> {
        let address = self.https_address().await?;
        let result = request(&self.client, self.client_info(), &address).await;
        // Discover the port again on the next request if Sunshine moved or went offline.
        if matches!(
            result,
            Err(MoonlightError::ConnectionFailed | MoonlightError::ConnectionTimeout)
        ) {
            self.https_port.store(0, Ordering::Relaxed);
        }
        result
    }

    async fn server_info(&self) -> Result<ServerInfoResponse, MoonlightError> {
        if !self.paired {
            return self.http_server_info().await;
        }
        self.with_https(async |client, info, address| {
            client
                .send_https::<ServerInfoEndpoint>(info, address, &ServerInfoRequest {})
                .await
        })
        .await
    }

    pub async fn start_stream(
        &self,
        app_id: AppId,
        settings: &mut MoonlightStreamSettings,
        aes_key: AesKey,
        aes_iv: AesIv,
    ) -> Result<(MoonlightStreamConfig, Option<String>), AppError> {
        if !self.paired {
            return Err(AppError::HostNotPaired);
        }
        let _launch = self.launch_lock.lock().await;
        let info = self.server_info().await?;
        settings.adjust_for_server(
            info.app_version,
            &info.gfe_version,
            info.server_codec_mode_support,
        )?;
        let address = self.https_address().await?;
        let request = ClientStreamRequest {
            app_id: app_id.into(),
            mode_width: settings.width,
            mode_height: settings.height,
            mode_fps: settings.fps,
            hdr: settings.hdr,
            sops: settings.sops,
            surround_audio_info: settings.audio_config,
            local_audio_play_mode: settings.local_audio_play_mode,
            gamepads_attached_mask: settings.gamepads_attached.bits() as i32,
            gamepads_persist_after_disconnect: settings.gamepads_persist_after_disconnect,
            ri_key: aes_key,
            ri_key_id: aes_iv,
            core_version: None,
            additional_query_parameters: MoonlightStreamSetup::launch_query_parameters()
                .to_string(),
        };
        let rtsp_session_url = if info.current_game == 0 {
            self.client
                .send_https::<LaunchEndpoint>(self.client_info(), &address, &request)
                .await?
                .rtsp_session_url
        } else {
            self.client
                .send_https::<ResumeEndpoint>(self.client_info(), &address, &request)
                .await?
                .rtsp_session_url
        };
        let title = self
            .apps
            .read()
            .await
            .iter()
            .find(|app| app.id.0 == app_id.0)
            .map(|app| app.title.clone());
        Ok((
            MoonlightStreamConfig {
                address: self.address.clone(),
                gfe_version: Some(info.gfe_version),
                server_codec_mode_support: info.server_codec_mode_support,
                rtsp_session_url,
                encryption: SunshineEncryption { aes_key, aes_iv },
                version: info.app_version,
                apollo_permissions: info.apollo_permissions,
                foundation_enable_mic: settings.enable_mic && info.app_version.is_foundation(),
            },
            title,
        ))
    }
}

pub struct Host {
    pub(super) app: AppRef,
    pub(super) id: HostId,
    pub(super) cache_storage: Option<StorageHost>,
    pub(super) cache_host_info: Option<ServerInfoResponse>,
}

impl Debug for Host {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self.id)
    }
}

impl Host {
    pub async fn modify(&mut self, modify: StorageHostModify) -> Result<(), AppError> {
        let app = self.app.access()?;
        let mut clients = app.host_clients.lock().await;
        app.storage.modify_host(self.id, modify).await?;
        clients.remove(&self.id);
        app.app_image_cache
            .write()
            .await
            .retain(|(id, _), _| *id != self.id);
        self.cache_storage = None;
        self.cache_host_info = None;
        Ok(())
    }

    async fn storage_host(&self, app: &AppInner) -> Result<StorageHost, AppError> {
        if let Some(host) = self.cache_storage.as_ref() {
            return Ok(host.clone());
        }
        app.storage.get_host(self.id).await
    }

    pub(crate) async fn use_host(&self) -> Result<Arc<HostClient>, AppError> {
        let app = self.app.access()?;
        let mut clients = app.host_clients.lock().await;
        if let Some(client) = clients.get(&self.id) {
            return Ok(client.clone());
        }
        let host = app.storage.get_host(self.id).await?;
        let client = Arc::new(HostClient::new(
            host,
            app.storage.client_unique_id().await?,
        )?);
        clients.insert(self.id, client.clone());
        Ok(client)
    }

    fn is_offline<T>(&self, result: Result<T, MoonlightError>) -> Result<Option<T>, AppError> {
        match result {
            Ok(value) => Ok(Some(value)),
            Err(MoonlightError::ConnectionFailed | MoonlightError::ConnectionTimeout) => Ok(None),
            Err(err) => Err(err.into()),
        }
    }

    async fn host_info(&mut self) -> Result<Option<ServerInfoResponse>, AppError> {
        if let Some(cache) = self.cache_host_info.as_ref() {
            return Ok(Some(cache.clone()));
        }
        let info = self.is_offline(self.use_host().await?.server_info().await)?;
        self.cache_host_info.clone_from(&info);
        Ok(info)
    }

    pub async fn undetailed_host_cached(&self) -> Result<UndetailedHost, AppError> {
        let app = self.app.access()?;
        let storage = self.storage_host(&app).await?;
        Ok(UndetailedHost {
            host_id: storage.id.0,
            name: storage.cache.name,
            paired: if storage.pair_info.is_some() {
                PairStatus::Paired
            } else {
                PairStatus::NotPaired
            },
            server_state: None,
        })
    }

    pub async fn undetailed_host(&mut self) -> Result<UndetailedHost, AppError> {
        match self.host_info().await? {
            Some(info) => Ok(UndetailedHost {
                host_id: self.id.0,
                name: info.host_name,
                paired: PairStatus::from_paired(info.paired),
                server_state: Some(HostState::from(info.state)),
            }),
            None => self.undetailed_host_cached().await,
        }
    }

    /// `allowed_users` is only filled in for the forward-auth admin.
    pub async fn detailed_host(&mut self, user: &AuthUser) -> Result<DetailedHost, AppError> {
        let app = self.app.access()?;
        let storage = self.storage_host(&app).await?;
        let allowed_users =
            matches!(user, AuthUser::Admin(_)).then(|| storage.allowed_users.clone());
        match self.host_info().await? {
            Some(info) => Ok(DetailedHost {
                host_id: self.id.0,
                name: info.host_name,
                paired: PairStatus::from_paired(info.paired),
                server_state: Some(HostState::from(info.state)),
                address: storage.address,
                http_port: storage.http_port,
                https_port: info.https_port,
                external_port: info.external_port,
                version: info.app_version.to_string(),
                gfe_version: info.gfe_version,
                unique_id: info.unique_id.to_string(),
                mac: info.mac.map(|m| m.to_string()),
                local_ip: info.local_ip.to_string(),
                current_game: info.current_game,
                max_luma_pixels_hevc: info.max_luma_pixels_hevc,
                server_codec_mode_support: info.server_codec_mode_support.bits(),
                allowed_users,
            }),
            None => Ok(DetailedHost {
                host_id: self.id.0,
                name: storage.cache.name,
                paired: if storage.pair_info.is_some() {
                    PairStatus::Paired
                } else {
                    PairStatus::NotPaired
                },
                server_state: None,
                address: storage.address,
                http_port: storage.http_port,
                https_port: 0,
                external_port: None,
                version: "Offline".into(),
                gfe_version: "Offline".into(),
                unique_id: "Offline".into(),
                mac: storage.cache.mac.map(|m| m.to_string()),
                local_ip: "Offline".into(),
                current_game: 0,
                max_luma_pixels_hevc: 0,
                server_codec_mode_support: 0,
                allowed_users,
            }),
        }
    }

    pub async fn pair(&mut self, pin: PairPin) -> Result<(), AppError> {
        let app = self.app.access()?;
        let info = self.host_info().await?.ok_or(AppError::HostNotFound)?;
        if info.paired {
            return Err(AppError::HostPaired);
        }
        let device_name = app.config.moonlight.pair_device_name.clone();
        let storage = self.storage_host(&app).await?;
        let host = MoonlightHost::<RequestClient>::new(
            storage.address,
            storage.http_port,
            Some(app.storage.client_unique_id().await?),
        )?;
        let (client_identifier, client_secret) = RustCryptoBackend.generate_client_identity()?;
        host.pair(
            &client_identifier,
            &client_secret,
            device_name,
            pin,
            RustCryptoBackend,
        )
        .await?;
        let info = host.server_info().await?;
        let Some((_, _, server_identifier)) = host.identity().await else {
            unreachable!()
        };
        self.modify(StorageHostModify {
            pair_info: Some(Some(StorageHostPairInfo {
                client_certificate: client_identifier.to_pem(),
                client_private_key: client_secret.to_pem(),
                server_certificate: server_identifier.to_pem(),
            })),
            cache_name: Some(info.host_name),
            cache_mac: Some(info.mac),
            ..Default::default()
        })
        .await
    }

    pub async fn wake(&self) -> Result<(), AppError> {
        let app = self.app.access()?;
        let storage = self.storage_host(&app).await?;
        let Some(mac) = storage.cache.mac else {
            return Err(AppError::HostNotFound);
        };
        broadcast_magic_packet(mac).await?;
        Ok(())
    }

    pub async fn list_apps(&self) -> Result<Vec<App>, AppError> {
        let host = self.use_host().await?;
        let apps = host
            .with_https(async |client, info, address| {
                client
                    .send_https::<AppListEndpoint>(info, address, &AppListRequest {})
                    .await
            })
            .await?
            .apps;
        let response = apps.iter().cloned().map(App::from).collect();
        *host.apps.write().await = apps;
        Ok(response)
    }

    pub(crate) async fn app_image(
        &self,
        app_id: AppId,
        force_refresh: bool,
    ) -> Result<AppImage, AppError> {
        let app = self.app.access()?;
        let key = (self.id, app_id);
        if !force_refresh && let Some(image) = app.app_image_cache.read().await.get(&key) {
            return Ok(image.clone());
        }
        let host = self.use_host().await?;
        let bytes = host
            .with_https(async |client, info, address| {
                client
                    .send_https_with_bytes::<AppBoxArtEndpoint>(
                        info,
                        address,
                        &AppBoxArtRequest {
                            app_id: app_id.into(),
                            asset_type: 2,
                            asset_idx: 0,
                        },
                    )
                    .await
            })
            .await?;
        let image = AppImage {
            etag: format!("\"{:x}\"", Sha256::digest(&bytes)),
            bytes: Bytes::from_owner(bytes),
        };
        let clients = app.host_clients.lock().await;
        if clients
            .get(&self.id)
            .is_some_and(|current| Arc::ptr_eq(current, &host))
        {
            app.app_image_cache.write().await.insert(key, image.clone());
        }
        Ok(image)
    }

    pub async fn cancel_app(&self) -> Result<bool, AppError> {
        let host = self.use_host().await?;
        let _launch = host.launch_lock.lock().await;
        let response = host
            .with_https(async |client, info, address| {
                client
                    .send_https::<CancelEndpoint>(info, address, &CancelRequest {})
                    .await
            })
            .await?;
        Ok(response.cancelled && host.server_info().await?.current_game == 0)
    }
}
