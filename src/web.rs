use crate::api::bindings::ConfigJs;
use actix_files::Files;
use actix_web::{
    HttpResponse,
    dev::{HttpServiceFactory, Service},
    get,
    http::header,
    middleware::Compress,
    services,
    web::{self, Data},
};
use log::warn;

use crate::app::App;

pub fn web_service() -> impl HttpServiceFactory {
    #[cfg(debug_assertions)]
    let files = Files::new("/", "dist").index_file("index.html");

    #[cfg(not(debug_assertions))]
    let files = Files::new("/", "static").index_file("index.html");

    web::scope("")
        .wrap(Compress::default())
        .wrap_fn(|req, service| {
            let fingerprinted = req
                .path()
                .rsplit('/')
                .next()
                .and_then(|name| name.rsplit_once('.'))
                .is_some_and(|(stem, ext)| {
                    matches!(ext, "js" | "wasm")
                        && stem.rsplit('.').next().is_some_and(|hash| {
                            hash.len() == 20 && hash.bytes().all(|byte| byte.is_ascii_hexdigit())
                        })
                });
            let response = service.call(req);
            async move {
                let mut response = response.await?;
                let policy = if fingerprinted
                    && (response.status().is_success() || response.status().as_u16() == 304)
                {
                    "public, max-age=31536000, immutable"
                } else {
                    "no-cache"
                };
                response.headers_mut().insert(
                    header::CACHE_CONTROL,
                    header::HeaderValue::from_static(policy),
                );
                Ok(response)
            }
        })
        .service(files)
}

pub fn web_config_js_service() -> impl HttpServiceFactory {
    services![config_js]
}
#[get("/config.js")]
async fn config_js(app: Data<App>) -> HttpResponse {
    let config_json = match serde_json::to_string(&ConfigJs {
        path_prefix: app.config().web_server.url_path_prefix.clone(),
    }) {
        Ok(value) => value,
        Err(err) => {
            warn!(
                "failed to create the web config.js. The Web Interface might fail to load! {err:?}"
            );

            return HttpResponse::InternalServerError().finish();
        }
    };
    let config_js = format!("window.__CONFIG_JS__ = {config_json}");

    HttpResponse::Ok()
        .append_header(("Content-Type", "text/javascript"))
        .append_header((header::CACHE_CONTROL, "no-store"))
        .body(config_js)
}
