use actix_web::{
    HttpRequest, HttpResponse, get,
    http::header,
    web::{Data, Query},
};

use crate::{
    api::bindings::{self, GetAppImageQuery, GetAppsQuery, GetAppsResponse},
    app::{
        App, AppError,
        auth::AuthUser,
        host::{AppId, HostId},
    },
};

#[get("/apps")]
async fn get_apps(
    app: Data<App>,
    user: AuthUser,
    Query(query): Query<GetAppsQuery>,
) -> Result<actix_web::web::Json<GetAppsResponse>, AppError> {
    let apps = app
        .host(&user, HostId(query.host_id))
        .await?
        .list_apps()
        .await?;
    Ok(actix_web::web::Json(GetAppsResponse {
        apps: apps.into_iter().map(bindings::App::from).collect(),
    }))
}

#[get("/app/image")]
async fn get_app_image(
    app: Data<App>,
    user: AuthUser,
    Query(query): Query<GetAppImageQuery>,
    req: HttpRequest,
) -> Result<HttpResponse, AppError> {
    let image = app
        .host(&user, HostId(query.host_id))
        .await?
        .app_image(AppId(query.app_id), query.force_refresh)
        .await?;
    let not_modified = req
        .headers()
        .get(header::IF_NONE_MATCH)
        .and_then(|value| value.to_str().ok())
        == Some(image.etag.as_str())
        && !query.force_refresh;
    let mut response = if not_modified {
        HttpResponse::NotModified()
    } else {
        HttpResponse::Ok()
    };
    response
        .insert_header((header::ETAG, image.etag))
        .insert_header((header::CACHE_CONTROL, "private, no-cache, must-revalidate"));
    if not_modified {
        Ok(response.finish())
    } else {
        Ok(response.body(image.bytes))
    }
}
