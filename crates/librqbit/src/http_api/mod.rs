use anyhow::Context;
use axum::extract::{ConnectInfo, Request};
use axum::middleware::Next;
use axum::response::IntoResponse;
#[cfg(any(feature = "webui", feature = "prometheus"))]
use axum::routing::get;
use base64::Engine;
use futures::FutureExt;
use futures::future::BoxFuture;
use http::{HeaderMap, StatusCode};
use librqbit_dualstack_sockets::TcpListener;
use std::sync::Arc;
use tower_http::trace::{DefaultOnFailure, DefaultOnResponse, OnFailure};
use tracing::{Span, debug, debug_span, info};

use axum::Router;

use crate::api::Api;

use crate::ApiError;
use crate::api::Result;

mod handlers;
mod timeout;
#[cfg(feature = "webui")]
mod webui;

/// A listener accepted by [`HttpApi::make_http_api_and_run`].
pub enum HttpApiListener {
    Tcp(TcpListener),
    #[cfg(unix)]
    Unix(tokio::net::UnixListener),
}

impl From<TcpListener> for HttpApiListener {
    fn from(listener: TcpListener) -> Self {
        Self::Tcp(listener)
    }
}

#[cfg(unix)]
impl From<tokio::net::UnixListener> for HttpApiListener {
    fn from(listener: tokio::net::UnixListener) -> Self {
        Self::Unix(listener)
    }
}

impl HttpApiListener {
    /// Returns the bound TCP socket address, or `None` for a Unix domain socket.
    pub fn bind_addr(&self) -> Option<std::net::SocketAddr> {
        match self {
            Self::Tcp(tcp) => Some(tcp.bind_addr()),
            #[cfg(unix)]
            Self::Unix(_) => None,
        }
    }
}

/// An HTTP server for the API.
pub struct HttpApi {
    api: Api,
    opts: HttpApiOptions,
}

#[derive(Debug, Default)]
pub struct HttpApiOptions {
    pub read_only: bool,
    pub basic_auth: Option<(String, String)>,
    // Allow creating torrents via API.
    pub allow_create: bool,
    /// Maximum upload body size.
    pub max_upload_body_size: Option<usize>,
    #[cfg(feature = "prometheus")]
    pub prometheus_handle: Option<metrics_exporter_prometheus::PrometheusHandle>,
}

async fn simple_basic_auth(
    expected_username: Option<&str>,
    expected_password: Option<&str>,
    headers: HeaderMap,
    request: axum::extract::Request,
    next: Next,
) -> Result<axum::response::Response> {
    let (expected_user, expected_pass) = match (expected_username, expected_password) {
        (Some(u), Some(p)) => (u, p),
        _ => return Ok(next.run(request).await),
    };
    let user_pass = headers
        .get("Authorization")
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Basic "))
        .and_then(|v| base64::engine::general_purpose::STANDARD.decode(v).ok())
        .and_then(|v| String::from_utf8(v).ok());
    let user_pass = match user_pass {
        Some(user_pass) => user_pass,
        None => {
            return Ok((
                StatusCode::UNAUTHORIZED,
                [("WWW-Authenticate", "Basic realm=\"API\"")],
            )
                .into_response());
        }
    };
    // TODO: constant time compare
    match user_pass.split_once(':') {
        Some((u, p)) if u == expected_user && p == expected_pass => Ok(next.run(request).await),
        _ => Err(ApiError::unauthorized()),
    }
}

impl HttpApi {
    pub fn new(api: Api, opts: Option<HttpApiOptions>) -> Self {
        Self {
            api,
            opts: opts.unwrap_or_default(),
        }
    }

    /// Run the HTTP server forever on the given listener.
    /// If read_only is passed, no state-modifying methods will be exposed.
    #[inline(never)]
    pub fn make_http_api_and_run(
        #[allow(unused_mut)] mut self,
        listener: impl Into<HttpApiListener>,
        upnp_router: Option<Router>,
    ) -> BoxFuture<'static, anyhow::Result<()>> {
        #[cfg(feature = "prometheus")]
        let mut prometheus_handle = self.opts.prometheus_handle.take();

        let state = Arc::new(self);

        let mut main_router = handlers::make_api_router(state.clone());

        #[cfg(feature = "webui")]
        {
            use axum::response::Redirect;

            let webui_router = webui::make_webui_router();
            main_router = main_router.nest("/web/", webui_router);
            main_router = main_router.route("/web", get(|| async { Redirect::permanent("./web/") }))
        }

        #[cfg(feature = "prometheus")]
        if let Some(handle) = prometheus_handle.take() {
            let session = state.api.session().clone();
            main_router = main_router.route(
                "/metrics",
                get(move || async move {
                    let mut metrics = handle.render();
                    session.stats_snapshot().as_prometheus(&mut metrics);
                    metrics
                }),
            );
        }

        let cors_layer = {
            use tower_http::cors::{AllowHeaders, AllowOrigin};

            const ALLOWED_ORIGINS: [&[u8]; 4] = [
                // Webui-dev
                b"http://localhost:3031",
                b"http://127.0.0.1:3031",
                // Tauri dev
                b"http://localhost:1420",
                // Tauri prod
                b"tauri://localhost",
            ];

            let allow_regex = std::env::var("CORS_ALLOW_REGEXP")
                .ok()
                .and_then(|value| regex::bytes::Regex::new(&value).ok());

            tower_http::cors::CorsLayer::default()
                .allow_origin(AllowOrigin::predicate(move |v, _| {
                    ALLOWED_ORIGINS.contains(&v.as_bytes())
                        || allow_regex
                            .as_ref()
                            .map(move |r| r.is_match(v.as_bytes()))
                            .unwrap_or(false)
                }))
                .allow_headers(AllowHeaders::any())
        };

        // Simple one-user basic auth
        if let Some((user, pass)) = state.opts.basic_auth.clone() {
            info!("Enabling simple basic authentication in HTTP API");
            main_router = main_router.route_layer(axum::middleware::from_fn(
                move |headers, request, next| {
                    let user = user.clone();
                    let pass = pass.clone();
                    async move {
                        simple_basic_auth(Some(&user), Some(&pass), headers, request, next).await
                    }
                },
            ));
        }

        if let Some(upnp_router) = upnp_router {
            main_router = main_router.nest("/upnp", upnp_router);
        }

        let router = main_router.layer(cors_layer).layer(
            tower_http::trace::TraceLayer::new_for_http()
                .make_span_with(|req: &Request| {
                    let method = req.method();
                    let uri = req.uri();
                    if let Some(ConnectInfo(addr)) = req
                        .extensions()
                        .get::<ConnectInfo<librqbit_dualstack_sockets::WrappedSocketAddr>>()
                    {
                        debug_span!("request", %method, %uri, addr=%addr.0)
                    } else {
                        debug_span!("request", %method, %uri)
                    }
                })
                .on_request(|req: &Request, _: &Span| {
                    if req.uri().path().starts_with("/upnp") {
                        debug!(headers=?req.headers())
                    }
                })
                .on_response(DefaultOnResponse::new().include_headers(true))
                .on_failure({
                    let mut default = DefaultOnFailure::new();
                    move |failure_class, latency, span: &Span| match failure_class {
                        tower_http::classify::ServerErrorsFailureClass::StatusCode(
                            StatusCode::NOT_IMPLEMENTED,
                        ) => {}
                        _ => default.on_failure(failure_class, latency, span),
                    }
                }),
        );

        let listener = listener.into();
        async move {
            match listener {
                HttpApiListener::Tcp(tcp) => {
                    let app = router.into_make_service_with_connect_info::<librqbit_dualstack_sockets::WrappedSocketAddr>();
                    axum::serve(tcp, app)
                        .await
                        .context("error running HTTP API")
                }
                #[cfg(unix)]
                HttpApiListener::Unix(unix) => axum::serve(unix, router)
                    .await
                    .context("error running HTTP API"),
            }
        }
        .boxed()
    }
}

#[cfg(all(test, unix))]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;
    use crate::{Session, SessionOptions};

    #[tokio::test]
    async fn test_http_api_unix_socket() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let sock_path = dir.path().join("rqbit-api.sock");
        let out_dir = dir.path().join("downloads");
        std::fs::create_dir(&out_dir)?;

        let unix_listener = tokio::net::UnixListener::bind(&sock_path)?;
        let api_listener = HttpApiListener::from(unix_listener);
        assert_eq!(api_listener.bind_addr(), None);

        let session = Session::new_with_opts(
            out_dir,
            SessionOptions {
                dht: None,
                persistence: None,
                disable_local_service_discovery: true,
                ipv4_only: true,
                ..Default::default()
            },
        )
        .await?;

        #[cfg(feature = "tracing-subscriber-utils")]
        let api = Api::new(session.clone(), None, None);
        #[cfg(not(feature = "tracing-subscriber-utils"))]
        let api = Api::new(session.clone(), None);

        let server =
            tokio::spawn(HttpApi::new(api, None).make_http_api_and_run(api_listener, None));

        let mut stream = tokio::net::UnixStream::connect(&sock_path).await?;
        stream
            .write_all(b"GET /torrents HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await?;

        let mut response = String::new();
        stream.read_to_string(&mut response).await?;

        assert!(
            response.starts_with("HTTP/1.1 200 OK\r\n"),
            "unexpected HTTP status line in response: {response:?}"
        );
        let (_, body) = response
            .split_once("\r\n\r\n")
            .context("missing HTTP header/body separator")?;
        assert!(
            body.contains("\"torrents\""),
            "expected torrents field in body, got: {body:?}"
        );

        server.abort();
        session.stop().await;
        Ok(())
    }
}
