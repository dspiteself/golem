// Copyright 2024-2026 Golem Cloud
//
// Licensed under the Golem Source License v1.1 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://license.golem.cloud/LICENSE
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::components::docker::ContainerHandle;
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{Request, State};
use axum::http::header::{CONNECTION, CONTENT_LENGTH, HOST, TRANSFER_ENCODING};
use axum::http::{Method, StatusCode};
use axum::response::{IntoResponse, Response};
use std::net::TcpListener;
use std::sync::Arc;
use std::time::Duration;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{GenericImage, ImageExt};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tracing::info;

/// A `fake-gcs-server` that keeps its objects in memory, in a container. It answers requests
/// without credentials.
///
/// The requests go through a proxy in this process, which gives two answers of GCS that the server
/// does not give ([`forward`]).
pub struct DockerFakeGcs {
    _container: ContainerHandle<GenericImage>,
    proxy_port: u16,
    proxy: JoinHandle<()>,
}

impl Drop for DockerFakeGcs {
    fn drop(&mut self) {
        self.proxy.abort();
    }
}

/// The server behind the proxy.
struct Upstream {
    client: reqwest::Client,
    endpoint: String,
    /// Held while a conditional write checks the object and writes it, so the two are one step.
    conditional_write: Mutex<()>,
}

/// Sends a request to the server and gives its answer, with two corrections:
///
/// - The server ignores `x-goog-if-generation-match: 0`, which asks GCS to write the object only
///   when it does not exist. GCS answers 412 when the object exists
///   (<https://cloud.google.com/storage/docs/request-preconditions>), and so does the proxy.
/// - The server gives a 416 with a `Content-Length` of 1 and no body, which a client reads as a
///   broken connection. The proxy gives the 416 without a body.
async fn forward(State(upstream): State<Arc<Upstream>>, request: Request) -> Response {
    let (mut parts, body) = request.into_parts();
    let url = format!("{}{}", upstream.endpoint, parts.uri);
    let body = to_bytes(body, usize::MAX)
        .await
        .expect("Failed to read the body of a GCS request");

    let only_if_absent = parts.method == Method::PUT
        && parts
            .headers
            .get("x-goog-if-generation-match")
            .is_some_and(|generation| generation == "0");
    let _guard = if only_if_absent {
        Some(upstream.conditional_write.lock().await)
    } else {
        None
    };
    if only_if_absent {
        let existing = upstream
            .client
            .head(&url)
            .send()
            .await
            .expect("fake-gcs-server did not answer");
        if existing.status().is_success() {
            return StatusCode::PRECONDITION_FAILED.into_response();
        }
    }

    parts.headers.remove(HOST);
    parts.headers.remove(CONTENT_LENGTH);
    let answer = upstream
        .client
        .request(parts.method, &url)
        .headers(parts.headers)
        .body(body)
        .send()
        .await
        .expect("fake-gcs-server did not answer");
    let status = answer.status();
    if status == StatusCode::RANGE_NOT_SATISFIABLE {
        return status.into_response();
    }
    let mut headers = answer.headers().clone();
    headers.remove(CONNECTION);
    headers.remove(TRANSFER_ENCODING);
    (status, headers, Body::from_stream(answer.bytes_stream())).into_response()
}

impl DockerFakeGcs {
    const API_PORT: u16 = 4443;
    /// The build with the fixes of the XML API that the tests of `object_store` use
    /// (<https://github.com/fsouza/fake-gcs-server/issues/1164>).
    const IMAGE_NAME: &'static str = "tustvold/fake-gcs-server";
    const IMAGE_TAG: &'static str =
        "latest@sha256:dcd3aeacc07c731f1336e90c2889be2af8626ae993ee1fe2c0ba042ebbeb5a04";
    const STARTED_MESSAGE: &'static str = "server started at";

    pub async fn new() -> Self {
        info!("Starting fake-gcs-server container");

        let (container, public_port) = tryhard::retry_fn(|| async {
            // The server compares the `Host` header with its `-public-host`, so the host port must
            // be known before the container starts.
            let public_port = TcpListener::bind("127.0.0.1:0")
                .and_then(|listener| listener.local_addr())
                .expect("Failed to reserve a port for fake-gcs-server")
                .port();
            GenericImage::new(Self::IMAGE_NAME, Self::IMAGE_TAG)
                .with_wait_for(WaitFor::message_on_stderr(Self::STARTED_MESSAGE))
                .with_mapped_port(public_port, Self::API_PORT.tcp())
                .with_cmd([
                    "-scheme".to_string(),
                    "http".to_string(),
                    "-port".to_string(),
                    Self::API_PORT.to_string(),
                    "-backend".to_string(),
                    "memory".to_string(),
                    "-public-host".to_string(),
                    format!("localhost:{public_port}"),
                ])
                .start()
                .await
                .map(|container| (container, public_port))
        })
        .retries(5)
        .exponential_backoff(Duration::from_millis(10))
        .max_delay(Duration::from_secs(10))
        .await
        .expect("Failed to start fake-gcs-server container");

        let upstream = Arc::new(Upstream {
            client: reqwest::Client::new(),
            endpoint: format!("http://localhost:{public_port}"),
            conditional_write: Mutex::new(()),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("Failed to bind the GCS proxy");
        let proxy_port = listener
            .local_addr()
            .expect("Failed to read the port of the GCS proxy")
            .port();
        let proxy = tokio::spawn(async move {
            axum::serve(
                listener,
                Router::new().fallback(forward).with_state(upstream),
            )
            .await
            .expect("The GCS proxy failed");
        });

        Self {
            _container: ContainerHandle::new(container),
            proxy_port,
            proxy,
        }
    }

    pub fn endpoint(&self) -> String {
        format!("http://127.0.0.1:{}", self.proxy_port)
    }

    pub async fn create_bucket(&self, bucket: &str) {
        reqwest::Client::new()
            .post(format!("{}/storage/v1/b", self.endpoint()))
            .header("Content-Type", "application/json")
            .body(format!(r#"{{"name":"{bucket}"}}"#))
            .send()
            .await
            .and_then(|response| response.error_for_status())
            .unwrap_or_else(|error| panic!("Failed to create the GCS bucket {bucket}: {error}"));
    }
}
