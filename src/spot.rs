use std::time::Duration;

use anyhow::Result;
use reqwest::{Client, StatusCode};
use serde::Deserialize;

const IMDS: &str = "http://169.254.169.254/latest";

#[derive(Debug, Deserialize)]
struct Interruption {
    action: String,
    time: String,
}

pub async fn wait() {
    let client = match Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(2))
        .build()
    {
        Ok(client) => client,
        Err(error) => {
            tracing::error!(%error, "could not initialize Spot interruption monitor");
            return std::future::pending().await;
        }
    };
    loop {
        match notice(&client, IMDS).await {
            Ok(Some(interruption)) => {
                tracing::info!(action = %interruption.action, time = %interruption.time, "draining for EC2 Spot interruption");
                return;
            }
            Ok(None) => {}
            Err(error) => tracing::debug!(%error, "Spot notice unavailable"),
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

async fn notice(client: &Client, endpoint: &str) -> Result<Option<Interruption>> {
    let token = client
        .put(format!("{endpoint}/api/token"))
        .header("x-aws-ec2-metadata-token-ttl-seconds", "60")
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    let response = client
        .get(format!("{endpoint}/meta-data/spot/instance-action"))
        .header("x-aws-ec2-metadata-token", token)
        .send()
        .await?;
    if response.status() == StatusCode::NOT_FOUND {
        return Ok(None);
    }
    let interruption: Interruption = response.error_for_status()?.json().await?;
    Ok(matches!(
        interruption.action.as_str(),
        "terminate" | "stop" | "hibernate"
    )
    .then_some(interruption))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Router,
        http::HeaderMap,
        response::IntoResponse,
        routing::{get, put},
    };

    #[tokio::test]
    async fn reads_spot_notice_using_imdsv2_token() -> Result<()> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let app = Router::new()
            .route("/api/token", put(|| async { "spot-token" }))
            .route(
                "/meta-data/spot/instance-action",
                get(|headers: HeaderMap| async move {
                    if headers
                        .get("x-aws-ec2-metadata-token")
                        .is_some_and(|value| value == "spot-token")
                    {
                        axum::Json(
                            serde_json::json!({"action":"terminate","time":"2030-01-01T00:00:00Z"}),
                        )
                        .into_response()
                    } else {
                        StatusCode::UNAUTHORIZED.into_response()
                    }
                }),
            );
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let result = notice(&Client::new(), &endpoint).await;
        server.abort();
        assert_eq!(result?.unwrap().action, "terminate");
        Ok(())
    }
}
