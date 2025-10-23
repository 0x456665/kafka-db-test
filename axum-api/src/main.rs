use axum::{Json, Router, http::StatusCode, routing::post};
use rdkafka::{
    ClientConfig,
    producer::{FutureProducer, FutureRecord},
    util::Timeout,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::time::Duration;
use tower_http::{trace::TraceLayer, cors::CorsLayer};
use tracing::info;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[derive(Serialize, Deserialize, Debug)]
pub struct User {
    pub first_name: String,
    pub last_name: String,
}

pub async fn add_name_n_email_to_stream(Json(user): Json<User>) -> Result<StatusCode, String> {
    info!("Starting the route handler");
    let producer: FutureProducer = producer_client()
        .create()
        .map_err(|_| "failed to connect".to_string())?;
    info!("done connecting to kafka and creating producer");
    let payload = json!(user).to_string();
    info!("serialising the the user");
    producer
        .send(
            FutureRecord::to("insert-author")
                .key("user")
                .payload(&payload),
            Timeout::After(Duration::from_secs(3)),
        )
        .await
        .map_err(|(err, _)| format!("failed to send: {}", err))?;

    info!("Finishing in the route handler");
    Ok(StatusCode::OK)
}

#[tokio::main]
async fn main() {
    // ✅ Proper tracing setup
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,tower_http=debug".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    // ✅ Correct TraceLayer application - directly on router
    let app = Router::new()
        .route("/test-kafka", post(add_name_n_email_to_stream))
        .layer(TraceLayer::new_for_http())
        .layer(CorsLayer::permissive());

    let listener = tokio::net::TcpListener::bind("0.0.0.0:3000")
        .await
        .expect("failed to bind to address");

    axum::serve(listener, app).await.expect("server error");
}

fn producer_client() -> ClientConfig {
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", "localhost:9092")
        .set("message.timeout.ms", "5000");
    config
}
