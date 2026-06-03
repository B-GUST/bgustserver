mod orchestrator;
mod producer;

use axum::{routing::get, Json, Router};
use std::net::SocketAddr;
use serde::{Deserialize, Serialize};

#[tokio::main]
async fn main() {
    let producer = producer::Producer::new("localhost:9094");
    
    let app = Router::new()
        .route("/", get(|| async { "BGUST Server with Redpanda" }))
        .route("/crawl", axum::routing::post(move |Json(payload): Json<CrawlRequest>| {
            let p = producer.clone();
            async move {
                p.send_task("crawl_tasks", &serde_json::to_string(&payload).unwrap()).await;
                "Task queued"
            }
        }));

    let addr = SocketAddr::from(([127, 0, 0, 1], 3000));
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}

#[derive(Deserialize, Serialize)]
struct CrawlRequest {
    url: String,
}
