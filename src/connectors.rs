use axum::{
    extract::State,
    http::StatusCode,
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;
use utoipa::ToSchema;

use crate::AppState;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
/// Descriptor de un conector del ecosistema (entrada del registro vivo o valor por defecto).
pub struct Connector {
    pub name: String,
    pub base_url: String,
    pub health_path: String,
    pub openapi_path: String,
    pub description: String,
    pub tags: Vec<String>,
    pub enabled: bool,
}

#[derive(Debug, Serialize, ToSchema)]
/// Catálogo de conectores junto con la política de invocación local-only.
pub struct ConnectorCatalog {
    pub connectors: Vec<Connector>,
    pub policy: Value,
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
/// Resultado de un health check individual de un conector.
pub struct HealthCheckResult {
    pub name: String,
    pub base_url: String,
    pub healthy: bool,
    pub status_code: Option<u16>,
    pub error: Option<String>,
    pub latency_ms: Option<u64>,
}

fn default_connectors() -> Vec<Connector> {
    vec![
        Connector {
            name: "bgustserver".into(),
            base_url: "http://127.0.0.1:3000".into(),
            health_path: "/".into(),
            openapi_path: "/api/openapi.json".into(),
            description: "Secure Delivery API Gateway — JWT + AES-256-GCM, projects CRUD, DAG, simulate".into(),
            tags: vec!["gateway".into(), "secure".into(), "inference".into()],
            enabled: true,
        },
        Connector {
            name: "bgustflow".into(),
            base_url: "http://127.0.0.1:5005".into(),
            health_path: "/health".into(),
            openapi_path: "/api/openapi.json".into(),
            description: "Workflow & Agent Orchestrator — DAG, persisted node status timeline".into(),
            tags: vec!["workflow".into(), "dag".into(), "threads".into()],
            enabled: true,
        },
        Connector {
            name: "bgustsimulator".into(),
            base_url: "http://127.0.0.1:8002".into(),
            health_path: "/docs".into(),
            openapi_path: "/api/openapi.json".into(),
            description: "Simulation & Diagnostic — Monte Carlo, Nash, binarization prediction".into(),
            tags: vec!["simulator".into(), "diagnostic".into(), "monte-carlo".into()],
            enabled: true,
        },
        Connector {
            name: "bgustforge".into(),
            base_url: "http://127.0.0.1:8080".into(),
            health_path: "/health".into(),
            openapi_path: "/api/openapi.json".into(),
            description: "Ecosystem API Gateway & Forge recipes — Docker jobs, Transformer→SSM distillation".into(),
            tags: vec!["gateway".into(), "forge".into(), "docker".into()],
            enabled: true,
        },
        Connector {
            name: "bgustscraper".into(),
            base_url: "http://127.0.0.1:5002".into(),
            health_path: "/docs".into(),
            openapi_path: "/api/openapi.json".into(),
            description: "Triple-engine web scraper (Markdown + Proxy + Stealth)".into(),
            tags: vec!["scraper".into(), "crawler".into()],
            enabled: true,
        },
        Connector {
            name: "bgustui".into(),
            base_url: "http://127.0.0.1:5173".into(),
            health_path: "/".into(),
            openapi_path: "".into(),
            description: "Console UI (Dioxus/WebView) — monitoring & JWT/AES playground".into(),
            tags: vec!["ui".into(), "console".into()],
            enabled: true,
        },
    ]
}

/// Build the catalog from the live registry, falling back to the static list
/// when the registry is empty or unavailable.
fn catalog_from_registry(registry: &bgust_common::registry::RegistryStore) -> Vec<Connector> {
    let fallback = default_connectors();
    match registry.list() {
        Ok(regs) if !regs.is_empty() => regs
            .into_iter()
            .map(|r| {
                let health_path = if r.health_path.is_empty() { "/".to_string() } else { r.health_path };
                let openapi_path = if r.openapi_path.is_empty() { "".to_string() } else { r.openapi_path };
                Connector {
                    name: r.name,
                    base_url: r.base_url,
                    health_path,
                    openapi_path,
                    description: r.description,
                    tags: r.tags,
                    enabled: true,
                }
            })
            .collect(),
        _ => fallback,
    }
}

/// Per-connector invocation endpoint (defaults to the health path).
fn invoke_target(connector: &Connector) -> String {
    match connector.name.as_str() {
        "bgustflow" => "/v1/threads".to_string(),
        "bgustsimulator" => "/api/v1/simulate".to_string(),
        "bgustscraper" => "/api/cache".to_string(),
        _ => connector.health_path.clone(),
    }
}

#[utoipa::path(
    get,
    path = "/api/v1/connectors",
    responses(
        (status = 200, description = "Catalog of ecosystem connectors", body = ConnectorCatalog),
    ),
    tag = "Connectors"
)]
/// GET /api/v1/connectors: sirve el catálogo y la política de solo localhost.
pub async fn list_connectors(
    State(state): State<Arc<AppState>>,
) -> Json<ConnectorCatalog> {
    Json(ConnectorCatalog {
        connectors: catalog_from_registry(&state.registry),
        policy: serde_json::json!({
            "local_only": true,
            "all_connections_localhost": true,
            "auth": "JWT bearer + AES-256-GCM payload",
            "no_external_egress": true,
        }),
    })
}

#[utoipa::path(
    get,
    path = "/api/v1/connectors/health",
    responses(
        (status = 200, description = "Health check results for all connectors", body = Vec<HealthCheckResult>),
    ),
    tag = "Connectors"
)]
/// GET /api/v1/connectors/health: sondea cada conector habilitado (timeout de 2 s).
pub async fn health_connectors(
    State(state): State<Arc<AppState>>,
) -> Json<Vec<HealthCheckResult>> {
    let connectors = catalog_from_registry(&state.registry);
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(2))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());

    let mut results = Vec::new();
    for c in connectors {
        if !c.enabled {
            continue;
        }
        let url = format!("{}{}", c.base_url, c.health_path);
        let start = std::time::Instant::now();
        match client.get(&url).send().await {
            Ok(resp) => {
                let latency = start.elapsed().as_millis() as u64;
                results.push(HealthCheckResult {
                    name: c.name,
                    base_url: c.base_url,
                    healthy: resp.status().is_success(),
                    status_code: Some(resp.status().as_u16()),
                    error: None,
                    latency_ms: Some(latency),
                });
            }
            Err(e) => {
                results.push(HealthCheckResult {
                    name: c.name,
                    base_url: c.base_url,
                    healthy: false,
                    status_code: None,
                    error: Some(format!("{:?}", e)),
                    latency_ms: None,
                });
            }
        }
    }
    Json(results)
}

#[utoipa::path(
    post,
    path = "/api/v1/connectors/{name}/invoke",
    params(
        ("name" = String, Path, description = "Connector name")
    ),
    request_body = Value,
    responses(
        (status = 200, description = "Proxied response from target connector", body = Value),
        (status = 404, description = "Connector not found"),
        (status = 502, description = "Bad gateway (upstream failure)")
    ),
    tag = "Connectors"
)]
/// POST /api/v1/connectors/{name}/invoke: proxy del payload JSON al conector objetivo.
pub async fn invoke_connector(
    State(state): State<Arc<AppState>>,
    axum::extract::Path(name): axum::extract::Path<String>,
    Json(payload): Json<Value>,
) -> Result<Json<Value>, StatusCode> {
    let connectors = catalog_from_registry(&state.registry);
    let target = connectors.iter().find(|c| c.name == name && c.enabled).ok_or(StatusCode::NOT_FOUND)?;

    let url = format!("{}{}", target.base_url, invoke_target(target));
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());

    let resp = client.post(&url).json(&payload).send().await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;
    let status = resp.status().as_u16();
    let body: Value = resp.json().await.unwrap_or(Value::Null);

    Ok(Json(serde_json::json!({
        "connector": target.name,
        "upstream_status": status,
        "response": body,
    })))
}
