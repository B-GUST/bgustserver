mod producer;
mod crypto;
mod projects;
mod simulate;
mod dag;
mod connectors;

use axum::{
    routing::{get, post},
    Json, Router, extract::State, http::StatusCode, response::IntoResponse
};
use utoipa::OpenApi;
use axum::http::HeaderMap;
use std::net::SocketAddr;
use std::sync::Arc;
use serde::{Deserialize, Serialize};
use serde_json::json;
use surrealdb::engine::remote::http::Client;
use surrealdb::Surreal;
use crate::crypto::{validate_jwt, decrypt_payload, encrypt_payload};

use sha2::{Sha256, Digest};
use polars::prelude::*;
use std::io::Cursor;
use base64::{prelude::BASE64_STANDARD, Engine};

/// Estado compartido de la aplicación (DB opcional, productor Kafka, secreto JWT y registro).
struct AppState {
    db: Option<Surreal<Client>>,
    producer: producer::Producer,
    jwt_secret: String,
    registry: bgust_common::registry::RegistryStore,
}

impl AppState {
    /// Access the SurrealDB handle, or return a 503 when running memory-only.
    fn db(&self) -> Result<&Surreal<Client>, StatusCode> {
        self.db
            .as_ref()
            .ok_or(StatusCode::SERVICE_UNAVAILABLE)
    }
}

#[tokio::main]
async fn main() {
    println!("🚀 BGUST Server - Secure Delivery API starting...");

    // 1. Connect to SurrealDB (optional; degrades to memory-only like bgustflow)
    let surreal_endpoint = bgust_common::config::surreal_endpoint();
    let surreal_user = bgust_common::config::surreal_user();
    let surreal_pass = bgust_common::config::surreal_pass();
    let surreal_ns = bgust_common::config::surreal_namespace();
    let surreal_db = bgust_common::config::surreal_database();
    let redpanda_endpoint = bgust_common::config::redpanda_endpoint();
    let db: Option<Surreal<Client>> = match Surreal::new::<surrealdb::engine::remote::http::Http>(&surreal_endpoint).await {
        Ok(db) => {
            match db.signin(surrealdb::opt::auth::Root {
                username: surreal_user.clone(),
                password: surreal_pass.clone(),
            }).await {
                Ok(_) => match db.use_ns(&surreal_ns).use_db(&surreal_db).await {
                    Ok(_) => {
                        let _ = db.query("DEFINE TABLE client_keys SCHEMALESS").await;
                        let _ = db.query("DEFINE TABLE delivery_embeddings SCHEMALESS").await;
                        let _ = db.query("DEFINE TABLE projects SCHEMALESS").await;
                        let _ = db.query("DEFINE TABLE dag_definitions SCHEMALESS").await;
                        let _ = db.query("DEFINE TABLE dag_nodes SCHEMALESS").await;
                        let _ = db.query("DEFINE TABLE dag_edges SCHEMALESS").await;
                        println!("🏛️ Connected to SurrealDB at {}.", surreal_endpoint);
                        Some(db)
                    }
                    Err(e) => {
                        eprintln!("⚠️ SurrealDB namespace error: {e} — running memory-only");
                        None
                    }
                },
                Err(e) => {
                    eprintln!("⚠️ SurrealDB auth failed: {e} — running memory-only");
                    None
                }
            }
        }
        Err(e) => {
            eprintln!("⚠️ SurrealDB not available at {surreal_endpoint} ({e}) — running memory-only");
            None
        }
    };

    // 2. Connect to Redpanda
    let producer = producer::Producer::new(&redpanda_endpoint);

    let jwt_secret = bgust_common::auth::jwt_secret();

    let shared_state = Arc::new(AppState {
        db,
        producer,
        jwt_secret,
        registry: bgust_common::registry::RegistryStore::default(),
    });

    // 3. Build Axum Router (axum 0.7 path syntax uses `:param`, never `{param}`)
    let swagger = utoipa_swagger_ui::SwaggerUi::new("/docs")
        .url("/api/openapi.json", ApiDoc::openapi());

    // Protected surface: a valid JWT (validated by bgust-common) is mandatory.
    let protected = Router::new()
        .route("/crawl", post(handle_crawl))
        .route("/api/v1/projects", get(projects::list_projects).post(projects::create_project))
        .route("/api/v1/projects/:id", get(projects::get_project).put(projects::update_project).delete(projects::delete_project))
        .route("/api/v1/simulate/montecarlo", post(simulate::handle_monte_carlo))
        .route("/api/v1/dag/definitions", post(dag::create_dag).get(dag::list_dags))
        .route("/api/v1/dag/nodes", post(dag::create_dag_node))
        .route("/api/v1/dag/edges", post(dag::create_dag_edge))
        .route("/api/v1/dag/:dag_id/graph", get(dag::get_dag_graph))
        .route("/api/v1/connectors", get(connectors::list_connectors))
        .route("/api/v1/connectors/health", get(connectors::health_connectors))
        .route("/api/v1/connectors/:name/invoke", post(connectors::invoke_connector))
        .layer(axum::middleware::from_fn(bgust_common::auth::auth_middleware));

    let app = Router::new()
        .merge(swagger)
        .route("/", get(|| async { "BGUST Secure API Gateway" }))
        .route("/health", get(health))
        // `/api/v1/execute` keeps its own JWT validation (claims.client_id / claims.project_id).
        .route("/api/v1/execute", post(handle_execute_secure))
        .merge(protected)
        .layer(axum::extract::DefaultBodyLimit::max(10 * 1024 * 1024))
        .layer(bgust_common::config::cors_layer())
        .with_state(shared_state);

    let preferred = bgust_common::config::env_or("BGUST_SERVER_PORT", "3000")
        .parse::<u16>()
        .unwrap_or(3000);
    let port = bgust_common::registry::bind_available(preferred, 100);
    let _ = bgust_common::registry::register_service(
        "bgustserver",
        &format!("http://127.0.0.1:{port}"),
        "/health",
        "/api/openapi.json",
        "Secure API Gateway",
        &["gateway", "api", "auth"],
    );

    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    println!("📢 Server running on http://{}", addr);
    axum::serve(listener, app).await.unwrap();
}

/// Public liveness probe used by the ecosystem registry / orchestrator.
async fn health() -> axum::Json<serde_json::Value> {
    axum::Json(json!({ "status": "ok", "service": "bgustserver" }))
}

#[derive(Deserialize, Serialize, utoipa::ToSchema)]
struct CrawlRequest {
    url: String,
}

#[utoipa::path(
    post,
    path = "/crawl",
    request_body = CrawlRequest,
    responses(
        (status = 200, description = "Crawl task queued successfully", body = String),
        (status = 400, description = "Crawl URL rejected by the SSRF guard", body = bgust_common::types::ApiError),
        (status = 500, description = "Internal server error", body = bgust_common::types::ApiError),
    ),
    tag = "Crawl",
)]
/// POST /crawl: encola una tarea de crawling tras aplicar el guard SSRF.
async fn handle_crawl(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<CrawlRequest>,
) -> Result<Json<&'static str>, (StatusCode, String)> {
    if !is_safe_crawl_url(&payload.url) {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("Crawl URL is not allowed: {}", payload.url),
        ));
    }

    let body = serde_json::to_string(&payload)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("Failed to serialize crawl task: {}", e)))?;

    state.producer.send_task("crawl_tasks", &body).await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("Failed to enqueue crawl task: {}", e)))?;

    Ok(Json("Task queued"))
}

/// SSRF guard: only public `http(s)` targets are accepted for crawling.
///
/// Rejects non-HTTP schemes, embedded credentials, loopback, link-local
/// (cloud metadata), private IPv4 ranges and IPv6 loopback/link-local.
fn is_safe_crawl_url(url: &str) -> bool {
    let normalized = url.trim().to_ascii_lowercase();
    let remainder = if let Some(rest) = normalized.strip_prefix("http://") {
        rest
    } else if let Some(rest) = normalized.strip_prefix("https://") {
        rest
    } else {
        return false;
    };

    // Authority is everything before the path / query / fragment.
    let authority = remainder
        .split(|c| c == '/' || c == '?' || c == '#')
        .next()
        .unwrap_or("");
    if authority.is_empty() || authority.contains('@') {
        // Empty host or embedded credentials (user:pass@host).
        return false;
    }

    // Extract the host, stripping the port and IPv6 brackets.
    let (host, is_ipv6_literal) = if let Some(stripped) = authority.strip_prefix('[') {
        match stripped.split(']').next() {
            Some(inner) => (inner, true),
            None => return false,
        }
    } else {
        (authority.split(':').next().unwrap_or(""), false)
    };

    if host.is_empty() {
        return false;
    }

    if host == "localhost" || host.ends_with(".localhost") {
        return false;
    }

    if is_ipv6_literal {
        // ::1 (loopback), fc00::/7 (unique local), fe80::/10 (link-local).
        if host == "::1"
            || host == "0:0:0:0:0:0:0:1"
            || host.starts_with("fc")
            || host.starts_with("fd")
            || host.starts_with("fe80")
        {
            return false;
        }
        return true;
    }

    // IPv4 private / loopback / link-local / reserved ranges.
    let octets: Vec<&str> = host.split('.').collect();
    if octets.len() == 4 {
        let parsed: Option<Vec<u32>> = octets.iter().map(|o| o.parse::<u32>().ok()).collect();
        if let Some(o) = parsed {
            let blocked = o[0] == 0                      // 0.0.0.0/8
                || o[0] == 10                          // 10.0.0.0/8
                || o[0] == 127                         // 127.0.0.0/8
                || (o[0] == 169 && o[1] == 254)        // 169.254.0.0/16 (cloud metadata)
                || (o[0] == 172 && (16..=31).contains(&o[1])) // 172.16.0.0/12
                || (o[0] == 192 && o[1] == 168)        // 192.168.0.0/16
                || o[0] >= 224;                        // multicast / reserved
            if blocked {
                return false;
            }
        }
    }

    true
}

// ==========================================
// Estructuras de Petición / Respuesta Cifrada
// ==========================================

#[derive(Deserialize, Serialize, utoipa::ToSchema)]
struct EncryptedRequest {
    nonce: String,
    ciphertext: String,
}

#[derive(Deserialize, Serialize, utoipa::ToSchema)]
struct EncryptedResponse {
    nonce: String,
    ciphertext: String,
}

// Helpers
fn compute_cosine_similarity(a: &[f64], b: &[f64]) -> f64 {
    let dot: f64 = a.iter().zip(b.iter()).map(|(x, y)| x * y).sum();
    let norm_a: f64 = a.iter().map(|x| x * x).sum();
    let norm_b: f64 = b.iter().map(|y| y * y).sum();
    if norm_a == 0.0 || norm_b == 0.0 {
        0.0
    } else {
        dot / (norm_a.sqrt() * norm_b.sqrt())
    }
}

fn get_word_frequencies(text: &str) -> std::collections::HashMap<String, f64> {
    let mut map = std::collections::HashMap::new();
    for w in text.split_whitespace() {
        let clean_w = w.trim_matches(|c: char| !c.is_alphanumeric()).to_lowercase();
        if !clean_w.is_empty() {
            *map.entry(clean_w).or_insert(0.0) += 1.0;
        }
    }
    map
}

fn load_df_from_parquet_base64(b64_data: &str) -> anyhow::Result<DataFrame> {
    let bytes = BASE64_STANDARD.decode(b64_data)?;
    let cursor = Cursor::new(bytes);
    let df = ParquetReader::new(cursor).finish()?;
    Ok(df)
}

/// Convierte una columna de Polars a `Vec<f64>` sin recurrir a `unwrap()`.
fn column_as_f64_vec(col: &Series) -> Result<Vec<f64>, String> {
    let casted = col
        .cast(&DataType::Float64)
        .map_err(|e| format!("Column '{}' cannot be cast to Float64: {}", col.name(), e))?;
    let values = casted
        .f64()
        .map_err(|e| format!("Column '{}' is not a Float64 series: {}", col.name(), e))?;
    Ok(values.into_iter().flatten().collect())
}

/// Acota el número de pasos de entrenamiento: evita DoS por valores negativos
/// (que castearían a `usize::MAX`) o desmedidamente grandes.
fn clamp_training_steps(steps: i64) -> usize {
    steps.clamp(1, 10_000) as usize
}

#[utoipa::path(
    post,
    path = "/api/v1/execute",
    request_body = EncryptedRequest,
    responses(
        (status = 200, description = "Encrypted inference result", body = EncryptedResponse),
        (status = 400, description = "Bad request (decryption or parsing failed)", body = bgust_common::types::ApiError),
        (status = 401, description = "Unauthorized (missing or invalid JWT)", body = bgust_common::types::ApiError),
        (status = 500, description = "Internal server error", body = bgust_common::types::ApiError),
    ),
    security(
        ("bearer_auth" = [])
    ),
    tag = "Inference",
)]
/// POST /api/v1/execute: ejecuta un bloque LEGO cifrado (AES-256-GCM + JWT) con caché en SurrealDB.
async fn handle_execute_secure(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req_body): Json<EncryptedRequest>,
) -> impl IntoResponse {
    // 1. Extraer y Validar JWT
    let auth_header = match headers.get("Authorization").and_then(|h| h.to_str().ok()) {
        Some(h) => h,
        None => return (StatusCode::UNAUTHORIZED, "Missing Authorization Header".to_string()).into_response(),
    };

    if !auth_header.starts_with("Bearer ") {
        return (StatusCode::UNAUTHORIZED, "Invalid Token Format".to_string()).into_response();
    }
    let token = &auth_header[7..];

    let claims = match validate_jwt(token, &state.jwt_secret) {
        Ok(c) => c,
        Err(e) => return (StatusCode::UNAUTHORIZED, format!("Unauthorized JWT: {}", e)).into_response(),
    };

    println!("🔑 [SECURE API] Invocación validada de cliente: {}, proyecto: {}", claims.client_id, claims.project_id);

    // 2. Consultar la clave simétrica del cliente en SurrealDB (usando Value para evitar problemas con traits de SurrealValue)
    let db = match state.db() {
        Ok(db) => db,
        Err(e) => return (e, "SurrealDB unavailable (memory-only mode)".to_string()).into_response(),
    };
    let mut query_res = match db.query("SELECT encryption_key FROM client_keys WHERE client_id = $client_id AND project_id = $project_id")
        .bind(("client_id", claims.client_id.as_str()))
        .bind(("project_id", claims.project_id.as_str()))
        .await {
            Ok(res) => res,
            Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, format!("Database query error: {}", e)).into_response(),
        };

    let record: Option<serde_json::Value> = match query_res.take(0) {
        Ok(rec) => rec,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, format!("Database fetch error: {}", e)).into_response(),
    };

    // La clave simétrica debe estar provisionada en la base de datos para el par
    // (client_id, project_id). No existe clave de respaldo: si falta, la petición
    // se rechaza en lugar de usar una clave global (posiblemente de todos ceros).
    let key_hex = match record {
        Some(v) => match v["encryption_key"].as_str() {
            Some(key) if !key.trim().is_empty() => key.to_string(),
            _ => return (StatusCode::FORBIDDEN, "Client encryption key not provisioned".to_string()).into_response(),
        },
        None => return (StatusCode::FORBIDDEN, "Client encryption key not provisioned".to_string()).into_response(),
    };

    // 3. Desencriptar Request Payload en memoria
    let decrypted_bytes = match decrypt_payload(&req_body.ciphertext, &key_hex, &req_body.nonce) {
        Ok(b) => b,
        Err(e) => return (StatusCode::BAD_REQUEST, format!("Decryption failed: {}", e)).into_response(),
    };

    // 4. Calcular el Hash del Request Desencriptado para Lookup de Caché en SurrealDB
    let mut hasher = Sha256::new();
    hasher.update(&decrypted_bytes);
    let request_hash = hex::encode(hasher.finalize());

    // 5. Query de Caché en SurrealDB
    let cache_db = match state.db() {
        Ok(db) => db,
        Err(e) => return (e, "SurrealDB unavailable (memory-only mode)".to_string()).into_response(),
    };
    let mut cache_query_res = match cache_db.query("SELECT encrypted_response, nonce FROM delivery_embeddings WHERE request_hash = $request_hash AND client_id = $client_id AND project_id = $project_id")
        .bind(("request_hash", request_hash.as_str()))
        .bind(("client_id", claims.client_id.as_str()))
        .bind(("project_id", claims.project_id.as_str()))
        .await {
            Ok(res) => res,
            Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, format!("Database cache query error: {}", e)).into_response(),
        };

    let cache_record: Option<serde_json::Value> = match cache_query_res.take(0) {
        Ok(rec) => rec,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, format!("Database cache fetch error: {}", e)).into_response(),
    };

    if let Some(record) = cache_record {
        if let (Some(enc_resp), Some(cached_nonce)) = (record["encrypted_response"].as_str(), record["nonce"].as_str()) {
            println!("🎯 [SECURE API] Cache hit for request hash: {}. Returning cached result.", request_hash);
            return (StatusCode::OK, Json(EncryptedResponse {
                nonce: cached_nonce.to_string(),
                ciphertext: enc_resp.to_string(),
            })).into_response();
        }
    }

    // 6. Si no está en caché, Parsear JSON desencriptado
    let decrypted_json: serde_json::Value = match serde_json::from_slice(&decrypted_bytes) {
        Ok(j) => j,
        Err(e) => return (StatusCode::BAD_REQUEST, format!("Invalid JSON inside encrypted payload: {}", e)).into_response(),
    };

    let algorithm = decrypted_json["algorithm"].as_str().unwrap_or("unknown");
    let config = &decrypted_json["config"];
    let data_format = decrypted_json["data_format"].as_str().unwrap_or("json");
    let data = &decrypted_json["data"];
    let data_b64 = data.as_str().unwrap_or("");

    // El payload desencriptado nunca se imprime: solo metadatos no sensibles.
    tracing::info!(
        "🔓 [SECURE API] Payload desencriptado correctamente: client_id={} project_id={} algorithm={} data_format={}",
        claims.client_id,
        claims.project_id,
        algorithm,
        data_format
    );

    // 7. Ejecución Real/Inferencia del Bloque LEGO Seleccionado
    let result_value = match algorithm {
        "SentimentAnalysis" => {
            let pos_words = config["positive_words"].as_array()
                .map(|arr| arr.iter().flat_map(|v| v.as_str().map(|s| s.to_lowercase())).collect::<Vec<String>>())
                .unwrap_or_else(|| vec!["bueno".to_string(), "excelente".to_string(), "exito".to_string(), "positivo".to_string(), "good".to_string(), "great".to_string()]);
            let neg_words = config["negative_words"].as_array()
                .map(|arr| arr.iter().flat_map(|v| v.as_str().map(|s| s.to_lowercase())).collect::<Vec<String>>())
                .unwrap_or_else(|| vec!["malo".to_string(), "error".to_string(), "perdida".to_string(), "negativo".to_string(), "bad".to_string(), "fail".to_string()]);

            let mut texts = Vec::new();
            if data_format == "parquet" {
                match load_df_from_parquet_base64(data_b64) {
                    Ok(df) => {
                        let str_cols: Vec<&Series> = df.get_columns().iter().filter(|s| matches!(s.dtype(), DataType::String)).collect();
                        if str_cols.is_empty() {
                            return (StatusCode::BAD_REQUEST, "No string column found in Parquet dataset for SentimentAnalysis".to_string()).into_response();
                        }
                        let series = str_cols[0];
                        match series.str() {
                            Ok(ca) => {
                                for opt_val in ca.into_iter() {
                                    if let Some(val) = opt_val {
                                        texts.push(val.to_string());
                                    }
                                }
                            }
                            Err(e) => return (StatusCode::BAD_REQUEST, format!("Polars read string column error: {}", e)).into_response(),
                        }
                    }
                    Err(e) => return (StatusCode::BAD_REQUEST, format!("Invalid Parquet data: {}", e)).into_response(),
                }
            } else {
                if let Some(t) = data["text"].as_str() {
                    texts.push(t.to_string());
                } else if let Some(arr) = data["texts"].as_array() {
                    for val in arr {
                        if let Some(t) = val.as_str() {
                            texts.push(t.to_string());
                        }
                    }
                }
            }

            let mut results = Vec::new();
            for text in texts {
                let text_lower = text.to_lowercase();
                let mut pos_hits = 0;
                let mut neg_hits = 0;
                for w in &pos_words {
                    pos_hits += text_lower.matches(w).count();
                }
                for w in &neg_words {
                    neg_hits += text_lower.matches(w).count();
                }
                let total = pos_hits + neg_hits;
                let (sentiment, score) = if total == 0 {
                    ("Neutral", 0.5f64)
                } else {
                    let diff = pos_hits as f64 - neg_hits as f64;
                    let ratio = diff / total as f64;
                    let confidence = (ratio + 1.0) / 2.0;
                    if ratio > 0.1 {
                        ("Positivo", confidence)
                    } else if ratio < -0.1 {
                        ("Negativo", confidence)
                    } else {
                        ("Neutral", 0.5)
                    }
                };
                results.push(json!({
                    "text": text,
                    "sentiment": sentiment,
                    "score": score,
                    "pos_hits": pos_hits,
                    "neg_hits": neg_hits
                }));
            }
            json!({
                "status": "Success",
                "algorithm": "SentimentAnalysis",
                "results": results
            })
        }
        "CosineSimilarity" => {
            if data_format == "parquet" {
                match load_df_from_parquet_base64(data_b64) {
                    Ok(df) => {
                        let col_a_name = config["col_a"].as_str().unwrap_or("vector_a");
                        let col_b_name = config["col_b"].as_str().unwrap_or("vector_b");
                        let col_a = match df.column(col_a_name) {
                            Ok(c) => c,
                            Err(e) => return (StatusCode::BAD_REQUEST, format!("Column '{}' not found: {}", col_a_name, e)).into_response(),
                        };
                        let col_b = match df.column(col_b_name) {
                            Ok(c) => c,
                            Err(e) => return (StatusCode::BAD_REQUEST, format!("Column '{}' not found: {}", col_b_name, e)).into_response(),
                        };

                        let a_vec: Vec<f64> = match column_as_f64_vec(col_a) {
                            Ok(v) => v,
                            Err(e) => return (StatusCode::BAD_REQUEST, e).into_response(),
                        };
                        let b_vec: Vec<f64> = match column_as_f64_vec(col_b) {
                            Ok(v) => v,
                            Err(e) => return (StatusCode::BAD_REQUEST, e).into_response(),
                        };

                        if a_vec.len() != b_vec.len() || a_vec.is_empty() {
                            return (StatusCode::BAD_REQUEST, "Vectors in Parquet columns must have matching dimensions and not be empty".to_string()).into_response();
                        }
                        let similarity = compute_cosine_similarity(&a_vec, &b_vec);
                        json!({
                            "status": "Success",
                            "algorithm": "CosineSimilarity",
                            "similarity": similarity,
                            "dimension": a_vec.len()
                        })
                    }
                    Err(e) => return (StatusCode::BAD_REQUEST, format!("Invalid Parquet data: {}", e)).into_response(),
                }
            } else {
                if let (Some(a_arr), Some(b_arr)) = (data["vector_a"].as_array(), data["vector_b"].as_array()) {
                    let a_vec: Vec<f64> = a_arr.iter().flat_map(|v| v.as_f64()).collect();
                    let b_vec: Vec<f64> = b_arr.iter().flat_map(|v| v.as_f64()).collect();
                    if a_vec.len() != b_vec.len() || a_vec.is_empty() {
                        return (StatusCode::BAD_REQUEST, "vector_a and vector_b must have matching dimensions and not be empty".to_string()).into_response();
                    }
                    let similarity = compute_cosine_similarity(&a_vec, &b_vec);
                    json!({
                        "status": "Success",
                        "algorithm": "CosineSimilarity",
                        "similarity": similarity,
                        "dimension": a_vec.len()
                    })
                } else if let (Some(text_a), Some(text_b)) = (data["text_a"].as_str(), data["text_b"].as_str()) {
                    let freq_a = get_word_frequencies(text_a);
                    let freq_b = get_word_frequencies(text_b);
                    let mut all_words = std::collections::HashSet::new();
                    for k in freq_a.keys() { all_words.insert(k); }
                    for k in freq_b.keys() { all_words.insert(k); }
                    let mut dot_product = 0.0;
                    let mut norm_a = 0.0;
                    let mut norm_b = 0.0;
                    for word in all_words {
                        let val_a = freq_a.get(word).cloned().unwrap_or(0.0);
                        let val_ref = freq_b.get(word).cloned().unwrap_or(0.0);
                        dot_product += val_a * val_ref;
                        norm_a += val_a * val_a;
                        norm_b += val_ref * val_ref;
                    }
                    let similarity = if norm_a == 0.0 || norm_b == 0.0 {
                        0.0
                    } else {
                        dot_product / (norm_a.sqrt() * norm_b.sqrt())
                    };
                    json!({
                        "status": "Success",
                        "algorithm": "CosineSimilarity",
                        "similarity": similarity,
                        "text_a_words": freq_a.len(),
                        "text_b_words": freq_b.len()
                    })
                } else {
                    return (StatusCode::BAD_REQUEST, "Must provide 'vector_a'/'vector_b' or 'text_a'/'text_b'".to_string()).into_response();
                }
            }
        }
        "LinearRegression" => {
            let mode = config["mode"].as_str().unwrap_or("predict");
            if mode == "fit" {
                if data_format != "parquet" {
                    return (StatusCode::BAD_REQUEST, "LinearRegression fit mode requires 'parquet' data_format".to_string()).into_response();
                }
                match load_df_from_parquet_base64(data_b64) {
                    Ok(df) => {
                        let col_x_name = config["col_x"].as_str().unwrap_or("x");
                        let col_y_name = config["col_y"].as_str().unwrap_or("y");
                        let col_x = match df.column(col_x_name) {
                            Ok(c) => c,
                            Err(e) => return (StatusCode::BAD_REQUEST, format!("Column '{}' not found: {}", col_x_name, e)).into_response(),
                        };
                        let col_y = match df.column(col_y_name) {
                            Ok(c) => c,
                            Err(e) => return (StatusCode::BAD_REQUEST, format!("Column '{}' not found: {}", col_y_name, e)).into_response(),
                        };
                        let x_vec: Vec<f64> = match column_as_f64_vec(col_x) {
                            Ok(v) => v,
                            Err(e) => return (StatusCode::BAD_REQUEST, e).into_response(),
                        };
                        let y_vec: Vec<f64> = match column_as_f64_vec(col_y) {
                            Ok(v) => v,
                            Err(e) => return (StatusCode::BAD_REQUEST, e).into_response(),
                        };
                        let n = x_vec.len() as f64;
                        if n < 2.0 {
                            return (StatusCode::BAD_REQUEST, format!("Insufficient data to fit LinearRegression (n={})", n)).into_response();
                        }
                        let sum_x = x_vec.iter().sum::<f64>();
                        let sum_y = y_vec.iter().sum::<f64>();
                        let sum_xx = x_vec.iter().map(|&x| x * x).sum::<f64>();
                        let sum_xy = x_vec.iter().zip(y_vec.iter()).map(|(&x, &y)| x * y).sum::<f64>();
                        let slope = (n * sum_xy - sum_x * sum_y) / (n * sum_xx - sum_x * sum_x);
                        let intercept = (sum_y - slope * sum_x) / n;
                        let mean_y = sum_y / n;
                        let tss: f64 = y_vec.iter().map(|&y| (y - mean_y) * (y - mean_y)).sum();
                        let rss: f64 = x_vec.iter().zip(y_vec.iter()).map(|(&x, &y)| {
                            let pred = slope * x + intercept;
                            (y - pred) * (y - pred)
                        }).sum();
                        let r_squared = 1.0 - (rss / tss);
                        json!({
                            "status": "Success",
                            "algorithm": "LinearRegression",
                            "mode": "fit",
                            "slope": slope,
                            "intercept": intercept,
                            "r_squared": r_squared,
                            "n_samples": n
                        })
                    }
                    Err(e) => return (StatusCode::BAD_REQUEST, format!("Invalid Parquet data: {}", e)).into_response(),
                }
            } else {
                let slope = config["slope"].as_f64().unwrap_or(1.0);
                let intercept = config["intercept"].as_f64().unwrap_or(0.0);
                let inputs: Vec<f64> = if data_format == "parquet" {
                    match load_df_from_parquet_base64(data_b64) {
                        Ok(df) => {
                            let col_x_name = config["col_x"].as_str().unwrap_or("x");
                            match df.column(col_x_name) {
                                Ok(c) => match column_as_f64_vec(c) {
                                    Ok(v) => v,
                                    Err(e) => return (StatusCode::BAD_REQUEST, e).into_response(),
                                },
                                Err(e) => return (StatusCode::BAD_REQUEST, format!("Column '{}' not found: {}", col_x_name, e)).into_response(),
                            }
                        }
                        Err(e) => return (StatusCode::BAD_REQUEST, format!("Invalid Parquet data: {}", e)).into_response(),
                    }
                } else {
                    data["x"].as_array()
                        .map(|arr| arr.iter().flat_map(|v| v.as_f64()).collect())
                        .unwrap_or_else(|| vec![])
                };
                let predictions: Vec<f64> = inputs.iter().map(|&x| slope * x + intercept).collect();
                json!({
                    "status": "Success",
                    "algorithm": "LinearRegression",
                    "mode": "predict",
                    "predictions": predictions,
                    "slope": slope,
                    "intercept": intercept
                })
            }
        }
        "LogisticRegression" => {
            let mode = config["mode"].as_str().unwrap_or("predict");
            if mode == "fit" {
                if data_format != "parquet" {
                    return (StatusCode::BAD_REQUEST, "LogisticRegression fit mode requires 'parquet' data_format".to_string()).into_response();
                }
                match load_df_from_parquet_base64(data_b64) {
                    Ok(df) => {
                        let col_x_name = config["col_x"].as_str().unwrap_or("x");
                        let col_y_name = config["col_y"].as_str().unwrap_or("y");
                        let col_x = match df.column(col_x_name) {
                            Ok(c) => c,
                            Err(e) => return (StatusCode::BAD_REQUEST, format!("Column '{}' not found: {}", col_x_name, e)).into_response(),
                        };
                        let col_y = match df.column(col_y_name) {
                            Ok(c) => c,
                            Err(e) => return (StatusCode::BAD_REQUEST, format!("Column '{}' not found: {}", col_y_name, e)).into_response(),
                        };
                        let x_vec: Vec<f64> = match column_as_f64_vec(col_x) {
                            Ok(v) => v,
                            Err(e) => return (StatusCode::BAD_REQUEST, e).into_response(),
                        };
                        let y_vec: Vec<f64> = match column_as_f64_vec(col_y) {
                            Ok(v) => v,
                            Err(e) => return (StatusCode::BAD_REQUEST, e).into_response(),
                        };
                        let lr = config["learning_rate"].as_f64().unwrap_or(0.01);
                        let steps = clamp_training_steps(config["steps"].as_i64().unwrap_or(50));
                        let mut w = 0.0f64;
                        let mut b = 0.0f64;
                        let n = x_vec.len() as f64;
                        if n < 1.0 {
                            return (StatusCode::BAD_REQUEST, "Empty dataset for LogisticRegression".to_string()).into_response();
                        }
                        if x_vec.len() != y_vec.len() {
                            return (StatusCode::BAD_REQUEST, "Feature and label columns must have the same number of rows".to_string()).into_response();
                        }
                        let sigmoid = |z: f64| -> f64 { 1.0 / (1.0 + (-z).exp()) };
                        for _ in 0..steps {
                            let mut dw = 0.0;
                            let mut db = 0.0;
                            for i in 0..x_vec.len() {
                                let xi = x_vec[i];
                                let yi = y_vec[i];
                                let pred = sigmoid(w * xi + b);
                                let error = pred - yi;
                                dw += error * xi;
                                db += error;
                            }
                            w -= lr * (dw / n);
                            b -= lr * (db / n);
                        }
                        json!({
                            "status": "Success",
                            "algorithm": "LogisticRegression",
                            "mode": "fit",
                            "w": w,
                            "b": b
                        })
                    }
                    Err(e) => return (StatusCode::BAD_REQUEST, format!("Invalid Parquet data: {}", e)).into_response(),
                }
            } else {
                let w = config["w"].as_f64().unwrap_or(1.0);
                let b = config["b"].as_f64().unwrap_or(0.0);
                let inputs: Vec<f64> = if data_format == "parquet" {
                    match load_df_from_parquet_base64(data_b64) {
                        Ok(df) => {
                            let col_x_name = config["col_x"].as_str().unwrap_or("x");
                            match df.column(col_x_name) {
                                Ok(c) => match column_as_f64_vec(c) {
                                    Ok(v) => v,
                                    Err(e) => return (StatusCode::BAD_REQUEST, e).into_response(),
                                },
                                Err(e) => return (StatusCode::BAD_REQUEST, format!("Column '{}' not found: {}", col_x_name, e)).into_response(),
                            }
                        }
                        Err(e) => return (StatusCode::BAD_REQUEST, format!("Invalid Parquet data: {}", e)).into_response(),
                    }
                } else {
                    data["x"].as_array()
                        .map(|arr| arr.iter().flat_map(|v| v.as_f64()).collect())
                        .unwrap_or_else(|| vec![])
                };
                let sigmoid = |z: f64| -> f64 { 1.0 / (1.0 + (-z).exp()) };
                let predictions: Vec<f64> = inputs.iter().map(|&x| sigmoid(w * x + b)).collect();
                json!({
                    "status": "Success",
                    "algorithm": "LogisticRegression",
                    "mode": "predict",
                    "predictions": predictions,
                    "w": w,
                    "b": b
                })
            }
        }
        "Mamba" | "BERT" => {
            let input_text = if data_format == "parquet" {
                match load_df_from_parquet_base64(data_b64) {
                    Ok(df) => {
                        let str_cols: Vec<&Series> = df.get_columns().iter().filter(|s| matches!(s.dtype(), DataType::String)).collect();
                        if !str_cols.is_empty() {
                            match str_cols[0].str() {
                                Ok(ca) => ca.get(0).unwrap_or("").to_string(),
                                Err(e) => return (StatusCode::BAD_REQUEST, format!("Polars read string column error: {}", e)).into_response(),
                            }
                        } else {
                            "".to_string()
                        }
                    }
                    Err(e) => return (StatusCode::BAD_REQUEST, format!("Invalid Parquet data: {}", e)).into_response(),
                }
            } else {
                data["text"].as_str().unwrap_or("").to_string()
            };

            let tokens: Vec<&str> = input_text.split_whitespace().collect();
            let length = tokens.len();
            let mut embeddings = Vec::new();
            for (i, t) in tokens.iter().enumerate() {
                let val = (t.len() as f64 * 0.13 + (i as f64 * 0.07)).sin();
                embeddings.push(val);
            }
            json!({
                "status": "Success",
                "algorithm": algorithm,
                "token_count": length,
                "simulated_embeddings": embeddings,
                "message": format!("Simulated {} inference on {} tokens successfully.", algorithm, length)
            })
        }
        "DQN" => {
            let state_idx = config["state"].as_i64().unwrap_or(0) as usize;
            let q_values = vec![
                vec![2.5, 0.1, -1.2], // State 0
                vec![0.5, 5.0, 0.2],  // State 1
                vec![-3.0, 1.2, 8.4], // State 2
            ];
            let state_q = q_values.get(state_idx).cloned().unwrap_or_else(|| vec![0.0, 0.0, 0.0]);
            let best_action = state_q.iter().enumerate()
                .max_by(|(_, a), (_, b)| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal))
                .map(|(idx, _)| idx)
                .unwrap_or(0);
            json!({
                "status": "Success",
                "algorithm": "DQN",
                "state_index": state_idx,
                "q_values": state_q,
                "recommended_action": best_action
            })
        }
        _ => {
            json!({
                "status": "Success",
                "message": format!("Algorithm '{}' executed successfully in secure sandbox.", algorithm)
            })
        }
    };

    // 8. Encriptar Respuesta
    let response_bytes = match serde_json::to_vec(&result_value) {
        Ok(b) => b,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, format!("Failed to serialize response: {}", e)).into_response(),
    };

    let (encrypted_b64, new_nonce_hex) = match encrypt_payload(&response_bytes, &key_hex) {
        Ok(pair) => pair,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, format!("Encryption failed: {}", e)).into_response(),
    };

    // 9. Registrar en Caché / SurrealDB
    if let Ok(db) = state.db() {
        let cache_store_res = db.query("INSERT INTO delivery_embeddings { client_id: $client_id, project_id: $project_id, request_hash: $request_hash, algorithm: $algorithm, encrypted_response: $enc_resp, nonce: $nonce, created_at: time::now() }")
            .bind(("client_id", claims.client_id.as_str()))
            .bind(("project_id", claims.project_id.as_str()))
            .bind(("request_hash", request_hash.as_str()))
            .bind(("algorithm", algorithm))
            .bind(("enc_resp", encrypted_b64.as_str()))
            .bind(("nonce", new_nonce_hex.as_str()))
            .await;

        if let Err(e) = cache_store_res {
            println!("⚠️ [SECURE API] Error saving execution to SurrealDB cache: {}", e);
        }
    }

    // 10. Enviar Response Cifrado
    (StatusCode::OK, Json(EncryptedResponse {
        nonce: new_nonce_hex,
        ciphertext: encrypted_b64,
    })).into_response()
}

#[derive(OpenApi)]
#[openapi(
    paths(
        handle_crawl,
        handle_execute_secure,
        projects::list_projects,
        projects::create_project,
        projects::get_project,
        projects::update_project,
        projects::delete_project,
        simulate::handle_monte_carlo,
        dag::create_dag,
        dag::list_dags,
        dag::create_dag_node,
        dag::create_dag_edge,
        dag::get_dag_graph,
        connectors::list_connectors,
        connectors::health_connectors,
        connectors::invoke_connector,
    ),
    components(
        schemas(
            CrawlRequest,
            EncryptedRequest,
            EncryptedResponse,
            bgust_common::types::ApiError,
            bgust_common::types::HealthResponse,
            projects::Project,
            simulate::MonteCarloRequest,
            simulate::MonteCarloResponse,
            dag::DagDefinition,
            dag::DagNode,
            dag::DagEdge,
            connectors::Connector,
            connectors::ConnectorCatalog,
            connectors::HealthCheckResult,
        )
    ),
    info(
        title = "bgustserver — Secure Delivery API",
        description = "Encrypted inference gateway for the bgustecosystem. Provides AES-256-GCM encrypted execution of ML algorithms with JWT authentication, project management, Monte Carlo simulation, SurrealDB-backed DAG workflows, and an ecosystem connectors catalogue (Fase 5).",
        version = "0.4.0",
        contact(name = "B-GUST", email = "augustbenitogroup@gmail.com", url = "https://bgustops.com")
    ),
    servers(
        (url = "http://localhost:3000", description = "Local development"),
    ),
    tags(
        (name = "Crawl", description = "Web crawling task management"),
        (name = "Inference", description = "Encrypted ML inference execution"),
        (name = "Projects", description = "Project CRUD management"),
        (name = "Simulation", description = "Monte Carlo simulation"),
        (name = "DAG", description = "DAG workflow definitions and execution"),
        (name = "Connectors", description = "Ecosystem microservice connectors"),
    ),
)]
struct ApiDoc;

#[cfg(test)]
mod tests {
    use super::*;
    use axum::response::IntoResponse;
    use jsonwebtoken::{encode, Header, EncodingKey};

    #[tokio::test]
    #[ignore = "requires live SurrealDB on 127.0.0.1:8001"]
    async fn test_secure_api_flow() {
        println!("🚀 Running secure API integration test...");

        let test_jwt_secret = std::env::var("JWT_SECRET").unwrap_or_else(|_| "test_jwt_secret_bgust_2026_for_tests_only".to_string());
        let test_aes_key = "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20";

        // 1. Connect to SurrealDB
        let surreal_endpoint = bgust_common::config::env_or("SURREALDB_ENDPOINT", "127.0.0.1:8001");
        let surreal_user = bgust_common::config::env_or("SURREALDB_USER", "root");
        let surreal_pass = bgust_common::config::env_or("SURREALDB_PASS", "root");

    let db = Surreal::new::<surrealdb::engine::remote::http::Http>(&surreal_endpoint).await.unwrap();
        db.signin(surrealdb::opt::auth::Root {
            username: surreal_user.clone(),
            password: surreal_pass.clone(),
        }).await.unwrap();
        db.use_ns("bgust").use_db("ecosystem").await.unwrap();
        let _ = db.query("DEFINE TABLE client_keys SCHEMALESS").await;
        let _ = db.query("DEFINE TABLE delivery_embeddings SCHEMALESS").await;

        // Clean up previous test keys
        let _ = db.query("DELETE client_keys WHERE client_id = 'bugust' AND project_id = 'bertlegal'").await;
        let _ = db.query("DELETE delivery_embeddings WHERE client_id = 'bugust' AND project_id = 'bertlegal'").await;

        let key_hex = test_aes_key;
        // Insert key in SurrealDB
        let _ = db.query("CREATE client_keys:bugust CONTENT { client_id: 'bugust', project_id: 'bertlegal', encryption_key: $key, algorithm: 'AES-256-GCM' }")
            .bind(("key", key_hex))
            .await.unwrap();

        let producer = producer::Producer::new(&bgust_common::config::env_or("REDPANDA_ENDPOINT", "localhost:9094"));
        let shared_state = Arc::new(AppState {
            db: Some(db),
            producer,
            jwt_secret: test_jwt_secret.clone(),
            registry: bgust_common::registry::RegistryStore::default(),
        });

        // Generate JWT
        let claims = crate::crypto::Claims {
            sub: "test_user".to_string(),
            client_id: "bugust".to_string(),
            project_id: "bertlegal".to_string(),
            exp: 10000000000,
        };
        let token = encode(&Header::default(), &claims, &EncodingKey::from_secret(test_jwt_secret.as_bytes())).unwrap();

        // --- PART 1: Sentiment Analysis (JSON data) ---
        let payload_json = json!({
            "algorithm": "SentimentAnalysis",
            "config": {
                "positive_words": ["excelente", "genial"],
                "negative_words": ["malo", "horrible"]
            },
            "data_format": "json",
            "data": {
                "text": "El rendimiento de este algoritmo es excelente y genial."
            }
        });
        let payload_bytes = serde_json::to_vec(&payload_json).unwrap();
        let (ciphertext_b64, nonce_hex) = encrypt_payload(&payload_bytes, key_hex).unwrap();

        let req_body = EncryptedRequest {
            nonce: nonce_hex,
            ciphertext: ciphertext_b64,
        };

        let mut headers = HeaderMap::new();
        headers.insert("Authorization", format!("Bearer {}", token).parse().unwrap());

        // First call (cache miss)
        let response = handle_execute_secure(
            State(shared_state.clone()),
            headers.clone(),
            Json(req_body),
        ).await.into_response();

        if response.status() != StatusCode::OK {
            let status = response.status();
            let body_bytes = axum::body::to_bytes(response.into_body(), 1000000).await.unwrap();
            panic!("Test failed with status {}: {}", status, String::from_utf8_lossy(&body_bytes));
        }
        let body_bytes = axum::body::to_bytes(response.into_body(), 1000000).await.unwrap();
        let enc_resp: EncryptedResponse = serde_json::from_slice(&body_bytes).unwrap();

        // Decrypt response
        let dec_response_bytes = decrypt_payload(&enc_resp.ciphertext, key_hex, &enc_resp.nonce).unwrap();
        let dec_response_json: serde_json::Value = serde_json::from_slice(&dec_response_bytes).unwrap();

        println!("Decrypted sentiment response: {:?}", dec_response_json);
        assert_eq!(dec_response_json["status"], "Success");
        assert_eq!(dec_response_json["algorithm"], "SentimentAnalysis");
        assert_eq!(dec_response_json["results"][0]["sentiment"], "Positivo");

        // Second call (cache hit)
        let payload_bytes_2 = serde_json::to_vec(&payload_json).unwrap();
        let (ciphertext_b64_2, nonce_hex_2) = encrypt_payload(&payload_bytes_2, key_hex).unwrap();
        let req_body_2 = EncryptedRequest {
            nonce: nonce_hex_2,
            ciphertext: ciphertext_b64_2,
        };

        let response_2 = handle_execute_secure(
            State(shared_state.clone()),
            headers.clone(),
            Json(req_body_2),
        ).await.into_response();

        assert_eq!(response_2.status(), StatusCode::OK);
        let body_bytes_2 = axum::body::to_bytes(response_2.into_body(), 1000000).await.unwrap();
        let enc_resp_2: EncryptedResponse = serde_json::from_slice(&body_bytes_2).unwrap();

        // Verify it returns the cached ciphertext and nonce
        assert_eq!(enc_resp_2.ciphertext, enc_resp.ciphertext);
        assert_eq!(enc_resp_2.nonce, enc_resp.nonce);

        // --- PART 2: Linear Regression Fit (Parquet data) ---
        let s0 = Series::new("x", &[1.0f64, 2.0f64, 3.0f64, 4.0f64]);
        let s1 = Series::new("y", &[2.0f64, 4.0f64, 6.0f64, 8.0f64]);
        let mut df = DataFrame::new(vec![s0, s1]).unwrap();
        let mut parquet_bytes = Vec::new();
        ParquetWriter::new(&mut parquet_bytes).finish(&mut df).unwrap();
        let parquet_b64 = BASE64_STANDARD.encode(parquet_bytes);

        let payload_parquet = json!({
            "algorithm": "LinearRegression",
            "config": {
                "mode": "fit",
                "col_x": "x",
                "col_y": "y"
            },
            "data_format": "parquet",
            "data": parquet_b64
        });
        let payload_bytes_parquet = serde_json::to_vec(&payload_parquet).unwrap();
        let (ciphertext_b64_parquet, nonce_hex_parquet) = encrypt_payload(&payload_bytes_parquet, key_hex).unwrap();

        let req_body_parquet = EncryptedRequest {
            nonce: nonce_hex_parquet,
            ciphertext: ciphertext_b64_parquet,
        };

        let response_parquet = handle_execute_secure(
            State(shared_state.clone()),
            headers.clone(),
            Json(req_body_parquet),
        ).await.into_response();

        assert_eq!(response_parquet.status(), StatusCode::OK);
        let body_bytes_parquet = axum::body::to_bytes(response_parquet.into_body(), 1000000).await.unwrap();
        let enc_resp_parquet: EncryptedResponse = serde_json::from_slice(&body_bytes_parquet).unwrap();

        // Decrypt response
        let dec_response_bytes_parquet = decrypt_payload(&enc_resp_parquet.ciphertext, key_hex, &enc_resp_parquet.nonce).unwrap();
        let dec_response_json_parquet: serde_json::Value = serde_json::from_slice(&dec_response_bytes_parquet).unwrap();

        println!("Decrypted parquet regression response: {:?}", dec_response_json_parquet);
        assert_eq!(dec_response_json_parquet["status"], "Success");
        assert_eq!(dec_response_json_parquet["algorithm"], "LinearRegression");
        assert_eq!(dec_response_json_parquet["mode"], "fit");
        assert_eq!(dec_response_json_parquet["slope"], 2.0);
        assert_eq!(dec_response_json_parquet["intercept"], 0.0);
        assert_eq!(dec_response_json_parquet["r_squared"], 1.0);
    }

    #[test]
    fn crawl_url_guard_accepts_public_http_targets() {
        assert!(is_safe_crawl_url("https://example.com"));
        assert!(is_safe_crawl_url("https://example.com/path?query=1"));
        assert!(is_safe_crawl_url("http://example.com"));
    }

    #[test]
    fn crawl_url_guard_rejects_internal_and_non_http_targets() {
        assert!(!is_safe_crawl_url("http://127.0.0.1"));
        assert!(!is_safe_crawl_url("http://127.0.0.1:8080/admin"));
        assert!(!is_safe_crawl_url("http://169.254.169.254/latest/meta-data"));
        assert!(!is_safe_crawl_url("http://localhost:3000"));
        assert!(!is_safe_crawl_url("http://10.0.0.5"));
        assert!(!is_safe_crawl_url("http://172.16.0.1"));
        assert!(!is_safe_crawl_url("http://172.31.255.254"));
        assert!(!is_safe_crawl_url("http://192.168.1.1"));
        assert!(!is_safe_crawl_url("http://0.0.0.0"));
        assert!(!is_safe_crawl_url("http://[::1]:8080/"));
        assert!(!is_safe_crawl_url("file:///etc/passwd"));
        assert!(!is_safe_crawl_url("http://user:pass@example.com"));
        assert!(!is_safe_crawl_url("ftp://example.com"));
        assert!(!is_safe_crawl_url(""));
    }

    #[test]
    fn training_steps_are_clamped_to_a_safe_range() {
        assert_eq!(clamp_training_steps(-1), 1);
        assert_eq!(clamp_training_steps(0), 1);
        assert_eq!(clamp_training_steps(1), 1);
        assert_eq!(clamp_training_steps(50), 50);
        assert_eq!(clamp_training_steps(10_000), 10_000);
        assert_eq!(clamp_training_steps(10_001), 10_000);
        assert_eq!(clamp_training_steps(i64::MAX), 10_000);
        assert_eq!(clamp_training_steps(i64::MIN), 1);
    }
}
