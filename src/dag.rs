use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::Arc;
use utoipa::ToSchema;

use crate::AppState;

#[derive(Debug, Serialize, Deserialize, ToSchema)]
/// Nodo de un DAG persistido en SurrealDB.
pub struct DagNode {
    pub id: Option<String>,
    pub dag_id: String,
    pub name: String,
    pub node_type: String,
    pub config: Value,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
/// Arista dirigida entre dos nodos de un DAG.
pub struct DagEdge {
    pub id: Option<String>,
    pub dag_id: String,
    pub from_node: String,
    pub to_node: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
/// Definición (metadatos) de un workflow DAG.
pub struct DagDefinition {
    pub id: Option<String>,
    pub name: String,
    pub client_id: String,
    pub description: Option<String>,
}

#[utoipa::path(
    post,
    path = "/api/v1/dag/definitions",
    request_body = DagDefinition,
    responses(
        (status = 201, description = "DAG definition created", body = Value),
        (status = 500, description = "Internal server error")
    ),
    tag = "DAG"
)]
/// POST /api/v1/dag/definitions: crea una definición de DAG.
pub async fn create_dag(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<DagDefinition>,
) -> Result<Json<Value>, StatusCode> {
    let db = state.db().map_err(|e| e)?;
    let _: Vec<Value> = db.query("CREATE dag_definitions CONTENT { name: $name, client_id: $client_id, description: $description, created_at: time::now() }")
        .bind(("name", payload.name.as_str()))
        .bind(("client_id", payload.client_id.as_str()))
        .bind(("description", payload.description.as_deref().unwrap_or("")))
        .await
        .map_err(|e| { eprintln!("DB error: {:?}", e); StatusCode::INTERNAL_SERVER_ERROR })?
        .take(0)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok((StatusCode::CREATED, Json(json!({ "status": "created" }))).1)
}

#[utoipa::path(
    get,
    path = "/api/v1/dag/definitions",
    responses(
        (status = 200, description = "List of DAG definitions", body = Value),
        (status = 500, description = "Internal server error")
    ),
    tag = "DAG"
)]
/// GET /api/v1/dag/definitions: lista las definiciones por fecha de creación.
pub async fn list_dags(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Value>, StatusCode> {
    let db = state.db().map_err(|e| e)?;
    let results: Vec<Value> = db.query("SELECT * FROM dag_definitions ORDER BY created_at DESC")
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .take(0)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(json!({ "dags": results })))
}

#[utoipa::path(
    post,
    path = "/api/v1/dag/nodes",
    request_body = DagNode,
    responses(
        (status = 201, description = "DAG node created", body = Value),
        (status = 500, description = "Internal server error")
    ),
    tag = "DAG"
)]
/// POST /api/v1/dag/nodes: registra un nodo dentro de un DAG.
pub async fn create_dag_node(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<DagNode>,
) -> Result<Json<Value>, StatusCode> {
    let config_str = serde_json::to_string(&payload.config).unwrap_or_default();
    let db = state.db().map_err(|e| e)?;
    let _: Vec<Value> = db.query("CREATE dag_nodes CONTENT { dag_id: $dag_id, name: $name, node_type: $node_type, config: $config }")
        .bind(("dag_id", payload.dag_id.as_str()))
        .bind(("name", payload.name.as_str()))
        .bind(("node_type", payload.node_type.as_str()))
        .bind(("config", config_str.as_str()))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .take(0)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok((StatusCode::CREATED, Json(json!({ "status": "node_created" }))).1)
}

#[utoipa::path(
    post,
    path = "/api/v1/dag/edges",
    request_body = DagEdge,
    responses(
        (status = 201, description = "DAG edge created", body = Value),
        (status = 500, description = "Internal server error")
    ),
    tag = "DAG"
)]
/// POST /api/v1/dag/edges: registra una arista dirigida entre nodos.
pub async fn create_dag_edge(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<DagEdge>,
) -> Result<Json<Value>, StatusCode> {
    let db = state.db().map_err(|e| e)?;
    let _: Vec<Value> = db.query("CREATE dag_edges CONTENT { dag_id: $dag_id, from_node: $from_node, to_node: $to_node }")
        .bind(("dag_id", payload.dag_id.as_str()))
        .bind(("from_node", payload.from_node.as_str()))
        .bind(("to_node", payload.to_node.as_str()))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .take(0)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok((StatusCode::CREATED, Json(json!({ "status": "edge_created" }))).1)
}

#[utoipa::path(
    get,
    path = "/api/v1/dag/{dag_id}/graph",
    params(
        ("dag_id" = String, Path, description = "DAG ID")
    ),
    responses(
        (status = 200, description = "Full DAG graph with nodes and edges", body = Value),
        (status = 500, description = "Internal server error")
    ),
    tag = "DAG"
)]
/// GET /api/v1/dag/{dag_id}/graph: devuelve el grafo completo (nodos y aristas).
pub async fn get_dag_graph(
    State(state): State<Arc<AppState>>,
    Path(dag_id): Path<String>,
) -> Result<Json<Value>, StatusCode> {
    let db = state.db().map_err(|e| e)?;
    let nodes: Vec<Value> = db.query("SELECT * FROM dag_nodes WHERE dag_id = $dag_id")
        .bind(("dag_id", dag_id.as_str()))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .take(0)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let edges: Vec<Value> = db.query("SELECT * FROM dag_edges WHERE dag_id = $dag_id")
        .bind(("dag_id", dag_id.as_str()))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .take(0)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(json!({
        "dag_id": dag_id,
        "nodes": nodes,
        "edges": edges
    })))
}
