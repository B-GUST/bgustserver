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
/// Proyecto asociado a un cliente del ecosistema.
pub struct Project {
    pub id: Option<String>,
    pub name: String,
    pub description: String,
    pub client_id: String,
    pub created_at: Option<String>,
}

#[utoipa::path(
    get,
    path = "/api/v1/projects",
    responses(
        (status = 200, description = "List of projects", body = Value),
        (status = 500, description = "Internal server error")
    ),
    tag = "Projects"
)]
/// GET /api/v1/projects: lista los proyectos por fecha de creación.
pub async fn list_projects(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Value>, StatusCode> {
    let db = state.db().map_err(|e| e)?;
    let results: Vec<Value> = db.query("SELECT * FROM projects ORDER BY created_at DESC")
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .take(0)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(json!({ "projects": results })))
}

#[utoipa::path(
    post,
    path = "/api/v1/projects",
    request_body = Project,
    responses(
        (status = 201, description = "Project created", body = Value),
        (status = 500, description = "Internal server error")
    ),
    tag = "Projects"
)]
/// POST /api/v1/projects: crea un proyecto nuevo.
pub async fn create_project(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<Project>,
) -> Result<Json<Value>, StatusCode> {
    let db = state.db().map_err(|e| e)?;
    let _: Vec<Value> = db.query("CREATE projects CONTENT { name: $name, description: $description, client_id: $client_id, created_at: time::now() }")
        .bind(("name", payload.name.as_str()))
        .bind(("description", payload.description.as_str()))
        .bind(("client_id", payload.client_id.as_str()))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .take(0)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok((StatusCode::CREATED, Json(json!({ "status": "created" }))).1)
}

#[utoipa::path(
    get,
    path = "/api/v1/projects/{id}",
    params(
        ("id" = String, Path, description = "Project ID")
    ),
    responses(
        (status = 200, description = "Project details", body = Value),
        (status = 404, description = "Project not found"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Projects"
)]
/// GET /api/v1/projects/{id}: devuelve un proyecto o 404.
pub async fn get_project(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<Value>, StatusCode> {
    let db = state.db().map_err(|e| e)?;
    let record: Option<Value> = db.select(("projects", id.as_str()))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    match record {
        Some(p) => Ok(Json(p)),
        None => Err(StatusCode::NOT_FOUND),
    }
}

#[utoipa::path(
    put,
    path = "/api/v1/projects/{id}",
    params(
        ("id" = String, Path, description = "Project ID")
    ),
    request_body = Project,
    responses(
        (status = 200, description = "Project updated", body = Value),
        (status = 404, description = "Project not found"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Projects"
)]
/// PUT /api/v1/projects/{id}: actualiza un proyecto existente o 404.
pub async fn update_project(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(payload): Json<Project>,
) -> Result<Json<Value>, StatusCode> {
    let db = state.db().map_err(|e| e)?;
    let _: Option<Value> = db.update(("projects", id.as_str()))
        .content(json!({
            "name": payload.name,
            "description": payload.description,
            "client_id": payload.client_id,
        }))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let record: Option<Value> = db.select(("projects", id.as_str()))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    match record {
        Some(p) => Ok(Json(p)),
        None => Err(StatusCode::NOT_FOUND),
    }
}

#[utoipa::path(
    delete,
    path = "/api/v1/projects/{id}",
    params(
        ("id" = String, Path, description = "Project ID")
    ),
    responses(
        (status = 200, description = "Project deleted", body = Value),
        (status = 500, description = "Internal server error")
    ),
    tag = "Projects"
)]
/// DELETE /api/v1/projects/{id}: elimina el proyecto.
pub async fn delete_project(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<Value>, StatusCode> {
    let db = state.db().map_err(|e| e)?;
    let _: Option<Value> = db.delete(("projects", id.as_str()))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(json!({ "status": "deleted", "id": id })))
}
