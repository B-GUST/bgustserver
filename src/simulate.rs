use axum::{Json, http::StatusCode};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

#[derive(Debug, Serialize, Deserialize, ToSchema)]
/// Parámetros de la simulación Monte Carlo de éxito/coste por documento.
pub struct MonteCarloRequest {
    pub iterations: usize,
    pub base_success_rate: f64,
    pub token_cost_per_doc: f64,
    pub num_docs: usize,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
/// Resultado agregado de la simulación (éxito esperado, coste e intervalo IC-95%).
pub struct MonteCarloResponse {
    pub expected_success_rate: f64,
    pub successful_docs: usize,
    pub failed_docs: usize,
    pub estimated_total_cost: f64,
    pub confidence_95_cost_lower: f64,
    pub confidence_95_cost_upper: f64,
    pub risk_level: String,
}

#[utoipa::path(
    post,
    path = "/api/v1/simulate/montecarlo",
    request_body = MonteCarloRequest,
    responses(
        (status = 200, description = "Monte Carlo simulation results", body = MonteCarloResponse),
        (status = 400, description = "Invalid input")
    ),
    tag = "Simulation"
)]
/// POST /api/v1/simulate/montecarlo: valida la entrada y ejecuta la simulación.
pub async fn handle_monte_carlo(
    Json(payload): Json<MonteCarloRequest>,
) -> Result<Json<MonteCarloResponse>, StatusCode> {
    if payload.iterations == 0 || payload.num_docs == 0 {
        return Err(StatusCode::BAD_REQUEST);
    }
    Ok(Json(run_monte_carlo(payload)))
}

fn run_monte_carlo(req: MonteCarloRequest) -> MonteCarloResponse {
    use rand::Rng;
    let mut rng = rand::thread_rng();

    let mut total_successes = 0;
    let mut costs = Vec::with_capacity(req.iterations);

    for _ in 0..req.iterations {
        let mut sim_successes = 0;
        let mut sim_cost = 0.0;

        for _ in 0..req.num_docs {
            let rand_val: f64 = rng.gen();
            if rand_val <= req.base_success_rate {
                sim_successes += 1;
                sim_cost += req.token_cost_per_doc;
            } else {
                sim_cost += req.token_cost_per_doc * 0.15;
            }
        }

        total_successes += sim_successes;
        costs.push(sim_cost);
    }

    let expected_success_rate = (total_successes as f64) / ((req.iterations * req.num_docs) as f64);
    let successful_docs = (req.num_docs as f64 * expected_success_rate).round() as usize;
    let failed_docs = req.num_docs - successful_docs;

    costs.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let estimated_total_cost = costs.iter().sum::<f64>() / (req.iterations as f64);

    let lower_idx = (req.iterations as f64 * 0.025).round() as usize;
    let upper_idx = (req.iterations as f64 * 0.975).round() as usize;
    let confidence_95_cost_lower = costs[lower_idx.min(req.iterations - 1)];
    let confidence_95_cost_upper = costs[upper_idx.min(req.iterations - 1)];

    let failure_rate = 1.0 - expected_success_rate;
    let risk_level = if failure_rate > 0.3 { "High" } else if failure_rate > 0.1 { "Medium" } else { "Low" }.to_string();

    MonteCarloResponse {
        expected_success_rate,
        successful_docs,
        failed_docs,
        estimated_total_cost,
        confidence_95_cost_lower,
        confidence_95_cost_upper,
        risk_level,
    }
}
