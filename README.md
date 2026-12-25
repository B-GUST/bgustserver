# `bgustserver`

[![Crates.io](https://img.shields.io/crates/v/bgustserver.svg)](https://crates.io/crates/bgustserver) [![Docs.rs](https://docs.rs/bgustserver/badge.svg)](https://docs.rs/bgustserver) [![License](https://img.shields.io/badge/license-AGPL--3.0%20%7C%20Commercial-orange.svg)](./LICENSE) [![Rust](https://img.shields.io/badge/rust-1.85%2B-orange.svg)](https://www.rust-lang.org) [![GitHub](https://img.shields.io/badge/github-B--GUST%2Fbgustserver-181717.svg)](https://github.com/B-GUST/bgustserver) [![Docs](https://img.shields.io/badge/docs-mdBook-blue.svg)](https://bgustops.com/docs)

**Central Task-Graph Orchestrator, Real-Time Event Pipeline Coordinator, and Web Control Backend for the B-GUST Ecosystem (`Axum` + `SurrealDB` + `Polars` + `Redpanda`).**

---

## Features

- **Dependency Graph Coordinator (`petgraph`)** — Schedules and tracks multi-stage data and model tasks across the ecosystem.
- **Real-Time Event Backbone** — Bridges Redpanda/Kafka topics with SurrealDB persistence and WebSocket/HTTP status endpoints.
- **Built-in Security & OpenAPI** — AES-GCM encryption, JWT auth via `bgust-common`, and interactive Swagger documentation (`utoipa`).

## Installation & Quickstart

```bash
cargo install bgustserver
bgustserver
```

## Attributions & Credits

- [`axum`](https://github.com/tokio-rs/axum), [`petgraph`](https://github.com/petgraph/petgraph), [`polars`](https://github.com/pola-rs/polars), [`rust-rdkafka`](https://github.com/fede1024/rust-rdkafka), [`surrealdb`](https://github.com/surrealdb/surrealdb), [`bgust-common`](https://github.com/B-GUST/bgust-common)

---

## Contributing

Contributions from the open-source community are warmly welcome!

1. Fork this repository and create a branch (`git checkout -b feat/your-improvement`).
2. Run formatting, linting, and tests before opening a PR:
   ```bash
   cargo fmt --check
   CARGO_BUILD_JOBS=2 cargo clippy -j 2 --all-targets
   CARGO_BUILD_JOBS=2 cargo test -j 2
   ```
3. Follow the guidelines in [`CONTRIBUTING.md`](./CONTRIBUTING.md) and never commit `.env` files, credentials, or binary model weights.
4. Open a Pull Request describing **why** the change matters, **what** changed, and **how** it was tested.

---

## License

Dual-licensed under **AGPL-3.0-only** ([`LICENSE`](./LICENSE)) and the optional **B-GUST Commercial License** ([`COMMERCIAL_LICENSE.md`](./COMMERCIAL_LICENSE.md)).
