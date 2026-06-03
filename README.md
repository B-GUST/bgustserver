# bgustserver 🏛️

**El Orquestador Central y Panel de Control Web Fullstack del Ecosistema BGUST-NLP.**

`bgustserver` es la torre de control y orquestador central del ecosistema **bgust**. Este microservicio gestiona y monitoriza todo el ciclo de vida de los datos, desde la ingestión de streams en tiempo real hasta la visualización y análisis de tareas y grafos de dependencias complejas (DAGs). Además, ofrece un panel de control interactivo construido de forma nativa en Rust.

---

## 🌟 Características Clave

*   **Orquestación de Pipelines (Petgraph DAG):**
    *   Gestiona flujos de ejecución asíncronos y dependencias de tareas representadas como un Grafo Acíclico Dirigido (DAG) usando **petgraph**.
    *   Permite ejecutar, pausar y recuperar pipelines tolerando fallos de servicios individuales.
*   **Interfaz de Usuario Fullstack en Rust (Dioxus):**
    *   Panel de control web reactivo y moderno construido con **Dioxus Fullstack**.
    *   Visualización interactiva del estado de los microservicios, caché del sistema y benchmarks en tiempo real con recarga en caliente sin JavaScript pesado de cliente.
*   **API Gateway Integrada (Axum):**
    *   Router web asíncrono y escalable bajo **Axum** para servir la APIREST y gRPC y gestionar la comunicación externa.
*   **Sincronización de Estado (Kafka & SurrealDB):**
    *   Publica y consume señales de control e instrucciones del pipeline mediante streams de **Kafka**.
    *   Persistencia transaccional del estado de ejecución de los grafos en **SurrealDB**.

---

## 🏗️ Arquitectura del Servidor

```
                           [ Cliente Web ]
                                  │
                                  ▼
                 [ Servidor Web API Seguro (Axum) ]
                                  │
      ┌───────────────────────────┼───────────────────────────┐
      ▼                           ▼                           ▼
[ Panel Dioxus UI ]      [ Orquestador Petgraph ]     [ Productor Kafka ]
  - Métricas de Scraping   - Control del DAG            - Eventos de control
  - Estado de servicios    - Recuperación ante fallos   - Despacho de tareas
                                  │
                                  ▼
                        [ Persistencia Estado ]
                        - Base de Datos SurrealDB
```

---

## 🚀 Requisitos e Instalación

### Requisitos Previos

*   [Rust](https://rustup.rs/) (Edición 2021, v1.75+)
*   Servicios de infraestructura corriendo en segundo plano: Apache Kafka (o Redpanda) y SurrealDB.

### Pasos

1.  **Clonar el repositorio:**
    ```bash
    git clone https://github.com/B-GUST/bgustserver.git
    cd bgustserver
    ```

2.  **Compilar el servidor orquestador:**
    ```bash
    cargo build --release
    ```

---

## 🛠️ Modos de Uso

### 1. Iniciar el Servidor y la UI Fullstack
Levanta el servidor HTTP API y el panel web interactivo en el puerto `8080` de forma predeterminada:
```bash
cargo run --release
```

### 2. Disparar un Pipeline Manualmente
Ejecuta la orquestación de un DAG específico desde el inicio:
```bash
cargo run --release -- --trigger-dag nlp_pipeline_v1
```

---

## 🐳 Dockerización

El proyecto está dockerizado para despliegues locales rápidos en contenedores limpios:

```bash
docker build -t bgust/bgustserver:latest .
```

---

## 📜 Licencia y Créditos

Este proyecto se distribuye bajo la licencia MIT. Consulta el archivo `CREDITS.md` en el repositorio para ver la atribución a los frameworks utilizados (Dioxus, Axum, Petgraph, SurrealDB, Kafka).
