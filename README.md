# bgustserver 🏛️

**El orquestador central y panel de control del ecosistema BGUST-NLP.**

`bgustserver` gestiona el ciclo de vida de los datos, desde la orquestación de tareas en grafos (DAG) hasta la visualización en tiempo real con Dioxus.

## 🚀 Características

- **Orquestador DAG:** Basado en Petgraph para gestión de dependencias.
- **UI en Tiempo Real:** Interfaz construida con Dioxus (Fullstack).
- **API Gateway:** Endpoints REST/gRPC para comunicación externa.
- **Tolerancia a Fallos:** Sincronización de estado con SurrealDB.
