use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::config::ClientConfig;
use std::time::Duration;

#[derive(Clone)]
/// Productor Kafka/Redpanda para despachar tareas asíncronas por topic.
pub struct Producer {
    producer: FutureProducer,
}

impl Producer {
/// Crea el productor conectado a los brokers indicados.
    pub fn new(brokers: &str) -> Self {
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("message.timeout.ms", "5000")
            .create()
            .expect("Producer creation error");
        Self { producer }
    }

/// Publica el payload indicado en el topic dado (timeout de entrega 5 s).
    pub async fn send_task(&self, topic: &str, payload: &str) -> anyhow::Result<()> {
        self.producer
            .send(
                FutureRecord::to(topic)
                    .payload(payload)
                    .key("task"),
                Duration::from_secs(0),
            )
            .await
            .map(|_| ())
            .map_err(|(err, _msg)| {
                anyhow::anyhow!("Failed to enqueue task on topic '{}': {}", topic, err)
            })
    }
}
