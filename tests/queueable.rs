use laravel::{
    Application,
    config::Env,
    queue::{Queueable, job},
};
use laravel_rust_kafka::{
    KafkaServiceProvider,
    handler::QueuedHandler,
    message::{ConsumedMessage, Headers},
    testing::KafkaFake,
};

#[derive(Queueable)]
struct SaveOrder {
    record: ConsumedMessage,
}

#[job(queue = "orders")]
impl SaveOrder {
    async fn handle(self) -> laravel::Result<()> {
        self.record.json::<serde_json::Value>()?;
        Ok(())
    }
}

impl QueuedHandler for SaveOrder {
    fn from_message(record: ConsumedMessage) -> Self {
        Self { record }
    }
}

#[tokio::test]
async fn queued_handler_uses_laravel_queue_dispatch() {
    let app = Application::configure()
        .replace_env(Env::default())
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider);
        })
        .create();
    let kafka = KafkaFake::install(&app).await;
    let record = ConsumedMessage::new("orders", 0, 0, None, Headers::new(), None, None)
        .with_body(serde_json::json!({"id": 42}));
    kafka.should_receive_messages([record]).unwrap();
    app.scope(async || {
        let queue = laravel::queue::fake();
        kafka
            .manager()
            .consumer(["orders"])
            .with_queued_handler::<SaveOrder>()
            .build()
            .unwrap()
            .consume()
            .await
            .unwrap();
        queue.assert_pushed_times::<SaveOrder>(1);
    })
    .await;
}
