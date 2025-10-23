use dotenvy::dotenv;
use futures::StreamExt;
use kafka_test::models::{Author, Book};
use rdkafka::{
    ClientConfig, Message,
    consumer::{BaseConsumer, Consumer, StreamConsumer},
    producer::{FutureProducer, FutureRecord},
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::PgPool;
use std::env;
use std::time::Duration;

#[derive(Serialize, Deserialize, Debug)]
struct User {
    first_name: String,
    last_name: String,
}

#[tokio::main]
async fn main() {
    dotenv().ok();
    // let database_url = env::var("DATABASE_URL").expect("no database url found");
    // let db = PgPool::connect(&database_url)
    //     .await
    //     .expect("Error; failed to connect to db");
    // println!("Hello, world!");

    let user = User {
        first_name: "Efemena".to_owned(),
        last_name: "Esegbue".to_owned(),
    };

    let producer: FutureProducer = producer_client().create().unwrap();
    let payload = json!(user).to_string();

    println!("publishing to kafka");
    for i in 11..20 {
        let _ = producer
            .send(
                FutureRecord::to("insert-author")
                    .key(&format!("user-{i}")[..])
                    .payload(&payload),
                Duration::from_secs(1),
            )
            .await
            .unwrap();
    }
    println!("published to kafka");

    let consumer: StreamConsumer = producer_client()
        .set("group.id", "insert-group")
        .set("auto.offset.reset", "earliest")
        .create()
        .unwrap();

    consumer.subscribe(&["insert-author"]).unwrap();

    let mut stream = consumer.stream();
    while let Some(message) = stream.next().await {
        match message {
            Ok(msg) => {
                if let Some(payload) = msg.payload_view::<str>() {
                    println!("StreamConsumer received: {:?}", payload.unwrap());
                    println!(
                        "converted to {:?}",
                        serde_json::from_str::<User>(&payload.unwrap()).unwrap()
                    )
                }
            }
            Err(e) => eprintln!("Kafka error: {}", e),
        }
    }
    // let insert_query = sqlx::query_as!(
    //     Author,
    //     r#"
    //     INSERT INTO author (first_name, last_name)
    //     VALUES ($1, $2) RETURNING *
    //     "#,
    //     "efemena",
    //     "esegbue"
    // )
    // .fetch_one(&db)
    // .await
    // .expect("a return of some kind");

    // println!("{:?}", insert_query);
}

fn producer_client() -> ClientConfig {
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", "localhost:9092")
        .set("message.timeout.ms", "5000");
    config
}
