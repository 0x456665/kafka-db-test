use dotenvy::dotenv;
use futures::StreamExt;
use rdkafka::{
    ClientConfig, Message,
    consumer::{Consumer, StreamConsumer},
};
use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use sqlx::PgPool;
use std::env;
use uuid::Uuid;

#[derive(Serialize, Deserialize, Debug)]
struct User {
    first_name: String,
    last_name: String,
}

#[derive(Debug, Clone, Deserialize, Serialize, FromRow)]
pub struct Author {
    pub id: Uuid,
    pub first_name: String,
    pub last_name: String,
}

#[tokio::main]
async fn main() {
    dotenv().ok();
    let database_url = env::var("DATABASE_URL").expect("no database url found");
    let db = PgPool::connect(&database_url)
        .await
        .expect("Error; failed to connect to db");
    println!("Hello, world!");
    let consumer: StreamConsumer = consumer_client()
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
                    let deserialised_payload =
                        serde_json::from_str::<User>(&payload.unwrap()).unwrap();
                    println!("converted to {:?}", deserialised_payload);
                    let insert_query = sqlx::query_as!(
                        Author,
                        r#"
                        INSERT INTO author (first_name, last_name)
                        VALUES ($1, $2) RETURNING *
                        "#,
                        deserialised_payload.first_name,
                        deserialised_payload.last_name
                    )
                    .fetch_one(&db)
                    .await
                    .expect("a return of some kind");
                    println!("inserted: {:?}", insert_query);
                }
            }
            Err(e) => eprintln!("Kafka error: {}", e),
        }
    }
}

fn consumer_client() -> ClientConfig {
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", "localhost:9092")
        .set("message.timeout.ms", "5000");
    config
}
