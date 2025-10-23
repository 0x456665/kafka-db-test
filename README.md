# Kafka Event-Driven Architecture Test

> A playground for watching Kafka, PostgreSQL, and Axum hold hands and exchange messages. Spoiler: they get along surprisingly well.

## What Is This?

This is a test project exploring event-driven architecture using Kafka as the message broker. The setup includes:

- **axum-api**: A REST API that produces messages to Kafka (the talker)
- **consumer**: A Kafka consumer that listens and writes to PostgreSQL (the listener)
- **PostgreSQL**: The database that stores everything (the keeper)
- **Kafka**: The message broker making it all work (the middleman)

Essentially, you POST data to the API, it flings it into Kafka, the consumer catches it, and PostgreSQL stores it. Event-driven architecture in a nutshell.

## Project Structure

```
kafka-test/
├── axum-api/          # REST API (Producer)
│   └── src/main.rs    # Sends messages to Kafka
├── consumer/          # Kafka Consumer
│   └── src/main.rs    # Reads from Kafka, writes to DB
├── src/               # Main crate with migrations & models
│   ├── migrations/    # SQLx database migrations
│   │   ├── 20250925221201_inital.up.sql
│   │   └── 20250925221201_inital.down.sql
│   └── models/        # Data models (author.rs, book.rs)
└── README.md          # You are here
```

Note: The `book` model exists but isn't used in this test. We're keeping it simple with just authors for now.

## Prerequisites

- Rust (obviously)
- Docker or Podman
- SQLx CLI for migrations
- A sense of adventure

## Getting Started

### 1. Start Infrastructure

**Using Docker:**

```bash
# Start Kafka
docker run -d \
  --name kafka \
  -p 9092:9092 \
  apache/kafka:latest

# Start PostgreSQL
docker run -d \
  --name postgres \
  -e POSTGRES_PASSWORD=password \
  -e POSTGRES_DB=kafka_test \
  -p 5432:5432 \
  postgres:latest
```

**Using Podman:**

```bash
# Start Kafka
podman run -d \
  --name kafka \
  -p 9092:9092 \
  apache/kafka:latest

# Start PostgreSQL
podman run -d \
  --name postgres \
  -e POSTGRES_PASSWORD=password \
  -e POSTGRES_DB=kafka_test \
  -p 5432:5432 \
  postgres:latest
```

This gives you:
- Kafka on `localhost:9092`
- PostgreSQL on `localhost:5432`

### 2. Set Up Environment

Create a `.env` file in the project root:
```env
DATABASE_URL=postgresql://postgres:password@localhost:5432/kafka_test
```

### 3. Run Database Migrations

```bash
# Install sqlx-cli if you haven't
cargo install sqlx-cli

# Run migrations
sqlx migrate run
```

This creates the `author` table with columns: `id`, `first_name`, `last_name` and books but let's forget that.

### 4. Start the Consumer

```bash
cd consumer
cargo run
```

You should see:
```
Hello, world!
```

Very reassuring. The consumer is now listening to the `insert-author` topic.

### 5. Start the API

In a new terminal:
```bash
cd axum-api
cargo run
```

The API will start on `http://0.0.0.0:3000`

### 6. Send a Test Request

**Using curl:**
```bash
curl -X POST http://localhost:3000/test-kafka \
  -H "Content-Type: application/json" \
  -d '{
    "first_name": "efemena",
    "last_name": "Kafka"
  }'
```

**Using Hoppscotch/Postman:**
```
POST http://localhost:3000/test-kafka
Content-Type: application/json

{
  "first_name": "efemena",
  "last_name": "Kafka"
}
```

### 7. Watch the Magic

**In the API logs:**
```
INFO Starting the route handler
INFO done connecting to kafka and creating producer
INFO serialising the the user
INFO Finishing in the route handler
```

**In the consumer logs:**
```
StreamConsumer received: "{\"first_name\":\"efemena\",\"last_name\":\"Kafka\"}"
converted to User { first_name: "efemena", last_name: "Kafka" }
inserted: Author { id: <some-uuid>, first_name: "efemena", last_name: "Kafka" }
```

**In the database:**
```sql
SELECT * FROM author;
-- efemena Kafka is now immortalized in your database
```

## How It Works

1. **Client** sends POST request to `/test-kafka`
2. **Axum API** receives request, serializes to JSON
3. **API** produces message to Kafka topic `insert-author`
4. **Kafka** stores the message (briefly, it's not sentimental)
5. **Consumer** reads message from Kafka
6. **Consumer** deserializes JSON and inserts into PostgreSQL
7. **PostgreSQL** stores the author (forever, unlike Kafka, unless you run the truncate or delete but you get the point)

```
Client → API → Kafka → Consumer → Database
         (Producer)    (Listener)
```

## Components Explained

### axum-api (Producer)

- Exposes REST endpoint `/test-kafka`
- Validates incoming JSON
- Produces messages to Kafka topic
- Has CORS enabled (because browsers are needy)
- Includes tracing for debugging

### consumer (Consumer)

- Subscribes to `insert-author` topic
- Consumes messages in a loop
- Deserializes JSON payloads
- Uses SQLx query macros for type-safe database inserts
- Inserts data into the `author` table
- Never stops (until you kill it)

### Kafka

- Message broker sitting in the middle
- Topic: `insert-author`
- Runs in KRaft mode (no Zookeeper, we're modern here, not like I know what Zookeeper is but let's pretend)
- Ephemeral storage (restart = data gone)

### PostgreSQL

- Stores the actual data
- Uses SQLx migrations for schema management
- Schema: `author` table with `id` (UUID), `first_name`, `last_name`
- Persistent storage (unlike your Kafka messages)
- The `book` model exists in the codebase but isn't actually used (yet)

## Useful Commands

### Check Running Containers

**Docker:**
```bash
docker ps
```

**Podman:**
```bash
podman ps
```

### View Kafka Topics

**Docker:**
```bash
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092
```

**Podman:**
```bash
podman exec -it kafka kafka-topics --list --bootstrap-server localhost:9092
```

### Consume Messages Manually

**Docker:**
```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic insert-author \
  --from-beginning
```

**Podman:**
```bash
podman exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic insert-author \
  --from-beginning
```

### Check Database

**Docker:**
```bash
# Connect to PostgreSQL
docker exec -it postgres psql -U postgres -d kafka_test

# Query authors
SELECT * FROM author;
```

**Podman:**
```bash
# Connect to PostgreSQL
podman exec -it postgres psql -U postgres -d kafka_test

# Query authors
SELECT * FROM author;
```

### Stop Everything

**Docker:**
```bash
docker stop kafka postgres
docker rm kafka postgres
```

**Podman:**
```bash
podman stop kafka postgres
podman rm kafka postgres
```

### View Container Logs

**Docker:**
```bash
docker logs kafka
docker logs postgres
```

**Podman:**
```bash
podman logs kafka
podman logs postgres
```

## Configuration

### Kafka Settings

Both producer and consumer use:
```rust
bootstrap.servers = "localhost:9092"
message.timeout.ms = "5000"
```

### Consumer Group

The consumer uses `group.id = "insert-group"` and starts from earliest offset.

### CORS

The API has permissive CORS enabled for development. Don't do this in production unless you enjoy chaos.

## Troubleshooting

### "failed to connect" Error

- Make sure Kafka is running: `docker ps` or `podman ps`
- Check Kafka logs: `docker logs kafka`
- Verify port 9092 is accessible

### Consumer Not Receiving Messages

- Check the topic exists
- Verify the consumer is subscribed correctly
- Look for errors in consumer logs
- Try consuming manually (see commands above)

### Database Connection Error

- Make sure PostgreSQL is running
- Check your `DATABASE_URL` in `.env`
- Verify migrations ran successfully

### API Returns 500

- Check API logs for stack traces
- Verify Kafka is reachable
- Test Kafka connection manually

## What's Next?

This is a test project, so probably nothing. But if you wanted to extend it:

- Add authentication
- Implement dead letter queues (did a poor job when I tried this)
- Add message schemas with Avro (never used this btw)
- Set up multiple consumers (basically cp mydir all over the place and run)
- Add monitoring with Prometheus (never used this too)
- Implement idempotency keys
- Add retry logic
- Write actual tests (ironic for a "test" project)

## Why Did You Build This?

To understand how Kafka, tracing, and databases interact in an event-driven architecture. Also because distributed systems are fun when they work and character-building when they don't. Plus I just wanted to test kafka out, something big is comming :).

## License

Do whatever you want with it. If it breaks, that's on you. Ps, It will definitely break.

## Contributing

This is a personal test project, but if you spot something wrong, feel free to point it out. Or fork it and make it better. Or worse. I'm not your supervisor.

---

**Disclaimer**: This is not production-ready code. It's barely test-ready code. Use at your own risk, learn what you can, and remember: in production, always handle your errors properly and don't use `.unwrap()` like it's going out of style.