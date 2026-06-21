# Kafka File Transfer POC 🚀

A Proof of Concept demonstrating large file transfer over Apache Kafka 
using a chunking mechanism, with each chunk encrypted via a separate 
encryption microservice. Built with Spring Boot and containerized with Docker.

> This service is part of a larger system. See the
> [root README](../readme.md) for the full architecture and how it wires
> up with the `encryption-service`.

## 📌 Features
- Split large files into configurable chunks and send over Kafka
- Encrypt each chunk before sending and decrypt on reassembly, via a
  dedicated [`encryption-service`](../encryption-service/) (AES-256 + RSA-2048)
- Reassemble chunks on consumer side in correct order
- Supports any file type (PDF, images, documents)
- Redis-backed chunk buffer (persistent across restarts, scales across instances)
- Fully containerized with Docker and Docker Compose
- Cross-platform file path handling

## 🛠️ Tech Stack
- Java 17
- Spring Boot 3.2.5
- Apache Kafka
- Zookeeper
- Redis (chunk buffer / cache)
- encryption-service (external Flask service for AES-256 + RSA-2048)
- Docker & Docker Compose
- Maven

## 📁 Project Structure
kafka-demo/
├── src/
│   └── main/java/com/darshit/kafka/
│       ├── producer/        # File chunk producer
│       ├── consumer/        # File chunk consumer
│       └── config/          # Kafka configuration
├── test-files/              # Sample files for testing
├── Dockerfile               # Multi-stage Docker build
├── docker-compose.yml       # Zookeeper + Kafka + Redis + App
└── README.md

## ⚙️ How It Works
1. Producer reads file and splits into configurable chunks (default 512KB)
2. Each chunk is sent to the `encryption-service` (`POST /encrypt`), which
   returns the encrypted chunk, an RSA-encrypted AES key, and the IV
3. The encrypted chunk is sent to the Kafka topic with metadata headers
   (fileId, chunkIndex, totalChunks, fileName, encrypted AES key, IV)
4. Consumer receives chunks and stores them in a Redis Hash per file
   (key `file:{fileId}:chunks`, field = chunk index, value = chunk bytes)
5. Once the hash size equals totalChunks, each chunk is decrypted via the
   `encryption-service` (`POST /decrypt`) and the file is reassembled in
   correct order by reading fields 0..N back from Redis
6. Reassembled file saved to output directory, then the Redis key is deleted
   (a TTL also auto-expires abandoned transfers)

## 🚀 Getting Started

### Prerequisites
- Docker Desktop installed and running
- Git

### Run with Docker
# Clone the repo
git clone https://github.com/darshit-patel-01/kafka-demo.git
cd kafka-demo

# Start everything (Zookeeper + Kafka + App)
docker-compose up --build

### Run Locally
# Make sure Kafka is running on localhost:9092
# Make sure Redis is running on localhost:6379 (see below)
# Make sure encryption-service is running and reachable
#   (set encryption.service.url, e.g. http://localhost:5000)
mvn spring-boot:run

### Redis for Local Development (Memurai on Windows)
Redis has no official Windows build, so on Windows use **Memurai**, a
Redis-compatible server that installs as a Windows service.

1. Download the free **Developer Edition** from https://www.memurai.com/get-started
   (or install via `winget install Memurai.MemuraiDeveloper`)
2. Run the `.msi` and accept the default to run Memurai as a Windows service
   — it listens on `localhost:6379` and starts automatically with Windows.
3. Verify it is running:
   Get-Service Memurai          # Status should be Running
   memurai-cli ping             # should reply PONG

The app's `spring.data.redis.host` defaults to `localhost`, so `mvn spring-boot:run`
connects to Memurai with no extra config. (Inside Docker, Compose overrides the host
to the `redis` service — see Docker Services below.)

> Alternative: if you prefer Docker for Redis locally, run
> `docker run -d --name redis -p 6379:6379 redis:7-alpine`

## 📋 Configuration
| Property | Default | Description |
|---|---|---|
| KAFKA_BOOTSTRAP_SERVERS | localhost:9092 | Kafka broker address |
| SPRING_DATA_REDIS_HOST | localhost | Redis host (set to `redis` in Docker) |
| spring.data.redis.port | 6379 | Redis port |
| application.kafka.file.chunk-ttl | 1h | TTL for buffered chunks in Redis |
| application.kafka.max.chunk.size | 512 | Chunk size in KB |
| application.kafka.file.output.dir | /kafka-demo/output/ | Output directory |
| encryption.service.url | http://encryption-service:5000 | Base URL of the encryption microservice |

## 🧪 Testing
Once running, open Swagger UI:
http://localhost:8081/swagger-ui/index.html

Use the file transfer API to send a file and watch
it being chunked, transferred, and reassembled.

## 📊 Kafka Topics
| Topic | Description |
|---|---|
| darshit-file-transfer | File chunks transfer topic |
| darshit-test-topic | General message testing topic |

## 🐳 Docker Services
| Service | Port | Description |
|---|---|---|
| kafka-demo | 8081 | Spring Boot application |
| kafka | 9092 | Kafka broker |
| zookeeper | 2181 | Zookeeper for Kafka metadata |
| redis | 6379 | Redis chunk buffer / cache |
| encryption-service | 5000 | Chunk encryption/decryption (runs from its own compose file) |

## 🆕 What's New in This Update (Redis Integration)
This update replaced the in-memory `ConcurrentHashMap`/`TreeMap` chunk buffer
with Redis, so partial transfers survive restarts and can scale across instances.

- Added `spring-boot-starter-data-redis` dependency
- Added a `RedisTemplate<String, byte[]>` bean with `StringRedisSerializer` for
  keys/fields and a raw `byteArray()` serializer for values (byte-perfect chunks)
- Rewrote `FileAggregatorService` to buffer chunks in a Redis Hash per file,
  with a configurable TTL (`application.kafka.file.chunk-ttl`)
- Added a `redis` service to `docker-compose.yml` and wired the app via
  `SPRING_DATA_REDIS_HOST=redis`
- Fixed chunk cleanup: use `redisTemplate.delete(key)` (`DEL`) to drop the whole
  hash, not `hash.delete(key)` (`HDEL` with no fields, which threw an error)
- Fixed binary corruption: added `Base64.decodeToBytes()` to avoid the lossy
  `byte[] -> String -> byte[]` round-trip that mangled non-text files

## 📝 Key Learnings
- Kafka message size limits and chunking strategy
- Docker multi-stage builds for smaller images
- Docker Compose for multi-container orchestration
- Container networking (service name vs localhost)
- Environment variable based configuration
- Redis Hash as a per-file chunk buffer (HSET/HLEN/DEL) with TTL cleanup
- Correct Redis serializer choice to keep binary data byte-perfect

## 🔮 Future Improvements
- Implement exactly-once delivery semantics
- Add progress tracking API
- Deploy to Kubernetes

## 👨‍💻 Author
Darshit