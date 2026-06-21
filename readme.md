# Secure File Transfer over Kafka 🔐🚀

A multi-service system that transfers large files over Apache Kafka by
splitting them into chunks, **encrypting each chunk** with a dedicated
microservice, and reassembling them on the consumer side. Everything is
containerized and wired together over a shared Docker network.

## 🧩 Components

| Service | Tech | Port | Description |
|---|---|---|---|
| [`encryption-service`](encryption-service/) | Python · Flask | 5000 | Encrypts/decrypts file chunks using AES-256 (CBC) + RSA-2048 (OAEP) |
| [`kafka-file-transfer`](kafka-file-transfer/) | Java 17 · Spring Boot 3.2.5 | 8081 | Chunks files, sends them through Kafka, buffers in Redis, reassembles |
| [`network`](network/) | Docker | – | Defines the shared `app-network` bridge all services join |

> The Kafka service has its own detailed [README](kafka-file-transfer/README.md).

## 🏗️ Architecture

```
                 ┌──────────────────────┐
   upload file   │  kafka-file-transfer │
  ────────────►  │   (Spring Boot)      │
                 │                      │
                 │  1. split into       │
                 │     chunks           │
                 │  2. encrypt each ────┼──► encryption-service  (AES-256 + RSA-2048)
                 │     chunk            │ ◄──┘ encrypted chunk + AES key + IV
                 │  3. produce to ──────┼──► Kafka topic: darshit-file-transfer
                 │     Kafka            │
                 │                      │
                 │  4. consume chunks ◄─┼──── Kafka
                 │  5. buffer in   ─────┼──► Redis  (hash per fileId, with TTL)
                 │     Redis            │
                 │  6. decrypt &  ◄─────┼──► encryption-service
                 │     reassemble       │
                 └──────────┬───────────┘
                            │
                            ▼
                    reassembled file
```

**Flow**
1. A file is uploaded to the Spring Boot app and split into configurable chunks (default 512 KB).
2. Each chunk is sent to `encryption-service`, which returns the encrypted chunk, an RSA-encrypted AES key, and the IV.
3. Chunks are produced to the `darshit-file-transfer` Kafka topic with metadata in record headers (fileId, chunkIndex, totalChunks, fileName, encrypted AES key, IV).
4. The consumer buffers chunks in a per-file Redis hash (with a TTL for abandoned transfers).
5. Once all chunks arrive, they are decrypted and reassembled in order, then written to the output directory.

## 🛠️ Tech Stack
- **Java 17**, Spring Boot 3.2.5, Spring Kafka, Spring Data Redis, Lombok, springdoc OpenAPI
- **Python 3.11**, Flask, `cryptography`, Gunicorn
- **Apache Kafka** + Zookeeper (Confluent 7.5.0)
- **Redis** 7 (chunk buffer)
- **Docker** & Docker Compose

## 🚀 Getting Started

### Prerequisites
- Docker Desktop installed and running
- Git

### Generate RSA keys (one-time)
The encryption service expects an RSA key pair on disk. Generate one before
the first run:

```bash
cd encryption-service
python keys/key_generator.py   # writes apikeys/private_key.pem and public_key.pem
```

This creates an `apikeys/` directory next to `app.py`, which is exactly where
the service loads the key pair from at startup.

### Run everything (Windows)
A helper script brings up the network and all services in order:

```bat
runner.bat
```

It will:
1. Create the shared `app-network`
2. Build and start `encryption-service`
3. Build and start `kafka-file-transfer` (along with Kafka, Zookeeper, and Redis)
4. List the running containers

### Run everything (manual / cross-platform)
```bash
# 1. Create the shared network
docker compose -f network/docker-compose.yml up -d

# 2. Start the encryption service
APP_ENV=prod docker compose -f encryption-service/docker-compose.yml up -d --build

# 3. Start Kafka + Redis + the transfer app
docker compose -f kafka-file-transfer/docker-compose.yml up -d --build
```

## 🧪 Usage

Once everything is up, open the Swagger UI for the transfer service:

```
http://localhost:8081/swagger-ui/index.html
```

Use `POST /api/messages/transfer` to upload a file and watch it get chunked,
encrypted, transferred, and reassembled.

Check the encryption service health:

```
GET http://localhost:5000/health
```

## 🔌 Ports

| Service | Host Port |
|---|---|
| kafka-file-transfer (app) | 8081 |
| encryption-service | 5000 |
| Kafka broker | 9092 |
| Zookeeper | 2181 |
| Redis | 6379 |

## 📂 Repository Layout

```
.
├── encryption-service/    # Flask AES/RSA encryption microservice
├── kafka-file-transfer/   # Spring Boot chunking + Kafka producer/consumer
├── network/               # Shared Docker network definition
├── runner.bat             # One-command startup for all services (Windows)
└── readme.md
```

## 👨‍💻 Author
Darshit
