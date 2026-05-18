# Debezium CDC Pipeline: PostgreSQL → Kafka → MySQL

A real-world **Change Data Capture (CDC)** pipeline that streams row-level changes from PostgreSQL into Kafka using Debezium, then consumes and sinks that data into MySQL using a Python Jupyter notebook.

---

## Pipeline Overview

```mermaid
flowchart LR
    subgraph Source["Source (PostgreSQL)"]
        PG[(PostgreSQL 15\nairbnb schema)]
        WAL[WAL\nWrite-Ahead Log]
        PG -->|wal_level=logical| WAL
    end

    subgraph Debezium["Debezium Kafka Connect"]
        SLOT[Replication Slot\ndebezium_slot]
        CONN[PostgreSQL\nSource Connector]
        WAL -->|pgoutput plugin| SLOT
        SLOT --> CONN
    end

    subgraph Kafka["Kafka Cluster (3 Brokers)"]
        ZK[Zookeeper]
        K1[kafka-1\n:29092]
        K2[kafka-2\n:29093]
        K3[kafka-3\n:29094]
        T1[postgres.airbnb.hosts]
        T2[postgres.airbnb.listings]
        T3[postgres.airbnb.bookings]
        ZK --> K1 & K2 & K3
        CONN --> T1 & T2 & T3
    end

    subgraph Consumer["Python Consumer (Jupyter)"]
        PY[kafka-consumer-sink.ipynb]
        T1 & T2 & T3 --> PY
    end

    subgraph Sink["Sink (MySQL)"]
        MY[(MySQL 8.0\nairbnb database)]
        PY -->|UPSERT| MY
    end
```

---

## Detailed Data Pipeline

```mermaid
flowchart TD
    subgraph PG_SOURCE["PostgreSQL 15 — Source"]
        direction TB
        H[(hosts)]
        L[(listings)]
        B[(bookings)]
        WAL["WAL\nwal_level = logical"]
        H & L & B -->|row changes written| WAL
    end

    subgraph DBZ["Debezium Kafka Connect :8083"]
        direction TB
        SLOT["Replication Slot\ndebezium_slot\n(pgoutput plugin)"]
        SNAP["Snapshot Mode: initial\n(full table read on first start)"]
        CDC["Streaming Mode\n(ongoing WAL tail)"]
        REG["Source Connector\npostgres-source-connector"]
        WAL -->|logical replication| SLOT
        SLOT --> SNAP
        SLOT --> CDC
        SNAP & CDC --> REG
    end

    subgraph KAFKA["Kafka Cluster — 3 Brokers + Zookeeper"]
        direction TB
        ZK[Zookeeper\n:2181]
        K1[kafka-1\n:29092]
        K2[kafka-2\n:29093]
        K3[kafka-3\n:29094]
        ZK -.->|coordinates| K1 & K2 & K3

        TH["Topic\npostgres.airbnb.hosts\n(RF=3)"]
        TL["Topic\npostgres.airbnb.listings\n(RF=3)"]
        TB2["Topic\npostgres.airbnb.bookings\n(RF=3)"]

        REG -->|produce| TH & TL & TB2
    end

    subgraph PY["Python Consumer — kafka-consumer-sink.ipynb"]
        direction TB
        C1["Cell 1: KafkaConsumer\ngroup_id = mysql-sink-group\nauto_offset_reset = earliest"]
        C2["Cell 2: Type converters\nepoch_days_to_date\nepoch_micros_to_datetime\ndecode_decimal (base64 NUMERIC)"]
        C3["Cell 3: Consumer loop\nExtracts payload.after\nSkips op = d (deletes)\nCalls upsert handler per topic"]
        TH & TL & TB2 -->|consume JSON| C1
        C1 --> C2 --> C3
    end

    subgraph MYSQL["MySQL 8.0 — Sink"]
        direction TB
        MH[(hosts)]
        ML[(listings)]
        MB[(bookings)]
        C3 -->|"INSERT ... ON DUPLICATE KEY UPDATE"| MH & ML & MB
    end
```

### What happens at each stage

| Stage | What happens |
|---|---|
| **PostgreSQL WAL** | Every INSERT/UPDATE/DELETE on `airbnb.*` tables is written to the Write-Ahead Log with `wal_level=logical` |
| **Debezium Snapshot** | On first connector registration, Debezium reads all existing rows and publishes them as `op=r` events |
| **Debezium Streaming** | After snapshot, Debezium tails the replication slot and publishes incremental changes as `op=c/u/d` |
| **Kafka Topics** | Three topics (one per table) store CDC events as JSON. Replication factor 3 = fault-tolerant across all brokers |
| **Python Consumer** | Subscribes to all 3 topics, decodes Debezium type encodings (epoch days, epoch microseconds, base64 NUMERIC), routes each message to the correct upsert function |
| **MySQL Sink** | Rows are inserted or updated via `INSERT ... ON DUPLICATE KEY UPDATE` — idempotent and safe to re-run |

---

## Architecture Decisions

| Decision | Choice | Reason |
|---|---|---|
| Kafka Connect image | `debezium/connect:2.4` | Has Debezium plugins pre-installed; Confluent's image does not |
| Message converter | `JsonConverter` | AvroConverter requires Schema Registry; Debezium image does not bundle it |
| Schema Registry | Disabled (commented out) | Not needed with JsonConverter |
| Kafka brokers | 3-broker cluster | Replication factor = 3 for production-like durability |
| Sink approach | Python consumer notebook | Confluent JDBC connector blocked in corporate network (SSL) |
| PostgreSQL WAL | `wal_level=logical` | Required for logical replication / CDC |
| MySQL auth | `mysql_native_password` | Avoids "public key retrieval not allowed" error with mysql-connector-python |

---

## Project Structure

```
debezium-kafka/
│
├── docker-compose.yaml               # Full infrastructure stack
│
├── source-connector/
│   └── source-connector-configuration.json   # Debezium PostgreSQL source connector config
│
├── sink-connector/
│   └── sink-connector-configuration.json     # (Reference only — not used; JDBC blocked by network)
│
├── source-table-seedings/
│   ├── hosts.csv                     # Seed data for hosts table
│   ├── listings.csv                  # Seed data for listings table
│   └── bookings.csv                  # Seed data for bookings table
│
├── postgres-configuration/
│   └── postgres-initial-setup.ipynb  # Creates airbnb schema + tables, loads CSV data
│
├── mysql-configuration/
│   └── mysql-initial-setup.ipynb     # Creates airbnb database + tables in MySQL
│
├── kafka-consumer/
│   └── kafka-consumer-sink.ipynb     # Python Kafka consumer → MySQL sink (main pipeline)
│
├── requirements.txt                  # Python dependencies
└── pyproject.toml                    # uv project config
```

---

## Infrastructure (docker-compose.yaml)

```mermaid
graph TD
    ZK[Zookeeper\nPort: 2181]
    K1[kafka-1\nPort: 29092]
    K2[kafka-2\nPort: 29093]
    K3[kafka-3\nPort: 29094]
    DBZ[Debezium Connect\nPort: 8083]
    UI[Kafka UI\nPort: 8080]
    PG[PostgreSQL 15\nPort: 5432]
    PGA[pgAdmin\nPort: 15432]
    MY[MySQL 8.0\nPort: 3306]

    ZK --> K1 & K2 & K3
    K1 & K2 & K3 --> DBZ
    K1 & K2 & K3 --> UI
    PG --> DBZ
```

| Service | Image | Port | Purpose |
|---|---|---|---|
| zookeeper | confluentinc/cp-zookeeper:7.4.0 | 2181 | Kafka cluster coordination |
| kafka-1 | confluentinc/cp-kafka:7.4.0 | 29092 | Kafka broker 1 |
| kafka-2 | confluentinc/cp-kafka:7.4.0 | 29093 | Kafka broker 2 |
| kafka-3 | confluentinc/cp-kafka:7.4.0 | 29094 | Kafka broker 3 |
| debezium | debezium/connect:2.4 | 8083 | Kafka Connect + Debezium plugins |
| kafka-ui | provectuslabs/kafka-ui:latest | 8080 | Web UI for Kafka topics/messages |
| postgres | postgres:15 | 5432 | Source database |
| pgadmin | dpage/pgadmin4:latest | 15432 | PostgreSQL web UI |
| mysql | mysql:8.0 | 3306 | Sink database |

---

## Debezium Source Connector Configuration

File: `source-connector/source-connector-configuration.json`

```json
{
  "name": "postgres-source-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",

    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "postgres",
    "database.password": "postgres",
    "database.dbname": "postgres",

    "topic.prefix": "postgres",
    "schema.include.list": "airbnb",
    "table.include.list": "airbnb.hosts,airbnb.listings,airbnb.bookings",

    "plugin.name": "pgoutput",
    "slot.name": "debezium_slot",
    "publication.name": "dbz_publication",

    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter.schemas.enable": "false",

    "snapshot.mode": "initial",
    "heartbeat.interval.ms": "5000"
  }
}
```

### Config Field Explanations

| Field | Value | Explanation |
|---|---|---|
| `connector.class` | `io.debezium.connector.postgresql.PostgresConnector` | Tells Kafka Connect to use the Debezium PostgreSQL connector plugin |
| `database.hostname` | `postgres` | Docker service name — resolves inside Docker network |
| `topic.prefix` | `postgres` | Prepended to topic names: `postgres.airbnb.hosts` |
| `schema.include.list` | `airbnb` | Only capture changes from the `airbnb` schema |
| `table.include.list` | `airbnb.hosts,airbnb.listings,airbnb.bookings` | Capture only these three tables |
| `plugin.name` | `pgoutput` | Built-in PostgreSQL logical decoding plugin (no extra install needed) |
| `slot.name` | `debezium_slot` | Name of the PostgreSQL replication slot created by Debezium |
| `publication.name` | `dbz_publication` | Name of the PostgreSQL publication (auto-created by Debezium) |
| `key.converter` / `value.converter` | `JsonConverter` | Serialize messages as plain JSON (no Schema Registry required) |
| `schemas.enable` | `false` | Omit schema envelope from JSON messages — produces clean `{after: {...}}` |
| `snapshot.mode` | `initial` | On first start, do a full table snapshot; then stream changes via WAL |
| `heartbeat.interval.ms` | `5000` | Send heartbeat events every 5s to keep the replication slot active |

### CDC Event Structure (from Kafka topic)

```json
{
  "before": null,
  "after": {
    "host_id": 1,
    "host_name": "Alice",
    "host_since": 17610,
    "is_superhost": true,
    "response_rate": 98,
    "created_at": 1715000000000000
  },
  "op": "r",
  "ts_ms": 1715000001234
}
```

| Field | Meaning |
|---|---|
| `before` | Row state before the change (`null` for inserts/reads) |
| `after` | Row state after the change (`null` for deletes) |
| `op` | Operation: `r`=read/snapshot, `c`=create, `u`=update, `d`=delete |
| `ts_ms` | Timestamp in milliseconds when the change was captured |

> **Debezium type encodings** — special handling required in the Python consumer:
> - `DATE` columns → encoded as **epoch days** integer (days since 1970-01-01)
> - `TIMESTAMP` columns → encoded as **epoch microseconds** integer
> - `NUMERIC/DECIMAL` columns → encoded as **base64 big-endian bytes** of the unscaled integer

---

## Setup & Run Instructions

### Prerequisites

- Docker Desktop installed and running
- Python 3.12+
- [uv](https://github.com/astral-sh/uv) (or pip)
- Thunder Client (VS Code extension) — for registering the Debezium connector

---

### Step 1: Start the Infrastructure

```bash
docker compose up -d
```

Wait ~60 seconds for all services to be healthy. Verify with:

```bash
docker compose ps
```

Check Debezium is ready:

```bash
curl http://localhost:8083/connectors
```

Expected: `[]` (empty list — no connectors yet)

---

### Step 2: Install Python Dependencies

```bash
# Using uv (recommended)
uv sync

# Or using pip
pip install -r requirements.txt
```

---

### Step 3: Set Up PostgreSQL (Source)

Open and run all cells in **`postgres-configuration/postgres-initial-setup.ipynb`**:

- Creates `airbnb` schema with `hosts`, `listings`, `bookings` tables
- Loads seed data from `source-table-seedings/*.csv`

Connection details:
- Host: `localhost:5432`
- User: `postgres` | Password: `postgres`
- Database: `postgres`

> pgAdmin is available at [http://localhost:15432](http://localhost:15432)  
> Login: `admin@local.dev` / `admin`  
> Use hostname `postgres` (not `localhost`) when adding a server in pgAdmin.

---

### Step 4: Register the Debezium Source Connector

Use **Thunder Client** (VS Code extension) to POST the connector config:

- **Method:** `POST`
- **URL:** `http://localhost:8083/connectors`
- **Header:** `Content-Type: application/json`
- **Body:** contents of `source-connector/source-connector-configuration.json`

Or via terminal:

```bash
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @source-connector/source-connector-configuration.json
```

Verify the connector is running:

```bash
curl http://localhost:8083/connectors/postgres-source-connector/status
```

Expected: `"state": "RUNNING"`

After this step, Debezium begins a **snapshot** of all three tables and publishes events to Kafka. Verify topics at [http://localhost:8080](http://localhost:8080) (Kafka UI).

---

### Step 5: Set Up MySQL (Sink)

Open and run all cells in **`mysql-configuration/mysql-initial-setup.ipynb`**:

- Creates `airbnb` database
- Creates `hosts`, `listings`, `bookings` tables (matching PostgreSQL schema)

Connection details:
- Host: `localhost:3306`
- User: `root` | Password: `root`
- Database: `airbnb`

---

### Step 6: Run the Python Consumer (Kafka → MySQL)

Open **`kafka-consumer/kafka-consumer-sink.ipynb`** and run cells in order:

| Cell | Purpose |
|---|---|
| Cell 1 | Create Kafka consumer + MySQL connection |
| Cell 2 | Define type converters (`epoch_days_to_date`, `epoch_micros_to_datetime`, `decode_decimal`) and upsert handlers |
| Cell 3 | Start consumer loop — streams CDC events into MySQL (interrupt kernel to stop) |
| Cell 4 | Close all connections |

The consumer performs `INSERT ... ON DUPLICATE KEY UPDATE` for all three tables.

---

### Step 7: Verify End-to-End

Check MySQL for data:

```sql
USE airbnb;
SELECT COUNT(*) FROM hosts;
SELECT COUNT(*) FROM listings;
SELECT COUNT(*) FROM bookings;
```

Or watch live in Kafka UI: [http://localhost:8080](http://localhost:8080)

---

## Monitoring & Useful Commands

```bash
# Check all connector statuses
curl http://localhost:8083/connectors?expand=status

# Pause connector (to safely peek at WAL slot)
curl -X PUT http://localhost:8083/connectors/postgres-source-connector/pause

# Resume connector
curl -X PUT http://localhost:8083/connectors/postgres-source-connector/resume

# Check replication slot in PostgreSQL
# Run in psql / pgAdmin:
# SELECT slot_name, active, confirmed_flush_lsn FROM pg_replication_slots;

# Consume Kafka topic from terminal
docker exec -it debezium-kafka-kafka-1-1 kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic postgres.airbnb.bookings \
  --from-beginning \
  --max-messages 5

# Stop all services
docker compose down

# Stop and remove all volumes (full reset)
docker compose down -v
```

---

## Teardown

```bash
# Stop containers, keep volumes (data persists on restart)
docker compose down

# Full reset — removes all data volumes
docker compose down -v
```
