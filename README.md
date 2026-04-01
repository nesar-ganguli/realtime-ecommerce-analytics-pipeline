# Real-Time Ecommerce Analytics Pipeline

A real-time ecommerce analytics pipeline built with **Python**, **Apache Kafka**, **Spark Structured Streaming**, **PostgreSQL**, and **Streamlit**.

This pipeline simulates ecommerce user activity, streams events into Kafka, processes them with Spark Structured Streaming, stores rolling aggregates in PostgreSQL using upsert logic, and displays live analytics in a Streamlit dashboard.

---

## Table of Contents

- [Pipeline Overview](#pipeline-overview)
- [Why This Pipeline Is Useful](#why-this-pipeline-is-useful)
- [Key Features](#key-features)
- [Tech Stack](#tech-stack)
- [Event Schema](#event-schema)
- [PostgreSQL Tables](#postgresql-tables)
- [Repository Structure](#repository-structure)
- [Setup and Run Commands](#setup-and-run-commands)
  - [macOS Setup](#macos-setup)
  - [Windows Setup](#windows-setup)
- [How to Run the Full Pipeline](#how-to-run-the-full-pipeline)
- [Troubleshooting](#troubleshooting)
- [Future Enhancements](#future-enhancements)

---

## Pipeline Overview

### Events Captured

| Event Type       | Description                    |
|------------------|--------------------------------|
| `page_view`      | User views a product page      |
| `add_to_cart`    | User adds item to cart         |
| `checkout_start` | User begins the checkout flow  |
| `purchase`       | User completes a purchase      |

### Pipeline Flow

```
Python Producer → Kafka → Spark Structured Streaming → PostgreSQL → Streamlit Dashboard
```

### What the Pipeline Does

- Simulates live ecommerce user behavior
- Sends events into Kafka in real time
- Uses Spark Structured Streaming to consume and process Kafka events
- Computes sliding window analytics using a **1-minute window** with a **30-second slide**
- Stores overall event metrics in PostgreSQL
- Stores product-level metrics in PostgreSQL
- Uses `ON CONFLICT DO UPDATE` upsert logic so the latest aggregate replaces older values
- Displays live metrics and product insights in a Streamlit dashboard

---

## Why This Pipeline Is Useful

This pipeline transforms raw user activity into decision-ready analytics and helps answer questions like:

- How many page views, add-to-cart actions, checkouts, and purchases are occurring in the latest rolling window?
- Which products are getting the most attention?
- Which products are driving purchases and revenue?
- Which categories are performing best?
- Which products are generating interest but failing to convert?

It also demonstrates a complete data engineering workflow including event generation, Kafka ingestion, schema-based stream parsing, sliding window processing, PostgreSQL persistence, upsert logic, and dashboard serving.

---

## Key Features

- Real-time ecommerce event simulation
- Kafka-based event ingestion
- Spark Structured Streaming for windowed analytics
- PostgreSQL storage with upsert-based writes using `ON CONFLICT DO UPDATE`
- Streamlit dashboard for live visualization
- Product-level analytics including:
  - Top viewed products
  - Top purchased products
  - Revenue by product
  - Category performance
  - Average selling price
  - High-interest but low-purchase-conversion products

---

## Tech Stack

| Layer              | Technology                        |
|--------------------|-----------------------------------|
| Event Simulation   | Python                            |
| Message Broker     | Apache Kafka                      |
| Stream Processing  | Spark Structured Streaming        |
| Database           | PostgreSQL                        |
| Dashboard          | Streamlit + Plotly                |
| Python Libraries   | PySpark, kafka-python, psycopg    |

---

## Event Schema

Each event contains the following fields:

| Field          | Description                    |
|----------------|--------------------------------|
| `event_type`   | Type of user action            |
| `user_id`      | Unique identifier for the user |
| `product_id`   | Unique identifier for the product |
| `product_name` | Display name of the product    |
| `category`     | Product category               |
| `price`        | Product price                  |
| `timestamp`    | Time the event occurred        |

---

## PostgreSQL Tables

### `event_counts`

Stores overall event metrics by window and event type.

| Column        | Type        | Notes           |
|---------------|-------------|-----------------|
| `window_start`| TIMESTAMPTZ | Primary key     |
| `window_end`  | TIMESTAMPTZ | Primary key     |
| `event_type`  | TEXT        | Primary key     |
| `event_count` | BIGINT      |                 |

### `product_event_metrics`

Stores product-level analytics by window, product, and event type.

| Column          | Type             | Notes       |
|-----------------|------------------|-------------|
| `window_start`  | TIMESTAMPTZ      | Primary key |
| `window_end`    | TIMESTAMPTZ      | Primary key |
| `product_id`    | TEXT             | Primary key |
| `product_name`  | TEXT             |             |
| `category`      | TEXT             |             |
| `event_type`    | TEXT             | Primary key |
| `event_count`   | BIGINT           |             |
| `total_revenue` | DOUBLE PRECISION |             |
| `avg_price`     | DOUBLE PRECISION |             |

---

## Repository Structure

```
.
├── producer/
│   └── ecommerce_producer.py
├── spark/
│   └── stream_consumer.py
├── dashboard/
│   └── app.py
├── requirements.txt
├── README.md
└── .gitignore
```

---

## Setup and Run Commands

### Prerequisites

| Tool        | Version  |
|-------------|----------|
| Python      | 3.10+    |
| Java        | 17       |
| PostgreSQL  | Latest   |
| Apache Kafka| Latest   |
| Git         | Latest   |

---

### macOS Setup

#### 1. Install dependencies

```bash
brew install python
brew install openjdk@17
brew install postgresql@17
```

#### 2. Set Java 17

```bash
export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
export PATH="$JAVA_HOME/bin:$PATH"
java -version
```

#### 3. Start PostgreSQL and create the database

```bash
brew services start postgresql@17
createdb ecommerce
```

#### 4. Create virtual environment and install Python packages

Run from the project root:

```bash
python3 -m venv venv
source venv/bin/activate
pip install kafka-python pyspark streamlit pandas plotly 'psycopg[binary]'
```

#### 5. Start Kafka

Navigate to your Kafka folder and start the broker:

```bash
cd /path/to/kafka-4.2.0-src
bin/kafka-server-start.sh config/server.properties
```

> **First time only** — if Kafka needs KRaft formatting:

```bash
KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"
bin/kafka-storage.sh format --standalone -t "$KAFKA_CLUSTER_ID" -c config/server.properties
bin/kafka-server-start.sh config/server.properties
```

#### 6. Create the Kafka topic

Open a new terminal:

```bash
cd /path/to/kafka-4.2.0-src
bin/kafka-topics.sh --create --topic user-events \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1
```

#### 7. Create PostgreSQL tables

```bash
psql -d ecommerce
```

Run the following SQL:

```sql
CREATE TABLE IF NOT EXISTS event_counts (
    window_start TIMESTAMPTZ NOT NULL,
    window_end   TIMESTAMPTZ NOT NULL,
    event_type   TEXT        NOT NULL,
    event_count  BIGINT      NOT NULL,
    PRIMARY KEY (window_start, window_end, event_type)
);

CREATE TABLE IF NOT EXISTS product_event_metrics (
    window_start   TIMESTAMPTZ       NOT NULL,
    window_end     TIMESTAMPTZ       NOT NULL,
    product_id     TEXT              NOT NULL,
    product_name   TEXT              NOT NULL,
    category       TEXT              NOT NULL,
    event_type     TEXT              NOT NULL,
    event_count    BIGINT            NOT NULL,
    total_revenue  DOUBLE PRECISION  NOT NULL,
    avg_price      DOUBLE PRECISION  NOT NULL,
    PRIMARY KEY (window_start, window_end, product_id, event_type)
);
```

Exit psql:

```bash
\q
```

#### 8. Start the producer

```bash
source venv/bin/activate
python producer/ecommerce_producer.py
```

#### 9. Start the Spark consumer

```bash
source venv/bin/activate
export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
export PATH="$JAVA_HOME/bin:$PATH"

spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1,org.postgresql:postgresql:42.7.7 \
  spark/stream_consumer.py
```

#### 10. Start the Streamlit dashboard

```bash
source venv/bin/activate
streamlit run dashboard/app.py
```

---

### Windows Setup

#### 1. Install dependencies manually

- [Python 3.10+](https://www.python.org/downloads/)
- [Java 17](https://adoptium.net/)
- [PostgreSQL](https://www.postgresql.org/download/)
- [Apache Kafka](https://kafka.apache.org/downloads)
- [Git](https://git-scm.com/)

#### 2. Set Java 17

```powershell
$env:JAVA_HOME="C:\Program Files\Java\jdk-17"
$env:Path="$env:JAVA_HOME\bin;$env:Path"
java -version
```

#### 3. Create virtual environment and install packages

```powershell
python -m venv venv
venv\Scripts\activate
pip install kafka-python pyspark streamlit pandas plotly "psycopg[binary]"
```

#### 4. Start PostgreSQL and create the database

```powershell
createdb ecommerce
```

#### 5. Create PostgreSQL tables

```powershell
psql -d ecommerce
```

Run the same SQL as shown in the macOS section above, then exit:

```sql
\q
```

#### 6. Start Kafka

```powershell
bin\windows\kafka-server-start.bat config\server.properties
```

> **First time only** — if formatting is needed:

```powershell
bin\windows\kafka-storage.bat random-uuid
bin\windows\kafka-storage.bat format --standalone -t YOUR_CLUSTER_ID_HERE -c config\server.properties
bin\windows\kafka-server-start.bat config\server.properties
```

#### 7. Create the Kafka topic

```powershell
bin\windows\kafka-topics.bat --create --topic user-events `
  --bootstrap-server localhost:9092 `
  --partitions 1 `
  --replication-factor 1
```

#### 8. Start the producer

```powershell
venv\Scripts\activate
python producer\ecommerce_producer.py
```

#### 9. Start the Spark consumer

```powershell
venv\Scripts\activate
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1,org.postgresql:postgresql:42.7.7 spark\stream_consumer.py
```

#### 10. Start the Streamlit dashboard

```powershell
venv\Scripts\activate
streamlit run dashboard\app.py
```

---

## How to Run the Full Pipeline

Start all components in this order:

| Step | Component                  | Terminal   |
|------|----------------------------|------------|
| 1    | Start PostgreSQL            | Terminal 1 |
| 2    | Start Kafka broker          | Terminal 2 |
| 3    | Create Kafka topic          | Terminal 3 |
| 4    | Start Python producer       | Terminal 4 |
| 5    | Start Spark consumer        | Terminal 5 |
| 6    | Start Streamlit dashboard   | Terminal 6 |
| 7    | Open dashboard in browser   | —          |

---

## Troubleshooting

### Kafka connection issues

If Spark or the producer cannot connect to `localhost:9092`, verify Kafka is running:

```bash
bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

### Java version issues

Spark requires Java 17. Verify with:

```bash
java -version
echo $JAVA_HOME
```

### PostgreSQL user issues

If you see `role "postgres" does not exist`, check your local user:

```bash
psql -d ecommerce -c "SELECT current_user;"
```

### Empty dashboard

If the dashboard shows no data, check whether rows are being written to PostgreSQL:

```bash
psql -d ecommerce -c "SELECT COUNT(*) FROM event_counts;"
psql -d ecommerce -c "SELECT COUNT(*) FROM product_event_metrics;"
```

> **Note:** This pipeline is designed to run locally. Deploying only the Streamlit dashboard will not automatically deploy Kafka, PostgreSQL, or Spark.

---

## Future Enhancements

- [ ] Session-level analytics
- [ ] User-level conversion funnels
- [ ] Alerting and anomaly detection
- [ ] Environment variable-based configuration
- [ ] Docker Compose setup for one-command startup
- [ ] Cloud-hosted database and deployment support
- [ ] Historical data warehouse integration
- [ ] Product recommendation signals