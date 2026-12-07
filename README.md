

# MarketPulse: Real-Time Market Streaming and Anomaly Detection

**Author:** Masoma Shoayb

**Public Dashboard:** [Launch MarketPulse](https://marketpulse-masoma.northcentralus.cloudapp.azure.com)

**GitHub Repository:** https://github.com/MasomaSh/DE_Final_Major

## 1. Project Overview

MarketPulse is an end-to-end real-time data engineering pipeline designed to simulate, process, store, and visualize financial market trading events.

The motivation behind this project is to demonstrate how financial analysts can monitor trading activity and identify unusual market behavior without waiting for traditional batch processing.

The pipeline continuously generates synthetic stock market events, streams them through Apache Kafka, stores them in PostgreSQL, calculates real-time financial indicators, and displays the results through an automatically refreshing Streamlit dashboard.

The complete pipeline is deployed on Microsoft Azure and operates independently of the local development environment.

All financial data used in this project is synthetic and does not represent actual market prices.

## 2. Project Objectives

- Build a continuously running real-time data pipeline.
- Implement Kafka producers, topics, partitions, and consumer groups.
- Store streaming events in a relational database.
- Perform real-time calculations on incoming events.
- Implement sequential anomaly detection.
- Visualize streaming data through a live dashboard.
- Deploy the complete system to a publicly accessible cloud environment.

## 3. Technology Stack

| Component | Technology |
|---|---|
| Data generation | Python |
| Event streaming | Apache Kafka 4.0 |
| Kafka client | Confluent Kafka |
| Database | PostgreSQL 16 |
| Stream processing | Python |
| Dashboard | Streamlit |
| Containerization | Docker |
| Container orchestration | Docker Compose |
| Cloud infrastructure | Microsoft Azure |
| Operating system | Ubuntu 24.04 LTS |
| Reverse proxy | Caddy |
| Version control | GitHub |
| Automated testing | unittest and GitHub Actions configuration |

## 4. Data Source

The project uses a stateful synthetic financial market data generator that continuously produces stock trading events.

Five stock symbols are simulated:

| Symbol | Company | Sector |
|---|---|---|
| AAPL | Apple | Technology |
| MSFT | Microsoft | Technology |
| NVDA | NVIDIA | Technology |
| JPM | JPMorgan Chase | Financial Services |
| XOM | ExxonMobil | Energy |

The generator maintains a separate price history for each stock and simulates:

- Gaussian log-price changes.
- Different volatility levels across stocks.
- Weighted stock selection.
- Lognormally distributed trading quantities.
- Buy and sell transactions.
- Occasional large price shocks.

The producer generates approximately one event per second and continues running indefinitely until stopped.

Synthetic data was selected to eliminate external API dependencies, rate limits, authentication requirements, and market operating-hour restrictions.

### Event Schema

Each event contains eight fields.

| Field | Data Type | Description |
|---|---|---|
| event_id | UUID | Unique event identifier |
| event_time | Timestamp | UTC event generation time |
| symbol | String | Stock ticker |
| sector | String | Industry category |
| price | Float | Simulated trading price |
| quantity | Integer | Number of shares traded |
| side | String | BUY or SELL |
| exchange | String | Listing exchange |

Example event:

```json
{
  "event_id": "535ab21d-c6f9-4bc1-a673-2dd94592fc41",
  "event_time": "2026-12-07T18:00:00+00:00",
  "symbol": "NVDA",
  "sector": "Technology",
  "price": 130.25,
  "quantity": 180,
  "side": "BUY",
  "exchange": "NASDAQ"
}
```

## 5. System Architecture

```mermaid
flowchart TD
    A[Synthetic Market Data Generator] --> B[Python Kafka Producer]
    B --> C[Apache Kafka: market-trades]

    C --> D[Storage Consumer]
    C --> E[Analytics Consumer]

    D --> F[(PostgreSQL: market_trades)]
    E --> G[(PostgreSQL: market_analytics)]

    F --> H[Streamlit Dashboard]
    G --> H

    H --> I[Caddy Reverse Proxy]
    I --> J[Public HTTPS Dashboard]
```

The system follows a one-directional streaming architecture.

The producer publishes events to Kafka. Two independent consumers subscribe to the same topic. One consumer stores original events, while the second computes and stores derived financial indicators.

Streamlit queries PostgreSQL and refreshes the displayed information automatically. Caddy provides public HTTPS access to the dashboard.

## 6. Apache Kafka

### Topic Configuration

| Setting | Value |
|---|---|
| Topic name | market-trades |
| Number of partitions | 3 |
| Replication factor | 1 |
| Broker mode | KRaft |
| Message key | symbol |

### Message Key Justification

The stock symbol is used as the Kafka message key so that events associated with the same stock are routed to the same partition, preserving their Kafka order for sequential calculations.

### Consumer Groups

Two independent consumer groups process the same stream:

- `market-storage`: Stores original trading events in PostgreSQL.
- `market-analytics`: Calculates rolling statistics, returns, and anomaly alerts.

Independent consumer groups allow both consumers to receive all incoming events while maintaining separate Kafka offsets.

Database transactions are committed before Kafka offsets are acknowledged. UUID primary keys prevent duplicate database inserts when an event is replayed.

The system therefore targets at-least-once delivery rather than distributed exactly-once processing.

## 7. PostgreSQL Database

The database contains two main tables.

### market_trades

Stores the original trading events, including all eight event fields and the database ingestion timestamp.

This table supports trading activity analysis, historical price visualization, volume calculations, and ingestion latency measurements.

### market_analytics

Stores derived results calculated by the analytics consumer, including:

- Stock symbol and event timestamp.
- Current trading price.
- Kafka partition and offset.
- Percentage price return.
- Rolling average price.
- Historical mean return.
- Historical return standard deviation.
- Number of baseline observations.
- Anomaly Z-score.
- Anomaly indicator.
- Processing timestamp.

The two tables are populated independently by their respective Kafka consumers.

## 8. Real-Time Stream Processing

The analytics consumer maintains sequential trading information for each stock.

### Percentage Return

The percentage return measures the price change relative to the previous trade for the same stock.

```
Return = ((Current Price - Previous Price) / Previous Price) * 100
```

### Rolling Average

The rolling average uses the current trade price and up to 19 preceding trade prices.

This indicator provides a smoothed representation of recent price movements and allows current prices to be compared with historical behavior.

The calculated indicators are persisted in the market_analytics table rather than being calculated exclusively within the dashboard.

## 9. Additional Functionality: Sequential Anomaly Detection

The project implements an online statistical anomaly detection method using sequential stock returns.

For each incoming event, the analytics consumer compares its percentage return against the previous 20 available returns for the same stock.

The Z-score is calculated as:

```
Z-score = (Current Return - Historical Mean Return)
          / Historical Standard Deviation
```

An event is flagged as anomalous when:

```
abs(Z-score) >= 3
```

At least 10 prior returns are required before anomaly detection becomes active. The historical standard deviation must also be nonzero.

The current return is excluded from its own historical baseline, preventing information leakage.

The consumer reconstructs its rolling history from PostgreSQL after restarting.

This approach demonstrates sequential modeling through a statistical detector rather than a separately trained machine learning model.

The detector is sensitive to changes in volatility and simulated price shocks. An anomaly flag indicates an unusual return relative to recent observations, not necessarily fraud or a profitable trading opportunity.

## 10. Streamlit Dashboard

The dashboard queries PostgreSQL and automatically refreshes every two seconds while a browser session is active.

It provides five summary metrics and multiple live visualizations, including:

- Relative stock price movements.
- Trading volume by stock and transaction side.
- Trading activity per minute by sector.
- Current prices compared with rolling averages.
- Sequential anomaly Z-scores.
- Recent anomaly alerts.

The dashboard allows users to monitor both original trading activity and derived stream-processing results.

The summary counts are cumulative, while charts focus on the latest five minutes of streaming activity.

**Live Dashboard:**

https://marketpulse-masoma.northcentralus.cloudapp.azure.com

## 11. Repository Structure

```
DE_Final_Major/
├── generator.py
├── producer.py
├── consumer.py
├── metrics.py
├── dashboard.py
├── Dockerfile
├── docker-compose.yml
├── compose.public.yml
├── requirements.txt
├── README.md
├── .env.example
├── .gitignore
├── .dockerignore
├── .streamlit/
│   └── config.toml
├── sql/
│   └── schema.sql
├── scripts/
│   ├── start.sh
│   └── verify.py
├── deploy/
│   └── Caddyfile
├── tests/
│   ├── test_core.py
│   └── test_stream_simulation.py
└── .github/
    └── workflows/
        └── pipeline.yml
```

## 12. Local Setup Instructions

### Prerequisites

- Docker Desktop or Docker Engine.
- Docker Compose v2.
- Git.
- Python 3 for the startup script and optional local tests.

### Clone the Repository

```bash
git clone https://github.com/MasomaSh/DE_Final_Major.git
cd DE_Final_Major
```

### Start the Pipeline

Ensure Docker is running, then execute:

```bash
bash scripts/start.sh
```

The startup script automatically generates a secure database password if an environment file does not already exist, builds the application images, and starts the pipeline.

Alternatively, create an environment file manually:

```bash
cp .env.example .env
```

Replace the password placeholder with a secure password and run:

```bash
docker compose up --build -d
```

The Docker Compose configuration includes an initialization service that sets Kafka storage directory ownership before the broker starts.

This addresses the storage permission issue encountered during initial deployment. The new initialization service should be verified on fresh volumes.

### Verify Running Services

```bash
docker compose ps -a
```

The Kafka permissions and topic initialization services are one-time services and should exit successfully with code 0.

Kafka, PostgreSQL, the producer, both consumers, and Streamlit should remain running.

### View Logs

```bash
docker compose logs --tail=20 producer
docker compose logs --tail=20 storage analytics
```

### Open the Local Dashboard

http://localhost:8501

### Stop the Pipeline

```bash
docker compose down
```

This stops the local containers while retaining persistent database and Kafka volumes.

## 13. Testing and Verification

### Unit Testing

The project includes five pure-Python unit tests covering:

- Event schema validation.
- Unique event identifiers.
- Positive trading prices and quantities.
- Timestamp validation.
- Rolling statistical calculations.
- Anomaly detection.
- Historical baseline warm-up behavior.
- Sequential simulation of 3,000 events.

Run the tests using:

```bash
python3 -m unittest discover -s tests -v
```

### Continuous Streaming Verification

The automated verification script checks database growth, event consistency, and dashboard server health throughout a five-minute interval.

```bash
docker compose exec -T dashboard python scripts/verify.py --seconds 300
```

The five-minute verification was completed during cloud deployment.

Rendered dashboard charts and their automatic refresh should also be checked directly in a browser.

### Verify Kafka Consumer Groups

```bash
docker compose exec kafka \
  /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 \
  --describe --all-groups
```

### Verify Database Records

```bash
docker compose exec postgres \
  psql -U marketpulse -d marketpulse \
  -c 'SELECT COUNT(*) FROM market_trades;'
```

```bash
docker compose exec postgres \
  psql -U marketpulse -d marketpulse \
  -c 'SELECT COUNT(*) FROM market_analytics;'
```

## 14. Cloud Deployment

The entire pipeline is deployed on a Microsoft Azure virtual machine.

### Infrastructure

| Resource | Configuration |
|---|---|
| Cloud platform | Microsoft Azure |
| Subscription | Azure for Students |
| Region | North Central US |
| Virtual machine | Standard B2as_v2 |
| CPU | 2 vCPUs |
| RAM | 8 GB |
| Operating system | Ubuntu 24.04 LTS |
| OS disk | Standard SSD |
| Container runtime | Docker Engine |
| Reverse proxy | Caddy |
| Public protocol | HTTPS |

### Deployment Architecture

```mermaid
flowchart TD
    A[GitHub Repository] --> B

    subgraph B[Microsoft Azure Virtual Machine]
        C[Docker Compose]
        C --> D[Kafka]
        C --> E[Producer]
        C --> F[Storage Consumer]
        C --> G[Analytics Consumer]
        C --> H[PostgreSQL]
        C --> I[Streamlit]
        I --> J[Caddy]
    end

    J --> K[Public HTTPS Dashboard]
```

The cloud deployment runs all pipeline components on the same virtual machine using Docker Compose.

The application continues processing events independently of the local computer.

### Public Deployment Instructions

After cloning the repository on a Linux server with Docker installed:

1. Create a secure `.env` file.
2. Configure the database password.
3. Configure a public DNS hostname.
4. Add the hostname to `.env`:

```text
PUBLIC_DOMAIN=your-public-hostname
```

5. Keep Streamlit bound to localhost.
6. Configure inbound HTTP and HTTPS access.
7. Start the full pipeline and reverse proxy:

```bash
docker compose -f docker-compose.yml \
  -f compose.public.yml up --build -d
```

Caddy automatically obtains and manages the HTTPS certificate when DNS and networking are configured correctly.

PostgreSQL and Kafka remain on the internal container network and are not exposed publicly.

## 15. Results and Performance

The pipeline was successfully executed in both the local development environment and Microsoft Azure.

The following measurements were collected on December 7, 2026.

### Local Verification Results

| Metric | Observed Result |
|---|---:|
| Raw events stored | 473 |
| Derived events stored | 473 |
| Anomalies detected | 11 |

### Azure Verification Results

| Metric | Observed Result |
|---|---:|
| Raw events stored | 1,418 |
| Derived events stored | 1,418 |
| Difference between table counts | 0 |
| Anomalies detected | 40 |
| Anomaly percentage | 2.82% |
| Average recent ingestion latency | 0.00 seconds (rounded) |
| Maximum recent ingestion latency | 0.01 seconds (rounded) |
| Consumer lag on active partitions | 0 |
| Dashboard refresh interval | 2 seconds |
| Continuous streaming verification | Completed |
| HTTPS response | HTTP/2 200 OK |

Ingestion latency was measured over the preceding five-minute window.

The average latency rounded to 0.00 seconds at the reported precision; this does not imply that processing was instantaneous.

### Consumer Group Performance

| Consumer Group | Partition | Current Offset | Log End Offset | Lag |
|---|---:|---:|---:|---:|
| market-analytics | 0 | 822 | 822 | 0 |
| market-analytics | 1 | 636 | 636 | 0 |
| market-analytics | 2 | Not committed | 0 | N/A |
| market-storage | 0 | 822 | 822 | 0 |
| market-storage | 1 | 636 | 636 | 0 |
| market-storage | 2 | Not committed | 0 | N/A |

Both consumer groups were fully caught up on active partitions at the time of inspection.

Partition 2 had not received events because of the current distribution of stock symbol keys. Kafka still maintained three configured partitions.

The database counts and Kafka offsets were collected at different times while the producer continued running.

### Anomaly Detection Results

The sequential statistical detector identified 40 anomalous events among 1,418 processed trading events.

This represents approximately 2.82% of the observed cloud dataset at the time of measurement.

These results demonstrate that the analytics consumer is continuously calculating and storing sequential anomaly indicators.

The anomaly percentage is descriptive and does not represent validated model accuracy.

## 16. Challenges and Solutions

### Docker Storage Limitations

The initial local Docker build encountered an input/output error while available disk space was low.

Disk space was reclaimed and application images were rebuilt without reusing potentially corrupted cached layers.

### Kafka Storage Permissions

Kafka initially failed to write to its persistent storage directory because of incorrect directory ownership.

The issue was resolved by assigning directory ownership to Kafka's application user.

A dedicated Kafka permissions initialization service was subsequently added to Docker Compose to automate this step for future deployments.

### Azure Subscription Restrictions

The Azure for Students subscription restricted deployments to specific regions.

The permitted regions were identified through Azure Policy, and North Central US was selected.

### Public Dashboard Access

The dashboard initially ran only on localhost.

An Azure public DNS hostname, inbound HTTP and HTTPS rules, and a Caddy reverse proxy were configured to provide public HTTPS access.

## 17. Limitations and Future Improvements

- The market data is synthetic rather than actual exchange data.
- The system uses a single Kafka broker without replication.
- The current stock keys do not distribute evenly across all Kafka partitions.
- The statistical anomaly detector is sensitive to volatility changes.
- Anomaly detection accuracy has not been evaluated against labeled anomalies.
- Producer restarts may introduce discontinuities in simulated stock prices.
- The cloud infrastructure depends on available Azure subscription credits.
- The newly automated Kafka permissions initialization requires a fresh-volume integration test.

Future improvements could include real financial market feeds, distributed Kafka brokers, Apache Flink windowed processing, advanced sequential models, improved monitoring, automated deployment, and database retention policies.

## 18. Conclusion

MarketPulse demonstrates the design and implementation of a complete real-time data engineering pipeline.

The project integrates continuous event generation, Apache Kafka, independent consumer groups, persistent PostgreSQL storage, sequential stream processing, anomaly detection, and live Streamlit visualization.

Deployment on Microsoft Azure makes the dashboard available through a public HTTPS endpoint while the underlying pipeline continues operating independently of the local computer.

The observed database counts, consumer offsets, ingestion latency, and anomaly detection results demonstrate successful end-to-end streaming and processing.

## References

- Class Kafka Session: https://androidilicious.github.io/kafka-session/
- Apache Kafka: https://kafka.apache.org/
- PostgreSQL: https://www.postgresql.org/docs/
- Streamlit: https://docs.streamlit.io/
- Docker: https://docs.docker.com/
- Microsoft Azure: https://learn.microsoft.com/en-us/azure/
- Caddy: https://caddyserver.com/docs/
