# MarketPulse: Real-Time Market Streaming and Anomaly Detection

**Public dashboard:** Not deployed yet — replace this line with your actual public URL after deployment.

## Story and data source

A market-monitoring analyst needs to see incoming trades, trading activity, and unusual returns without waiting for a batch job. MarketPulse simulates a stream of trades for five equities. The prices are fictional and not live quotes. No API or external dataset is needed.

The generator maintains a price per symbol and applies small Gaussian log-price changes, with occasional larger shocks. Symbols have different arrival weights and volatility levels; trade sizes are lognormally distributed and increase during simulated shocks. It produces one trade approximately every second by default, indefinitely until stopped. The generator starts fresh when the producer restarts, so a restart can cause a discontinuity in simulated prices.

### Event contract

| Field | Type | Meaning |
|---|---|---|
| event_id | UUID string | Unique event identifier |
| event_time | ISO-8601 UTC timestamp | Time the trade was generated |
| symbol | string | Stock ticker |
| sector | string | Industry category |
| price | float | Simulated trade price in USD |
| quantity | integer | Shares traded |
| side | string | Simulated BUY or SELL |
| exchange | string | Simulated listing exchange |

Example (illustrative):

```json
{"event_id":"535ab21d-c6f9-4bc1-a673-2dd94592fc41","event_time":"2026-12-06T18:00:00+00:00","symbol":"NVDA","sector":"Technology","price":130.25,"quantity":180,"side":"BUY","exchange":"NASDAQ"}
```

## Architecture

```mermaid
flowchart TD
    A[Stateful synthetic market generator] --> B[Python Kafka producer]
    B --> C[Kafka topic: market-trades]
    C --> D[Consumer group: market-storage]
    C --> E[Consumer group: market-analytics]
    D --> F[(PostgreSQL: market_trades)]
    E --> G[(PostgreSQL: market_analytics)]
    F --> H[Streamlit dashboard]
    G --> H
```

**Kafka key justification:** The producer uses `symbol` as its message key so trades for the same stock are routed to the same partition, preserving their Kafka order for per-stock sequential metrics (with a fixed partition count).

The topic has three partitions and one replica on a single-node Kafka broker (KRaft). Both groups receive every event independently. The storage consumer inserts the original eight fields plus ingestion time; the analytics consumer writes separate derived records. SQL transactions commit before Kafka offsets are acknowledged. UUID primary keys prevent duplicate database inserts when an event is replayed. The derived table has no foreign key to the raw table because either consumer can finish first. This design targets at-least-once delivery, not distributed exactly-once semantics.

## Required stream processing and optional sequential extension

For each symbol, compute the mean of the current price and up to 19 preceding trade prices. Also compute the percentage return from the previous trade. The previous 20 event returns (excluding the current event, and dropping unavailable returns) form a baseline for an online anomaly detector:

`z = (current return - prior mean return) / prior sample standard deviation`

An alert is triggered if `abs(z) >= 3` after at least 10 prior returns are available, and only if the standard deviation is nonzero. This is a statistical sequential detector, not a trained ML model; it uses only past observations. The current event's return, rolling mean, baseline statistics, z-score and alert are persisted in `market_analytics`. The consumer reconstructs its rolling history from the database, so it can resume after a consumer restart. The detector is sensitive to volatility changes and earlier shocks; simulated alerts are not proof of real-world fraud or investment opportunities.

## Run on a Mac or Linux

Prerequisites: Docker Desktop (Mac) or Docker Engine with Docker Compose v2 (Linux). Git is useful for cloning and publishing. Python is installed inside the application container; local Python is optional for the unit tests.

For the shortest setup, open Docker Desktop and run `bash scripts/start.sh` from this folder. The launcher creates a random local database password if `.env` does not exist, then builds and starts the complete stack. Alternatively, follow these manual steps.

1. Open a terminal in this repository.
2. Create your environment file and choose your own password:

   ```bash
   cp .env.example .env
   ```

   Edit `.env` and replace the password placeholder. Do not commit `.env`. Keep `DASHBOARD_BIND=127.0.0.1` for local use.

3. Start all services with one command:

   ```bash
   docker compose up --build -d
   ```

4. Inspect service health and follow logs:

   ```bash
   docker compose ps -a
   docker compose logs -f producer storage analytics
   ```

   Topic initialization is a one-shot service and should exit with code 0. The other six services should continue running. Press Ctrl+C to stop following logs; containers keep running in the background.

5. Open http://localhost:8501 in your browser. The Streamlit fragment refreshes every two seconds while the browser session is active. Allow each symbol time to accumulate a baseline before inspecting anomaly scores.

To start only the producer again after stopping it: `docker compose up -d producer`.

## Demonstrate and verify

The automated verification script samples the actual PostgreSQL counts and Streamlit health endpoint throughout a five-minute interval. It fails if a service becomes stale, the raw and derived event values disagree, or event counts stop growing. Run it after the stack starts:

```bash
docker compose exec -T dashboard python scripts/verify.py --seconds 300 | tee demo-results.txt
```

This checks the server health endpoint, not rendered charts; also open the dashboard and observe its two-second refresh and changing graphs in your browser. GitHub Actions runs a 30-second Docker integration check on pushes and pull requests; trigger **MarketPulse checks** manually in the Actions tab with `full_demo` enabled for the five-minute check. The workflow has not yet been executed on GitHub.

Run these commands while the producer and both consumers are active. Repeat the SQL counts after at least five minutes; they should grow by approximately 300 events at the default rate, assuming the pipeline was healthy throughout. Record your actual counts and observed delay rather than assuming them.

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic market-trades

docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups

docker compose exec postgres psql -U marketpulse -d marketpulse -c 'SELECT (SELECT count(*) FROM market_trades) AS raw_events, (SELECT count(*) FROM market_analytics) AS derived_events, (SELECT count(*) FROM market_analytics WHERE is_anomaly) AS alerts;'

docker compose exec postgres psql -U marketpulse -d marketpulse -c 'SELECT symbol, event_time, price, rolling_avg_price, z_score, is_anomaly FROM market_analytics ORDER BY event_time DESC LIMIT 10;'
```

Check end-to-end latency from source time to insertion:

```bash
docker compose exec postgres psql -U marketpulse -d marketpulse -c "SELECT round(avg(extract(epoch FROM (ingested_at-event_time))),2) AS avg_seconds, round(max(extract(epoch FROM (ingested_at-event_time))),2) AS max_seconds FROM market_trades WHERE event_time > now()-interval '5 minutes';"
```

The dashboard includes five summary numbers, relative price movement, share volume by symbol/side, trade counts per minute by sector, price vs rolling average, anomaly z-scores, and a recent alerts table. The counts are cumulative; charts use the latest five minutes. For the optional extension, document whether the alerts correspond to unusually large observed returns and discuss limitations. The bonus is subject to instructor evaluation.

### Tests

Five pure-Python unit tests validate the eight-field event contract, unique IDs, positive price and quantity, timestamp timezone, first-event behavior, anomaly detection, baseline warmup and zero variance. One test also simulates 3,000 consecutive events with per-symbol histories, checking that all five symbols are processed and that the detector flags unusual returns.

```bash
python3 -m unittest discover -s tests -v
# Or, after building the containers:
docker compose exec dashboard python -m unittest discover -s tests -v
```

## Deploy publicly (not yet performed)

The local URL is not a valid public submission URL. A simple deployment is a Linux cloud VM running the same Compose stack, with Docker installed, enough memory for Kafka and PostgreSQL (start with at least 4 GB RAM), and a public HTTPS endpoint for Streamlit. Cloud hosting may cost money. Deploy the entire stack so event generation continues even when your laptop is off.

- Push the project to a new GitHub repository. Verify `.env` is ignored with `git check-ignore .env` before committing.
- Clone the repository on the cloud VM, make the `.env` file, and set your chosen password.
- Keep the dashboard bound to `127.0.0.1`. The included optional Caddy reverse proxy provides public HTTPS. Point a real DNS hostname that you control at the VM, allow inbound TCP ports 80/443 (plus restricted SSH for administration), and add `PUBLIC_DOMAIN=your-real-hostname` to `.env`. Do not expose Kafka or PostgreSQL publicly.
- On the VM run:

  ```bash
  docker compose -f docker-compose.yml -f compose.public.yml up --build -d
  ```

  Caddy obtains a certificate for the configured hostname once DNS and firewall settings are correct. Visit `https://YOUR_REAL_HOSTNAME` in an incognito browser and verify that fresh rows arrive for at least five minutes. This is a placeholder, not a deployed URL. Hosting and DNS may cost money.
- Replace the placeholder public dashboard URL at the top of this README and push your final change. Submit the repository link and public dashboard URL.

Streamlit Community Cloud is another option for the dashboard only. It needs a reachable hosted PostgreSQL database and separately running Kafka/producer/consumers, plus appropriately configured database credentials through secrets. The supplied Compose dashboard uses PostgreSQL connection environment variables; adapt that configuration for a separate cloud dashboard if choosing this option.

## Outcome (fill after running the end-to-end demo)

The event contract and statistical detector are implemented and all five pure-Python unit tests passed, including the 3,000-event sequential simulation. Python syntax, YAML parsing, and launcher shell syntax checks passed. Docker is unavailable in the build environment, so actual Kafka/PostgreSQL/Streamlit integration testing, GitHub Actions execution, and public deployment remain unverified. Record your own actual results below after running it:

| Measurement | Observed result |
|---|---|
| Start/end time of five-minute demo | Pending |
| Raw rows at start/end | Pending |
| Derived rows at start/end | Pending |
| Average/max ingestion latency | Pending |
| Number of anomaly alerts | Pending |
| Public dashboard browser check | Pending |

## Stop or reset

`docker compose down` stops services while retaining database and Kafka named volumes. `docker compose down -v` also deletes all Kafka and PostgreSQL data; only use it when you deliberately want a clean reset. Preserve both volumes together to keep database history and Kafka offsets consistent.

## References

- [Class Kafka session](https://androidilicious.github.io/kafka-session/)
- [Apache Kafka quickstart](https://kafka.apache.org/quickstart/)
- [Apache Kafka Docker configuration example](https://github.com/apache/kafka/blob/4.0.0/docker/examples/docker-compose-files/single-node/plaintext/docker-compose.yml)
- [Streamlit fragments and automatic refresh](https://docs.streamlit.io/develop/api-reference/execution-flow/st.fragment)
