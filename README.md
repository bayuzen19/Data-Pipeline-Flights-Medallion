# Flight Data Medallion Pipeline

An Apache Airflow ETL pipeline implementing a Medallion Architecture (Bronze -> Silver -> Gold) to ingest, process, and load flight tracking data into Snowflake.

## Architecture

![Architecture](architecture/Architecture.png)

The pipeline is scheduled to run every 3 hours (`0 */3 * * *`) and flows through the following stages:

1. **Bronze Layer (Ingestion)**
   - Fetches live flight tracking data from the OpenSky Network API.
   - Includes automatic retry handling with exponential backoff for HTTP 429 (Rate Limit) errors.
   - Saves raw JSON payloads to `/opt/airflow/data/bronze/`.

2. **Silver Layer (Transformation)**
   - Cleans the raw JSON payload.
   - Selects key attributes: `icao24`, `origin_country`, `velocity`, and `on_ground`.
   - Saves the structured and filtered data to `/opt/airflow/data/silver/` as CSV.

3. **Gold Layer (Aggregation)**
   - Aggregates the silver data grouped by `origin_country`.
   - Calculates the `total_flights` (count), `avg_velocity` (mean), and `on_ground` (sum).
   - Saves the business-level metrics to `/opt/airflow/data/gold/` as CSV.

4. **Snowflake Load (Loading)**
   - Connects to Snowflake using the Airflow connection `flight_snowflake`.
   - Performs a `MERGE` operation to upsert the aggregated gold metrics into `FLIGHTS.FLIGHTS_SCHEMA.FLIGHT_TABLE`.

## Setup and Run

### Prerequisites
- Docker & Docker Compose
- A Snowflake Account

### Environment Variables
Configure the `.env` file in the root directory:
```env
POSTGRES_USER=airflow
POSTGRES_PASSWORD=airflow
POSTGRES_DB=airflow
AIRFLOW_ADMIN_USER=admin
AIRFLOW_ADMIN_PASSWORD=admin
# Add other environment credentials as required
```

### Running with Docker Compose
1. Start the Airflow stack:
   ```bash
   docker compose up -d
   ```
2. Access the Airflow Webserver at `http://localhost:8080` (use the credentials set in `.env`).

### Connection Configuration
In the Airflow UI, navigate to Admin -> Connections and add a connection named `flight_snowflake`:
- **Connection Type**: Snowflake
- **Host**: Your Snowflake account locator (e.g. `xy12345.west-us-2.azure`)
- **Schema**: `FLIGHTS_SCHEMA`
- **Database**: `FLIGHTS`
- **Login**: Your Snowflake username
- **Password**: Your Snowflake password
- **Extra**: `{"warehouse": "YOUR_WAREHOUSE", "role": "YOUR_ROLE", "account": "YOUR_ACCOUNT_LOCATOR"}`
