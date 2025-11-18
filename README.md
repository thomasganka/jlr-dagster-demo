# JLR Dagster Demo

> **Comprehensive Dagster demonstration for Jaguar Land Rover**
>
> This demo showcases Dagster's capabilities for orchestrating vehicle telemetry data pipelines, featuring GCS ingestion, Snowflake analytics, ML inference with Cloud Run, and examples of dbt integration, Apache Iceberg, Airflow migration (Airlift), and job isolation for large-scale processing.

## Demo Overview

### Business Context
JLR (Jaguar Land Rover) designs, engineers, manufactures, and markets luxury vehicles under the Jaguar and Land Rover marques. This demo simulates a connected vehicle data platform that:

- Ingests real-time telemetry from vehicles (GPS, engine diagnostics, battery status)
- Aggregates and analyzes vehicle metrics for business intelligence
- Runs ML models for predictive maintenance
- Provides reference implementations for modern data architecture patterns

### Architecture Components

This demo includes **7 key capabilities** as requested:

1. **GCS CSV Ingestion** - Ingest vehicle telemetry from Google Cloud Storage
2. **dbt Integration** - Transform data with dbt, showing lineage and logs in Dagster
3. **Snowflake Materialization** - Write analytics to Snowflake tables
4. **Event-Based Orchestration** - Sensor triggering Cloud Run jobs for ML inference
5. **Apache Iceberg** - Reference setup for data lakehouse with ACID transactions
6. **Job Isolation** - Examples of resource configuration for large-scale workloads
7. **Airflow Airlift** - Migration pattern from Airflow to Dagster

### Complete Data Pipeline

The demo now includes a comprehensive end-to-end pipeline:

1. **GCS Ingestion** → `raw_vehicle_telemetry`
2. **dbt Transformations** → `stg_vehicle_telemetry` → `int_vehicle_metrics` → `fct_vehicle_daily_summary`
3. **Iceberg Lakehouse** → `iceberg_vehicle_lakehouse`
4. **Databricks Spark** → `spark_vehicle_enrichment`
5. **Snowflake Analytics** → `vehicle_analytics_snowflake`
6. **Power BI Dashboard** → `power_bi_vehicle_dashboard`
7. **ML Inference** → `cloud_run_ml_inference`

### Assets in This Demo

**Primary Pipeline:**
- `raw_vehicle_telemetry` - Ingests CSV telemetry data from GCS
- `stg_vehicle_telemetry` - dbt staging model (cleaned data)
- `int_vehicle_metrics` - dbt intermediate aggregations
- `fct_vehicle_daily_summary` - dbt fact table for analytics
- `iceberg_vehicle_lakehouse` - Apache Iceberg table with ACID transactions
- `spark_vehicle_enrichment` - Databricks Spark feature engineering
- `vehicle_analytics_snowflake` - Aggregated metrics in Snowflake
- `power_bi_vehicle_dashboard` - Power BI dataset refresh
- `cloud_run_ml_inference` - ML inference on Cloud Run

**Reference Examples:**
- `dbt_vehicle_daily_summary` - Example dbt integration pattern
- `iceberg_vehicle_telemetry_table` - Iceberg reference example
- `large_scale_vehicle_processing` - Job isolation with Kubernetes
- `migrated_from_airflow_transform` - Airflow Airlift migration

All assets include:
- ✅ Custom metadata (business unit, update frequency, etc.)
- ✅ Tags via `kinds` parameter
- ✅ Asset checks for data quality validation
- ✅ Working code examples with real implementations
- ✅ Demo mode for local testing

## Getting started

### Installing dependencies

**Option 1: uv**

Ensure [`uv`](https://docs.astral.sh/uv/) is installed following their [official documentation](https://docs.astral.sh/uv/getting-started/installation/).

Create a virtual environment, and install the required dependencies using _sync_:

```bash
uv sync
```

Then, activate the virtual environment:

| OS | Command |
| --- | --- |
| MacOS | ```source .venv/bin/activate``` |
| Windows | ```.venv\Scripts\activate``` |

**Option 2: pip**

Install the python dependencies with [pip](https://pypi.org/project/pip/):

```bash
python3 -m venv .venv
```

Then activate the virtual environment:

| OS | Command |
| --- | --- |
| MacOS | ```source .venv/bin/activate``` |
| Windows | ```.venv\Scripts\activate``` |

Install the required dependencies:

```bash
pip install -e ".[dev]"
```

### Running Dagster

Start the Dagster UI web server:

```bash
uv run dg dev
```

Open http://localhost:3000 in your browser to see the project.

## Demo Mode

All components in this demo support **demo mode** which allows you to run the entire pipeline locally without access to GCS, Snowflake, or Cloud Run. Demo mode is enabled by default in the YAML configuration files.

- `demo_mode: true` - Generates synthetic data and simulates external services
- `demo_mode: false` - Connects to actual GCS, Snowflake, and Cloud Run services

### Running the Demo

1. **Validate definitions**:
   ```bash
   uv run dg check defs
   ```

2. **List all assets**:
   ```bash
   uv run dg list defs
   ```

3. **Start Dagster UI**:
   ```bash
   uv run dg dev
   ```

4. **Materialize assets**:
   - Navigate to the Assets page
   - Select assets to materialize
   - Click "Materialize" to run the pipeline

## Component Architecture

This demo uses **Dagster Components** for modular, reusable pipeline patterns:

### Custom Components

Located in `src/jlr_dagster_demo/components/`:

1. **GcsVehicleTelemetryIngestion** (`gcs_vehicle_telemetry_ingestion.py`)
   - Ingests CSV files from Google Cloud Storage
   - Supports demo mode with synthetic data generation
   - Includes asset checks for data quality
   - Config: `src/jlr_dagster_demo/defs/gcs_telemetry/defs.yaml`

2. **DbtVehicleAnalytics** (`dbt_vehicle_analytics.py`)
   - Runs dbt models with full lineage in Dagster UI
   - Three-layer architecture: staging → intermediate → marts
   - Uses Snowflake with demo mode support (mock credentials)
   - Config: `src/jlr_dagster_demo/defs/dbt_analytics/defs.yaml`
   - dbt Project: `dbt_jlr_analytics/`

3. **IcebergTableManagement** (`iceberg_table_management.py`)
   - Writes data to Apache Iceberg tables
   - ACID transactions and time travel capabilities
   - Parquet format with Snappy compression
   - Config: `src/jlr_dagster_demo/defs/iceberg_lakehouse/defs.yaml`

4. **DatabricksSparkTransformations** (`databricks_spark_transformations.py`)
   - Large-scale feature engineering on Databricks
   - Creates 25+ features for ML models
   - Distributed processing with Spark
   - Config: `src/jlr_dagster_demo/defs/spark_transformations/defs.yaml`

5. **SnowflakeVehicleAnalytics** (`snowflake_vehicle_analytics.py`)
   - Aggregates vehicle telemetry
   - Materializes to Snowflake tables using MERGE
   - Demo mode performs in-memory aggregation
   - Config: `src/jlr_dagster_demo/defs/snowflake_analytics/defs.yaml`

6. **PowerBIDataset** (`power_bi_dataset.py`)
   - Triggers Power BI dataset refreshes
   - Ensures dashboards stay up-to-date
   - Depends on Spark and Snowflake outputs
   - Config: `src/jlr_dagster_demo/defs/powerbi_dashboard/defs.yaml`

7. **CloudRunOrchestration** (`cloud_run_orchestration.py`)
   - Event-based sensor for triggering ML jobs
   - Triggers Cloud Run services for inference
   - Includes sensor: `new_vehicle_data_sensor`
   - Config: `src/jlr_dagster_demo/defs/cloud_run_ml/defs.yaml`

8. **AirflowMigration** (`airflow_migration.py`)
   - Represents Airflow DAGs being migrated to Dagster using Airlift
   - Demonstrates zero-downtime migration workflow
   - Shows DAG-level and task-level migration phases
   - Includes multiple Airflow DAG examples (vehicle pipeline, ML pipeline)
   - Config: `src/jlr_dagster_demo/defs/airflow_migration/defs.yaml`

### Reference Examples

Located in `src/jlr_dagster_demo/examples.py`:

- **Apache Iceberg** - ACID transactions on data lakes
- **Job Isolation** - Kubernetes pod configuration for large workloads

Note: Airflow migration examples are now implemented as the **AirflowMigration** component.

## Key Features Demonstrated

### 1. Metadata & Observability
Every asset includes rich metadata:
```python
metadata={
    "source": "Google Cloud Storage",
    "business_unit": "JLR Connected Vehicle Platform",
    "update_frequency": "Real-time",
    "data_classification": "Confidential",
}
```

### 2. Asset Checks
All assets have corresponding asset checks:
- `validate_telemetry_data` - Checks for null VINs and timestamps
- `validate_snowflake_write` - Validates Snowflake materialization
- `validate_ml_inference` - Checks ML inference results

### 3. Sensors
Event-based orchestration with sensors:
- `new_vehicle_data_sensor` - Monitors for new data and triggers ML inference
- Configurable intervals and run requests

### 4. Kinds (Tags)
Assets are tagged with technology kinds:
- `{"gcs", "csv", "pandas"}` - Data ingestion
- `{"snowflake", "sql", "analytics"}` - Analytics
- `{"gcp", "cloud-run", "ml"}` - ML inference
- `{"dbt", "sql"}` - dbt models
- `{"iceberg", "lakehouse", "gcs"}` - Data lakehouse

## Production Configuration

To run in production mode, update the YAML files:

```yaml
# src/jlr_dagster_demo/defs/gcs_telemetry/defs.yaml
attributes:
  bucket_name: "your-actual-bucket"
  object_path: "path/to/your/data.csv"
  demo_mode: false  # Enable production mode
```

Also set required environment variables:
```bash
export SNOWFLAKE_PASSWORD="your-password"
export GOOGLE_APPLICATION_CREDENTIALS="/path/to/service-account.json"
```

## Project Structure

```
jlr-dagster-demo/
├── src/jlr_dagster_demo/
│   ├── components/           # Custom Dagster components
│   │   ├── gcs_vehicle_telemetry_ingestion.py
│   │   ├── snowflake_vehicle_analytics.py
│   │   └── cloud_run_orchestration.py
│   ├── defs/                 # Component instances (YAML)
│   │   ├── gcs_telemetry/
│   │   ├── snowflake_analytics/
│   │   ├── cloud_run_ml/
│   │   └── examples/
│   ├── examples.py           # Reference implementations
│   └── definitions.py        # Main definitions loader
├── pyproject.toml            # Dependencies
└── README.md                 # This file
```

## Technologies Demonstrated

- **Dagster** - Modern data orchestration
- **Dagster Components** - Reusable pipeline patterns
- **Google Cloud Storage (GCS)** - Data lake storage
- **Snowflake** - Cloud data warehouse
- **Cloud Run** - Serverless compute for ML
- **dbt** - SQL transformation with lineage
- **Apache Iceberg** - Data lakehouse format
- **Airflow Airlift** - Migration toolkit

## Learn more

To learn more about Dagster and the technologies used:

- [Dagster Documentation](https://docs.dagster.io/)
- [Dagster Components Guide](https://docs.dagster.io/guides/build/components)
- [Dagster University](https://courses.dagster.io/)
- [Dagster Slack Community](https://dagster.io/slack)
- [dagster-dbt Documentation](https://docs.dagster.io/integrations/dbt)
- [dagster-gcp Documentation](https://docs.dagster.io/integrations/gcp)
- [Dagster Airlift](https://docs.dagster.io/integrations/airlift)
