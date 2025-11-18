# JLR Dagster Demo - Sales Engineer Guide

## Quick Start

```bash
cd my-demos/jlr-dagster-demo
uv sync
uv run dg dev
```

Then open http://localhost:3000

## Demo Narrative

### Introduction (2 minutes)
"Today I'll show you how Dagster orchestrates JLR's connected vehicle data platform. This demo covers:
- Real-time vehicle telemetry ingestion from GCS
- Analytics transformation and Snowflake materialization
- Event-based ML inference on Cloud Run
- Plus reference examples for dbt, Iceberg, Airflow migration, and job isolation"

### Part 1: Data Ingestion (5 minutes)

**Asset**: `raw_vehicle_telemetry`

Navigate to this asset in the UI and show:

1. **Metadata Panel**
   - Business unit: "JLR Connected Vehicle Platform"
   - Source: Google Cloud Storage
   - Data classification: Confidential
   - Update frequency: Real-time

2. **Code Tab**
   - Show the dual implementation (demo mode vs production)
   - Highlight how demo mode generates 1000 synthetic vehicle records
   - Point out the GCS resource configuration for production

3. **Asset Check**
   - Show `validate_telemetry_data` check
   - Explains validation for null VINs and timestamps

4. **Materialize**
   - Click "Materialize" button
   - Show the logs generating synthetic data
   - Point out metadata captured: 1000 records processed

**Key Talking Points**:
- "Dagster components make this reusable - we can instantiate this for different buckets/files via YAML"
- "Demo mode lets us run without GCP credentials - perfect for local development"
- "Asset checks give us data quality validation out of the box"

### Part 2: Analytics Transformation (5 minutes)

**Asset**: `vehicle_analytics_snowflake`

1. **Lineage**
   - Show the dependency on `raw_vehicle_telemetry`
   - "Dagster automatically tracks data lineage between assets"

2. **Code Tab**
   - Show the aggregation logic (groupby VIN)
   - Highlight Snowflake MERGE statement for production
   - Demo mode shows in-memory aggregation with preview

3. **Materialize**
   - Click "Materialize"
   - Show aggregated metrics in the metadata
   - Point out: avg_mileage, avg_temp, record preview

4. **Kinds/Tags**
   - Show `{"snowflake", "sql", "analytics"}` tags
   - "These help organize assets by technology"

**Key Talking Points**:
- "This demonstrates Dagster's flexible I/O - passing DataFrames between assets"
- "In production, this writes directly to Snowflake with optimized MERGE statements"
- "Rich metadata gives business users context on what's running"

### Part 3: Event-Based Orchestration (5 minutes)

**Asset**: `cloud_run_ml_inference`

1. **Sensor Tab**
   - Navigate to Sensors page
   - Show `new_vehicle_data_sensor`
   - "This sensor monitors for new vehicle data and automatically triggers ML inference"

2. **Code Tab**
   - Show sensor logic checking for new data
   - Highlight RunRequest that triggers the ML asset
   - Show Cloud Run invocation code

3. **Materialize**
   - Materialize the asset
   - Show ML inference results:
     - 1000 vehicles analyzed
     - 15 high-risk vehicles identified
     - 42 maintenance recommendations

4. **Asset Check**
   - Show `validate_ml_inference` check passing

**Key Talking Points**:
- "Sensors enable event-based orchestration - run jobs when new data arrives"
- "This integrates with Cloud Run for serverless ML inference"
- "Dagster provides visibility into what the ML model is doing"

### Part 4: Advanced Features - Reference Examples (5 minutes)

Navigate to the **examples** assets:

#### dbt Integration (`dbt_vehicle_daily_summary`)
- "Dagster-dbt integration provides automatic lineage from dbt manifest"
- "dbt logs stream directly into Dagster UI"
- "Column-level lineage available in Dagster+"

#### Apache Iceberg (`iceberg_vehicle_telemetry_table`)
- "Iceberg brings ACID transactions to data lakes"
- "Time travel lets you query historical versions"
- "Perfect for JLR's data lakehouse architecture"

#### Job Isolation (`large_scale_vehicle_processing`)
- "Large Spark jobs run in isolated Kubernetes pods"
- "Configure CPU/memory requirements per asset"
- "Prevents heavy workloads from impacting the main Dagster instance"

#### Airflow Migration (`migrated_from_airflow_transform`)
- "Airlift enables gradual, zero-downtime migration from Airflow"
- "Map existing Airflow DAGs to Dagster assets"
- "Run both systems in parallel during migration"

**Key Talking Points**:
- "These examples show how Dagster integrates with your existing stack"
- "All examples include production-ready code patterns"
- "Easy to extend for your specific use case"

### Part 5: Developer Experience (3 minutes)

Show the command-line tools:

```bash
# Validate all definitions
uv run dg check defs

# List all assets
uv run dg list defs

# See components
uv run dg list components
```

Show component YAML configuration:
```bash
cat src/jlr_dagster_demo/defs/gcs_telemetry/defs.yaml
```

**Key Talking Points**:
- "Dagster components provide modular, reusable patterns"
- "Configure via YAML - no code changes needed"
- "CLI tools for validation and inspection"
- "Strong typing and schema validation"

## Questions to Prepare For

### Q: How do I customize this for my data sources?
**A**: "Update the YAML files in `src/jlr_dagster_demo/defs/` with your bucket names, database credentials, etc. Set `demo_mode: false` for production. Components are reusable - create multiple instances for different data sources."

### Q: Can I schedule these pipelines?
**A**: "Yes! Dagster supports schedules, sensors, and manual triggers. The `new_vehicle_data_sensor` demonstrates event-based triggering. You can also add time-based schedules easily."

### Q: What about data quality and monitoring?
**A**: "Every asset includes asset checks for validation. Dagster tracks all runs with detailed logs and metadata. You can set up alerts via Slack, PagerDuty, etc."

### Q: How does this scale?
**A**: "Dagster supports multiple deployment models - Kubernetes, ECS, Docker. The `large_scale_vehicle_processing` example shows job isolation for heavy workloads."

### Q: What about CI/CD?
**A**: "Dagster integrates with GitHub Actions, GitLab CI, etc. The `dg check defs` command validates definitions in CI. Branch deployments available in Dagster+."

## Demo Checklist

- [ ] Dependencies installed (`uv sync`)
- [ ] Dagster UI running (`uv run dg dev`)
- [ ] Browser open to http://localhost:3000
- [ ] README.md reviewed
- [ ] Component YAML files reviewed
- [ ] Example code reviewed in IDE

## Key Differentiators

1. **Developer Experience**: Type-safe, modular components with instant feedback
2. **Observability**: Rich metadata, lineage, and logs out of the box
3. **Flexibility**: Works with your existing stack (dbt, Airflow, Snowflake, etc.)
4. **Scalability**: Job isolation, resource configuration, distributed execution
5. **Reliability**: Asset checks, retry policies, failure recovery

## Follow-Up Materials

- Documentation: https://docs.dagster.io/
- Dagster University: https://courses.dagster.io/
- Slack Community: https://dagster.io/slack
- This demo repo: `/my-demos/jlr-dagster-demo`
