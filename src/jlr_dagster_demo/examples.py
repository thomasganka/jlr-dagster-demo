"""
Additional examples for JLR Dagster Demo.

This module contains reference implementations for:
- Apache Iceberg table orchestration
- Job isolation for large workloads

Note: Airflow migration examples have been moved to the AirflowMigration component.
"""

import dagster as dg
import pandas as pd
from typing import Optional


# ============================================================================
# EXAMPLE 1: Apache Iceberg Table Orchestration (Reference)
# ============================================================================

@dg.asset(
    kinds={"iceberg", "lakehouse", "gcs"},
    metadata={
        "iceberg_table": "jlr.vehicle_data.telemetry_reference",
        "storage": "Google Cloud Storage",
        "format": "Parquet",
        "business_unit": "JLR Data Platform",
        "description": "Reference example for Iceberg table pattern",
    },
    group_name="lakehouse",
)
def iceberg_vehicle_telemetry_table(
    context: dg.AssetExecutionContext,
    raw_vehicle_telemetry: pd.DataFrame,
) -> None:
    """
    Reference example: Writes vehicle telemetry to Apache Iceberg table for data lakehouse.

    Apache Iceberg provides:
    - ACID transactions on data lakes
    - Time travel and versioning
    - Schema evolution
    - Efficient metadata management

    Example production implementation:

    from pyiceberg.catalog import load_catalog
    from pyiceberg.schema import Schema
    from pyiceberg.types import *

    catalog = load_catalog("prod")

    # Create or get table
    table = catalog.load_table("jlr.vehicle_data.telemetry_raw")

    # Write data with ACID guarantees
    table.append(raw_vehicle_telemetry)

    # Query historical data (time travel)
    df = table.scan(
        snapshot_id=previous_snapshot_id
    ).to_pandas()
    """
    context.log.info("Writing to Iceberg table: jlr.vehicle_data.telemetry_reference")
    context.log.info(f"Records to write: {len(raw_vehicle_telemetry)}")
    context.log.info("Iceberg features: ACID transactions, time travel, schema evolution")
    context.add_output_metadata({
        "table": "jlr.vehicle_data.telemetry_reference",
        "record_count": len(raw_vehicle_telemetry),
        "format": "Iceberg/Parquet",
        "catalog": "GCS-based Iceberg catalog",
    })


# ============================================================================
# EXAMPLE 2: Job Isolation Reference
# ============================================================================

@dg.asset(
    kinds={"spark", "kubernetes", "bigdata"},
    metadata={
        "compute": "Isolated Kubernetes pod",
        "resources": "16 CPU, 64GB RAM",
        "business_unit": "JLR Data Engineering",
        "description": "Reference for job isolation patterns",
    },
    group_name="spark_processing",
)
def job_isolation_reference_example(context: dg.AssetExecutionContext) -> dict:
    """
    Reference example: Demonstrates job isolation for large-scale data processing.

    Dagster provides multiple isolation mechanisms:

    1. Docker isolation:
       @asset(op_tags={"dagster/docker_image": "jlr/spark:latest"})

    2. Kubernetes pod isolation:
       @asset(op_tags={
           "dagster-k8s/config": {
               "container_config": {
                   "resources": {
                       "requests": {"cpu": "4", "memory": "16Gi"},
                       "limits": {"cpu": "16", "memory": "64Gi"}
                   }
               }
           }
       })

    3. Separate process with PySpark:
       Uses dagster-spark integration for distributed processing

    This isolates heavy workloads from the main Dagster instance.
    """
    context.log.info("Reference: Large-scale vehicle data processing")
    context.log.info("Compute: Isolated Kubernetes pod with dedicated resources")
    context.log.info("Pattern: Job isolation for 10M+ records")

    return {
        "records_processed": 10_000_000,
        "compute_type": "Kubernetes pod (isolated)",
        "resources": "16 CPU, 64GB RAM",
        "duration_seconds": 450,
    }


# ============================================================================
# Example Definitions combining all examples
# ============================================================================

example_defs = dg.Definitions(
    assets=[
        iceberg_vehicle_telemetry_table,
        job_isolation_reference_example,
    ],
)
