import dagster as dg
import pandas as pd
from typing import Optional
from pathlib import Path

class IcebergTableManagement(dg.Component, dg.Model, dg.Resolvable):
    """Manage Apache Iceberg tables for data lakehouse architecture.

    This component writes vehicle analytics data to Iceberg tables, providing
    ACID transactions, time travel, and schema evolution capabilities.
    """

    catalog_name: str
    table_name: str
    warehouse_path: str
    demo_mode: bool = False
    asset_key: Optional[str] = None

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        asset_key = self.asset_key or "iceberg_vehicle_lakehouse"

        @dg.asset(
            key=asset_key,
            kinds={"iceberg", "lakehouse", "parquet"},
            deps=["raw_vehicle_telemetry"],
            metadata={
                "catalog": self.catalog_name,
                "table": self.table_name,
                "warehouse": self.warehouse_path,
                "business_unit": "JLR Data Platform",
                "format": "Iceberg with Parquet",
            },
            group_name="lakehouse",
        )
        def vehicle_analytics_iceberg(
            context: dg.AssetExecutionContext,
            raw_vehicle_telemetry: pd.DataFrame
        ) -> dict:
            """
            Writes vehicle telemetry to Apache Iceberg table.

            Iceberg provides:
            - ACID transactions on data lakes
            - Time travel (query historical snapshots)
            - Schema evolution without rewrites
            - Efficient metadata management
            - Hidden partitioning
            """
            if self.demo_mode:
                # Demo mode: simulate Iceberg write
                context.log.info("Running in demo mode - simulating Iceberg table write")
                context.log.info(f"Catalog: {self.catalog_name}")
                context.log.info(f"Table: {self.table_name}")
                context.log.info(f"Warehouse: {self.warehouse_path}")

                # Simulate partitioning by date
                if 'timestamp' in raw_vehicle_telemetry.columns:
                    raw_vehicle_telemetry['date'] = pd.to_datetime(
                        raw_vehicle_telemetry['timestamp']
                    ).dt.date

                record_count = len(raw_vehicle_telemetry)
                context.log.info(f"Writing {record_count} records to Iceberg table")

                # Simulate snapshot creation
                snapshot_id = hash(str(pd.Timestamp.now()))

                context.add_output_metadata({
                    "record_count": record_count,
                    "snapshot_id": abs(snapshot_id),
                    "partitions": "date (day)",
                    "format": "Parquet",
                    "compression": "snappy",
                })

                return {
                    "record_count": record_count,
                    "snapshot_id": abs(snapshot_id),
                    "table": f"{self.catalog_name}.{self.table_name}",
                }
            else:
                # Production mode: actually write to Iceberg
                from pyiceberg.catalog import load_catalog
                from pyiceberg.schema import Schema
                from pyiceberg.types import (
                    NestedField,
                    StringType,
                    TimestampType,
                    DoubleType,
                    IntegerType,
                )

                context.log.info(f"Writing to Iceberg table: {self.catalog_name}.{self.table_name}")

                # Load catalog
                catalog = load_catalog(self.catalog_name)

                # Define schema
                schema = Schema(
                    NestedField(1, "vin", StringType(), required=True),
                    NestedField(2, "timestamp", TimestampType(), required=True),
                    NestedField(3, "latitude", DoubleType()),
                    NestedField(4, "longitude", DoubleType()),
                    NestedField(5, "engine_temp_celsius", DoubleType()),
                    NestedField(6, "rpm", IntegerType()),
                    NestedField(7, "fuel_level_pct", DoubleType()),
                    NestedField(8, "battery_voltage", DoubleType()),
                    NestedField(9, "mileage_km", DoubleType()),
                )

                # Create or load table
                try:
                    table = catalog.load_table(self.table_name)
                except:
                    table = catalog.create_table(
                        self.table_name,
                        schema=schema,
                        location=f"{self.warehouse_path}/{self.table_name}",
                    )

                # Write data with ACID guarantees
                table.append(raw_vehicle_telemetry)

                snapshot = table.current_snapshot()
                context.log.info(f"Written to snapshot: {snapshot.snapshot_id}")

                return {
                    "record_count": len(raw_vehicle_telemetry),
                    "snapshot_id": snapshot.snapshot_id,
                    "table": self.table_name,
                }

        @dg.asset_check(asset=asset_key, description="Validates Iceberg table write")
        def validate_iceberg_write(vehicle_analytics_iceberg: dict) -> dg.AssetCheckResult:
            """Validates that data was written to Iceberg table successfully."""
            has_snapshot = "snapshot_id" in vehicle_analytics_iceberg
            record_count = vehicle_analytics_iceberg.get("record_count", 0)

            return dg.AssetCheckResult(
                passed=has_snapshot and record_count > 0,
                description="Iceberg table write validation",
                metadata={
                    "snapshot_id": vehicle_analytics_iceberg.get("snapshot_id"),
                    "record_count": record_count,
                }
            )

        return dg.Definitions(
            assets=[vehicle_analytics_iceberg],
            asset_checks=[validate_iceberg_write],
        )
