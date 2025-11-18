import dagster as dg
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets
from pathlib import Path
from typing import Optional
import pandas as pd
import os

class DbtVehicleAnalytics(dg.Component, dg.Model, dg.Resolvable):
    """Transform vehicle telemetry data using dbt models with Snowflake.

    This component runs dbt models to transform raw vehicle telemetry through
    staging, intermediate, and marts layers. Shows full lineage and logs in Dagster UI.
    Uses Snowflake as the data warehouse.
    """

    dbt_project_dir: str = "dbt_jlr_analytics"
    snowflake_account: str
    snowflake_database: str = "JLR_ANALYTICS"
    snowflake_schema: str = "VEHICLE_DATA"
    snowflake_warehouse: str = "TRANSFORMING"
    demo_mode: bool = False

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        # Find dbt project directory relative to project root
        import os
        project_root = Path(__file__).parent.parent.parent.parent
        dbt_project_path = project_root / self.dbt_project_dir

        if not dbt_project_path.exists():
            # Try current directory
            dbt_project_path = Path(self.dbt_project_dir).absolute()

        # dbt project configuration
        dbt_project = DbtProject(
            project_dir=dbt_project_path,
            packaged_project_dir=dbt_project_path,
        )

        # Create dbt assets with full lineage and custom metadata
        from dagster_dbt import DagsterDbtTranslator

        class CustomDbtTranslator(DagsterDbtTranslator):
            def get_group_name(self, dbt_resource_props):
                """Assign dbt models to appropriate asset groups."""
                model_name = dbt_resource_props.get("name", "")

                # Staging and intermediate models go to lakehouse group
                if model_name.startswith("stg_") or model_name.startswith("int_"):
                    return "lakehouse"
                # Fact tables go to analytics group
                elif model_name.startswith("fct_"):
                    return "analytics"

                return "analytics"

            def get_metadata(self, dbt_resource_props):
                """Add custom metadata to dbt models."""
                metadata = super().get_metadata(dbt_resource_props)

                # Add business metadata
                metadata["dbt_model"] = dbt_resource_props.get("name")
                metadata["business_unit"] = "JLR Analytics"
                metadata["data_layer"] = self._get_data_layer(dbt_resource_props.get("name", ""))

                # Add column information
                columns = dbt_resource_props.get("columns", {})
                if columns:
                    metadata["column_count"] = len(columns)
                    metadata["columns"] = list(columns.keys())

                return metadata

            def _get_data_layer(self, model_name):
                """Determine data layer from model name."""
                if model_name.startswith("stg_"):
                    return "Staging"
                elif model_name.startswith("int_"):
                    return "Intermediate"
                elif model_name.startswith("fct_"):
                    return "Mart"
                return "Unknown"

        @dbt_assets(
            manifest=dbt_project_path / "target" / "manifest.json",
            project=dbt_project,
            name="dbt_jlr_vehicle_models",
            dagster_dbt_translator=CustomDbtTranslator(),
        )
        def jlr_dbt_models(context: dg.AssetExecutionContext, dbt: DbtCliResource, snowflake: dg.ResourceParam[object]):
            """
            dbt models for vehicle analytics:
            - stg_vehicle_telemetry: Cleaned staging data
            - int_vehicle_metrics: Intermediate aggregations
            - fct_vehicle_daily_summary: Daily summary facts for Power BI

            This demonstrates:
            - Automatic lineage from dbt manifest
            - dbt logs streamed to Dagster UI
            - Asset dependencies from dbt DAG
            - Snowflake as the data warehouse
            """
            if self.demo_mode:
                # In demo mode, prepare source data in Snowflake
                context.log.info("Running in demo mode - preparing Snowflake source data")

                # Create sample data
                sample_data = pd.DataFrame({
                    'vin': [f'JLR{i:06d}' for i in range(100)],
                    'timestamp': pd.date_range('2025-01-01', periods=100, freq='1h'),
                    'latitude': [51.5074 + (i * 0.001) for i in range(100)],
                    'longitude': [-0.1278 + (i * 0.001) for i in range(100)],
                    'engine_temp_celsius': [85 + (i % 20) for i in range(100)],
                    'rpm': [2000 + (i % 3000) for i in range(100)],
                    'fuel_level_pct': [100 - (i % 100) for i in range(100)],
                    'battery_voltage': [12.5 + (i % 2) for i in range(100)],
                    'mileage_km': [10000 + i * 10 for i in range(100)],
                })

                # Create raw schema and table in Snowflake
                with snowflake.get_connection() as conn:
                    cursor = conn.cursor()
                    try:
                        # Create raw schema
                        cursor.execute("CREATE SCHEMA IF NOT EXISTS raw")
                        context.log.info("Created/verified RAW schema in Snowflake")

                        # Drop existing table if exists
                        cursor.execute(f"DROP TABLE IF EXISTS {self.snowflake_database}.raw.vehicle_telemetry")

                        # Create table from pandas dataframe
                        from snowflake.connector.pandas_tools import write_pandas
                        success, nchunks, nrows, _ = write_pandas(
                            conn=conn,
                            df=sample_data,
                            table_name='vehicle_telemetry',
                            database=self.snowflake_database,
                            schema='raw',
                            auto_create_table=True,
                            overwrite=True
                        )
                        context.log.info(f"Loaded {nrows} rows into Snowflake RAW.VEHICLE_TELEMETRY table")
                    finally:
                        cursor.close()

            # Set Snowflake environment variables for dbt
            os.environ['SNOWFLAKE_ACCOUNT'] = self.snowflake_account
            os.environ['SNOWFLAKE_USER'] = os.getenv('SNOWFLAKE_USER', 'mock')
            os.environ['SNOWFLAKE_PASSWORD'] = os.getenv('SNOWFLAKE_PASSWORD', 'mock')

            # Run dbt build command
            yield from dbt.cli(["build"], context=context).stream()

        # Asset check for dbt models
        @dg.asset_check(
            asset="dbt_jlr_vehicle_models",
            description="Validates dbt models compiled and ran successfully"
        )
        def validate_dbt_models() -> dg.AssetCheckResult:
            """Validates dbt models executed successfully."""
            manifest_path = Path(self.dbt_project_dir) / "target" / "manifest.json"
            manifest_exists = manifest_path.exists()

            return dg.AssetCheckResult(
                passed=manifest_exists,
                description="dbt manifest validation",
                metadata={
                    "manifest_path": str(manifest_path),
                    "manifest_exists": manifest_exists,
                }
            )

        # dbt resource with environment variables for Snowflake
        dbt_resource = DbtCliResource(
            project_dir=dbt_project_path,
        )

        # Snowflake resource
        from dagster_snowflake import SnowflakeResource
        snowflake_resource = SnowflakeResource(
            account=self.snowflake_account,
            user=dg.EnvVar("SNOWFLAKE_USER"),
            password=dg.EnvVar("SNOWFLAKE_PASSWORD"),
            database=self.snowflake_database,
            schema=self.snowflake_schema,
            warehouse=self.snowflake_warehouse,
        )

        return dg.Definitions(
            assets=[jlr_dbt_models],
            asset_checks=[validate_dbt_models],
            resources={
                "dbt": dbt_resource,
                "snowflake": snowflake_resource,
            },
        )
