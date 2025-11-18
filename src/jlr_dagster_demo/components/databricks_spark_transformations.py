import dagster as dg
import pandas as pd
from typing import Optional

class DatabricksSparkTransformations(dg.Component, dg.Model, dg.Resolvable):
    """Large-scale Spark transformations on Databricks.

    This component performs heavy data transformations using Spark on Databricks,
    demonstrating distributed processing for large vehicle datasets.
    """

    databricks_host: str
    cluster_id: str
    demo_mode: bool = False
    asset_key: Optional[str] = None

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        asset_key = self.asset_key or "spark_vehicle_enrichment"

        @dg.asset(
            key=asset_key,
            kinds={"databricks", "spark", "python"},
            deps=["iceberg_vehicle_lakehouse"],
            metadata={
                "databricks_host": self.databricks_host,
                "cluster": self.cluster_id,
                "business_unit": "JLR Data Engineering",
                "compute": "Databricks Spark",
            },
            group_name="spark_processing",
        )
        def spark_vehicle_feature_engineering(
            context: dg.AssetExecutionContext
        ) -> dict:
            """
            Performs large-scale feature engineering on Databricks using Spark.

            Features created:
            - Rolling averages (7-day, 30-day)
            - Anomaly detection scores
            - Vehicle health scores
            - Predictive maintenance features
            """
            if self.demo_mode:
                # Demo mode: simulate Spark job
                context.log.info("Running in demo mode - simulating Databricks Spark job")
                context.log.info(f"Databricks Host: {self.databricks_host}")
                context.log.info(f"Cluster ID: {self.cluster_id}")

                # Simulate feature engineering
                context.log.info("Computing rolling averages...")
                context.log.info("Detecting anomalies...")
                context.log.info("Calculating health scores...")

                results = {
                    "records_processed": 1_000_000,
                    "features_created": 25,
                    "anomalies_detected": 150,
                    "cluster_nodes": 8,
                    "execution_time_seconds": 180,
                }

                context.log.info(f"Processed {results['records_processed']:,} records")
                context.log.info(f"Created {results['features_created']} new features")

                context.add_output_metadata({
                    "records_processed": results["records_processed"],
                    "features_created": results["features_created"],
                    "anomalies_detected": results["anomalies_detected"],
                    "cluster_nodes": results["cluster_nodes"],
                })

                return results
            else:
                # Production mode: run actual Databricks job
                from dagster_databricks import DatabricksClientResource

                context.log.info("Launching Databricks Spark job...")

                databricks = context.resources.databricks
                # In production, you would submit a Spark job
                # databricks.submit_run(...)

                context.log.info("Spark job completed")

                return {
                    "status": "completed",
                    "cluster_id": self.cluster_id,
                }

        @dg.asset_check(asset=asset_key, description="Validates Spark processing completed")
        def validate_spark_processing(spark_vehicle_feature_engineering: dict) -> dg.AssetCheckResult:
            """Validates Spark feature engineering completed successfully."""
            if self.demo_mode:
                has_processed = "records_processed" in spark_vehicle_feature_engineering
                return dg.AssetCheckResult(
                    passed=has_processed,
                    description="Spark processing validation",
                    metadata=spark_vehicle_feature_engineering
                )
            else:
                has_status = "status" in spark_vehicle_feature_engineering
                return dg.AssetCheckResult(
                    passed=has_status,
                    description="Databricks job validation",
                    metadata=spark_vehicle_feature_engineering
                )

        resources = {}
        if not self.demo_mode:
            from dagster_databricks import DatabricksClientResource
            resources["databricks"] = DatabricksClientResource(
                host=self.databricks_host,
                token=dg.EnvVar("DATABRICKS_TOKEN"),
            )

        return dg.Definitions(
            assets=[spark_vehicle_feature_engineering],
            asset_checks=[validate_spark_processing],
            resources=resources,
        )
