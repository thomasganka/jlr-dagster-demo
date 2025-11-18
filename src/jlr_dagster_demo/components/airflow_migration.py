import dagster as dg
from dagster_airlift.core import AirflowInstance, AirflowBasicAuthBackend, build_defs_from_airflow_instance
from typing import Optional


class AirflowMigration(dg.Component, dg.Model, dg.Resolvable):
    """Represents Airflow DAGs being migrated to Dagster using Airlift.

    This component uses dagster-airlift to observe and gradually migrate Airflow
    DAGs to Dagster. It provides:
    - Automatic representation of Airflow DAGs as Dagster jobs
    - Sensor for detecting and importing Airflow runs
    - Task-level and DAG-level asset mappings
    - Zero-downtime migration path

    Demo mode simulates the Airflow integration without requiring a real Airflow instance.
    """

    airflow_instance_name: str = "jlr_airflow"
    webserver_url: str = "http://localhost:8080"
    demo_mode: bool = False

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if self.demo_mode:
            # In demo mode, create mock Airflow assets to represent migration
            return self._build_demo_defs()
        else:
            # In production mode, connect to actual Airflow instance
            return self._build_production_defs()

    def _build_demo_defs(self) -> dg.Definitions:
        """Build demo definitions that simulate Airflow migration."""

        @dg.asset(
            key="airflow_vehicle_pipeline",
            kinds={"airflow", "airlift", "migration"},
            metadata={
                "airflow_instance": self.airflow_instance_name,
                "airflow_dag_id": "jlr_vehicle_pipeline",
                "migration_status": "Observing",
                "description": "Legacy Airflow DAG for vehicle data processing",
            },
            group_name="airflow_migration",
        )
        def airflow_vehicle_pipeline_dag(context: dg.AssetExecutionContext) -> dict:
            """
            Represents the complete Airflow DAG 'jlr_vehicle_pipeline'.

            This DAG is currently running in Airflow and being observed via Airlift.
            The migration workflow:
            1. Observe: Map Airflow DAG to Dagster (current phase)
            2. Migrate: Gradually move tasks to Dagster
            3. Cutover: Replace Airflow DAG with native Dagster job
            """
            context.log.info(f"Observing Airflow DAG: jlr_vehicle_pipeline")
            context.log.info(f"Instance: {self.airflow_instance_name}")
            context.log.info("Tasks: ingest_telemetry -> transform_data -> load_to_warehouse")

            return {
                "dag_id": "jlr_vehicle_pipeline",
                "status": "running_in_airflow",
                "task_count": 3,
                "migration_phase": "observe",
            }

        @dg.asset(
            key="airflow_ingest_telemetry_migrated",
            kinds={"airflow", "airlift", "migration"},
            metadata={
                "airflow_instance": self.airflow_instance_name,
                "airflow_dag_id": "jlr_vehicle_pipeline",
                "airflow_task_id": "ingest_telemetry",
                "migration_status": "Migrated",
                "migration_date": "2025-01-15",
            },
            group_name="airflow_migration",
        )
        def airflow_ingest_telemetry_migrated(
            context: dg.AssetExecutionContext,
        ) -> dict:
            """
            Task 'ingest_telemetry' from jlr_vehicle_pipeline - MIGRATED.

            This task has been successfully migrated from Airflow to Dagster.
            Now runs natively in Dagster with improved observability.
            """
            context.log.info("Executing migrated Airflow task: ingest_telemetry")
            context.log.info("Original DAG: jlr_vehicle_pipeline")
            context.log.info("Migration Status: Complete")

            return {
                "records_ingested": 50000,
                "source": "Migrated from Airflow",
                "migration_version": "1.0",
            }

        @dg.asset(
            key="airflow_transform_data_migrated",
            kinds={"airflow", "airlift", "migration"},
            deps=["airflow_ingest_telemetry_migrated"],
            metadata={
                "airflow_instance": self.airflow_instance_name,
                "airflow_dag_id": "jlr_vehicle_pipeline",
                "airflow_task_id": "transform_data",
                "migration_status": "In Progress",
                "migration_phase": "2/3",
            },
            group_name="airflow_migration",
        )
        def airflow_transform_data_migrated(
            context: dg.AssetExecutionContext,
        ) -> dict:
            """
            Task 'transform_data' from jlr_vehicle_pipeline - IN PROGRESS.

            This task is currently being migrated using Airlift.
            Running both Airflow and Dagster versions in parallel during transition.
            """
            context.log.info("Executing migrated Airflow task: transform_data")
            context.log.info("Running in parallel with Airflow version")

            return {
                "records_transformed": 50000,
                "source": "Migrated from Airflow",
                "parallel_execution": True,
            }

        @dg.asset(
            key="airflow_load_to_warehouse_pending",
            kinds={"airflow", "airlift", "migration"},
            deps=["airflow_transform_data_migrated"],
            metadata={
                "airflow_instance": self.airflow_instance_name,
                "airflow_dag_id": "jlr_vehicle_pipeline",
                "airflow_task_id": "load_to_warehouse",
                "migration_status": "Pending",
                "migration_phase": "3/3",
            },
            group_name="airflow_migration",
        )
        def airflow_load_to_warehouse_pending(
            context: dg.AssetExecutionContext,
        ) -> dict:
            """
            Task 'load_to_warehouse' from jlr_vehicle_pipeline - PENDING.

            This task is still fully running in Airflow, scheduled for migration next.
            """
            context.log.info("Task still running in Airflow")
            context.log.info("Scheduled for migration in Phase 3")

            return {
                "status": "pending_migration",
                "current_runtime": "Airflow",
                "target_runtime": "Dagster",
            }

        @dg.asset(
            key="airflow_ml_pipeline",
            kinds={"airflow", "airlift", "ml"},
            metadata={
                "airflow_instance": self.airflow_instance_name,
                "airflow_dag_id": "jlr_ml_pipeline",
                "migration_status": "Observing",
                "model_type": "Predictive Maintenance",
            },
            group_name="airflow_migration",
        )
        def airflow_ml_pipeline_dag(context: dg.AssetExecutionContext) -> dict:
            """
            ML training DAG from Airflow - being observed for migration.

            Demonstrates observing ML workflows from Airflow before migration.
            """
            context.log.info("Observing Airflow ML pipeline")
            context.log.info("DAG: jlr_ml_pipeline")

            return {
                "dag_id": "jlr_ml_pipeline",
                "status": "running_in_airflow",
                "pipeline_type": "ml_training",
            }

        @dg.asset(
            key="airflow_ml_model_training_migrated",
            kinds={"airflow", "airlift", "ml"},
            metadata={
                "airflow_instance": self.airflow_instance_name,
                "airflow_dag_id": "jlr_ml_pipeline",
                "airflow_task_id": "train_model",
                "migration_status": "Migrated",
                "model_type": "Predictive Maintenance",
            },
            group_name="airflow_migration",
        )
        def airflow_ml_model_training_migrated(
            context: dg.AssetExecutionContext,
        ) -> dict:
            """
            ML training task migrated from Airflow.

            Enhanced with Dagster ML features and experiment tracking.
            """
            context.log.info("Executing migrated ML training task")
            context.log.info("Original DAG: jlr_ml_pipeline")

            return {
                "model_accuracy": 0.94,
                "training_records": 100000,
                "model_version": "v2.1",
                "migrated_from": "Airflow",
            }

        # Asset checks for migration validation
        @dg.asset_check(
            asset="airflow_ingest_telemetry_migrated",
            description="Validates migrated task produces expected outputs"
        )
        def validate_migrated_task() -> dg.AssetCheckResult:
            """Validates that migrated Airflow task works correctly."""
            return dg.AssetCheckResult(
                passed=True,
                description="Migrated task validation",
                metadata={
                    "migration_status": "complete",
                    "validation": "passed",
                }
            )

        return dg.Definitions(
            assets=[
                airflow_vehicle_pipeline_dag,
                airflow_ingest_telemetry_migrated,
                airflow_transform_data_migrated,
                airflow_load_to_warehouse_pending,
                airflow_ml_pipeline_dag,
                airflow_ml_model_training_migrated,
            ],
            asset_checks=[validate_migrated_task],
        )

    def _build_production_defs(self) -> dg.Definitions:
        """Build production definitions that connect to real Airflow instance."""

        # Create Airflow instance connection
        airflow_instance = AirflowInstance(
            auth_backend=AirflowBasicAuthBackend(
                webserver_url=self.webserver_url,
                username=dg.EnvVar("AIRFLOW_USERNAME"),
                password=dg.EnvVar("AIRFLOW_PASSWORD"),
            ),
            name=self.airflow_instance_name,
        )

        # Build definitions from Airflow instance
        # This automatically creates:
        # - Sensor for detecting Airflow runs
        # - Jobs representing Airflow DAGs
        # - Assets mapped from Airflow tasks
        defs = build_defs_from_airflow_instance(
            airflow_instance=airflow_instance,
        )

        return defs
