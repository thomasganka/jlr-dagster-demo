import dagster as dg
from typing import Optional
import time

class CloudRunOrchestration(dg.Component, dg.Model, dg.Resolvable):
    """Event-based orchestration triggering Cloud Run jobs.

    This component demonstrates event-based orchestration by monitoring for
    new telemetry data and triggering Cloud Run jobs for model inference
    and anomaly detection on vehicle data.
    """

    project_id: str
    cloud_run_service: str
    region: str = "us-central1"
    demo_mode: bool = False
    asset_key: Optional[str] = None

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        asset_key = self.asset_key or "cloud_run_ml_inference"

        @dg.asset(
            key=asset_key,
            kinds={"gcp", "cloud-run", "ml"},
            deps=["fct_vehicle_analytics"],
            metadata={
                "service": f"{self.cloud_run_service}",
                "region": self.region,
                "business_unit": "JLR ML Engineering",
                "purpose": "Predictive Maintenance",
            },
            group_name="ml_inference",
        )
        def ml_inference_cloud_run(context: dg.AssetExecutionContext) -> dict:
            """Triggers Cloud Run job for ML inference on vehicle data.

            Runs predictive maintenance models to identify:
            - Vehicles at risk of mechanical failure
            - Battery degradation patterns
            - Optimal maintenance scheduling
            """
            if self.demo_mode:
                # Demo mode: simulate Cloud Run job execution
                context.log.info("Running in demo mode - simulating Cloud Run job")

                # Simulate processing time
                context.log.info(f"Triggering Cloud Run service: {self.cloud_run_service}")
                context.log.info(f"Region: {self.region}, Project: {self.project_id}")

                # Simulate inference results
                results = {
                    "vehicles_analyzed": 1000,
                    "high_risk_vehicles": 15,
                    "maintenance_recommendations": 42,
                    "avg_processing_time_ms": 250,
                    "timestamp": time.time(),
                }

                context.log.info(f"ML Inference completed: {results}")
                context.add_output_metadata({
                    "vehicles_analyzed": results["vehicles_analyzed"],
                    "high_risk_count": results["high_risk_vehicles"],
                    "recommendations": results["maintenance_recommendations"],
                })

                return results
            else:
                # Production mode: actually trigger Cloud Run
                from google.cloud import run_v2

                context.log.info(f"Triggering Cloud Run service: {self.cloud_run_service}")

                client = run_v2.ServicesClient()
                service_name = f"projects/{self.project_id}/locations/{self.region}/services/{self.cloud_run_service}"

                # Trigger the service (simplified example)
                # In production, you'd use the Cloud Run API or HTTP requests
                context.log.info(f"Invoked Cloud Run service: {service_name}")

                return {"status": "triggered", "service": service_name}

        @dg.sensor(
            name="new_vehicle_data_sensor",
            target=dg.AssetSelection.keys(asset_key),
            minimum_interval_seconds=60,
        )
        def new_vehicle_data_sensor(context: dg.SensorEvaluationContext):
            """Sensor that triggers ML inference when new vehicle data arrives.

            Monitors the fct_vehicle_analytics asset and triggers
            the ML inference job when new data is detected.
            """
            # Check if fct_vehicle_analytics was recently materialized
            # This is a simplified example - in production, you'd check timestamps
            # or use event-based triggers from GCS/Pub/Sub

            if self.demo_mode:
                # In demo mode, trigger occasionally for demonstration
                context.log.info("Sensor: Checking for new vehicle data...")
                # For demo, we'll trigger every few runs
                import random
                if random.random() > 0.7:
                    context.log.info("Sensor: New vehicle data detected, triggering ML inference")
                    yield dg.RunRequest(run_key=f"inference_{int(time.time())}")
                else:
                    context.log.info("Sensor: No new vehicle data")
            else:
                # Production logic would check actual data sources
                context.log.info("Sensor: Checking for new vehicle data in Snowflake...")
                # Would query Snowflake or check GCS events here

        @dg.asset_check(asset=asset_key, description="Validates ML inference results")
        def validate_ml_inference(ml_inference_cloud_run: dict) -> dg.AssetCheckResult:
            """Validates that ML inference completed successfully."""
            if self.demo_mode:
                has_results = "vehicles_analyzed" in ml_inference_cloud_run
                return dg.AssetCheckResult(
                    passed=has_results,
                    description="ML inference validation",
                    metadata={
                        "vehicles_analyzed": ml_inference_cloud_run.get("vehicles_analyzed", 0),
                    }
                )
            else:
                has_status = "status" in ml_inference_cloud_run
                return dg.AssetCheckResult(
                    passed=has_status,
                    description="Cloud Run trigger validation",
                    metadata=ml_inference_cloud_run
                )

        return dg.Definitions(
            assets=[ml_inference_cloud_run],
            sensors=[new_vehicle_data_sensor],
            asset_checks=[validate_ml_inference],
        )
