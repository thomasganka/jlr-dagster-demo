import dagster as dg
import pandas as pd
from typing import Optional, TYPE_CHECKING

if TYPE_CHECKING:
    from dagster_gcp import GCSResource

class GcsVehicleTelemetryIngestion(dg.Component, dg.Model, dg.Resolvable):
    """Ingest vehicle telemetry data from Google Cloud Storage.

    This component ingests CSV files containing vehicle telemetry data (GPS coordinates,
    engine diagnostics, battery status, etc.) from GCS buckets and stores them as
    intermediate Pandas DataFrames for downstream processing.
    """

    bucket_name: str
    object_path: str
    demo_mode: bool = False
    asset_key: Optional[str] = None

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        asset_key = self.asset_key or "raw_vehicle_telemetry"

        @dg.asset(
            key=asset_key,
            kinds={"gcs", "csv", "pandas"},
            metadata={
                "source": "Google Cloud Storage",
                "data_type": "Vehicle Telemetry",
                "business_unit": "JLR Connected Vehicle Platform",
                "update_frequency": "Real-time",
                "data_classification": "Confidential",
            },
            group_name="raw_ingestion",
        )
        def vehicle_telemetry_from_gcs(context: dg.AssetExecutionContext) -> pd.DataFrame:
            """Ingests raw vehicle telemetry data from GCS bucket.

            Contains:
            - Vehicle VIN (anonymized)
            - Timestamp
            - GPS coordinates (lat/long)
            - Engine diagnostics (temperature, RPM, fuel level)
            - Battery status (for EVs)
            - Mileage
            """
            if self.demo_mode:
                # Demo mode: generate synthetic data
                context.log.info("Running in demo mode - generating synthetic telemetry data")
                data = {
                    'vin': [f'JLR{i:06d}' for i in range(1000)],
                    'timestamp': pd.date_range('2025-01-01', periods=1000, freq='1min'),
                    'latitude': [51.5074 + (i * 0.001) for i in range(1000)],
                    'longitude': [-0.1278 + (i * 0.001) for i in range(1000)],
                    'engine_temp_celsius': [85 + (i % 20) for i in range(1000)],
                    'rpm': [2000 + (i % 3000) for i in range(1000)],
                    'fuel_level_pct': [100 - (i % 100) for i in range(1000)],
                    'battery_voltage': [12.5 + (i % 2) for i in range(1000)],
                    'mileage_km': [10000 + i * 10 for i in range(1000)],
                }
                df = pd.DataFrame(data)
            else:
                # Production mode: read from GCS
                from dagster_gcp import GCSResource
                from google.cloud import storage

                context.log.info(f"Reading telemetry data from gs://{self.bucket_name}/{self.object_path}")
                gcs_resource = context.resources.gcs
                gcs_client = gcs_resource.get_client()
                bucket = gcs_client.bucket(self.bucket_name)
                blob = bucket.blob(self.object_path)
                content = blob.download_as_string()
                df = pd.read_csv(pd.io.common.BytesIO(content))

            context.log.info(f"Loaded {len(df)} telemetry records")
            return df

        @dg.asset_check(asset=asset_key, description="Validates telemetry data quality")
        def validate_telemetry_data(vehicle_telemetry_from_gcs: pd.DataFrame) -> dg.AssetCheckResult:
            """Validates that telemetry data meets quality requirements."""
            issues = []

            if vehicle_telemetry_from_gcs.empty:
                issues.append("Dataset is empty")

            if 'vin' in vehicle_telemetry_from_gcs.columns:
                null_vins = vehicle_telemetry_from_gcs['vin'].isnull().sum()
                if null_vins > 0:
                    issues.append(f"Found {null_vins} records with null VIN")

            if 'timestamp' in vehicle_telemetry_from_gcs.columns:
                null_timestamps = vehicle_telemetry_from_gcs['timestamp'].isnull().sum()
                if null_timestamps > 0:
                    issues.append(f"Found {null_timestamps} records with null timestamp")

            passed = len(issues) == 0
            return dg.AssetCheckResult(
                passed=passed,
                description="Validates telemetry data has required fields and no nulls in critical columns",
                metadata={
                    "total_records": len(vehicle_telemetry_from_gcs),
                    "issues": ", ".join(issues) if issues else "None",
                }
            )

        # Only create GCS resource if not in demo mode
        resources = {}
        if not self.demo_mode:
            from dagster_gcp import GCSResource
            resources["gcs"] = GCSResource(project=self.bucket_name.split('-')[0])

        return dg.Definitions(
            assets=[vehicle_telemetry_from_gcs],
            asset_checks=[validate_telemetry_data],
            resources=resources,
        )
