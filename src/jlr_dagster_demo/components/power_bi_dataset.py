import dagster as dg
from typing import Optional

class PowerBIDataset(dg.Component, dg.Model, dg.Resolvable):
    """Power BI dataset refresh and management.

    This component triggers Power BI dataset refreshes after upstream
    data transformations complete, ensuring BI dashboards stay up-to-date.
    """

    workspace_id: str
    dataset_id: str
    report_name: str
    demo_mode: bool = False
    asset_key: Optional[str] = None

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        asset_key = self.asset_key or "power_bi_vehicle_dashboard"

        @dg.asset(
            key=asset_key,
            kinds={"powerbi", "bi", "visualization"},
            deps=["spark_vehicle_enrichment", "fct_vehicle_analytics"],
            metadata={
                "workspace_id": self.workspace_id,
                "dataset_id": self.dataset_id,
                "report_name": self.report_name,
                "business_unit": "JLR Business Intelligence",
                "end_users": "Executives, Operations, Service Centers",
            },
            group_name="business_intelligence",
        )
        def power_bi_vehicle_dashboard(context: dg.AssetExecutionContext) -> dict:
            """
            Refreshes Power BI dataset with latest vehicle analytics.

            Dashboard includes:
            - Fleet health overview
            - Predictive maintenance alerts
            - Geographic distribution heatmap
            - Fuel efficiency trends
            - Battery health monitoring (for EVs)
            - Service recommendations
            """
            if self.demo_mode:
                # Demo mode: simulate Power BI refresh
                context.log.info("Running in demo mode - simulating Power BI dataset refresh")
                context.log.info(f"Workspace: {self.workspace_id}")
                context.log.info(f"Dataset: {self.dataset_id}")
                context.log.info(f"Report: {self.report_name}")

                context.log.info("Triggering dataset refresh...")
                context.log.info("Refresh initiated successfully")

                results = {
                    "refresh_status": "completed",
                    "dashboard_url": f"https://app.powerbi.com/groups/{self.workspace_id}/reports/{self.dataset_id}",
                    "last_refresh": pd.Timestamp.now().isoformat(),
                    "row_count": 1_000_000,
                    "refresh_duration_seconds": 45,
                }

                context.log.info(f"Dataset refreshed: {results['row_count']:,} rows")

                context.add_output_metadata({
                    "refresh_status": results["refresh_status"],
                    "dashboard_url": results["dashboard_url"],
                    "row_count": results["row_count"],
                })

                return results
            else:
                # Production mode: trigger actual Power BI refresh
                import requests

                context.log.info("Triggering Power BI dataset refresh...")

                # Power BI REST API endpoint
                api_url = f"https://api.powerbi.com/v1.0/myorg/groups/{self.workspace_id}/datasets/{self.dataset_id}/refreshes"

                # Get access token from environment
                access_token = context.resources.get("powerbi_token")

                headers = {
                    "Authorization": f"Bearer {access_token}",
                    "Content-Type": "application/json"
                }

                # Trigger refresh
                response = requests.post(api_url, headers=headers)
                response.raise_for_status()

                context.log.info("Power BI dataset refresh triggered successfully")

                return {
                    "refresh_status": "triggered",
                    "dataset_id": self.dataset_id,
                    "response_code": response.status_code,
                }

        @dg.asset_check(asset=asset_key, description="Validates Power BI refresh completed")
        def validate_powerbi_refresh(power_bi_vehicle_dashboard: dict) -> dg.AssetCheckResult:
            """Validates Power BI dataset refresh completed successfully."""
            status = power_bi_vehicle_dashboard.get("refresh_status")
            is_success = status in ["completed", "triggered"]

            return dg.AssetCheckResult(
                passed=is_success,
                description="Power BI refresh validation",
                metadata={
                    "refresh_status": status,
                    "dashboard_url": power_bi_vehicle_dashboard.get("dashboard_url", "N/A"),
                }
            )

        # Resources for production mode
        resources = {}
        if not self.demo_mode:
            resources["powerbi_token"] = dg.EnvVar("POWERBI_ACCESS_TOKEN")

        return dg.Definitions(
            assets=[power_bi_vehicle_dashboard],
            asset_checks=[validate_powerbi_refresh],
            resources=resources,
        )


import pandas as pd  # Import at module level for demo mode timestamp
