from jlr_dagster_demo import examples
import dagster as dg

defs = dg.Definitions(
    assets=examples.example_defs.assets,
)
