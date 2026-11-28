"""Entrypoint (composition root) — customer landing -> raw.

"Impure" edge of the pattern: this is the ONLY place that resolves the
SparkSession and reads job parameters. No business logic lives here — it only
wires the factory and triggers ``.run()``. DABs invokes this entry point via
``python_wheel_task``, passing the catalog as a positional argument (sys.argv[1]) and,
optionally, the landing catalog that hosts the landing volume (sys.argv[2], default "example").
"""

import sys

from pyspark.sql import SparkSession

from dev_platform.domains.humanresources.hr_salesperson_pipeline import build_hr_salesperson_raw_ingestion


def main() -> None:
    catalog = sys.argv[1]
    landing_catalog = sys.argv[2] if len(sys.argv) > 2 else "example"
    spark = SparkSession.builder.getOrCreate()
    build_hr_salesperson_raw_ingestion(spark, catalog, landing_catalog).run()


if __name__ == "__main__":
    main()
