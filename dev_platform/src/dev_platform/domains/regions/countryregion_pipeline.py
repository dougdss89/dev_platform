import pyspark.sql.functions as F
from pyspark.sql.session import SparkSession

from dev_platform.core.common.pipeline import Pipeline
from dev_platform.core.common.reader import LoggingReader, TableReader, VolumeParquetReader
from dev_platform.core.common.transformer import LoggingTransformer
from dev_platform.core.common.writers import LoggingWriter, TableMergeWriter, TableWriter
from dev_platform.transformers.audit import AuditTransformer
from dev_platform.transformers.cleaning import CleanStringsTransformer
from dev_platform.transformers.dedup import DeduplicateTransformer
from dev_platform.transformers.filters import FilterInvalidTransformer
from dev_platform.transformers.metadata import DropColumnsTransformer, MetadataTransformer

RAW_METADATA_COLUMNS = [
    "inserted_date",
    "modified_date",
    "eltversion",
    "_rescued_data",
    "extracted_date",
    "__metadata__",
]


def build_countryregion_raw_ingestion(
    spark: SparkSession,
    catalog: str,
    landing_catalog: str = "example",
) -> Pipeline:
    """Pipeline ingestion data from landing layer to countryregion bronze table
    persists data as-is, adding only metadata columns from ingestion.
    """

    return Pipeline(
        name="countryregion_landing_to_raw",
        reader=LoggingReader(
            VolumeParquetReader.for_landing(
                spark,
                catalog=landing_catalog,
                dataset="countryregion",
                options={"mergeSchema": "true"},
            )
        ),
        transformers=[
            LoggingTransformer(MetadataTransformer(dataset="countryregion")),
            LoggingTransformer(AuditTransformer(layer="raw")),
        ],
        writer=LoggingWriter(
            TableWriter(
                spark,
                table=f"{catalog}.raw.countryregion",
                mode="append",
                options={"mergeSchema": "true"},
            )
        ),
    )


def build_countryregion_trusted(
    spark: SparkSession,
    catalog: str,
) -> Pipeline:
    """Pipeline ingestion data from raw to trusted countryregion table"""

    return Pipeline(
        name="countryregion_raw_to_trusted",
        reader=LoggingReader(
            TableReader(spark, table=f"{catalog}.raw.countryregion"),
        ),
        transformers=[
            LoggingTransformer(DeduplicateTransformer(["territoryid"])),
            LoggingTransformer(FilterInvalidTransformer(rules=[F.col("territoryid").isNotNull()])),
            LoggingTransformer(
                CleanStringsTransformer(
                    [
                        "name",
                        "group",
                        "countryregioncode",
                    ]
                )
            ),
            LoggingTransformer(
                DropColumnsTransformer(
                    [
                        RAW_METADATA_COLUMNS,
                    ]
                )
            ),
        ],
        writer=LoggingWriter(
            TableMergeWriter(
                spark,
                table=f"{catalog}.trusted.countryregion",
                merge_key="territoryid",
                schema_evolution=True,
                cluster_by=["countryregioncode", "group"],
            )
        ),
    )
