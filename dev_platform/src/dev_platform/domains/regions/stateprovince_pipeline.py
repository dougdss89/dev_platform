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
from dev_platform.transformers.lowercasecolumns import LowercaseColumnNames
from dev_platform.transformers.metadata import DropColumnsTransformer, MetadataTransformer

RAW_METADATA_COLUMNS = [
    "inserted_date",
    "modified_date",
    "eltversion",
    "_rescued_data",
    "extracted_date",
    "__metadata__",
]


def build_stateprovince_raw_ingestion(
    spark: SparkSession,
    catalog: str,
    landing_catalog: str = "example",
) -> Pipeline:
    """Pipeline ingestion data from landing layer to Stateprovince bronze table
    persists data as-is, adding only metadata columns from ingestion.
    """

    return Pipeline(
        name="stateprovince_landing_to_raw",
        reader=LoggingReader(
            VolumeParquetReader.for_landing(
                spark,
                catalog=landing_catalog,
                dataset="stateprovince",
                options={"mergeSchema": "true"},
            )
        ),
        transformers=[
            LoggingTransformer(MetadataTransformer(dataset="stateprovince")),
            LoggingTransformer(AuditTransformer(layer="raw")),
        ],
        writer=LoggingWriter(
            TableWriter(
                spark,
                table=f"{catalog}.raw.stateprovince",
                mode="append",
                options={"mergeSchema": "true"},
            )
        ),
    )


def build_stateprovince_trusted(
    spark: SparkSession,
    catalog: str,
) -> Pipeline:
    """Pipeline ingestion data from raw to trusted stateprovince table"""

    return Pipeline(
        name="stateprovince_raw_to_trusted",
        reader=LoggingReader(
            TableReader(spark, table=f"{catalog}.raw.stateprovince"),
        ),
        transformers=[
            LoggingTransformer(DeduplicateTransformer(["stateprovinceid"])),
            LoggingTransformer(FilterInvalidTransformer(rules=[F.col("stateprovinceid").isNotNull()])),
            LoggingTransformer(
                CleanStringsTransformer(
                    [
                        "CountryRegionCode",
                        "StateProvinceCode",
                        "name",
                    ]
                )
            ),
            LoggingTransformer(
                LowercaseColumnNames(
                    [
                        "CountryRegionCode",
                        "StateProvinceCode",
                    ]
                )
            ),
            LoggingTransformer(
                DropColumnsTransformer(
                    [
                        "CountryRegionCode",
                        "StateProvinceCode",
                        RAW_METADATA_COLUMNS,
                    ]
                )
            ),
        ],
        writer=LoggingWriter(
            TableMergeWriter(
                spark,
                table=f"{catalog}.trusted.stateprovince",
                merge_key="stateprovinceid",
                schema_evolution=True,
                cluster_by=["countryregioncode", "stateprovincecode"],
            )
        ),
    )
