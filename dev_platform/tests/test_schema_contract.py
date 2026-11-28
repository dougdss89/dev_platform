"""Schema contract — asserts columns and types of the customer trusted output.

Applies the factory's transformer chain (without reader/writer) to a raw-like
DataFrame and verifies the trusted contract: long key, string phonenumber,
boolean HomeOwnerFlag, and no leftover source metadata columns.
"""

import datetime as dt
from unittest.mock import MagicMock

from pyspark.sql import SparkSession
from pyspark.sql.types import DateType, LongType, StringType, StructField, StructType

from dev_platform.domains.customer.pipeline import RAW_METADATA_COLUMNS, build_customer_trusted


def test_trusted_schema_contract(spark: SparkSession):
    base_fields = [
        StructField("customerid", LongType()),
        StructField("emailaddress", StringType()),
        StructField("city", StringType()),
        StructField("statename", StringType()),
        StructField("firstname", StringType()),
        StructField("lastname", StringType()),
        StructField("phonenumber", StringType()),
        StructField("homeownerflag", StringType()),
        StructField("yearlyincome", StringType()),
        StructField("birthdate", DateType()),
        StructField("maritalstatus", StringType()),
        StructField("gender", StringType()),
    ]
    # Some metadata columns (e.g. YearlyIncome) are also real source columns above:
    # adding them twice would make every reference to them ambiguous (names are compared
    # lowercase because the pipeline lowercases every column name).
    declared = {f.name.lower() for f in base_fields}
    extra_metadata = [c for c in RAW_METADATA_COLUMNS if c.lower() not in declared]
    schema = StructType(base_fields + [StructField(c, StringType()) for c in extra_metadata])
    row = (
        1,
        "a@b.com",
        "NY",
        "NY",
        "john",
        "doe",
        "230-555-0191",
        "true",
        "50001-75000",
        dt.date(1990, 1, 1),
        "M",
        "M",
    ) + tuple("x" for _ in extra_metadata)
    df = spark.createDataFrame([row], schema)

    # reader/writer are not exercised; only the factory's transformer list is tested.
    pipeline = build_customer_trusted(MagicMock(), "advworks_dev")
    for transformer in pipeline.transformers:
        df = transformer.transform(df)

    dtypes = dict(df.dtypes)
    assert dtypes["customerid"] == "bigint"
    assert dtypes["phonenumber"] == "string"
    assert dtypes["HomeOwnerFlag"] == "boolean"
    assert dtypes["minincome"] == "decimal(18,2)"
    assert dtypes["maxincome"] == "decimal(18,2)"
    assert dtypes["BirthDate_age"] == "int"
    row = df.first()
    assert row is not None
    assert row["incomeclass"] == "middle"
    assert row["Gender"] == "male"
    assert row["MaritalStatus"] == "married"
    for col in RAW_METADATA_COLUMNS:
        assert col not in df.columns, f"source metadata column should not remain: {col}"
