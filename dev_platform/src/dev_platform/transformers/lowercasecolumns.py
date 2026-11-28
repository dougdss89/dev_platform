from pyspark.sql import DataFrame

from dev_platform.core.common.transformer import BaseTransformer


class LowercaseColumnNames(BaseTransformer):
    """Renames columns to their lowercase form.

    - ``columns``: names to lowercase (matched case-insensitively; absent ones are ignored).
      When omitted, every column of the DataFrame is renamed.
    """

    def __init__(self, columns: list[str] | None = None):
        self._columns = None if columns is None else {col_name.lower() for col_name in columns}

    def transform(self, df: DataFrame) -> DataFrame:
        return df.toDF(
            *[
                col_name.lower() if self._columns is None or col_name.lower() in self._columns else col_name
                for col_name in df.columns
            ]
        )
