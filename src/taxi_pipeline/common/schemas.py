"""Explicit schemas: the contract between layers. No schema inference anywhere."""

from pyspark.sql.types import StringType, StructField, StructType

from taxi_pipeline.common.source_contract import SOURCE_COLUMNS

# Bronze is read as strings on purpose: typing happens in silver, where values that fail
# to cast are caught by the validation rules instead of being silently nulled on read.
BRONZE_TRIPS_SCHEMA = StructType([StructField(c, StringType(), True) for c in SOURCE_COLUMNS])

COMMUNITY_AREAS_SCHEMA = StructType(
    [
        StructField("community_area", StringType(), False),
        StructField("community_area_name", StringType(), False),
        StructField("side", StringType(), True),
    ]
)
