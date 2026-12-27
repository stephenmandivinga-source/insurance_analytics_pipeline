# Utils casting: safe try_cast helpers (unconvertible → NULL, caught downstream by constraints.py rules); SQL type whitelist blocks injection.
import re

from pyspark.sql import functions as F


_ALLOWED_TYPES = re.compile(
    r"^(string|boolean|tinyint|smallint|int|bigint|long|float|real|double"
    r"|date|timestamp|decimal\(\s*\d+\s*(,\s*\d+\s*)?\))$",
    re.IGNORECASE,
)


def _validated_type(data_type):
    """Return data_type unchanged if it is a whitelisted SQL type expression."""
    candidate = str(data_type).strip()
    if not _ALLOWED_TYPES.match(candidate):
        raise ValueError(
            f"Unsupported cast type {data_type!r}. Allowed: string, boolean, "
            "tinyint, smallint, int, bigint, long, float, real, double, date, "
            "timestamp, decimal(p) or decimal(p, s)."
        )
    return candidate

def try_cast(column, data_type, alias=None):
    """try_cast a column to an explicit type (NULL on failure); `alias` renames the output column."""
    return F.expr(f"try_cast(`{column}` AS {_validated_type(data_type)})").alias(
        alias or column
    )

def try_cast_timestamp_with_format(
    column, timestamp_format="yyyy-MM-dd'T'HH:mm:ss'Z'", alias=None
):
    """Parse a timestamp with an explicit format; NULL when the string does not match."""
    return F.try_to_timestamp(F.expr(f"`{column}`"), F.lit(timestamp_format)).alias(
        alias or column
    )



def cast_to_string(column):
    """Explicitly type identifiers / descriptions as STRING."""
    return try_cast(column, "string")


def cast_to_integer(column):
    """Cast whole numbers (IDs, months, scores). NULL on failure."""
    return try_cast(column, "int")


def cast_to_double(column):
    """Cast percentages / indexes. NULL on failure."""
    return try_cast(column, "double")


def cast_to_date(column):
    """Cast ISO-8601 dates. NULL on failure."""
    return try_cast(column, "date")


def cast_to_date_time(column):
    """Cast ISO-8601 timestamps. NULL on failure."""
    return try_cast(column, "timestamp")


def cast_to_decimal(column, precision=18, scale=2):
    """Cast currency amounts to DECIMAL(precision, scale); default (18, 2) for ZAR."""
    return try_cast(column, f"decimal({precision}, {scale})")
