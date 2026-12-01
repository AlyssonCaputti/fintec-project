"""Reconciliação do PL por série e dia, em Spark (BR-REC-01..08), gravada no export."""

from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as spark_functions
from pyspark.sql.types import BooleanType, DateType, IntegerType, StructField, StructType

from finflow.contracts.business_calendar import BusinessCalendar

SERIES_KEY = ("cnpj", "subclass_id")
STATUS_PRECEDENCE = (
    "GAP",
    "ORPHAN_REGISTRY",
    "STATUS_MISMATCH",
    "DIVERGENT",
    "EXPLAINED",
    "WITHIN_TOLERANCE",
    "MATCHED",
)
MATCHED_ABSOLUTE_TOLERANCE = 1.00
RELATIVE_TOLERANCE = 0.005
QUOTA_JUMP_THRESHOLD = 0.20
COME_COTAS_REASON = "COME_COTAS"
EIGHTEEN_PLACES = "decimal(38,18)"
CALENDAR_SCHEMA = StructType(
    [
        StructField("day", DateType(), False),
        StructField("business_days_up_to", IntegerType(), False),
        StructField("business_days_before", IntegerType(), False),
        StructField("is_come_cotas", BooleanType(), False),
    ]
)


def calendar_frame(spark: SparkSession, calendar: BusinessCalendar) -> DataFrame:
    """Um dia por linha com as contagens que reduzem 'dias úteis entre' a uma subtração."""
    come_cotas = {
        day
        for year in range(calendar.first_year, calendar.last_year + 1)
        for day in calendar.come_cotas_dates(year)
    }
    rows = []
    business_days = 0
    day = date(calendar.first_year, 1, 1)
    last_day = date(calendar.last_year, 12, 31)
    while day <= last_day:
        is_open = calendar.is_business_day(day)
        rows.append((day, business_days + int(is_open), business_days, day in come_cotas))
        business_days += int(is_open)
        day += timedelta(days=1)
    return spark.createDataFrame(rows, CALENDAR_SCHEMA)


def reconcile(
    fund_daily: DataFrame,
    registry: DataFrame,
    calendar: DataFrame,
    run_id: str,
) -> DataFrame:
    """Uma linha por dia a partir do segundo de cada série; contas em double, saída em 18 casas.

    A tolerância de 1,00 e de 0,5% decide status; o erro do double (~1e-7 sobre 1e9) não a
    alcança. Os valores gravados são indício (BR-REC-06), não contabilidade.
    """
    pairs = _consecutive_days(fund_daily)
    pairs = _with_business_days(pairs, calendar)
    pairs = _with_identity(pairs)
    pairs = _with_registry(pairs, registry)
    flags = _flags(pairs)
    flagged = pairs.withColumn("reconciliation_flags", flags)
    return flagged.select(
        *SERIES_KEY,
        "reference_date",
        "previous_reference_date",
        _status(flags).alias("reconciliation_status"),
        "reconciliation_flags",
        spark_functions.when(
            spark_functions.array_contains("reconciliation_flags", "EXPLAINED"),
            spark_functions.lit(COME_COTAS_REASON),
        ).alias("explained_reason"),
        "missing_business_days",
        "net_asset_value",
        "previous_net_asset_value",
        "quota_value",
        "previous_quota_value",
        "inflow",
        "outflow",
        "implied_flow",
        "reported_flow",
        "divergence",
        "relative_divergence",
        spark_functions.col("valid_from_file").alias("source_file_sha256"),
        spark_functions.col("previous_valid_from_file").alias("previous_source_file_sha256"),
        spark_functions.lit(run_id).alias("_run_id"),
        spark_functions.date_format("reference_date", "yyyy-MM").alias("reference_month"),
    )


def _consecutive_days(fund_daily: DataFrame) -> DataFrame:
    window = Window.partitionBy(*SERIES_KEY).orderBy("reference_date")
    base = fund_daily.select(
        *SERIES_KEY,
        "reference_date",
        "net_asset_value",
        "quota_value",
        "inflow",
        "outflow",
        "valid_from_file",
    )
    lagged = base
    for column in ("reference_date", "net_asset_value", "quota_value", "valid_from_file"):
        lagged = lagged.withColumn(
            f"previous_{column}",
            spark_functions.lag(column).over(window),
        )
    return lagged.where(spark_functions.col("previous_reference_date").isNotNull())


def _with_business_days(pairs: DataFrame, calendar: DataFrame) -> DataFrame:
    previous = calendar.select(
        spark_functions.col("day").alias("previous_reference_date"),
        spark_functions.col("business_days_up_to").alias("_previous_up_to"),
    )
    current = calendar.select(
        spark_functions.col("day").alias("reference_date"),
        spark_functions.col("business_days_before").alias("_current_before"),
        spark_functions.col("is_come_cotas"),
    )
    joined = pairs.join(
        spark_functions.broadcast(previous), "previous_reference_date", "left"
    ).join(spark_functions.broadcast(current), "reference_date", "left")
    return joined.withColumn(
        "missing_business_days",
        spark_functions.greatest(
            spark_functions.col("_current_before") - spark_functions.col("_previous_up_to"),
            spark_functions.lit(0),
        ),
    )


def _with_identity(pairs: DataFrame) -> DataFrame:
    """implícito = PL - PL anterior × cota / cota anterior, igual a (cotas' - cotas) × cota."""
    nav = spark_functions.col("net_asset_value").cast("double")
    previous_nav = spark_functions.col("previous_net_asset_value").cast("double")
    quota_ratio = spark_functions.col("quota_value").cast("double") / spark_functions.col(
        "previous_quota_value"
    ).cast("double")
    implied = nav - previous_nav * quota_ratio
    reported = spark_functions.coalesce(
        spark_functions.col("inflow"), spark_functions.lit(0)
    ) - spark_functions.coalesce(spark_functions.col("outflow"), spark_functions.lit(0))
    has_gap = spark_functions.col("missing_business_days") > 0
    divergence = implied - reported.cast("double")

    def only_without_gap(value: spark_functions.Column) -> spark_functions.Column:
        return spark_functions.when(~has_gap, value).cast(EIGHTEEN_PLACES)

    return (
        pairs.withColumn("implied_flow", only_without_gap(implied))
        .withColumn("reported_flow", reported.cast("decimal(38,2)"))
        .withColumn("divergence", only_without_gap(divergence))
        .withColumn(
            "relative_divergence",
            only_without_gap(
                spark_functions.when(
                    previous_nav != 0, spark_functions.abs(divergence) / previous_nav
                )
            ),
        )
        .withColumn("_quota_ratio", quota_ratio)
    )


def _with_registry(pairs: DataFrame, registry: DataFrame) -> DataFrame:
    versions = registry.select(
        *SERIES_KEY,
        "valid_from",
        "valid_to",
        (spark_functions.lower("registry_status").like("cancel%")).alias("_canceled"),
    )
    covering = (
        pairs.select(*SERIES_KEY, "reference_date")
        .join(
            versions,
            [*SERIES_KEY],
            "left",
        )
        .where(
            spark_functions.col("valid_from").isNull()
            | (
                (spark_functions.col("valid_from") <= spark_functions.col("reference_date"))
                & (spark_functions.col("reference_date") <= spark_functions.col("valid_to"))
            )
        )
        .groupBy(*SERIES_KEY, "reference_date")
        .agg(
            spark_functions.count("valid_from").alias("_covering_versions"),
            spark_functions.max(spark_functions.col("_canceled").cast("int")).alias(
                "_any_canceled"
            ),
        )
    )
    return pairs.join(covering, [*SERIES_KEY, "reference_date"], "left")


def _flags(pairs: DataFrame) -> spark_functions.Column:
    has_gap = spark_functions.col("missing_business_days") > 0
    divergence = spark_functions.abs(spark_functions.col("divergence").cast("double"))
    relative = spark_functions.col("relative_divergence").cast("double")
    breaks_identity = ~has_gap & (divergence > MATCHED_ABSOLUTE_TOLERANCE)
    within_tolerance = relative.isNotNull() & (relative <= RELATIVE_TOLERANCE)
    on_come_cotas = spark_functions.col("is_come_cotas")
    orphan = (
        spark_functions.coalesce(spark_functions.col("_covering_versions"), spark_functions.lit(0))
        == 0
    )
    canceled = (
        spark_functions.coalesce(spark_functions.col("_any_canceled"), spark_functions.lit(0)) > 0
    )
    quota_jump = spark_functions.abs(spark_functions.col("_quota_ratio") - 1) > QUOTA_JUMP_THRESHOLD
    candidates = [
        spark_functions.when(has_gap, spark_functions.lit("GAP")),
        spark_functions.when(breaks_identity & on_come_cotas, spark_functions.lit("EXPLAINED")),
        spark_functions.when(
            breaks_identity & ~on_come_cotas & within_tolerance,
            spark_functions.lit("WITHIN_TOLERANCE"),
        ),
        spark_functions.when(
            breaks_identity & ~on_come_cotas & ~within_tolerance, spark_functions.lit("DIVERGENT")
        ),
        spark_functions.when(orphan, spark_functions.lit("ORPHAN_REGISTRY")),
        spark_functions.when(~orphan & canceled, spark_functions.lit("STATUS_MISMATCH")),
        spark_functions.when(quota_jump, spark_functions.lit("QUOTA_JUMP")),
    ]
    return spark_functions.filter(spark_functions.array(*candidates), lambda flag: flag.isNotNull())


def _status(flags: spark_functions.Column) -> spark_functions.Column:
    candidates = [
        spark_functions.when(
            spark_functions.array_contains(flags, status), spark_functions.lit(status)
        )
        for status in STATUS_PRECEDENCE[:-1]
    ]
    return spark_functions.coalesce(*candidates, spark_functions.lit("MATCHED"))
