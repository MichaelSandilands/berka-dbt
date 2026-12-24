"""Three report queries on the star, each checked against the same question asked of silver."""

from importlib.resources import files

from pyspark.sql import DataFrame, SparkSession

# The same three questions asked of silver directly. Columns in the same order as the star's.
FROM_SILVER = {
    "yearly_flows": """
        SELECT year(trans_date) AS year, direction, count(*) AS transactions, sum(amount) AS amount
        FROM {silver}.trans
        GROUP BY year(trans_date), direction""",
    "region_flows": """
        SELECT ad.region AS account_region, od.region AS owner_region,
               count(*) AS transactions, sum(t.amount) AS amount
        FROM {silver}.trans AS t
        JOIN {silver}.account AS a ON a.account_id = t.account_id
        JOIN {silver}.district AS ad ON ad.district_id = a.district_id
        JOIN {silver}.disp AS d ON d.account_id = t.account_id AND d.role = 'owner'
        JOIN {silver}.client AS c ON c.client_id = d.client_id
        JOIN {silver}.district AS od ON od.district_id = c.district_id
        GROUP BY ad.region, od.region""",
    "frequency_gender_flows": """
        SELECT a.frequency, c.gender, count(*) AS transactions, sum(t.amount) AS amount
        FROM {silver}.trans AS t
        JOIN {silver}.account AS a ON a.account_id = t.account_id
        JOIN {silver}.disp AS d ON d.account_id = t.account_id AND d.role = 'owner'
        JOIN {silver}.client AS c ON c.client_id = d.client_id
        GROUP BY a.frequency, c.gender""",
}


def report(spark: SparkSession, name: str, star: str) -> DataFrame:
    """Run one report from its .sql file in berka_dbt/reports, on the star."""
    text = files("berka_dbt").joinpath("reports", f"{name}.sql").read_text()
    return spark.sql(text.format_map({"star": star}))


def reconcile(
    spark: SparkSession, name: str, silver: str, star: str
) -> tuple[int, int]:
    """Compare a report with the same question asked of silver.

    Returns the number of rows only the star's answer has, and the number only silver's
    has. (0, 0) means the two answers are identical, duplicates included.
    """
    ours = report(spark, name, star)
    theirs = spark.sql(FROM_SILVER[name].format_map({"silver": silver}))
    return ours.exceptAll(theirs).count(), theirs.exceptAll(ours).count()
