from pyspark import pipelines as dp
from pyspark.sql import functions as F

start_date = spark.conf.get("start_date")
end_date = spark.conf.get("end_date")

@dp.materialized_view(
    name="transportation.silver.calendar",
    comment="Calendar dimension materialized as a Silver table",
    table_properties={
        "quality": "silver",
        "layer": "silver",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
)
def calendar():
    df_calendar = spark.sql(f"""
        SELECT
            date,
            CAST(date_format(date, 'yyyyMMdd') AS INT) AS date_key,
            dayofweek(date) AS day_of_week_num,
            date_format(date, 'EEEE') AS day_name,
            date_format(date, 'EEE') AS day_name_abbr,
            dayofmonth(date) AS day_of_month,
            dayofyear(date) AS day_of_year,
            weekofyear(date) AS week_of_year,
            month(date) AS month,
            date_format(date, 'MMMM') AS month_name,
            date_format(date, 'MMM') AS month_name_abbr,
            quarter(date) AS quarter,
            year(date) AS year,
            concat(date_format(date, 'MMMM'), ' ', year(date)) AS month_year,
            concat('Q', quarter(date), ' ', year(date)) AS quarter_year,
            CASE WHEN dayofweek(date) IN (1, 7) THEN true ELSE false END AS is_weekend,
            CASE WHEN dayofweek(date) NOT IN (1, 7) THEN true ELSE false END AS is_workday,
            holiday_name,
            CASE WHEN holiday_name IS NOT NULL THEN true ELSE false END AS is_holiday
        FROM (
            SELECT
                date,
                CASE
                    WHEN month(date) = 1 AND dayofmonth(date) = 1 THEN 'New Year'
                    WHEN month(date) = 1 AND dayofmonth(date) = 26 THEN 'Republic Day'
                    WHEN month(date) = 5 AND dayofmonth(date) = 1 THEN 'May Day'
                    WHEN month(date) = 8 AND dayofmonth(date) = 15 THEN 'Independence Day'
                    WHEN month(date) = 10 AND dayofmonth(date) = 2 THEN 'Gandhi Jayanti'
                    WHEN month(date) = 12 AND dayofmonth(date) = 25 THEN 'Christmas'
                    ELSE NULL
                END AS holiday_name
            FROM (
                SELECT explode(sequence(to_date('{start_date}'), to_date('{end_date}'), interval 1 day)) AS date
            )
        )
    """)

    df_calendar = df_calendar.withColumn("silver_timestamp", F.current_timestamp())
    return df_calendar