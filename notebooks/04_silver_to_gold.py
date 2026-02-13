from pyspark.sql.window import Window
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Load Silver layer datasets
enc_expedia_df = spark.table("silver.expedia_processed")
enc_hotel_weather_df = spark.table("silver.hotel_weather_processed")

# Import the `decrypt_columns` function from an external script
%run /Workspace/Users/aman09112003@outlook.com/encryptor

# Decrypt sensitive fields in both datasets for transformation
expedia_df = decrypt_columns(enc_expedia_df, ['user_id', 'user_location_country', 'user_location_region', 'user_location_city'])
hotel_weather_df = decrypt_columns(enc_hotel_weather_df, ['address', 'geo_hash', 'city', 'latitude', 'longitude', 'name'])

# Function to compute hotels with the maximum absolute temperature difference by month
def get_hotels_max_abs_temperature_difference_by_month(df):    
    hotels_df = df.groupBy(["month", "year", "hotel_id", "name", "address", "city", "country"]) \
                  .agg(
                      max("average_temp_celsius").alias("max_temp_celsius"),
                      min("average_temp_celsius").alias("min_temp_celsius")
                  ) \
                  .withColumn("abs_temp_diff", round(abs(col("max_temp_celsius") - col("min_temp_celsius")), 2))
    return hotels_df

# Create aliases for dataframes to simplify operations
expedia_df = expedia_df.alias("e")
hotel_weather_df = hotel_weather_df.alias("hw")

# Join Expedia and Hotel Weather datasets based on hotel ID
joined_df = expedia_df.join(
    hotel_weather_df, 
    expedia_df.hotel_id == hotel_weather_df.id, 
    how="left"
)

# Find top 10 hotels with maximum temperature difference for each month
top_10_temp_diff_monthly_df = get_hotels_max_abs_temperature_difference_by_month(joined_df).select(
            "hotel_id", "name", "address", "city", "month", "year", "abs_temp_diff"
        ) \
        .orderBy(col("abs_temp_diff").desc()) \
        .limit(10)

# Display the result
display(top_10_temp_diff_monthly_df)

# Function to compute top 10 most visited hotels for each month based on check-in and check-out dates
def get_top_visited_hotels(df):
    # Filter out rows where check-in is after or equal to check-out
    valid_stays = df.filter(col("search_checkin_date") < col("search_checkout_date"))

    # Generate daily stay dates between check-in and check-out for each booking
    stays_with_dates = valid_stays \
        .withColumn("stay_date", explode(sequence(
            col("search_checkin_date"),
            date_sub(col("search_checkout_date"), 1),
            expr("INTERVAL 1 DAY")
        )))

    # Extract month and year from stay dates
    monthly_stays = stays_with_dates \
        .withColumn("month", month(col("stay_date"))) \
        .withColumn("year", year(col("stay_date")))

    # Count distinct user visits per hotel per month
    hotel_monthly_visits = monthly_stays \
        .groupBy("month", "year", "hotel_id") \
        .agg(
            countDistinct("user_id").alias("visit_count")
        )
    
    # Rank hotels by visit count for each month using a window function
    window_spec = Window.partitionBy("year", "month") \
                        .orderBy(col("visit_count").desc())
    top10_hotels_monthly = hotel_monthly_visits \
        .withColumn("rank", dense_rank().over(window_spec)) \
        .filter(col("rank") <= 10) \
        .orderBy("year", "month", "rank")
    
    return top10_hotels_monthly

# Compute the top 10 hotels with most visits for each month
top_10_busiest_hotels_monthly_df = get_top_visited_hotels(expedia_df)
display(top_10_busiest_hotels_monthly_df)

# Function to analyze weather trends during extended hotel stays
def get_weather_trend_for_extended_stays(expedia_df, hotel_weather_df):
    # Filter hotel stays that are valid where check-in is before check-out
    valid_stays = expedia_df.filter(
        col("search_checkin_date") < col("search_checkout_date")
    )

    # Compute stay durations and filter for extended stays (> 7 days)
    extended_stays = valid_stays \
        .withColumn("stay_duration", datediff("search_checkout_date", "search_checkin_date")) \
        .filter(col("stay_duration") > 7) \
        .select("id", "hotel_id", "search_checkin_date", "search_checkout_date", "stay_duration")

    extended_alias = extended_stays.alias("ext")
    weather_alias = hotel_weather_df.alias("wthr")
    
    # Join with weather data to get first-day weather conditions
    first_day_weather = extended_alias.join(
        weather_alias,
        on=[
            col("ext.hotel_id") == col("wthr.id"),
            col("ext.search_checkin_date") == col("wthr.weather_date")
        ],
        how="inner"
    ).select(
        col("ext.id").alias("booking_id"),
        col("ext.hotel_id"),
        col("ext.search_checkin_date"),
        col("ext.search_checkout_date"),
        col("ext.stay_duration"),
        col("wthr.average_temp_celsius").alias("first_day_temp")
    )

    first_weather_alias = first_day_weather.alias("fdw")
    
    # Fetch last-day weather (day before checkout)
    last_day_weather = first_weather_alias.join(
        weather_alias,
        on=[
            col("fdw.hotel_id") == col("wthr.id"),
            col("wthr.weather_date") == date_add(col("fdw.search_checkout_date"), -1)
        ],
        how="inner"
    ).select(
        col("fdw.booking_id"),
        col("fdw.hotel_id"),
        col("fdw.search_checkin_date"),
        col("fdw.search_checkout_date"),
        col("fdw.stay_duration"),
        col("fdw.first_day_temp"),
        col("wthr.average_temp_celsius").alias("last_day_temp"),
        (col("wthr.average_temp_celsius") - col("fdw.first_day_temp")).alias("temperature_trend")
    )

    # Compute average daily temperature across the entire stay
    daily_weather = extended_alias \
        .withColumn(
            "stay_date",
            explode(
                sequence(
                    col("ext.search_checkin_date"),
                    date_add(col("ext.search_checkout_date"), -1),
                    expr("INTERVAL 1 DAY")
                )
            )
        ) \
        .join(
            weather_alias,
            on=[
                col("ext.hotel_id") == col("wthr.id"),
                col("stay_date") == col("wthr.weather_date")
            ],
            how="inner"
        ) \
        .groupBy("ext.id", "ext.hotel_id") \
        .agg(avg("wthr.average_temp_celsius").alias("avg_temp_during_stay"))

    # Combine all results for extended stays
    result = last_day_weather.alias("trend") \
        .join(
            daily_weather.alias("avg"),
            on=[
                col("trend.booking_id") == col("avg.id"),
                col("trend.hotel_id") == col("avg.hotel_id")
            ],
            how="inner"
        ) \
        .select(
            col("trend.booking_id"),
            col("trend.hotel_id"),
            col("trend.search_checkin_date"),
            col("trend.search_checkout_date"),
            col("trend.stay_duration"),
            col("trend.first_day_temp"),
            col("trend.last_day_temp"),
            col("trend.temperature_trend"),
            col("avg.avg_temp_during_stay")
        )

    return result

# Compute temperature trends during extended stays (> 7 days)
weather_trend_extended_stay_df = get_weather_trend_for_extended_stays(expedia_df, hotel_weather_df)
display(weather_trend_extended_stay_df)

# Save weather trend data for extended stays to the Gold layer
weather_trend_extended_stay_df.write.mode("overwrite") \
    .format("delta") \
    .option("overwriteSchema", "true") \
    .saveAsTable("gold.weather_trend_extended_stay")

# Save top 10 busiest hotels monthly data to the Gold layer
top_10_busiest_hotels_monthly_df.write.mode("overwrite") \
    .format("delta") \
    .option("overwriteSchema", "true") \
    .saveAsTable("gold.top_10_busiest_hotels_monthly")

# Save top 10 hotels with max temperature difference to the Gold layer
top_10_temp_diff_monthly_df.write.mode("overwrite") \
    .format("delta") \
    .option("overwriteSchema", "true") \
    .saveAsTable("gold.top_10_temp_diff_monthly")