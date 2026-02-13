from pyspark.sql.functions import *
from pyspark.sql.types import *

# Load raw data from the Bronze layer Delta tables
expedia_raw_df = spark.table("bronze.expedia_raw")
expedia_raw_df.show()

hotel_weather_raw_df = spark.table("bronze.hotel_weather_raw")
hotel_weather_raw_df.show()

# Import the `decrypt_columns` function from an external script
%run /Workspace/Users/aman09112003@outlook.com/encryptor

# Decrypt sensitive fields in both datasets
expedia_raw_df = decrypt_columns(expedia_raw_df, [
    "user_id",
    "user_location_country",
    "user_location_region",
    "user_location_city"
])

hotel_weather_raw_df = decrypt_columns(hotel_weather_raw_df, [
    "address",
    "name",
    "latitude",
    "longitude",
    "city",
    "geohash"
])

# Extract string-type columns for trimming operations
expedia_string_columns = [field.name for field in expedia_raw_df.schema.fields if isinstance(field.dataType, StringType)]
hotel_weather_string_columns = [field.name for field in hotel_weather_raw_df.schema.fields if isinstance(field.dataType, StringType)]

# Trim whitespace from string-type columns in the Expedia dataset
expedia_select_expressions = [
    trim(col(column)).alias(column) if column in expedia_string_columns else column 
    for column in expedia_raw_df.columns
]
expedia_df = expedia_raw_df.select(*expedia_select_expressions)

# Trim whitespace from string-type columns in the Hotel Weather dataset
hotel_weather_select_expressions = [
    trim(col(column)).alias(column) if column in hotel_weather_string_columns else column
    for column in hotel_weather_raw_df.columns
]
hotel_weather_df = hotel_weather_raw_df.select(*hotel_weather_select_expressions)

# Standardize date and timestamp fields in both datasets
expedia_df = expedia_df \
    .withColumn("date_time", to_timestamp(col("date_time"))) \
    .withColumn("srch_ci", to_timestamp(col("srch_ci"))) \
    .withColumn("srch_co", to_timestamp(col("srch_co")))

hotel_weather_df = hotel_weather_df.withColumn("wthr_date", to_timestamp(col("wthr_date")))

# Cast certain columns in the Expedia dataset for schema standardization
expedia_schema_dict = {
    "id": LongType(),
    "site_name": StringType(),
    "is_mobile": BooleanType(),
    "is package": BooleanType()
}
for column, dtype in expedia_schema_dict.items():
    if column in expedia_df.columns:
        expedia_df = expedia_df.withColumn(column, col(column).cast(dtype))

# Cast certain columns in the Hotel Weather dataset for schema standardization
hotel_weather_schema_dict = {
    "latitude": DoubleType(),
    "longitude": DoubleType(),
    "id": LongType()
}
for column, dtype in hotel_weather_schema_dict.items():
    if column in hotel_weather_df.columns:
        hotel_weather_df = hotel_weather_df.withColumn(column, col(column).cast(dtype))

# Replace empty strings with `null` values in the Expedia dataset
expedia_df = expedia_df.select(*[
    when(col(c) == '', None).otherwise(col(c)).alias(c) if c in expedia_string_columns else col(c)
    for c in expedia_df.columns
])

# Replace empty strings with `null` values in the Hotel Weather dataset
hotel_weather_df = hotel_weather_df.select(*[
    when(col(c) == '', None).otherwise(col(c)).alias(c) if c in hotel_weather_string_columns else col(c)
    for c in hotel_weather_df.columns
])

# Rename columns in the Expedia dataset for better understanding
expedia_df = expedia_df \
    .withColumnRenamed("srch_ci", "search_checkin_date") \
    .withColumnRenamed("srch_co", "search_checkout_date") \
    .withColumnRenamed("srch_adults_cnt", "adults_count") \
    .withColumnRenamed("srch_children_cnt", "children_count") \
    .withColumnRenamed("srch_rm_cnt", "rooms_count") \
    .withColumnRenamed("srch_destination_id", "destination_id") \
    .withColumnRenamed("srch_destination_type_id", "destination_type_id") \
    .withColumnRenamed("posa_continent", "point_of_sale_continent")

# Rename columns in the Hotel Weather dataset for better understanding
hotel_weather_df = hotel_weather_df \
    .withColumnRenamed("avg_tmpr_c", "average_temp_celsius") \
    .withColumnRenamed("avg_tmpr_f", "average_temp_fahrenheit") \
    .withColumnRenamed("wthr_date", "weather_date") \
    .withColumnRenamed("geoHash", "geo_hash")

# Drop rows with critical null values in both datasets
expedia_df = expedia_df.dropna(subset=[
    "id",
    "date_time",
    "hotel_id",
    "user_id",
    "destination_id"
])
hotel_weather_df = hotel_weather_df.dropna(subset=[
    "id",
    "weather_date",
    "latitude",
    "longitude",
    "average_temp_celsius"
])

# Remove duplicate rows
expedia_df = expedia_df.distinct()
hotel_weather_df = hotel_weather_df.distinct()

# Re-encrypt sensitive fields in both datasets before storing in the Silver layer
enc_expedia_df = encrypt_columns(expedia_df, [
    "user_id", 
    "user_location_country", 
    "user_location_region", 
    "user_location_city"
])
enc_hotel_weather_df = encrypt_columns(hotel_weather_df, [
    "address",
    "name",
    "latitude",
    "longitude",
    "city",
    "geo_hash"
])

# Write the processed Expedia dataset to the Silver layer
enc_expedia_df.write.mode("overwrite") \
    .format("delta") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver.expedia_processed")

# Write the processed Hotel Weather dataset to the Silver layer
enc_hotel_weather_df.write.mode("overwrite") \
    .format("delta") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver.hotel_weather_processed")