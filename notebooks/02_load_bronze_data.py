# Define the names of storage account, access key, and container
storage_account_name = "stdevwesteurope84a6"
storage_account_key = "key"
container_name = "data"

# Define paths for Expedia and hotel weather datasets in the Azure blob storage
expedia_path = f"wasbs://{container_name}@{storage_account_name}.blob.core.windows.net/m07sparksql/expedia/"
hotel_weather_path = f"wasbs://{container_name}@{storage_account_name}.blob.core.windows.net/m07sparksql/hotel-weather/"

# Configure the Spark application to access Azure storage credentials
spark.conf.set(
    f"fs.azure.account.key.{storage_account_name}.blob.core.windows.net",
    storage_account_key
)

# Load the raw Expedia dataset in AVRO format from Azure blob storage into a Spark DataFrame
expedia_raw_df = spark.read.format("avro") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(expedia_path)

# Display the raw data from the Expedia dataset
expedia_raw_df.show()

# Load the raw Hotel Weather dataset in AVRO format from Azure blob storage into a Spark DataFrame
hotel_weather_raw_df = spark.read.format("avro") \
    .option("header", True) \
    .option("inferSchema", True) \
    .load(hotel_weather_path)

# Display the raw data from the Hotel Weather dataset
hotel_weather_raw_df.show()

# Import the `encrypt_columns` function from an external script
%run /Workspace/Users/aman09112003@outlook.com/encryptor

# Encrypt sensitive columns in the Expedia dataset for anonymization
encrypted_expedia_df = encrypt_columns(expedia_raw_df, [
    "user_id",
    "user_location_country",
    "user_location_region",
    "user_location_city"
])

# Display the encrypted Expedia data
encrypted_expedia_df.show()

# Encrypt sensitive columns in the Hotel Weather dataset for anonymization
encrypted_hotel_weather_df = encrypt_columns(hotel_weather_raw_df, [
    "address",
    "name",
    "latitude",
    "longitude",
    "city",
    "geohash"
])

# Display the encrypted Hotel Weather data
encrypted_hotel_weather_df.show()

# Write the encrypted Expedia dataset to the Delta table in the Bronze layer
encrypted_expedia_df.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("bronze.expedia_raw")

# Write the encrypted Hotel Weather dataset to the Delta table in the Bronze layer
encrypted_hotel_weather_df.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("bronze.hotel_weather_raw")