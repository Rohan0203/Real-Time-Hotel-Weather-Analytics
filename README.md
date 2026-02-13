# ETL Pipeline for Cloud Data Platforms [Azure, AWS, GCP]

## 📋 Tasks to Complete

## 1. Data Preparation
Extract data m07sparksql.zip provided here
Unzip the contents and upload the extracted data into provisioned via Terraform storage account.

![alt text](screenshots/images/image-1.png)

## 2. Implement ETL Pipeline

## Step 1. Metadata Creation.
1. Create Databricks Notebook → `01_create_metadata`
2. In this notebook, include the code to **create three schemas: bronze, silver and gold**. These schemas will be used to organize your data at each stage of the ETL pipeline.

### Schemas Created:
![alt text](screenshots/images/image-2.png)

## Step 2. Ingest Data from ADLS to Bronze Delta Tables
1. Create Databricks Notebook → **02_load_bronze_data**

2. **Read data from the storage container**. 

- For this you have to configure storage access.
- Code example for configuring storage access in the job (Azure Python/Java):
```bash
spark.conf.set("fs.azure.account.key.<storage-account-name>.blob.core.windows.net", "<your-access-key>")
```
![alt text](screenshots/images/image-3.png)

![alt text](screenshots/images/image-4.png)

3. Encrypt Personally Identifiable Information (PII) fields to protect sensitive data. Use a secure encryption method (e.g., AES encryption using Spark's built-in functions) and apply it to PII columns, such as names, addresses, phone numbers, etc. Implement the encryption logic in a separate class within a separate notebook to ensure modularity and reusability. You can then import this notebook into other notebooks using the %run command or dbutils.notebook.run(). Write a method that takes a DataFrame and a list of fields to encrypt as input and returns the DataFrame with encrypted values while preserving the original column names. PLEASE! Implement the decryption logic as well, as it will be needed in the next steps. Use the same approach as for encryption, but with the decryption method (e.g., AES decryption using Spark's built-in functions).

![alt text](screenshots/images/image-25.png)

![alt text](screenshots/images/image-26.png)

![alt text](screenshots/images/image-27.png)

![alt text](screenshots/images/image-24.png)

- Alternative approach: Instead of using notebooks for encryption/decryption, you can develop the class with encryption and decryption logic in a separate Python/Java file (not a notebook) on your local machine. After developing the script, you can package it as a Python wheel (.whl) file / Java JAR (.jar) file and install it into the Databricks cluster as a library. This approach is more production-ready and suitable for larger-scale, reusable logic across multiple notebooks or workflows.

`Note`: The encryption mode can be hardcoded within the method, and the encryption key can be temporarily stored as a constant in the class. However, ensure the key is removed before committing the code to the repository. Ensure that encryption is performed before storing the enriched data in the storage account, maintaining data privacy and security.


4. Write the raw data into Managed Bronze Delta Tables. You need to create two managed Delta tables: expedia_raw and hotel_weather_raw. These tables will store the raw, untransformed data from the respective sources.

![alt text](screenshots/images/image-23.png)

## Step 3. Bronze to Silver.
1. Create a Databricks notebook → `03_bronze_to_silver`

2. Read Bronze Delta Tables: `expedia_raw` and `hotel_weather_raw`.
```
expedia_raw_df = spark.table("bronze.expedia_raw")
hotel_weather_raw_df = spark.table("bronze.hotel_weather_raw")
```
![alt text](screenshots/images/image-6.png)

![alt text](screenshots/images/image-5.png)

3. **Decrypt** the encrypted PII fields (such as names, addresses, etc.) in flight.

- Importing the encryptor 
```
%run /Workspace/Users/aman09112003@outlook.com/encryptor
```
- Decrypting

![alt text](screenshots/images/image-7.png)

![alt text](screenshots/images/image-9.png)

4. Apply basic transformations such as: 
- Trimming whitespace from string fields (e.g., using trim()).

![alt text](screenshots/images/image-10.png)

- Standardizing date formats (e.g., using to_timestamp()).

![alt text](screenshots/images/image-11.png)

- Casting data types where necessary (e.g., from string to int using cast()).

![alt text](screenshots/images/image-12.png)

![alt text](screenshots/images/image-13.png)

- Replacing blanks with null values (e.g., using nullif()).

![alt text](screenshots/images/image-14.png)

- Renaming columns if needed (e.g., using col("old_name").alias("new_name"))

![alt text](screenshots/images/image-15.png)

![alt text](screenshots/images/image-16.png)

- Removing records with null values in critical fields (e.g., using filter() or dropna()).

![alt text](screenshots/images/image-17.png)

- Removing duplicate records (e.g., using distinct()).

![alt text](screenshots/images/image-18.png)

5. Encrypt the PII fields (such as names, addresses, etc.) before storing the DataFrame in the Silver tables.

![alt text](screenshots/images/image-30.png)

![alt text](screenshots/images/image-20.png)

![alt text](screenshots/images/image-31.png)

6. Write Processed Data into Silver Tables: Create two managed Delta tables to store the transformed data: `expedia_processed` and `hotel_weather_processed`

![alt text](screenshots/images/image-22.png)

## Step 4. Silver to Gold.

1. Create a Databricks notebook → `04_silver_to_gold`

![alt text](screenshots/images/image-28.png)

2. Read Bronze Delta Tables: `expedia_processed` and `hotel_weather_processed`.

![alt text](screenshots/images/image-29.png)

3. **Decrypt** the encrypted PII fields (such as names, addresses, etc.) in flight.

![alt text](screenshots/images/image-32.png)
screenshots/
4. Perform the following calculations using Spark SQL or SQL queries **(for queries use hotel_id - join key, srch_ci - check-in, srch_co - checkout)**:

- **Top 10 Hotels with Maximum Absolute Temperature Difference by Month: calculate the difference in temperatures for each hotel, grouped by month. Order by the absolute temperature difference to get the top 10.**

```
def get_hotels_max_abs_temperature_difference_by_month(df):    
    
    hotels_df = df.groupBy(["month", "year", "hotel_id", "name", "address", "city", "country"]) \
                        .agg(
                            max("average_temp_celsius").alias("max_temp_celsius"),
                            min("average_temp_celsius").alias("min_temp_celsius")
                        ) \
                        .withColumn("abs_temp_diff", round(abs(col("max_temp_celsius") - col("min_temp_celsius")), 2))
    return hotels_df

expedia_df = expedia_df.alias("e")
hotel_weather_df = hotel_weather_df.alias("hw")

joined_df = expedia_df.join(
    hotel_weather_df, 
    expedia_df.hotel_id == hotel_weather_df.id, 
    how="left"
)

top_10_temp_diff_monthly_df = get_hotels_max_abs_temperature_difference_by_month(joined_df).select(
            "hotel_id", "name", "address", "city", "month", "year", "abs_temp_diff" 
        ) \
        .orderBy(col("abs_temp_diff").desc()) \
        .limit(10)

display(top_10_temp_diff_monthly_df)
```

![alt text](screenshots/images/image-38.png)

- **Top 10 Most Visited Hotels per Month: Identify the busiest hotels by counting visits for each hotel (hotel_id) per month. Consider that visits may span multiple months, so a hotel should be counted for all affected months.**

```
from pyspark.sql.window import Window
from pyspark.sql.functions import *

def get_top_visited_hotels(df):
    # Filter out rows where check-in is after or equal to check-out
    valid_stays = df.filter(col("search_checkin_date") < col("search_checkout_date"))

    # Generating dates between check-in and check-out for each booking
    stays_with_dates = valid_stays \
        .withColumn("stay_date", explode(sequence(
            col("search_checkin_date"),
            date_sub(col("search_checkout_date"), 1),
            expr("INTERVAL 1 DAY")
        )))

    # Extracting month and year for each stay date
    monthly_stays = stays_with_dates \
        .withColumn("month", month(col("stay_date"))) \
        .withColumn("year", year(col("stay_date")))

    # Getting count of visits per hotel per month
    hotel_monthly_visits = monthly_stays \
        .groupBy("month", "year", "hotel_id") \
        .agg(
            countDistinct("user_id").alias("visit_count")
        )
    
    # Ranking hotels by month
    window_spec = Window.partitionBy("year", "month") \
                        .orderBy(col("visit_count").desc())
    top10_hotels_monthly = hotel_monthly_visits \
        .withColumn("rank", dense_rank().over(window_spec)) \
        .filter(col("rank") <= 10) \
        .orderBy("year", "month", "rank")
    
    return top10_hotels_monthly


top_10_busiest_hotels_monthly_df = get_top_visited_hotels(expedia_df)
display(top_10_busiest_hotels_monthly_df)   
```

![alt text](screenshots/images/image-37.png)

- **Weather Trend for Extended Stays (more than 7 days): For visits with a duration longer than 7 days, calculate the weather trend, which is the difference in temperature between the first and last day of the stay. Additionally, calculate the average temperature during the stay.**

```
def get_weather_trend_for_extended_stays(expedia_df, hotel_weather_df):
    # Filter for valid stays first
    valid_stays = expedia_df.filter(
        col("search_checkin_date") < col("search_checkout_date")
    )

    # Compute stay duration and filter extended stays (> 7 days)
    extended_stays = valid_stays \
        .withColumn("stay_duration", datediff("search_checkout_date", "search_checkin_date")) \
        .filter(col("stay_duration") > 7) \
        .select("id", "hotel_id", "search_checkin_date", "search_checkout_date", "stay_duration")

    extended_alias = extended_stays.alias("ext")
    weather_alias = hotel_weather_df.alias("wthr")
    
    # First-day weather
    first_day_weather = extended_alias.join(
        weather_alias,
        on=[
            col("ext.hotel_id") == col("wthr.id"),
            col("ext.search_checkin_date") == col("wthr.weather_date")
        ],
        how="inner"  # change to left if you want to keep stays without weather
    ).select(
        col("ext.id").alias("booking_id"),
        col("ext.hotel_id"),
        col("ext.search_checkin_date"),
        col("ext.search_checkout_date"),
        col("ext.stay_duration"),
        col("wthr.average_temp_celsius").alias("first_day_temp")
    )

    first_weather_alias = first_day_weather.alias("fdw")
    
    # Last-day weather (day before checkout)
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

    # Average temperature across the stay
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

    # Combine everything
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

weather_trend_extended_stay_df = get_weather_trend_for_extended_stays(expedia_df, hotel_weather_df)
display(weather_trend_extended_stay_df)
```
![alt text](screenshots/images/image-36.png)

5. Write the results in the following Gold tables: 
- Store results of the temperature difference calculation in the `top_10_temp_diff_monthly table`. 
- Store results of the busiest hotels per month in the `top_10_busiest_hotels_monthly table`. 
- Store results of the weather trend for extended stays in the `weather_trend_extended_stay table`.  

![alt text](screenshots/images/image-35.png)



## 3. Orchestrate the Jobs via Databricks Workflow

1. Create a Databricks workflow to execute all the notebooks in sequence:

- **01_create_metadata -> 02_load_bronze_data -> 03_bronze_to_silver -> 04_silver_to_gold**

![alt text](screenshots/images/image-34.png)

2. Set up a notification to be sent in case of failure, using Databricks' built-in notification feature, to alert the specified email.

![alt text](screenshots/images/image-33.png)

3. Start the workflow and wait for its completion, ensuring that all steps are executed successfully.

![alt text](screenshots/images/image-39.png)

![alt text](screenshots/images/image-40.png)

![alt text](screenshots/images/image-41.png)