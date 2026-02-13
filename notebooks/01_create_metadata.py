# Creating Bronze Schema
spark.sql("CREATE DATABASE IF NOT EXISTS bronze")

# Creating Silver Schema
spark.sql("CREATE DATABASE IF NOT EXISTS silver")

# Creating Gold Schema
spark.sql("CREATE DATABASE IF NOT EXISTS gold")