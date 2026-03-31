from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Start Spark
spark = SparkSession.builder.appName("RetailAnalysis").getOrCreate()

# Load data
df = spark.read.csv(
    "/data/online_retail.csv",
    header=True,
    inferSchema=True,
    sep=";")

# Print schema (REQUIRED)
print("=== SCHEMA ===")
df.printSchema()

# Clean data
df = df.dropna(subset=["CustomerID"])
df = df.withColumn("total_amount", col("Quantity") * col("UnitPrice"))

# Convert date
df = df.withColumn("InvoiceDate", to_timestamp("InvoiceDate"))

# --------------------------------------------------
# 1. Top countries by number of orders
print("\n=== Top Countries by Orders ===")
df.groupBy("Country") \
  .count() \
  .orderBy(desc("count")) \
  .show(10)

# --------------------------------------------------
# 2. Top 10 most sold products
print("\n=== Top Products ===")
df.groupBy("Description") \
  .agg(sum("Quantity").alias("total_qty")) \
  .orderBy(desc("total_qty")) \
  .show(10)

# --------------------------------------------------
# 3. Average order value
print("\n=== Average Order Value ===")
df.groupBy("InvoiceNo") \
  .agg(sum("total_amount").alias("order_value")) \
  .agg(avg("order_value")) \
  .show()

# --------------------------------------------------
# 4. Monthly revenue trend
print("\n=== Monthly Revenue ===")
df.withColumn("year", year("InvoiceDate")) \
  .withColumn("month", month("InvoiceDate")) \
  .groupBy("year", "month") \
  .agg(sum("total_amount").alias("revenue")) \
  .orderBy("year", "month") \
  .show()

# --------------------------------------------------
# 5. Top customers by spending
print("\n=== Top Customers ===")
df.groupBy("CustomerID") \
  .agg(sum("total_amount").alias("total_spent")) \
  .orderBy(desc("total_spent")) \
  .show(10)

# --------------------------------------------------
# Spark SQL example (REQUIRED)
df.createOrReplaceTempView("retail")

print("\n=== SQL Query: Top Countries ===")
spark.sql("""
    SELECT Country, COUNT(*) as total_orders
    FROM retail
    GROUP BY Country
    ORDER BY total_orders DESC
    LIMIT 10
""").show()

# --------------------------------------------------
# Save output as Parquet (REQUIRED)
df.write.mode("overwrite").parquet("/data/output.parquet")

print("\n✅ Data saved as Parquet!")