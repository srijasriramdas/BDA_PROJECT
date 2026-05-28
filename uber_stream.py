from pyspark.sql import SparkSession
from pyspark.sql.functions import *

spark = SparkSession.builder \
    .appName("UberStream") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

spark.sparkContext.setLogLevel("ERROR")

# Read from Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "uber_topic") \
    .load()

# Convert value to string
data = df.selectExpr("CAST(value AS STRING) as msg")

# Split into columns
split_data = data.withColumn("area", split(col("msg"), ",")[0]) \
                 .withColumn("type", split(col("msg"), ",")[1])

# Count demand vs supply
counts = split_data.groupBy("area", "type").count()

# Output to console
query = counts.writeStream \
    .outputMode("complete") \
    .format("console") \
    .start()

query.awaitTermination()