import os
os.environ['HADOOP_HOME'] = 'C:\\hadoop'
os.environ['PATH'] = os.environ['PATH'] + ';C:\\hadoop\\bin'

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, explode, from_json
from pyspark.sql.types import *

S3_BUCKET = "s3a://job-market-intelligence-ansh"

spark = SparkSession.builder \
    .appName("JobMarketStreaming") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
            "org.apache.hadoop:hadoop-aws:3.3.4,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.262") \
    .config("spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "com.amazonaws.auth.DefaultAWSCredentialsProviderChain") \
    .config("spark.hadoop.fs.s3a.endpoint", "s3.ap-southeast-2.amazonaws.com") \
    .master("local[2]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("id", IntegerType()),
    StructField("title", StringType()),
    StructField("skills", ArrayType(StringType())),
    StructField("salary", IntegerType()),
    StructField("location", StringType()),
    StructField("posted_at", DoubleType())
])

raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "job-postings") \
    .option("startingOffsets", "latest") \
    .load()

jobs_df = raw_stream.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

skills_df = jobs_df.select(
    col("title"),
    explode(col("skills")).alias("skill"),
    col("salary"),
    col("location")
)

print("\n✓ Spark connected — writing to S3\n")

# Bronze layer → S3
jobs_df.writeStream \
    .format("json") \
    .option("path", f"{S3_BUCKET}/bronze/") \
    .option("checkpointLocation", "App/data/checkpoints/bronze/") \
    .outputMode("append") \
    .start()

# Silver layer → S3
skills_df.writeStream \
    .format("json") \
    .option("path", f"{S3_BUCKET}/silver/skills/") \
    .option("checkpointLocation", "App/data/checkpoints/silver/") \
    .outputMode("append") \
    .start()

# Console output so you can see it working
skills_df.writeStream \
    .format("console") \
    .option("truncate", False) \
    .option("numRows", 20) \
    .outputMode("append") \
    .start()

spark.streams.awaitAnyTermination()