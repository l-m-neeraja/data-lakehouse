import os
import shutil
import time
import boto3
from botocore.client import Config
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType
from delta.tables import DeltaTable

MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
SPARK_MASTER_URL = os.getenv("SPARK_MASTER_URL", "local[*]")

def create_bucket():
    s3 = boto3.resource(
        's3',
        endpoint_url='http://minio:9000',
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version='s3v4'),
        region_name='us-east-1'
    )
    bucket = s3.Bucket('data')
    if not bucket.creation_date:
        s3.create_bucket(Bucket='data')
        print("Bucket 'data' created successfully.")
    else:
        print("Bucket 'data' already exists.")

def get_spark_session():
    # Use configure_spark_with_delta_pip
    from delta import configure_spark_with_delta_pip
    builder = SparkSession.builder.appName("DataLakehouse") \
        .master(SPARK_MASTER_URL) \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY) \
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .config("spark.sql.shuffle.partitions", "2")
    
    extra_packages = [
        "org.apache.hadoop:hadoop-aws:3.3.4",
        "com.amazonaws:aws-java-sdk-bundle:1.12.262"
    ]
    return configure_spark_with_delta_pip(builder, extra_packages=extra_packages).getOrCreate()

def main():
    print("Waiting for MinIO and Spark...")
    time.sleep(10)
    
    print("--- Setting up MinIO ---")
    create_bucket()
    
    spark = get_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    print("--- 1. Batch Ingestion (Products) ---")
    schema_products = StructType([
        StructField("product_id", IntegerType(), True),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("stock_quantity", IntegerType(), True)
    ])
    
    products_df = spark.read.csv("data/products.csv", header=True, schema=schema_products)
    products_df.write.format("delta").partitionBy("category").mode("overwrite").save("s3a://data/warehouse/products/")
    
    print("--- 2. Adding Schema Constraint ---")
    spark.sql("ALTER TABLE delta.`s3a://data/warehouse/products/` ADD CONSTRAINT price_positive CHECK (price > 0)")
    
    print("--- 3. Upsert (Customers MERGE) ---")
    schema_customers = StructType([
        StructField("customer_id", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("last_updated_date", StringType(), True)
    ])
    
    customers_df = spark.read.csv("data/customers.csv", header=True, schema=schema_customers)
    customers_df.write.format("delta").mode("overwrite").save("s3a://data/warehouse/customers/")
    
    updates_df = spark.read.csv("data/updates.csv", header=True, schema=schema_customers)
    delta_table = DeltaTable.forPath(spark, "s3a://data/warehouse/customers/")
    delta_table.alias("target").merge(
        updates_df.alias("source"),
        "target.customer_id = source.customer_id"
    ).whenMatchedUpdate(set={
        "email": "source.email",
        "last_updated_date": "source.last_updated_date"
    }).whenNotMatchedInsertAll().execute()
    
    print("--- 4. Time Travel (Customers) ---")
    old_df = spark.read.format("delta").option("versionAsOf", 0).load("s3a://data/warehouse/customers/")
    print("Original Customers table (Version 0):")
    old_df.show()
    
    print("--- 5. Optimization & Vacuum ---")
    spark.sql("OPTIMIZE delta.`s3a://data/warehouse/products/` ZORDER BY (product_id)")
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    spark.sql("VACUUM delta.`s3a://data/warehouse/customers/` RETAIN 0 HOURS")
    
    print("--- 6. Streaming Ingestion ---")
    schema_sales = StructType([
        StructField("transaction_id", StringType(), True),
        StructField("customer_id", IntegerType(), True),
        StructField("product_id", IntegerType(), True),
        StructField("timestamp", StringType(), True),
        StructField("amount", DoubleType(), True)
    ])
    
    os.makedirs("data/stream_input", exist_ok=True)
    shutil.copy("data/sales.csv", "data/stream_input/sales.csv")
    
    streaming_query = spark.readStream.schema(schema_sales).csv("data/stream_input", header=True) \
        .writeStream.format("delta") \
        .option("checkpointLocation", "s3a://data/checkpoints/sales/") \
        .outputMode("append") \
        .start("s3a://data/warehouse/sales/")
        
    streaming_query.awaitTermination(timeout=30)
    streaming_query.stop()
    
    print("ETL Job Finished Successfully.")
    spark.stop()

if __name__ == "__main__":
    main()
