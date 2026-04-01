from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pyspark.sql.functions import sum as spark_sum, avg, when, count
import psycopg

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "user-events"
CHECKPOINT_DIR = "checkpoints/user_events_pg_upsert"

POSTGRES_HOST = "localhost"
POSTGRES_PORT = 5432
POSTGRES_DB = "ecommerce"
POSTGRES_USER = "nesarganguli"
POSTGRES_PASSWORD = ""

POSTGRES_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
POSTGRES_TABLE = "event_counts"
POSTGRES_PROPERTIES = {
    "user": POSTGRES_USER,
    "password": POSTGRES_PASSWORD,
    "driver": "org.postgresql.Driver"
}

schema = StructType([
    StructField("event_type", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("timestamp", StringType(), True),
])

spark = (
    SparkSession.builder
    .appName("EcommerceRealtimeAnalyticsToPostgresUpsert")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

raw_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "latest")
    .load()
)

parsed_df = (
    raw_df.selectExpr("CAST(value AS STRING) as json_str")
    .select(from_json(col("json_str"), schema).alias("data"))
    .select("data.*")
    .withColumn("event_time", col("timestamp").cast("timestamp"))
    .filter(col("event_type").isNotNull())
    .filter(col("event_time").isNotNull())
    .filter(col("product_id").isNotNull())
    .filter(col("product_name").isNotNull())
    .filter(col("category").isNotNull())
)

agg_df = (
    parsed_df
    .groupBy(
        window(col("event_time"), "1 minute", "30 seconds"),
        col("event_type")
    )
    .count()
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("event_type"),
        col("count").alias("event_count")
    )
)

product_agg_df = (
    parsed_df
    .groupBy(
        window(col("event_time"), "1 minute", "30 seconds"),
        col("product_id"),
        col("product_name"),
        col("category"),
        col("event_type")
    )
    .agg(
        count("*").alias("event_count"),
        spark_sum(when(col("event_type") == "purchase", col("price")).otherwise(0.0)).alias("total_revenue"),
        avg("price").alias("avg_price")
    )
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("product_id"),
        col("product_name"),
        col("category"),
        col("event_type"),
        col("event_count"),
        col("total_revenue"),
        col("avg_price")
    )
)

def write_to_postgres(batch_df, batch_id):
    row_count = batch_df.count()
    print(f"Processing batch {batch_id}, rows={row_count}")

    if row_count == 0:
        print("Empty batch, skipping write")
        return

    temp_table = f"event_counts_stage_{batch_id}"

    (
        batch_df.write
        .mode("overwrite")
        .jdbc(
            url=POSTGRES_URL,
            table=temp_table,
            properties=POSTGRES_PROPERTIES
        )
    )

    conn = psycopg.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD
    )

    try:
        with conn.cursor() as cur:
            cur.execute(f"""
                INSERT INTO event_counts (window_start, window_end, event_type, event_count)
                SELECT window_start, window_end, event_type, event_count
                FROM {temp_table}
                ON CONFLICT (window_start, window_end, event_type)
                DO UPDATE SET event_count = EXCLUDED.event_count;
            """)
            cur.execute(f"DROP TABLE IF EXISTS {temp_table};")
        conn.commit()
        print(f"Finished upserting batch {batch_id} into Postgres")
    finally:
        conn.close()

def write_product_metrics_to_postgres(batch_df, batch_id):
    row_count = batch_df.count()
    print(f"Processing product batch {batch_id}, rows={row_count}")

    if row_count == 0:
        print("Empty product batch, skipping write")
        return

    temp_table = f"product_event_metrics_stage_{batch_id}"

    (
        batch_df.write
        .mode("overwrite")
        .jdbc(
            url=POSTGRES_URL,
            table=temp_table,
            properties=POSTGRES_PROPERTIES
        )
    )

    conn = psycopg.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD
    )

    try:
        with conn.cursor() as cur:
            cur.execute(f"""
                INSERT INTO product_event_metrics (
                    window_start, window_end, product_id, product_name, category,
                    event_type, event_count, total_revenue, avg_price
                )
                SELECT
                    window_start, window_end, product_id, product_name, category,
                    event_type, event_count, total_revenue, avg_price
                FROM {temp_table}
                ON CONFLICT (window_start, window_end, product_id, event_type)
                DO UPDATE SET
                    event_count = EXCLUDED.event_count,
                    total_revenue = EXCLUDED.total_revenue,
                    avg_price = EXCLUDED.avg_price,
                    product_name = EXCLUDED.product_name,
                    category = EXCLUDED.category;
            """)

            cur.execute(f"DROP TABLE IF EXISTS {temp_table};")
        conn.commit()
        print(f"Finished upserting product batch {batch_id} into Postgres")
    finally:
        conn.close()

query = (
    agg_df.writeStream
    .outputMode("update")
    .foreachBatch(write_to_postgres)
    .option("checkpointLocation", CHECKPOINT_DIR)
    .start()
)

product_query = (
    product_agg_df.writeStream
    .outputMode("update")
    .foreachBatch(write_product_metrics_to_postgres)
    .option("checkpointLocation", "checkpoints/product_event_metrics_pg_upsert")
    .start()
)

spark.streams.awaitAnyTermination()
