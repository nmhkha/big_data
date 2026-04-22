import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, udf, window, count, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.ml import PipelineModel

KAFKA_BROKER = os.getenv("KAFKA_BROKER",  "kafka:29092")
KAFKA_TOPIC  = os.getenv("KAFKA_TOPIC",   "raw-posts")
ES_HOST      = os.getenv("ES_HOST",       "elasticsearch")
ES_PORT      = os.getenv("ES_PORT",       "9200")
ES_INDEX     = os.getenv("ES_INDEX",      "sentiment-stream")
MODEL_PATH   = os.getenv("MODEL_PATH",    "/opt/spark/model/sentiment_model")
CHECKPOINT   = "/tmp/spark-checkpoint"

# Schema của JSON message từ Kafka
MESSAGE_SCHEMA = StructType([
    StructField("id",         IntegerType(), True),
    StructField("text",       StringType(),  True),
    StructField("source",     StringType(),  True),
    StructField("timestamp",  StringType(),  True),
    StructField("true_label", StringType(),  True),
])

LABEL_MAP = {0.0: "negative", 1.0: "positive", 2.0: "neutral"}

def main():
    spark = SparkSession.builder \
        .appName("SentimentStreaming") \
        .master("spark://spark-master:7077") \
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1,"
                "org.elasticsearch:elasticsearch-spark-30_2.12:8.9.0") \
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT) \
        .config("spark.es.nodes",    ES_HOST) \
        .config("spark.es.port",     ES_PORT) \
        .config("spark.es.nodes.wan.only", "true") \
        .config("spark.es.net.ssl",  "false") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    print("SparkSession created, loading model...")

    # Load pre-trained model
    model = PipelineModel.load(MODEL_PATH)
    print(f"Model loaded from {MODEL_PATH}")

    # UDF convert numeric prediction → label string
    @udf(StringType())
    def label_udf(prediction):
        return LABEL_MAP.get(float(prediction), "unknown")

    # Đọc stream từ Kafka
    raw_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BROKER) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()

    # Parse JSON
    parsed = raw_stream \
        .selectExpr("CAST(value AS STRING) as json_str",
                    "timestamp as kafka_timestamp") \
        .select(
            from_json(col("json_str"), MESSAGE_SCHEMA).alias("data"),
            col("kafka_timestamp")
        ) \
        .select("data.*", "kafka_timestamp") \
        .filter(col("text").isNotNull())

    # Classify
    predictions = model.transform(parsed)

    # Format document để ghi vào ES
    result = predictions.select(
        col("id"),
        col("text"),
        col("source"),
        col("timestamp"),
        col("true_label"),
        label_udf(col("prediction")).alias("predicted_label"),
        col("probability"),
        current_timestamp().alias("@timestamp"),
    )

    # Ghi vào Elasticsearch
    def write_to_es(batch_df, batch_id):
        if batch_df.isEmpty():
            return

        count_val = batch_df.count()
        print(f"Batch {batch_id}: writing {count_val} records to ES index '{ES_INDEX}'")

        batch_df.select(
            col("id").cast("string").alias("id"),
            col("text"),
            col("source"),
            col("timestamp"),
            col("true_label"),
            col("predicted_label"),
            col("@timestamp"),
        ).write \
         .format("org.elasticsearch.spark.sql") \
         .option("es.resource",          ES_INDEX) \
         .option("es.mapping.id",        "id") \
         .option("es.write.operation",   "upsert") \
         .mode("append") \
         .save()

        # Log phân phối sentiment mỗi batch
        batch_df.groupBy("predicted_label") \
                .count() \
                .show(truncate=False)

    query = result.writeStream \
        .foreachBatch(write_to_es) \
        .trigger(processingTime="5 seconds") \
        .option("checkpointLocation", CHECKPOINT) \
        .start()

    print(f"Streaming started! Reading from '{KAFKA_TOPIC}' → writing to ES '{ES_INDEX}'")
    print("Waiting for data... (Ctrl+C to stop)")
    query.awaitTermination()

if __name__ == "__main__":
    main()