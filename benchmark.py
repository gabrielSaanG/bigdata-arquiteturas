import time
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, avg
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

import os
os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6 pyspark-shell'


# =============================
# Batch Processing
# =============================
def run_batch(duration=60):
    spark = SparkSession.builder \
        .appName("BatchBenchmark") \
        .master("local[*]") \
        .getOrCreate()

    start = time.time()

    df = spark.read.csv("titanic.csv", header=True, inferSchema=True)
    total_msgs = df.count()

    result = df.groupBy("Sex").agg(avg("Survived").alias("avg_survival"))
    result.show()

    # força rodar por "duration"
    elapsed_process = time.time() - start
    if elapsed_process < duration:
        time.sleep(duration - elapsed_process)

    end = time.time()
    elapsed = end - start

    throughput = total_msgs / elapsed if elapsed > 0 else 0
    latency = elapsed / total_msgs if total_msgs > 0 else 0

    print(f"📊 Batch -> Mensagens: {total_msgs}, Tempo: {elapsed:.2f}s, "
          f"Throughput: {throughput:.2f} msg/s, Latência média: {latency:.4f}s")

    spark.stop()
    return elapsed, throughput, latency


# =============================
# Stream Processing
# =============================
def run_stream(duration=60):
    spark = SparkSession.builder \
        .appName("StreamBenchmark") \
        .master("local[*]") \
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6") \
        .getOrCreate()

    schema = StructType([
        StructField("Sex", StringType()),
        StructField("Age", DoubleType()),
        StructField("Survived", IntegerType())
    ])

    df = spark.readStream.format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "events") \
        .load()

    parsed = df.selectExpr("CAST(value AS STRING) as json") \
        .select(from_json(col("json"), schema).alias("data")) \
        .select("data.*")

    agg = parsed.groupBy("Sex").agg(avg("Survived").alias("avg_survival"))

    query = agg.writeStream.outputMode("complete").format("console").start()

    start = time.time()
    query.awaitTermination(duration)
    end = time.time()

    elapsed = end - start
    throughput = duration / elapsed if elapsed > 0 else 0
    latency = 1 / throughput if throughput > 0 else 0

    print(f"📊 Stream -> Tempo total: {elapsed:.2f}s, Throughput relativo: {throughput:.2f} msg/s, "
          f"Latência média: {latency:.4f}s")

    query.stop()
    spark.stop()

    return elapsed, throughput, latency


# =============================
# Lambda Architecture
# =============================
titanic_schema = StructType([
    StructField("PassengerId", IntegerType(), True),
    StructField("Survived", IntegerType(), True),
    StructField("Pclass", IntegerType(), True),
    StructField("Name", StringType(), True),
    StructField("Sex", StringType(), True),
    StructField("Age", DoubleType(), True)
])

stream_schema = StructType([
    StructField("Sex", StringType(), True),
    StructField("Age", DoubleType(), True),
    StructField("Survived", IntegerType(), True)
])


def run_lambda(duration=60):
    spark = SparkSession.builder \
        .appName("LambdaArchitecture") \
        .master("local[*]") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6") \
        .getOrCreate()

    start_time = time.time()

    # Batch Layer
    batch_df = spark.read.csv("titanic.csv", header=True, schema=titanic_schema)
    batch_msgs = batch_df.count()
    batch_result = batch_df.groupBy("Sex").agg(avg("Survived").alias("survival_rate"))
    batch_result.write.mode("overwrite").parquet("serving_layer/lambda_batch")

    # Speed Layer
    stream_df = spark.readStream.format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "events") \
        .load()

    parsed = stream_df.selectExpr("CAST(value AS STRING) as json") \
        .select(from_json(col("json"), stream_schema).alias("data")) \
        .select("data.*")

    stream_result = parsed.groupBy("Sex").agg(avg("Survived").alias("survival_rate"))

    query = stream_result.writeStream \
        .outputMode("complete") \
        .format("memory") \
        .queryName("lambda_stream") \
        .start()

    # força rodar por "duration"
    query.awaitTermination(duration)
    query.stop()

    # Serving Layer
    batch_final = spark.read.parquet("serving_layer/lambda_batch")
    stream_final = spark.sql("SELECT * FROM lambda_stream")
    combined = batch_final.union(stream_final)

    end_time = time.time()
    elapsed = end_time - start_time

    throughput = batch_msgs / elapsed if elapsed > 0 else 0
    latency = elapsed / batch_msgs if batch_msgs > 0 else 0

    print("=== Lambda Serving Layer ===")
    combined.show()

    print(f"📊 Lambda -> Mensagens (batch): {batch_msgs}, Tempo: {elapsed:.2f}s, "
          f"Throughput: {throughput:.2f} msg/s, Latência média: {latency:.4f}s")

    return elapsed, throughput, latency, combined


# =============================
# Kappa Architecture
# =============================
def run_kappa(duration=60):
    spark = SparkSession.builder \
        .appName("KappaBenchmark") \
        .master("local[*]") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6") \
        .getOrCreate()

    schema = StructType([
        StructField("Sex", StringType()),
        StructField("Age", DoubleType()),
        StructField("Survived", IntegerType())
    ])

    df = spark.readStream.format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "events") \
        .load()

    parsed = df.selectExpr("CAST(value AS STRING) as json") \
        .select(from_json(col("json"), schema).alias("data")) \
        .select("data.*")

    agg = parsed.groupBy("Sex").agg(avg("Survived").alias("avg_survival"))

    query = agg.writeStream.outputMode("complete").format("console").start()

    start = time.time()
    query.awaitTermination(duration)
    end = time.time()

    elapsed = end - start
    throughput = duration / elapsed if elapsed > 0 else 0
    latency = 1 / throughput if throughput > 0 else 0

    print(f"📊 Kappa -> Tempo total: {elapsed:.2f}s, Throughput relativo: {throughput:.2f} msg/s, "
          f"Latência média: {latency:.4f}s")

    query.stop()
    spark.stop()

    return elapsed, throughput, latency


# =============================
# Benchmark Runner
# =============================
def benchmark_run():
    results = []

    print("▶️ Rodando Batch...")
    batch_time, batch_tp, batch_lat = run_batch(duration=60)
    results.append({"Architecture": "Batch", "Time (s)": batch_time,
                    "Throughput (msg/s)": batch_tp, "Latency (s/msg)": batch_lat})

    print("▶️ Rodando Stream...")
    stream_time, stream_tp, stream_lat = run_stream(duration=60)
    results.append({"Architecture": "Stream", "Time (s)": stream_time,
                    "Throughput (msg/s)": stream_tp, "Latency (s/msg)": stream_lat})

    print("▶️ Rodando Lambda...")
    lambda_time, lambda_tp, lambda_lat, result = run_lambda(duration=60)
    results.append({"Architecture": "Lambda", "Time (s)": lambda_time,
                    "Throughput (msg/s)": lambda_tp, "Latency (s/msg)": lambda_lat})

    print("▶️ Rodando Kappa...")
    kappa_time, kappa_tp, kappa_lat = run_kappa(duration=60)
    results.append({"Architecture": "Kappa", "Time (s)": kappa_time,
                    "Throughput (msg/s)": kappa_tp, "Latency (s/msg)": kappa_lat})

    # Salva resultados em CSV
    df = pd.DataFrame(results)
    df.to_csv("benchmark_results.csv", index=False)
    print("✅ Resultados salvos em benchmark_results.csv")


if __name__ == "__main__":
    benchmark_run()
