import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, max, min, count, date_trunc, when, sum, lower

def generar_capa_oro_y_publicar():
    print("[*] Iniciando Job Spark: Capa Plata -> Capa Oro (MinIO)...")
    
    spark = SparkSession.builder \
        .appName("IoT-Medallion-SilverToGold") \
        .master("local[1]") \
        .config("spark.driver.memory", "512m") \
        .config("spark.executor.memory", "512m") \
        .config("spark.driver.maxResultSize", "128m") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "admin") \
        .config("spark.hadoop.fs.s3a.secret.key", "adminadmin") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
        .config("spark.hadoop.fs.s3a.connection.maximum", "100") \
        .config("spark.hadoop.fs.s3a.multiobjectdelete.enable", "false") \
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1") \
        .config("spark.hadoop.fs.s3a.attempts.maximum", "3") \
        .config("spark.hadoop.fs.s3a.connection.timeout", "200000") \
        .config("spark.hadoop.fs.s3a.socket.timeout", "200000") \
        .getOrCreate()

    silver_s3_path = "s3a://datalake/silver/iot/sensor_aula_01/"
    gold_s3_path   = "s3a://datalake/gold/iot/sensor_aula_01/hourly_metrics/"

    print("[*] Leyendo Capa Plata Parquet desde MinIO...")
    df_silver = spark.read.parquet(silver_s3_path)

    print("[*] Calculando metricas agregadas por hora para el dispositivo...")
    df_gold = df_silver \
        .withColumn("date_hour", date_trunc("hour", col("parsed_timestamp"))) \
        .groupBy("date_hour", "id_dispositivo") \
        .agg(
            avg("temp").alias("avg_temperature"),
            max("temp").alias("max_temperature"),
            min("temp").alias("min_temperature"),
            avg("hum").alias("avg_humidity"),
            avg("volt").alias("avg_voltage"),
            avg("latency").alias("avg_latency"),
            count("id_evento_global").alias("num_events"),
            sum(when(lower(col("lux")) == "luz", 1).otherwise(0)).alias("lecturas_luz"),
            sum(when(lower(col("lux")) == "oscuro", 1).otherwise(0)).alias("lecturas_oscuro")
        ) \
        .orderBy("date_hour")

    print("[*] Guardando Capa Oro en MinIO (Formato Parquet)...")
    df_gold.write \
        .mode("overwrite") \
        .parquet(gold_s3_path)
    print(f"[✓] Capa Oro creada con exito en MinIO: {gold_s3_path}")

    spark.stop()

if __name__ == "__main__":
    generar_capa_oro_y_publicar()