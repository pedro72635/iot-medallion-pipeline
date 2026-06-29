# src/jobs/bronze_to_silver.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, year, month, day, hour

def transformar_bronze_a_plata():
    print("[*] Iniciando Job Spark: Capa Bronze -> Capa Plata (MinIO)...")
    
    spark = SparkSession.builder \
        .appName("IoT-Medallion-BronzeToSilver") \
        .master("local[1]") \
        .config("spark.driver.memory", "512m") \
        .config("spark.executor.memory", "512m") \
        .config("spark.driver.maxResultSize", "128m") \
        .config("spark.memory.fraction", "0.6") \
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
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
        .getOrCreate()

    local_clean_path = "file:///tmp/iot_clean_data.jsonl"
    target_silver_s3_path = "s3a://datalake/silver/iot/sensor_aula_01/"

    print(f"[*] Leyendo registros limpios desde: {local_clean_path}")
    df_raw = spark.read.json(local_clean_path)

    print("[*] Aplicando tipado de datos y estructuracion en formato Parquet...")
    df_silver = df_raw.withColumn("id_evento", col("id_evento").cast("long")) \
                      .withColumn("id_evento_global", col("id_evento_global").cast("string")) \
                      .withColumn("parsed_timestamp", to_timestamp(col("timestamp"), "d/M/yyyy H:mm:ss")) \
                      .withColumn("temp", col("temp").cast("double")) \
                      .withColumn("hum", col("hum").cast("double")) \
                      .withColumn("volt", col("volt").cast("double")) \
                      .withColumn("uptime", col("uptime").cast("long")) \
                      .withColumn("latency", col("latency").cast("long")) \
                      .withColumn("lux", col("lux").cast("string")) \
                      .withColumn("id_dispositivo", col("id_dispositivo").cast("string"))

    df_silver = df_silver.withColumn("year", year(col("parsed_timestamp"))) \
                         .withColumn("month", month(col("parsed_timestamp"))) \
                         .withColumn("day", day(col("parsed_timestamp"))) \
                         .withColumn("hour", hour(col("parsed_timestamp")))

    df_silver = df_silver.filter(col("parsed_timestamp").isNotNull())

    print(f"[*] Guardando datos limpios en la Capa Plata de MinIO...")
    df_silver.write \
        .mode("overwrite") \
        .partitionBy("year", "month", "day") \
        .parquet(target_silver_s3_path)

    print(f"[✓] Capa Plata completada con exito en: {target_silver_s3_path}")
    spark.stop()

if __name__ == "__main__":
    transformar_bronze_a_plata()