from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, window, count, to_date
from pyspark.sql.types import StructType, StringType, IntegerType
import base64

def consume_kafka_flattened():
    spark = SparkSession.builder \
        .appName("KafkaToSnowflakeFlat") \
        .master("local[*]") \
        .config("spark.jars.packages", 
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1,"
                "org.apache.commons:commons-pool2:2.11.1,"
                "org.slf4j:slf4j-api:1.7.36,"
                "net.snowflake:snowflake-jdbc:3.13.17,"
                "net.snowflake:spark-snowflake_2.12:2.10.0") \
        .getOrCreate()


    
        # 2. الـ Schema (بناءً على كود الـ Producer)
    schema = StructType() \
            .add("call_id", StringType(), True) \
            .add("caller_number", StringType(), True) \
            .add("callee_number", StringType(), True) \
            .add("call_type", StringType(), True) \
            .add("duration_seconds", IntegerType(), True) \
            .add("cell_tower_id", StringType(), True) \
            .add("status", StringType(), True) \

    # 3. القراءة من Kafka
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9094") \
        .option("subscribe", "telecom_data") \
        .option("startingOffsets", "earliest") \
        .option("maxOffsetsPerTrigger", 1000) \
        .load()

    # 4. المعالجة (Parsing + Time Conversion)
    json_df = df.selectExpr("CAST(value AS STRING) as json_str") \
        .select(from_json(col("json_str"), schema).alias("data")) \
        .select("data.*") 
    # =====================================================================
    # المسار الأول: البيانات الخام (Raw) - للكتابة في raw_users
    # =====================================================================

    # إعدادات Snowflake (مشتركة)
    with open('/home/eng-mohammed/rsa_key_pkcs8.der', "rb") as key_file:
        private_key_bytes = key_file.read()
        private_key_b64 = base64.b64encode(private_key_bytes).decode("utf-8")

    sfOptions = {
        "sfURL": "https://CXAQOVJ-AT08989.snowflakecomputing.com",
        "sfUser": "MOHALI",
        "sfDatabase": "CALL_DB",
        "sfSchema": "CALL_SCHEMA",
        "sfWarehouse": "CDR_WH",
        "sfRole": "ACCOUNTADMIN",
        "dbtable": "STAGE_TABLE",
        "pem_private_key": private_key_b64,
        "streaming_stage": "MY_STRIMING_STAGE" 
    }

    # كتابة البيانات الخام إلى raw_users
    query_raw = json_df.writeStream \
        .format("net.snowflake.spark.snowflake") \
        .options(**sfOptions) \
        .option("checkpointLocation", "/tmp/sf_checkpoint_raw") \
        .outputMode("append") \
        .start()


    # إبقاء السكربت يعمل
    query_raw.awaitTermination()

if __name__ == "__main__":
  consume_kafka_flattened()