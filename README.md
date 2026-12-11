
🏢 Real-Time Telecom Data Warehouse Pipeline

📌 Overview :

This project is an end-to-end, production-grade Data Engineering pipeline that simulates a real-time telecommunications network. It ingests Call Detail Records (CDRs) from a simulated cell tower network, processes the data in real-time, and loads it into a Snowflake Data Warehouse using an Incremental Load Strategy.

The goal of this project is to demonstrate the ability to build a scalable, fault-tolerant pipeline that handles real-time streaming, data quality, and secure cloud integration.

---

🏗️ Architecture (المعمارية)

The architecture follows a modern Streaming Data Pipeline pattern:

```text
[ Telecom Towers ] (Python Producer)
        │
        ▼ (JSON Events)
[ Apache Kafka ] (Message Broker / Topic: telecom_data)
        │
        ▼ (Streaming Micro-batches)
[ Apache Spark Structured Streaming] 
        │
        ▼ (Secure RSA Authentication via JDBC)
[ Snowflake Data Warehouse ]
        │
        ├──► [STAGE_CDR] (Staging Table)
        │
        ├──► [Task: Incremental Load] (Runs every 1 minute via Snowflake Task)
        │
        ▼ (MERGE Statement)
[ CDR_TABLE ] (Main Table) ──► [AUDIT_LOG] (Tracking)
```

🔹 Component Responsibilities:

1. Producer: Simulates telecom towers generating CDRs. Uses kafka-python to send JSON events to Kafka.
2. Kafka: Acts as the central nervous system, buffering millions of events and decoupling the producer from the processing engine.
3. Spark Streaming: Consumes data from Kafka, parses JSON, handles schema enforcement, and writes the raw events to Snowflake securely.
4. Snowflake (Warehouse & DB): Stores the data. It uses a two-step loading approach:
   · Staging Table (STAGE_CDR): Receives data from Spark.
   · Incremental Task: A scheduled Snowflake Task that runs every minute, using a MERGE statement to move data from the Staging table to the Main table (CDR_TABLE) without duplicates.

---

🛠️ Technologies Used

· Python (Data generation & Spark jobs).
· Apache Kafka (Event Streaming).
· Apache Spark / PySpark (Distributed Data Processing & Streaming).
· Snowflake (Cloud Data Warehouse).
· SQL (Transformations, MERGE, Tasks).

---

🚀 How to Run :

1. Start Kafka:
   ```bash
   # (Assuming Kafka is running locally or via Docker)
   kafka-topics.sh --create --topic telecom_data --bootstrap-server localhost:9092
   ```
2. Run the Producer:
   ```bash
   python producer.py
   ```
3. Setup Snowflake:
   Run the SQL scripts in the snowflake/ folder to create the Database, Schema, Tables, and Task.
4. Run Spark Streaming:
   ```bash
   spark-submit --master local[*] spark_streaming.py
   ```

---

 Spark Processing :

1. Kafka Reading & Schema Enforcement

Spark reads the raw bytes from Kafka. To prevent Spark from crashing due to corrupted data, we enforce a strict StructType schema using from_json.

· Challenge: If a single message doesn't match the schema, Spark might fail the entire micro-batch.

2. Transformations & Data Quality

· We extract nested JSON fields into a flat DataFrame.
· Data Quality: We apply filters to ensure call_id is not null and duration_seconds is not negative. (Future enhancement: route bad records to a Dead Letter Queue).

3. Snowflake Connection (RSA Auth)

Instead of using passwords, this project uses Key-Pair Authentication. Spark uses a .der private key to securely connect to Snowflake.

---

❄️ Deep Dive: Snowflake Architecture:

1. The Staging Pattern

Spark does not write directly to the main production table. It writes to a Staging table (STAGE_CDR). This prevents locking the main table during streaming and allows for error handling.

2. Incremental Load (MERGE)

A Snowflake Task is scheduled to run every 1 minute. It executes a MERGE statement.

· Logic: ON target.Call_id = source.Call_id. If the Call_id exists, it is ignored (preventing duplicates). If it doesn't exist, it is inserted.
· Idempotency: This ensures that even if Spark sends the same record twice, the main table remains accurate.

3. Audit Log

Every time the Task runs, it logs the timestamp, status (SUCCESS), and the number of rows processed into AUDIT_LOG1.

---

🚧 Challenges & Solutions :

Challenge 1: The "Silent Failure" of to_timestamp

· Problem: The Spark pipeline successfully connected to Snowflake, but no data arrived. The Spark UI showed batches were processed, but Snowflake was empty.
· Root Cause: The Producer was sending the timestamp in a specific ISO format (2023-10-26T10:00:00.000Z). The Spark function to_timestamp was failing to parse this format into a valid TimestampType. This resulted in NULL values. The Snowflake Spark Connector silently failed when trying to insert NULL into a TIMESTAMP_NTZ column.
· Solution: We removed the strict conversion in Spark and passed the timestamp as a String. Snowflake's TO_TIMESTAMP function handles the format conversion natively during the load.

Challenge 2: Case Sensitivity in Snowflake

· Problem: Spark was trying to write to a table named CDR_TABLE, but Snowflake couldn't find it.
· Root Cause: Snowflake treats identifiers as case-sensitive if they are not quoted. The table was created as cdr_table (lowercase).
· Solution: Changed the dbtable option in Spark to match exactly what was created in Snowflake (cdr_table), or ensured everything was created with the exact same casing.

---

🔮 Future Improvements :

1. Dockerize: Containerize the Producer and Spark applications using Docker.
2. Orchestration: Use Apache Airflow instead of Snowflake Tasks to manage the pipeline dependencies.
3. CI/CD: Implement GitHub Actions to automatically test and deploy the Spark code.
4. Data Governance: Implement Snowflake Masking Policies to hide PII (phone numbers) from unauthorized analysts.

---

Author: Eng. Ahmed Elrayah 
Data Engineering Portfolio 
