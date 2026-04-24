# Big-Data-E-Commerce-Analytics
Big Data pipeline using Hadoop HDFS, MapReduce, and Apache Spark to analyze 20,000 e-commerce transactions. Includes revenue analytics, Spark SQL queries, and real-time Spark Streaming

Big Data E-Commerce Analytics Pipeline
Student: Ernesto Rafin
Course: Big Data
Assignment: Homework 12
Date: April 23, 2026

What This Project Does
This project builds a complete big data pipeline to analyze 20,000 e-commerce transactions. It uses Hadoop HDFS to store the data, MapReduce to calculate revenue, and Apache Spark for analytics, SQL queries, and real-time streaming.

Dataset
File: ecommerce_bigdata_dataset.csv
Records: 20,000
Columns: userId, timestamp, productId, category, action, price
Categories: Electronics, Home, Sports, Books, Beauty, Clothing
Actions: VIEW or PURCHASE

Project Structure
bigdata-ecommerce-analytics/
│
├── RevenueMapper.java       # Hadoop MapReduce Mapper
├── RevenueReducer.java      # Hadoop MapReduce Reducer
├── RevenueDriver.java       # Hadoop MapReduce Driver
├── analytics.py             # Spark DataFrames analytics
├── sparksql.py              # Spark SQL queries
├── streaming.py             # Spark Streaming real-time events
├── architecture.png         # System architecture diagram
└── README.md

Tech Stack

Hadoop 3.3.6 — HDFS distributed file storage
Java 11 — MapReduce job
Apache Spark — Analytics, SQL, and Streaming
PySpark — Python API for Spark
WSL Ubuntu — Linux environment on Windows


Phase 1 — Load Data into HDFS
Start Hadoop and upload the dataset to HDFS.
bashstart-dfs.sh
start-yarn.sh
hdfs dfs -mkdir -p /user/hadoop/ecommerce
hdfs dfs -put ecommerce_bigdata_dataset.csv /user/hadoop/ecommerce/
hdfs dfs -ls /user/hadoop/ecommerce/

Phase 2 — MapReduce Job (Revenue per Category)
The Mapper reads each row and outputs (category, price) for every PURCHASE. The Reducer sums all prices per category.
bash# Compile
javac -classpath $(hadoop classpath) RevenueMapper.java RevenueReducer.java RevenueDriver.java

# Package
jar cf revenue.jar RevenueMapper.class RevenueReducer.class RevenueDriver.class

# Run
hadoop jar revenue.jar RevenueDriver \
  /user/hadoop/ecommerce/ecommerce_bigdata_dataset.csv \
  /user/hadoop/ecommerce/output_revenue

# View results
hdfs dfs -cat /user/hadoop/ecommerce/output_revenue/part-r-00000
Results:
CategoryRevenue (USD)Electronics$264,753.20Home$255,281.53Sports$248,526.65Books$247,179.81Beauty$246,587.89Clothing$244,591.61

Phase 3 — Spark Analytics
Computes revenue per category, top 10 products by revenue, and top 10 most active users using PySpark DataFrames.
bashspark-submit analytics.py
Top 5 Products by Revenue:
ProductRevenueP0170$6,019.83P0187$5,992.85P0238$5,888.84P0460$5,805.86P0498$5,546.93
Top 5 Most Active Users:
UserPurchasesU079410U14889U12349U10529U04588

Phase 4 — Spark SQL
Runs SQL queries on the dataset using Spark SQL. Covers revenue per category, top products, top users, and monthly revenue trend.
bashspark-submit sparksql.py

Phase 5 — Hadoop vs Spark Comparison
FeatureHadoop MapReduceApache SparkProcessingDisk-basedIn-memorySpeedSlow10-100x fasterCodeVerbose JavaShort Python scriptsSQL SupportNot built-inBuilt-in with Spark SQLStreamingNot supportedBuilt-in Spark StreamingUsed inPhase 2 onlyPhases 3, 4, and 6
Conclusion: Spark is the better choice for this project. Hadoop was used in Phase 2 as required, but Spark handled analytics, SQL, and streaming faster and with much less code.

Phase 6 — Spark Streaming
Processes live e-commerce events from a socket in real time. Updates revenue totals every 5 seconds.
Terminal 1 — Start the stream:
bashspark-submit streaming.py
Terminal 2 — Send a test event:
bashnc -lk 9999
Then paste:
json{"userId":"U0001","timestamp":"2026-04-23 10:00:00","productId":"P0029","category":"Electronics","action":"PURCHASE","price":99.99}
The stream outputs a live table every 5 seconds showing running revenue per category.

Phase 7 — Architecture Diagram
Show Image
The pipeline follows a Lambda Architecture:

Batch Layer — HDFS + MapReduce for historical data
Speed Layer — Spark Streaming for real-time events
Serving Layer — Spark DataFrames and SQL for analytics


How to Run This Project

Install WSL Ubuntu on Windows
Install Java 11 and Hadoop 3.3.6
Install PySpark: pip3 install pyspark --break-system-packages
Start Hadoop: start-dfs.sh && start-yarn.sh
Upload dataset to HDFS (Phase 1)
Run each phase in order using the commands above


Key Results

Top Revenue Category: Electronics at $264,753.20
Top Product: P0170 at $6,019.83
Most Active User: U0794 with 10 purchases
Total Records Processed: 20,000
