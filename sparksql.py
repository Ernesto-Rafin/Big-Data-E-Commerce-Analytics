from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName('ECommerce SparkSQL') \
    .getOrCreate()

df = spark.read.csv(
    'hdfs://localhost:9000/user/hadoop/ecommerce/ecommerce_bigdata_dataset.csv',
    header=True, inferSchema=True
)

df.createOrReplaceTempView('ecommerce')

print('=== Revenue per Category ===')
spark.sql('''
    SELECT category,
           ROUND(SUM(price), 2) AS total_revenue,
           COUNT(*) AS num_purchases
    FROM ecommerce
    WHERE action = 'PURCHASE'
    GROUP BY category
    ORDER BY total_revenue DESC
''').show()

print('=== Top 5 Products by Revenue ===')
spark.sql('''
    SELECT productId,
           ROUND(SUM(price), 2) AS product_revenue
    FROM ecommerce
    WHERE action = 'PURCHASE'
    GROUP BY productId
    ORDER BY product_revenue DESC
    LIMIT 5
''').show()

print('=== Top 10 Active Users ===')
spark.sql('''
    SELECT userId,
           COUNT(*) AS purchase_count,
           ROUND(SUM(price), 2) AS total_spent
    FROM ecommerce
    WHERE action = 'PURCHASE'
    GROUP BY userId
    ORDER BY purchase_count DESC
    LIMIT 10
''').show()

print('=== Monthly Revenue ===')
spark.sql('''
    SELECT SUBSTRING(timestamp, 1, 7) AS month,
           ROUND(SUM(price), 2) AS monthly_revenue
    FROM ecommerce
    WHERE action = 'PURCHASE'
    GROUP BY month
    ORDER BY month
''').show()

spark.stop()
