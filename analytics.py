from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName('ECommerce Analytics') \
    .getOrCreate()

df = spark.read.csv(
    'hdfs://localhost:9000/user/hadoop/ecommerce/ecommerce_bigdata_dataset.csv',
    header=True, inferSchema=True
)

purchases = df.filter(df.action == 'PURCHASE')

print('=== Revenue per Category ===')
purchases.groupBy('category') \
         .agg(F.round(F.sum('price'), 2).alias('total_revenue')) \
         .orderBy(F.desc('total_revenue')) \
         .show()

print('=== Top 10 Products by Revenue ===')
purchases.groupBy('productId') \
         .agg(F.round(F.sum('price'), 2).alias('product_revenue')) \
         .orderBy(F.desc('product_revenue')) \
         .limit(10) \
         .show()

print('=== Top 10 Most Active Users ===')
purchases.groupBy('userId') \
         .agg(F.count('action').alias('purchase_count'),
              F.round(F.sum('price'), 2).alias('total_spent')) \
         .orderBy(F.desc('purchase_count')) \
         .limit(10) \
         .show()

spark.stop()
