from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *

spark = SparkSession.builder \
    .appName('ECommerce Streaming') \
    .getOrCreate()

spark.sparkContext.setLogLevel('WARN')

schema = StructType([
    StructField('userId',    StringType(), True),
    StructField('timestamp', StringType(), True),
    StructField('productId', StringType(), True),
    StructField('category',  StringType(), True),
    StructField('action',    StringType(), True),
    StructField('price',     DoubleType(), True)
])

raw_stream = spark.readStream \
    .format('socket') \
    .option('host', 'localhost') \
    .option('port', 9999) \
    .load()

events = raw_stream.select(
    F.from_json(F.col('value'), schema).alias('data')
).select('data.*')

revenue_stream = events \
    .filter(F.col('action') == 'PURCHASE') \
    .groupBy('category') \
    .agg(F.round(F.sum('price'), 2).alias('running_revenue'))

query = revenue_stream.writeStream \
    .outputMode('complete') \
    .format('console') \
    .trigger(processingTime='5 seconds') \
    .start()

query.awaitTermination()
