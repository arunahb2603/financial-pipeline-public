print("FINPAY SCRIPT STARTED", flush=True)
import os  #1
import sys  #1

from pyspark.sql import SparkSession  #1
from pyspark.sql import functions as F  #2
from pyspark.sql.window import Window #3
#1. using python from venv
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

#1. Create sparksession

spark = (
    SparkSession.builder
    .appName("FinPay-Payment-ETL")
    .master("local[2]")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
#1. load payment events
#df=spark.read.json("data/raw/payment_events.jsonl")
#Generate 10000 payment records

payment_df = (
    spark.range(10000)
    .select(
        F.col("id").alias("event_id"),
        (F.col("id") % 100).alias("merchant_id"),
        (F.col("id") % 3).alias("payment_method_id"),
        (F.col("id") % 500 + 100).alias("amount")
    )
)
print("Total records: ", payment_df.count())
print("Total Partitions: ", payment_df.rdd.getNumPartitions())

# payment summary

merchant_summary = (
    payment_df.groupBy("merchant_id")
    .agg(
        F.count("*").alias("Total_events"),
        F.sum("amount").alias("total_amount")
    )
)
merchant_summary.explain(mode="formatted")
merchant_summary.show(5)

print("\nFINPAY SCRIPT REACHED THE END", flush=True)
spark.stop() 
