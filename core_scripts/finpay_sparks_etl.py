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
print("Spark version:", spark.version)

print(
    "Hadoop version:",
    spark._jvm.org.apache.hadoop.util.VersionInfo.getVersion()
)

#1. load payment events
df=spark.read.json("data/raw/payment_events.jsonl")

#7. Spark performance optimization;
#7. Find number of partitions

print("Current number of partitions:", df.rdd.getNumPartitions())

#7. repartition
repartition_df = df.repartition(4)
print(
    "Partition after repartition:", repartition_df.rdd.getNumPartitions(),
    "\nrecords per partition:", repartition_df.rdd.glom().map(len).collect()
)
#7. coalesce

coalesce_df = repartition_df.coalesce(2)
print(
    "Partition after coalesce:", coalesce_df.rdd.getNumPartitions(),
    "\n Records after coalesce:", coalesce_df.rdd.glom().map(len).collect()
    )

#8. broadcast join lookup

payment_methods = [
    ("UPI", "Unified Payments Interface"),
    ("CARD", "Card payment"),
    ("NET_BANKING", "Internet Banking"),
    ("WALLET", "Digital wallet")
]
payment_lookup_df = spark.createDataFrame(
    payment_methods, ["payment_method", "payment_description"]
)
payment_lookup_df.show(truncate = False)

#8. broadcast join
enriched_df = df.join(
    F.broadcast(payment_lookup_df),
    on = "payment_method",
    how = "left"
)
enriched_df.select(
    "transaction_id",
    "payment_method",
    "payment_description"
).show(truncate = False)
enriched_df.explain()
print("Before join:", df.count())
print("After join:", enriched_df.count())

#9. caching

enriched_df.cache()
print("Cached record count:", enriched_df.count())
print("Is dataframe cached:", enriched_df.is_cached)
print("Storage level:", enriched_df.storageLevel)

#reuse cached dataframe
enriched_df.groupBy("payment_method").count().show()
enriched_df.groupBy("merchant_id").agg(
    F.sum("amount").alias("total_amount")
).show()

#release cache
enriched_df.unpersist()
print("Is dataframe cache:", enriched_df.is_cached)
#2. Find missing fields
missing_fields = df.filter(
    F.col("event_id").isNull() | F.col("transaction_id").isNull() | F.col("amount").isNull()
)
#2. Find invalid payment field
invalid_amount = df.filter(
    F.col("amount") <=0
)
#2. Find duplicate event IDs
dup_events = (
    df.groupBy("event_id").count().filter(F.col("count")>1)
)
#2. print data quality checks
print("Missing fields:", missing_fields.count())
print("Invalid payment amounts:",invalid_amount.count())
print("Duplicate event IDs:")
dup_events.show(truncate = False)

#1. inspect data
df.printSchema()
df.show(5, truncate = False)

#3. dedup for duplicate events PORF 
w = Window.partitionBy("event_id").orderBy(
    F.col("event_timestamp").desc()
    )                                   # P- partition by event id, O - ordering by timestamp

    #assign rownumber for each event id - R - Ranking
ranked_df = df.withColumn("row_num", F.row_number().over(w))   #assigning rown
    # F - filtering rown=1 and then drop rown column
dedup_df = (
    ranked_df.filter(F.col("row_num")==1)
    .drop("row_num") 
)


#1. count records
print("\n" + "=" *40)
print("Deduplication results:")
print("\n" + "-" *40)
print("total raw events:", df.count())
#3. after dedup count records
print("\n" + "=" *40)
print("After deduplication:", dedup_df.count())
print("=" *40, flush = True)

#4. latest event for each txn

txn_w = (
    Window.partitionBy("transaction_id")
              .orderBy(F.col("event_timestamp").desc())
)
latest_txn_df = (
    dedup_df.filter(F.col("transaction_id").isNotNull())
    .withColumn("rn", F.row_number().over(txn_w))
    .filter(F.col("rn") ==1)
    .drop("rn")
)
print("\n LATEST TRANSACTION STATUS",flush=True)
latest_txn_df.select("transaction_id", "event_type", "event_timestamp"
                    ).orderBy("transaction_id").show(truncate = False)
print("latest transaction rows:", latest_txn_df.count())

#5. Aggregate completed txn by payment method
payment_summary_df = (
    latest_txn_df.filter(F.col("event_type")=="PAYMENT_COMPLETED")
    .filter(F.col("amount")>0)
    .groupBy(F.col("payment_method"))
    .agg(
        F.count("*").alias("total transactions"),
        F.round(F.sum("amount"),2).alias("total_amount"),
        F.round(F.avg("amount"),2).alias("average_amount")
    )
    .orderBy("payment_method")
)
print("Payment method Summary:", flush = True)
payment_summary_df.show(truncate=False)

#6. saving completed txn in parquet and perform data reconciliation
#completed_df = (
 #   latest_txn_df
 #   .filter(F.col("event_type") == "PAYMENT_COMPLETED")
 #   .filter(F.col("amount") > 0)
#)
#completed_df.write.mode("overwrite").parquet(
#    "data/curated/completed_payments"
#)
#print("CURATED PARQUET WRITTEN")

print("\nFINPAY SCRIPT REACHED THE END", flush=True)
spark.stop()    
