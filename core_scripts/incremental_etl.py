import json
import os
import sys
from pyspark.sql import SparkSession
from pathlib import Path
from pyspark.sql import functions as F
from datetime import timedelta, datetime, timezone
from load_to_postgres import load_payment_events,load_fact_payments        #payment events loading
from transform_payments import get_latest_payments      #incremental fact loading
from read_from_postgres import read_payment_events      #incremental fact loading


#1. input file
raw_folder = Path("data/raw_batches")

#2. checkpoint file
checkpoint_file = Path("data/checkpoints/processed_batches.json")

#8. read persistent watermark
watermark_file = Path("data/checkpoints/watermark.json")
with watermark_file.open("r") as f:
    watermark_state = json.load(f)
previous_max_event_time = watermark_state["max_event_time"]     
previous_watermark = watermark_state["watermark"]
print("Previous maximum event time:", previous_max_event_time)
print("Previous weatermark:", previous_watermark)


#3. files to be sorted in for_loop
incoming_files = sorted(raw_folder.glob("*.jsonl"))

#3. read processed files
with open(checkpoint_file, "r") as f:
    processed_files = json.load(f)
print("Discovered files:")

#4. discover incoming files
for file in incoming_files:
    print(file.name)
print(f"Total files discovered: {len(incoming_files)}")
print(f"Previously processed_files: {processed_files}")
print(f"Total processed_files: {len(processed_files)}")

#5. identify new files
new_files = []
for file in incoming_files:
    if file.name not in processed_files:
        new_files.append(file)
print("\n New files to process:")
for file in new_files:
    print(file.name)
print(f"Total new files: {len(new_files)}")

#6. incremental processing
new_file_paths = []
for file in new_files:
    new_file_paths.append(str(file))
print(f"File paths for Spark: {new_file_paths}")

#6. spark session for processing
if len(new_file_paths)==0:
    print("NO new files. Skipping ETL")
    sys.exit(0)
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
spark = SparkSession.builder \
    .appName("FinpayIncrementalETL") \
    .master("local[2]") \
    .config("spark.sql.shuffle.partitions","2") \
    .config("spark.ui.showConsoleProgress", "false") \
    .config("spark.driver.memory", "1g") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
df = spark.read.json(new_file_paths)
print(f"Total incoming payment records: {df.count()}")
df.show(5, truncate=False)

#7. data quality check
#7a. invalid payments
invalid_amount_df = df.filter(
    (F.col("amount") <= 0) | (F.col("amount").isNull())
)
print(f"Invalid aount records: {invalid_amount_df.count()}")
invalid_amount_df.show(truncate=False)

#7a. seperate valid amount records
valid_df = df.filter(
    (F.col("amount") > 0) & (F.col("amount").isNotNull())
)
print(f"Valid amount records: {valid_df.count()}")

#7b. separate missing mandatory fields
missing_fields_df = valid_df.filter(
    F.col("event_id").isNull() |
    F.col("transaction_id").isNull() |
    F.col("customer_id").isNull() |
    F.col("merchant_id").isNull() |
    F.col("event_timestamp").isNull()
)
print("Missing mandatory fields:", missing_fields_df.count())

#7b. separate clean records
clean_df = valid_df.filter(
    F.col("event_id").isNotNull() &
    F.col("transaction_id").isNotNull() &
    F.col("customer_id").isNotNull() &
    F.col("merchant_id").isNotNull() &
    F.col("event_timestamp").isNotNull() 
)
print("Clean fields:", clean_df.count())

#7c.duplicate events
duplicate_df = clean_df.groupBy("event_id") \
    .count()\
    .filter(F.col("count")>1)
print("Duplicate event IDs: ")
duplicate_df.show(truncate=False)
#remove duplicates
dedup_df = clean_df.dropDuplicates(["event_id"])
print(f"Records before deduplication: {clean_df.count()}")
print(f"Records after deduplication: {dedup_df.count()}")
print(f"Duplicated records removed: {clean_df.count() - dedup_df.count()}")

#7d. late arriving data handling
#7d. timestamp conversion
spark.conf.set("spark.sql.session.timeZone", "UTC")
timestamp_df = dedup_df.withColumn(
    "event_timestamp",
    F.to_timestamp(F.col("event_timestamp"))
)
timestamp_df.printSchema()
timestamp_df.agg(
    F.min("event_timestamp").alias("earliest_event"),
    F.max("event_timestamp").alias("latest_event")
).show(truncate=False)

#7d/8.calculate watermark
# Extract the maximum event timestamp
max_event_time = timestamp_df.agg(                               #max_event_time = max event timestamp in current batch
    F.max(F.unix_micros("event_timestamp")).alias("max_time")
).first()["max_time"]
#convert to UTC datetime
max_event_time = datetime.fromtimestamp(
    max_event_time / 1000000, tz=timezone.utc
)
allowed_lateness = timedelta(minutes=30)        #allows half hr latness

#8.Find global max event time
if previous_max_event_time is None:             #prev_max_event_time = prev max time from prev runs
    global_max_event_time = max_event_time      #global highest timestamp so far
else:
    previous_max = datetime.fromisoformat(previous_max_event_time)

    global_max_event_time = max(
        previous_max,
        max_event_time
    )
#8.calculate new watermark - to ensure watermark doesn't move backward in batch processing
new_watermark = global_max_event_time - allowed_lateness        #new watermark = global time - 30mins
print("Current batch maximum:", max_event_time)
print("Global maximum event time:", global_max_event_time)
print("New watermark:", new_watermark)

#7d. Late-event classification
if previous_watermark is None:                  #added this line after creating persistent watermark 
    classified_df = timestamp_df.withColumn(
        "arrival_status", F.lit("ON_TIME")
    )
else:
    classified_df = timestamp_df.withColumn(
        "arrival_status", 
        F.when(
            F.col("event_timestamp") < F.to_timestamp(F.lit(previous_watermark)), 
            "LATE"
        ).otherwise("ON_TIME")
    )
classified_df.groupBy("arrival_status").count().show()

#8. seperate on-time and late arriving events
on_time_df = classified_df.filter(
    F.col("arrival_status") == "ON_TIME"
)
late_df = classified_df.filter(
    F.col("arrival_status") == "LATE"
)
print("On-time events: ", on_time_df.count())
print("Late arrived events: ", late_df.count())

#9. Load processed payment events into PostgreSQL
#load_payment_events(classified_df)

#11. Load payment event history 
load_payment_events(classified_df)
# 11. Read accepted events from PostgreSQL
events_df = read_payment_events(spark)
# 11. Pick latest event transaction
fact_df = get_latest_payments(events_df)
print("Unique transactions:", fact_df.count())
#11.Insert or update transaction-level records
load_fact_payments(fact_df)


#10. update processed file checkpoint
for file in new_files:
    processed_files.append(file.name)
with checkpoint_file.open("w") as f:
    json.dump(processed_files,f,indent=4)
print("Checkpoint updated successfully!")

#10. save persistent watermark
watermark_state = {
    "max_event_time": global_max_event_time.isoformat(),
    "watermark": new_watermark.isoformat()
}
with watermark_file.open("w") as f:
    json.dump(watermark_state, f, indent=4)
print("Watermark updated successfully!")

spark.stop()
