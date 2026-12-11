# Databricks notebook source
# DBTITLE 1,Load Restaurant Branch Data from Delivery Catalog
restaurant_branches = spark.table("food_delivery_postgres_catalog.food_delivery.restaurant_branches")

# COMMAND ----------

# DBTITLE 1,Fetch Restaurant Data from Food Delivery Catalog
restaurants = spark.table("food_delivery_postgres_catalog.food_delivery.restaurants")

# COMMAND ----------

# DBTITLE 1,Identify Duplicate Restaurant Branch IDs in Dataset
#- Check duplicate branch IDs.
from pyspark.sql.functions import col,count
restaurant_branches.groupBy("branch_id")\
                   .agg(count("*").alias("branch_duplicate"))\
                   .filter(col("branch_duplicate")>1)\
                   .show()

# COMMAND ----------

# DBTITLE 1,Validate Invalid Restaurant IDs Against Branch Data
#Next task: Validate restaurant IDs against the restaurants table.
invalid_restaurant_ids = restaurant_branches.join(
    restaurants,
    on = "restaurant_id",
    how = "left_anti"
)
print("Invalid restaurant IDs:", invalid_restaurant_ids.count())

# COMMAND ----------

# DBTITLE 1,Count Valid and Invalid Restaurant Branch Records
invalid_restaurant_ids = restaurant_branches.join(
    restaurants,
    on="restaurant_id",
    how="left_anti"
)

valid_restaurant_branches = restaurant_branches.join(
    restaurants,
    on="restaurant_id",
    how="left_semi"
)

print("Valid records:", valid_restaurant_branches.count())
print("Quarantine records:", invalid_restaurant_ids.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ###- Validate branch names (check NULL values, empty strings and unnecessary spaces).

# COMMAND ----------

# DBTITLE 1,Count Invalid Restaurant Branch Names with Null or Empt ...
from pyspark.sql.functions import trim,col
restaurant_branches.filter((col("branch_name").isNull()) | (trim(col("branch_name")) == "")).count()

# COMMAND ----------

# MAGIC %md
# MAGIC ####missing the branch names validation

# COMMAND ----------

# DBTITLE 1,Identify Invalid Branch Names in Restaurant Data
invalid_branch_names = restaurant_branches.filter(
    (col("branch_name").isNull()) |
    (trim(col("branch_name")) == "")
)

# COMMAND ----------

# DBTITLE 1,Add Rejection Reason and Timestamp to Invalid Branches
from pyspark.sql.functions import lit, current_timestamp
quarantine_branch_name = (
    invalid_branch_names
    .withColumn("rejection_reason",lit("empty or missing branch name"))\
    .withColumn("rejection_ts", current_timestamp())

)

# COMMAND ----------

# DBTITLE 1,Display Quarantine Branch Name Data Overview
quarantine_branch_name.show()

# COMMAND ----------

# DBTITLE 1,Trim Branch Names in Restaurant Branches DataFrame
from pyspark.sql.functions import *
restaurant_branches = restaurant_branches.withColumn(
    "branch_name",trim(col("branch_name"))
)

# COMMAND ----------

# DBTITLE 1,Sorted List of Restaurant Branch Names
restaurant_branches.select("branch_name").orderBy(desc("branch_name")).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Next task: Validate branch phone numbers
# MAGIC We need to check:
# MAGIC 1. Missing phone numbers (NULL).
# MAGIC 2. Empty phone numbers.
# MAGIC 3. Invalid phone number formats.
# MAGIC 4. Phone numbers containing alphabets or special characters.

# COMMAND ----------

# DBTITLE 1,Identify Invalid Contact Numbers in Restaurant Branches
invalid_contact_numbers = restaurant_branches.filter(
    (col("contact_number").isNull()) |
    (trim(col("contact_number")) == "") |
    (~col("contact_number").rlike("^[6-9][0-9]{9}$"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC Next step: Separate invalid records into quarantine

# COMMAND ----------

# DBTITLE 1,Invalid Contact Numbers with Quarantine Details


quarantine_contact_numbers = (
    invalid_contact_numbers
    .withColumn("rejection_reason", lit("Invalid contact number"))
    .withColumn("quarantine_timestamp", current_timestamp())
)

# COMMAND ----------

# DBTITLE 1,Count of Quarantine Contact Records
quarantine_contact_numbers.count()

# COMMAND ----------

# DBTITLE 1,Display Counts of Original Invalid and Quarantine Recor ...
print("Original records:", restaurant_branches.count())

print("Invalid records:", invalid_contact_numbers.count())

print("Quarantine records:", quarantine_contact_numbers.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Next task: Validate branch addresses

# COMMAND ----------

# DBTITLE 1,Count Restaurant Branches with Missing or Blank Address ...
from pyspark.sql.functions import col,trim
restaurant_branches.filter(
   (col("address").isNull()) | (trim(col("address")) == "")
).count()

# COMMAND ----------

restaurant_branches.printSchema()

# COMMAND ----------

columns = ["area","city","state","pincode"]

# COMMAND ----------

# # invalid_address = restaurant_branches.filter(
# #     *[sum(when(col(c).isNull(),1).otherwise(0))for c in columns]
# # )
# invalid_address = restaurant_branches.filter(
#     *[sum(when(col(c).isNull(),1).otherwise(0)) for c in columns]
# )
from functools import reduce

condition = reduce(
    lambda a, b: a | b,
    [
        col(c).isNull() | (trim(col(c)) == "")
        for c in columns
    ]
)

# COMMAND ----------

# MAGIC %md
# MAGIC 1. Check duplicate branch
# MAGIC Possible columns:
# MAGIC - restaurant_id
# MAGIC - address
# MAGIC - area
# MAGIC - city
# MAGIC - state
# MAGIC - pincode

# COMMAND ----------

restaurant_branches.groupBy(["restaurant_id","address","area","city","state","pincode"]).count().filter(col("count")>1).show()

# COMMAND ----------

# DBTITLE 1,Find Duplicate Restaurant Branches by Full Location Det ...
from pyspark.sql.functions import *
duplicate_locations = restaurant_branches.join(
    restaurant_branches.groupBy(
        "restaurant_id", "address", "area", "city", "state", "pincode"
    ).count().filter(col("count") > 1).drop("count"),
    on=["restaurant_id", "address", "area", "city", "state", "pincode"],
    how="inner"
)

duplicate_locations.orderBy("restaurant_id", "branch_id").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Next task: Validate branch_status

# COMMAND ----------

restaurant_branches.select("branch_status").distinct().show(truncate = False)

# COMMAND ----------

restaurant_branches.groupBy("branch_status").count().filter(col("count")>1).show()

# COMMAND ----------

