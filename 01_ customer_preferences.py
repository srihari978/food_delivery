# Databricks notebook source
# DBTITLE 1,Display Schema of Customer Preferences Table
customer_perferences = spark.table("food_delivery_postgres_catalog.food_delivery.customer_preferences")
customer_perferences.printSchema()

# COMMAND ----------

# DBTITLE 1,Show Sample Records from Customer Preferences Dataset
customer_perferences.show(10,truncate=False)

# COMMAND ----------

# DBTITLE 1,Identify Preference IDs With Multiple Records
from pyspark.sql.functions import col,count
customer_perferences_id = customer_perferences.groupBy("preference_id")\
                                              .agg(count("*").alias("count"))\
                                              .filter(col("count")>1)

# COMMAND ----------

# DBTITLE 1,Display Sample Rows from Customer Preferences Data
customer_perferences_id.show(10,truncate=False)

# COMMAND ----------

# DBTITLE 1,Remove Duplicate Rows Based on Preference ID
customer_perferences_id = customer_perferences_id.dropDuplicates(["preference_id"])

# COMMAND ----------

# DBTITLE 1,Load Customer Data from Food Delivery Catalog
customers_df = spark.table(
    "food_delivery_postgres_catalog.food_delivery.customers"
)

# COMMAND ----------

customer_id_validation = customer_perferences.join(
    customers_df,
    on="customer_id",
    how ="left_anti"
    )

# customer_id_validation = customer_perferences.join(
#     customers_df,
#     on="customer_id",
#     how="left_anti"
# )

customer_id_validation.select("preference_id")

# COMMAND ----------

# DBTITLE 1,Count Null Entries in Each Column of Customer Preferenc ...
# from pyspark.sql.functions import when, col, sum

# customer_perferences.select(
#     *[
#         sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
#         for c in customer_perferences.columns
#     ]
# ).show()
from pyspark.sql.functions import when,col,sum
customer_perferences.select(
    *[
        sum(when(col(c).isNull(),1).otherwise(0)).alias(c)
        for c in customer_perferences.columns
     ]
).show()

# COMMAND ----------

# DBTITLE 1,Count Empty and Whitespace Strings in Customer Preferen ...
from pyspark.sql.functions import col, trim, when, sum

# Get only string columns
string_columns = [
    field.name
    for field in customer_perferences.schema.fields
    if field.dataType.simpleString() == "string"
]

# Count empty strings and whitespace-only values
customer_perferences.select(
    *[
        sum(
            when(trim(col(c)) == "", 1).otherwise(0)
        ).alias(c)
        for c in string_columns
    ]
).show()

# COMMAND ----------

# DBTITLE 1,Trim Whitespace from All String Columns in Dataset
# string_columns = [
#     field.name
#     for field in customer_perferences.schema.fields
#     if field.dataType.simpleString() == "string"
# ]
string_columns = [
    field.name
    for field in customer_perferences.schema.fields
    if field.dataType.simpleString()== "string"
]
customer_perferences.select(
    *[trim(col(c)).alias(c)
      for c in string_columns
      ]
).show()

# COMMAND ----------

# DBTITLE 1,Trim Whitespace from String Columns in Customer Prefere ...
for c in string_columns:
    customer_perferences = customer_perferences.withColumn(c,trim(col(c)))
customer_perferences.select(*string_columns).show()

# COMMAND ----------

customer_perferences.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col,initcap
for c in string_columns:
    customer_perferences = customer_perferences.withColumn(c,initcap(col(c)))
customer_perferences.select(*string_columns).show()



# COMMAND ----------

# DBTITLE 1,Filter Customer Preferences Excluding Common Spice Leve ...
from pyspark.sql.functions import *
customer_perferences.filter(~col("spice_level").isin("Mild","Spicy","Medium")).show()

# COMMAND ----------

# DBTITLE 1,Count Distinct Preferred Cuisine Values in Customer Dat ...
from pyspark.sql.functions import col
# customer_perferences.filter(col("preferred_cuisine")).distinct().show()
customer_perferences.select("preferred_cuisine").distinct().count()

# COMMAND ----------

from pyspark.sql.functions import col
customer_perferences.filter(col("preferred_cuisine").isNull()).show()

# COMMAND ----------

customer_perferences.filter(
    col("preferred_cuisine").isNull()
).count()

# COMMAND ----------

customer_perferences.select("dietary_type").distinct().show()

# COMMAND ----------

valid_dietary = [
    "Non-Vegetarian",
    "Vegetarian",
    "Eggetarian",
    "Vegan"
]

# COMMAND ----------

invalid_dietary = customer_perferences.filter(
    ~col("dietary_type").isin(valid_dietary)
)

# COMMAND ----------

invalid_dietary.show(truncate=False)

# COMMAND ----------

customer_perferences.printSchema()

# COMMAND ----------

customer_perferences.select("preferred_cuisine").distinct().show(truncate=False)

# COMMAND ----------

