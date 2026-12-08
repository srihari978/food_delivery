# Databricks notebook source
# DBTITLE 1,Load Customer Address Data from Food Delivery Catalog
customers_address_df = spark.table(
    "food_delivery_postgres_catalog.food_delivery.customer_addresses"
)

# COMMAND ----------

customers_address_df.printSchema()

# COMMAND ----------

# DBTITLE 1,Identify Duplicate Address IDs in Customer Data
from pyspark.sql.functions import count, col
customers_address_df_duplicate_address_id= customers_address_df.groupBy("address_id").agg(count("*").alias("count")).filter(col("count")>1)
customers_address_df_duplicate_address_id.show(10,truncate=False)

# COMMAND ----------

# DBTITLE 1,Display Unique Address IDs from Customer Dataset
customers_address_df.select("address_id").show()

# COMMAND ----------

# DBTITLE 1,checking Null values in address_id
customers_address_df_address_id_null = customers_address_df.filter(col("address_id").isNull())
print(customers_address_df_address_id_null.count())

# COMMAND ----------

# DBTITLE 1,Count Null Values Across All Customer Address Columns
# from pyspark.sql.functions import col, sum

# customers_address_df.select(
#     *[
#         sum(col(c).isNull().cast("int")).alias(c)
#         for c in customers_address_df.columns
#     ]
# ).show()
from pyspark.sql.functions import col

for c in customers_address_df.columns:
    print(c, customers_address_df.filter(col(c).isNull()).count())

# COMMAND ----------

customers_df = spark.table(
    "food_delivery_postgres_catalog.food_delivery.customers"
)

# COMMAND ----------

# DBTITLE 1,Find Customer Records Missing Address in Address Datase ...
customers_address_df_customer_adrress_id_not_present = customers_address_df.join(customers_df,on="customer_id",how="leftanti")

# COMMAND ----------

customers_address_df_customer_adrress_id_not_present.count()

# COMMAND ----------

customers_address_df.show(10,truncate=False)

# COMMAND ----------

# customers_address_df_customer_adrress_type_not_present = customers_address_df.join(customers_df,on=address)
customers_address_df.select("address_type").distinct().show()

# COMMAND ----------

from pyspark.sql.functions import col,upper,trim
customers_address_df_address_type_upper = customers_address_df.withColumn("address_type",upper(trim(col("address_type"))))
customers_address_df_address_type_upper.show(10,truncate=False)


# COMMAND ----------

valid_dataframe = customers_address_df.filter(col("address_type").isin('HOME','OFFICE'))
invalid_dataframe = customers_address_df.filter(~col("address_type").isin('HOME','OFFICE'))
valid_dataframe.show(10,truncate=False)

# COMMAND ----------

print("Total records:", customers_address_df.count())

print("Valid records:", valid_dataframe.count())

print("Invalid records:", invalid_dataframe.count())

# COMMAND ----------

valid_postal_code = customers_address_df.filter(
    col("postal_code").rlike("^[0-9]{6}$")
)

# COMMAND ----------

from pyspark.sql.functions import col,trim
customer_address_df_null = customers_address_df.filter(trim(col("city")).isNull() | trim(col("city")=="")).count()

# COMMAND ----------

from pyspark.sql.functions import col,trim

customers_df_address_null_created_at = customers_address_df.filter(col("created_at").isNull()| col("updated_at").isNull())

# COMMAND ----------

customers_df_address_null_created_at.show(10, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import col,sum,when
customer12 = customers_address_df.select(
    [sum(when(col(c).isNull(),1).otherwise(0)).alias(c)
    for c in customers_address_df.columns
    ]
)
print(customer12)

# COMMAND ----------

from pyspark.sql.functions import col

for c in customers_address_df.columns:
    print(c, customers_address_df.filter(col(c).isNull()).count())

# COMMAND ----------

from pyspark.sql.functions import col,trim
customers_address_df.filter(trim(col("city"))=="").count()

# COMMAND ----------

# DBTITLE 1,Count Blank Spaces in Customer Address Columns
from pyspark.sql.functions import col,trim,sum,when
columns = ["house_number","street_name","landmark","area","city","state"]
customers_address_df.select(
    *[sum(when(trim(col(c))=="",1).otherwise(0)).alias(c)
      for c in columns
      ]
).show()
# from pyspark.sql.functions import col, trim, sum, when
# columns = ["house_number", "street_name", "landmark", "area", "city", "state"]
# customers_address_df.select(
#     *[
#         sum(when(trim(col(c)) == "", 1).otherwise(0)).alias(c)
#         for c in columns
#     ]
# ).show()

# COMMAND ----------

