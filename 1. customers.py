# Databricks notebook source
customers_df = spark.table(
    "food_delivery_postgres_catalog.food_delivery.customers"
)

# COMMAND ----------

# DBTITLE 1,Check duplicate customer IDs.
customers_df.printSchema()

# COMMAND ----------

# DBTITLE 1,Check duplicate customer IDs.
from pyspark.sql.functions import count,col
duplicate_customer_df = (
    customers_df
    .groupBy("customer_id")
    .agg(count("*").alias("count"))
    .filter(col("count")>1)
)
display(duplicate_customer_df)

# COMMAND ----------

# DBTITLE 1,Count Unique Customer IDs in Dataset
customers_df_distinct = customers_df.select("customer_id").distinct().count()


# COMMAND ----------

# DBTITLE 1,Identify Duplicate Customer IDs Using Window Function
#using window function
from pyspark.sql.window import Window
from pyspark.sql.functions import count, col
customers_df_duplicate_window = customers_df.withColumn(
    "id_count",
    count("*").over(Window.partitionBy("customer_id"))
).filter(col("id_count")>1)
display(customers_df_duplicate_window)

# COMMAND ----------

# DBTITLE 1,Check duplicate email addresses using grouped by
customers_df_email_duplicate = (
    customers_df
    .groupBy("email")
    .agg(count("*").alias("email_count"))
    .filter(col("email_count")>1)
)
display(customers_df_email_duplicate)

# COMMAND ----------

# DBTITLE 1,checking email using distinct
customers_df_email_distinct = customers_df.select("email").distinct().count()
print(customers_df_email_distinct)

# COMMAND ----------

# DBTITLE 1,checking email using window function
from pyspark.sql.window import Window
from pyspark.sql.functions import col
customers_df_email_duplicate_window = customers_df.withColumn(
    "email_count",
    count("*").over(Window.partitionBy("email"))
).filter(col("email_count")>1)
display(customers_df_email_duplicate_window)

# COMMAND ----------

# DBTITLE 1,checking weather customer_id have null values
    customers_df_customer_id_isnull = customers_df.filter(col("customer_id").isNull()).count()
    print(customers_df_customer_id_isnull)

# COMMAND ----------

# DBTITLE 1,Count Null Email Entries in Customer Data
customers_df_email_isnull = customers_df.filter(
    col("email").isNull()
).count()

print(customers_df_email_isnull)

# COMMAND ----------

# DBTITLE 1,Check NULL values in all columns.
from pyspark.sql.functions import count,when
customer_null_all = customers_df.select(
     [ count(when(col(c).isNull(),c)).alias(c)
      for c in customers_df.columns
])
display(customer_null_all)


# COMMAND ----------

# DBTITLE 1,Check duplicate phone numbers using group by
#duplicate Phone Number
phone_number_duplicate = customers_df.groupBy("phone_number").agg(count("*").alias("count")).filter(col("count")>1)
display(phone_number_duplicate)

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import count,col
phone_number_duplicate_window = customers_df.withColumn(
    "count",
    count("*").over(Window.partitionBy("phone_number"))
    ).filter(col("count")>1)
display(phone_number_duplicate_window)

# COMMAND ----------

customers_df.filter(
    col("phone_number").isNull()
).show()

# COMMAND ----------

# DBTITLE 1,checking Null valuse in first and last name
customer_null_first_name = customers_df.filter(col("first_name").isNull()).count()
print(customer_null_first_name)
customer_null_last_name = customers_df.filter(col("last_name").isNull()).count()
print(customer_null_last_name)

# COMMAND ----------

# DBTITLE 1,Check how many records have an empty first_name
customers_df_empty_first_name = customers_df.filter(
    (col("first_name") == "") | (col("first_name") == " ")
).count()

print(customers_df_empty_first_name)

# COMMAND ----------

from pyspark.sql.functions import trim
customers_df_empty_last_name = customers_df.filter(
    trim(col("last_name")) == ""
).count()

print(customers_df_empty_last_name)

# COMMAND ----------

# DBTITLE 1,Standardize customer names.
from pyspark.sql.functions import initcap,trim,col
customer_standardize = customers_df.select(
    col("first_name"),
    initcap(trim(col("first_name")))
)
display(customer_standardize)

# COMMAND ----------

# DBTITLE 1,last column standadize
from pyspark.sql.functions import trim,col,initcap,lower
customer_last_name_standize = customers_df.withColumn(
    "last_name",
    initcap(trim(col("last_name")))
)
display(customer_last_name_standize
)

# COMMAND ----------

# DBTITLE 1,Convert email addresses to lowercase.
customerdf = customers_df.withColumn(
    "email",
    trim(lower(col("email")))
)
customerdf.show(truncate=False)

# COMMAND ----------

customers_df.select("phone_number").show(20, truncate=False)

# COMMAND ----------

# DBTITLE 1,To remove hyphens (-) and brackets ((, )) from phone numbers, use PySpark's regexp_replace().
from pyspark.sql.functions import col,regexp_replace
customers_df_phone = customers_df.withColumn(
    "phone_number",
    regexp_replace(col("phone_number"),r"[-()]","")
)
customers_df_phone.show(20, truncate=False)

# COMMAND ----------

# DBTITLE 1,Clean and Standardize Customer Phone Numbers in Dataset
from pyspark.sql.functions import col, regexp_replace

customer_phone_clean = customers_df.withColumn(
    "phone_number",
    regexp_replace(col("phone_number"), r"[-()\s]", "")
).withColumn(
    "phone_number",
    regexp_replace(col("phone_number"), r"^\+91", "")
)

display(customer_phone_clean)

# COMMAND ----------

from pyspark.sql.functions import col, regexp_replace

customer = customers_df.withColumn(
    "phone_number",
    regexp_replace(col("phone_number"), r"^\+91", "")
)



# COMMAND ----------

customers_df.select("date_of_birth").show(20, truncate=False)


# COMMAND ----------

# DBTITLE 1,Count Customers with Missing Date of Birth Values
customer = customers_df.filter(customers_df.date_of_birth.isNull()).count()
print(customer)

# COMMAND ----------

from pyspark.sql.functions import current_date
customers_df.filter(
    col("date_of_birth") > current_date()
).show(10)

# COMMAND ----------

# DBTITLE 1,Validate customer registration dates
customer = customers_df.filter(customers_df.registration_date.isNull()).count()
print(customer)

# COMMAND ----------

# DBTITLE 1,Standardize and Display Unique Customer Genders
from pyspark.sql.functions import trim, initcap, col

customers_df = customers_df.withColumn(
    "gender",
    initcap(trim(col("gender")))
)

customers_df.select("gender").distinct().show()

# COMMAND ----------

customers_df.select("account_status").distinct().show()

# COMMAND ----------

customers_df.filter(col("account_status")== "INACTIVE").count()

# COMMAND ----------

