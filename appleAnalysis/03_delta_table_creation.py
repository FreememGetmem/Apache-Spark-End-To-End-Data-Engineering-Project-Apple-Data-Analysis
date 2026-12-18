# Databricks notebook source
# File location and type
file_location ="/Volumes/apachespark_e2e/landing/datas/Customer_Updated.csv"
file_type ="csv"

# CSV options
infer_schema ="true"
first_row_is_header ="true"
delimiter =","


# The applied options are for CSV files. For other file types, these will be ignored.
df = spark.read.format(file_type)\
    .option("inferSchema", infer_schema)\
    .option("header", first_row_is_header)\
    .option("sep", delimiter)\
    .load(file_location)
display(df)

# COMMAND ----------

# Create a view or table
temp_table_name = "customer_delta_table"
df.createOrReplaceTempView(temp_table_name)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM customer_delta_table
# MAGIC

# COMMAND ----------

# Create a delta table in my Catalog called apachespark_e2e
permanent_table_name = "apachespark_e2e.landing.customer_delta_table_persist"
df.write.format("delta").mode("overwrite").saveAsTable(permanent_table_name)
