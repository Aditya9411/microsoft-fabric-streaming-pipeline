#!/usr/bin/env python
# coding: utf-8

# ## Notebook 1
# 
# New notebook

# In[2]:


# Check all available tables
spark.sql("SHOW TABLES").show(truncate=False)


# In[3]:


# List files in lakehouse
mssparkutils.fs.ls("Files/")


# In[4]:


# Read using direct lakehouse path instead of table name
df_raw = spark.read.format("delta").load(
    "abfss://kafka-streaming-project@onelake.dfs.fabric.microsoft.com/streaming_lakehouse.Lakehouse/Tables/dbo/raw_bike_events"
)
df_raw.printSchema()
df_raw.show(5)


# In[5]:


# Find your lakehouse ID
mssparkutils.fs.ls("abfss://kafka-streaming-project@onelake.dfs.fabric.microsoft.com/")


# In[6]:


mssparkutils.fs.ls("abfss://kafka-streaming-project@onelake.dfs.fabric.microsoft.com/streaming_lakehouse1.Lakehouse/Tables/")


# In[7]:


df_raw = spark.read.format("delta").load(
    "abfss://kafka-streaming-project@onelake.dfs.fabric.microsoft.com/streaming_lakehouse1.Lakehouse/Tables/dbo/raw_bike_events"
)
df_raw.printSchema()
df_raw.show(5)


# In[8]:


mssparkutils.fs.ls("abfss://kafka-streaming-project@onelake.dfs.fabric.microsoft.com/streaming_lakehouse1.Lakehouse/Tables/dbo/")


# In[9]:


df_raw = spark.read.format("delta").load(
    "abfss://kafka-streaming-project@onelake.dfs.fabric.microsoft.com/streaming_lakehouse1.Lakehouse/Tables/dbo/raw_bike_events1"
)
df_raw.printSchema()
df_raw.show(5)


# In[10]:


from pyspark.sql.functions import col, round, current_timestamp

df_silver = df_raw.select(
    col("BikepointID"),
    col("Street"),
    col("Neighbourhood"),
    col("Latitude").cast("double"),
    col("Longitude").cast("double"),
    col("No_Bikes").cast("integer"),
    col("No_Empty_Docks").cast("integer")
).withColumn(
    "Total_Docks", col("No_Bikes") + col("No_Empty_Docks")
).withColumn(
    "Availability_Pct", round(
        (col("No_Bikes") / (col("No_Bikes") + col("No_Empty_Docks"))) * 100, 2
    )
).withColumn(
    "ingested_at", current_timestamp()
).dropna()

df_silver.show(5)


# In[11]:


df_silver.write.format("delta") \
    .mode("overwrite") \
    .save("abfss://kafka-streaming-project@onelake.dfs.fabric.microsoft.com/streaming_lakehouse1.Lakehouse/Tables/dbo/gold_bike_stats")

print("✅ Gold table created successfully!")

