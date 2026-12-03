# Databricks notebook source
# MAGIC %md
# MAGIC ### inferSchema=true

# COMMAND ----------

df = spark.read.option("header", True)\
    .option("inferSchema", True) \
.csv("/Volumes/workspace/default/raw_data_10nov/orders_3_months-v2.csv")
display(df)
#df.show(5)
#df.summary()
#df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ####csv file readfrom volume with datatype casting 

# COMMAND ----------

#data type mentioning for csv loading columns
from pyspark.sql import functions as F, types as T    #import 
csv_schema = T.StructType([
    T.StructField("order_id", T.StringType(), True),
    T.StructField("order_date", T.DateType(), True),
    T.StructField("product", T.StringType(), True),
    T.StructField("qty", T.IntegerType(), True),
    T.StructField("country", T.StringType(), True),
    T.StructField("order_channel", T.StringType(), True),
    T.StructField("unit_price", T.FloatType(), True),
    T.StructField("order_value", T.FloatType(), True)
])

#.option("header", True)\ or use .options() as below
# .format
df1 = spark.read.format("csv")\
    .options(header=True , dateformat="yyyy-mm-dd")\
    .schema(csv_schema) \
.csv("/Volumes/workspace/default/raw_data_10nov/orders_3_months-v2.csv")
#display(df1)
df1.show(3)


         \



# COMMAND ----------

# MAGIC %md
# MAGIC ####filter withcolumn order by, coliumn rename

# COMMAND ----------

#from pyspark.sql import functions as F
#filter withcolumn order by in readcsv output
#df1.show(4)
#df1.printSchema
#df1.count()
df2 = df1.select("order_id", "order_date", "order_channel", "order_value", "product", "order_value")\
    .withColumn("order_value_Rs", F.col("order_value")*94) \
    .orderBy(F.col("order_date").desc(), F.col("product").desc())\
            .filter((F.col("order_date") == "2026-01-14" ) & (F.col("order_value") > 1400 ) & (F.col("order_channel") == "online") )\
        .withColumnRenamed("order_id", "idNo")
    
    
df2 .display()   



    
    
        

# COMMAND ----------

# MAGIC %md
# MAGIC ###output to parqauet file

# COMMAND ----------

df3 = df1.select("order_id", "order_date", "order_channel", "order_value", "product")\
    .withColumn("order_value_Rs", F.col("order_value")*94) \
    .orderBy(F.col("order_date").desc(), F.col("product").desc())\
        .withColumnRenamed("order_id", "idNo")

df3.write.mode("overwrite").parquet("/Volumes/workspace/default/raw_data_10nov/orders_3")

# COMMAND ----------

# MAGIC %md
# MAGIC ### SQL

# COMMAND ----------

#spark SQL
df3 = spark.sql("select * from workspace.default.movie_actors where lead_role = 'Yes'")
display(df3)



# COMMAND ----------

# MAGIC %md
# MAGIC ###sql using %sql

# COMMAND ----------

# MAGIC
# MAGIC %sql
# MAGIC select * from workspace.default.movie_actors where lead_role = 'Yes';
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### _sqldf

# COMMAND ----------

#handing in data frame from previous page sql output of %sql
my_new_df = _sqldf
display(my_new_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### loading data from array to dataframe

# COMMAND ----------

#loading data from array
from  pyspark.sql import functions as F, types as T
weather_data = [
    # London, UK
    ("2026-11-11", "10°C", "15 km/h", "Light Rain", "London"),
    ("2026-11-12", "9°C", "12 km/h", "Sunny", "London"),
    # New York, USA
    ("2026-11-11", "17°C", "20 km/h", "Partly Cloudy", "New York"),
    ("2026-11-12", "13°C", "22 km/h", "Rain Showers", "New York"),
    # Tokyo, Japan
    ("2026-11-11", "18°C", "10 km/h", "Clear Skies", "Tokyo"),
    ("2026-11-12", "16°C", "12 km/h", "Mostly Sunny", "Tokyo"),    
    # Sydney, Australia
    ("2026-11-11", "24°C", "18 km/h", "Sunny & Warm", "Sydney"),
    ("2026-11-12", "26°C", "20 km/h", "Clear Skies", "Sydney"),
    # Mumbai, India
    ("2026-11-11", "34°C", "14 km/h", "Sunny & Hot", "Mumbai"),
    ("2026-11-12", "35°C", "12 km/h", "Sunny", "Mumbai"),
]
schema = "day string, temp string, wind string, weather string, city string"
dfW = spark.createDataFrame(weather_data, schema)  #loading into data frame
dfW = dfW.withColumn("day",F.to_date("day","yyyy-mm-dd")) #formattaing date 

#dfW.schema
#dfW.select("day", "wind", "city","weather").filter(dfW.city != "Mumbai").display()


# COMMAND ----------

# MAGIC %md
# MAGIC ### temp view creating from dataframe

# COMMAND ----------


dfW.createOrReplaceTempView("weather_vw")
spark.sql("select  temp, wind,city, day, weather from weather_vw order by weather desc").display()

#dfW.createOrReplaceGlobalTempView("weather_vwG")





# COMMAND ----------

# MAGIC %md
# MAGIC ### query temp view in %sql

# COMMAND ----------

# MAGIC %sql
# MAGIC select  temp, wind,city, day, weather from weather_vw order by weather desc                 
# MAGIC