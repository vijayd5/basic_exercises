# Databricks notebook source
df = spark.table("workspace.default.cinemas")
df.display()

# COMMAND ----------

df.show(5)

# COMMAND ----------

df.printSchema()

# COMMAND ----------

df.count()

# COMMAND ----------

df.columns

# COMMAND ----------

display(df.describe())

# COMMAND ----------

display(df.summary())

# COMMAND ----------

# MAGIC %md
# MAGIC ###column filtering
# MAGIC
# MAGIC
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

df_trim = df.select("name","director_name","category","year_of_release" )
df_trim.show(5)

# COMMAND ----------

df_trim = df.select("name", "age_restriction", "budget", "length", "director_name")
#df_trim.show(3, truncate=False)
df_trim.show(3, truncate=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Row Filtering

# COMMAND ----------

df_filtered = df.filter((df.year_of_release >= 2000) )
#df_filtered.show(10)
df_filtered.count()

# COMMAND ----------

# df.column_name or df[array] used here
df_filt1 = df.filter((df["year_of_release"] > 2000) & (df.year_of_release < 2004) )
df_filt1.count()

# COMMAND ----------

#row selectino 1
from pyspark.sql.functions import col as colf
df_filt2 = df.filter(
    (colf("year_of_release") > 2000) & (colf("year_of_release") < 2004)
)
df_filt2.count()

# COMMAND ----------

#without import as
#row selectino 2
from pyspark.sql.functions import col 
df_filt3 = df.filter(
    (col("year_of_release") > 2000) & (col("year_of_release") < 2004)
)
df_filt3.count()

# COMMAND ----------

# row selectino 3
from pyspark.sql.functions import col 

df = spark.table("workspace.default.cinemas")
db_filt4 = df.filter(col("year_of_release").between(2000,2004))
db_filt4.count()

# COMMAND ----------

#row selection 4
#df.describe().show()
#display(df.summary)
df.filter(df["studio"] .like ('Mar%')).display()

# COMMAND ----------

#unique values
df.select("language").distinct().display()

# COMMAND ----------

df.select("language","category").distinct().display()

# COMMAND ----------

#column title chaging during select
df.select("name","budget","revenue","imdb_rating").withColumnRenamed("name","movie_name").withColumnRenamed("budget","movie_budget").withColumnRenamed("revenue","movie_revenue").withColumnRenamed("imdb_rating","movie_rating").display()


# COMMAND ----------

#inspecting column title changing
df.withColumnRenamed("name","movie_name").withColumnRenamed("budget","movie_budget").withColumnRenamed("revenue","movie_revenue").display()


# COMMAND ----------

