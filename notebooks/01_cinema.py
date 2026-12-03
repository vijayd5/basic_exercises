# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC ### T2D and view rows,columns

# COMMAND ----------

df = spark.table("workspace.default.cinemas")
# TABLE COLUMNS DISPLAY
#display(df)
df.columns


# COMMAND ----------

df = spark.table("workspace.default.cinemas")
#df.show(5)
df.show(4, truncate=False)



# COMMAND ----------

df1 = spark.table("workspace.default.casting")
#df1.printSchema()
#df1.count()
#df1.columns
#df1.describe()
#display(df1.describe())
#df1.summary()
display(df1.summary())


# COMMAND ----------

dfhexa  = spark.table("workspace.default.cinemas")

# column selection
df_trimmed = dfhexa.select('name','category')
#display(df_trimmed)
df_trimmed.show(2, truncate=False)



# COMMAND ----------

# MAGIC %md
# MAGIC ### Filtering rows

# COMMAND ----------

df = spark.table("workspace.default.cinemas")

# column selection
from pyspark.sql import functions as F
df.filter(F.col("name").contains("Dead")).display()



# COMMAND ----------

df = spark.table("workspace.default.`09nov_movies`")
# ROW selection 
#df_mov = df.filter("category = 'Scifi'").show(truncate=False)
#display(df_mov)

#df2 = df.filter ( df.release_date== '2020-01-17')
#df2.show(3)

# filter rows where category is not scifi
#df_not_scifi = df.filter(df.category != 'Scifi').filter( df.release_date == '2020-01-17')3
#display(df_not_scifi)
# another way
#df_not_horror = df.filter((df.category != 'Horror')  &  (df.release_date != '2020-01-17'))
#display(df_not_horror)
#d date range
df_not_comedy = df.filter((df.category != 'Comedy') 
                &  (df['release_date']  == '2020-02-07') 
                    |(df['release_date']  == '2020-01-17') )

display(df_not_comedy)


# COMMAND ----------

# MAGIC %md
# MAGIC ### adding new columns

# COMMAND ----------

df = spark.table("workspace.default.`09nov_movies`")
#df.display()

# withcolumn
from pyspark.sql.functions import col, substring
df_new = df.withColumn("rel_year", substring(col("release_date"), 1, 4).cast("int"))
df_new.filter (df_new.rel_year == 2025).display()


# COMMAND ----------

df = spark.table("workspace.default.`09nov_movies`")
#df.display()

#with column using literal function
from pyspark.sql.functions import lit
df_new = df.withColumn("status", lit("active"))
df_new.display()

# COMMAND ----------

df = spark.table("workspace.default.09nov_movies")
#df.show(5)

# with column multiple columns
from pyspark.sql.functions import col, substring
from pyspark.sql import functions as F

#df.select(substring(col("release_date"), 3, 2).alias("year")).display()
df_new = df.withColumns(
    {
    "year" : substring(col("release_date"), 1, 4),
    "month" : substring(col("release_date"), 6, 2),
    "current_year" : F.date_format(F.current_date(), "y"),
    "current_month" : F.month(F.current_date())
    }
    )
df_new.display()


# COMMAND ----------

# continution

#df_new.filter (df_new.year == df_new.current_year).display()  #worked

df_new1 = df_new.select(substring(col("release_date"), 1, 4).alias("relyr").cast("int")
  , "release_date", "language", "name",  "year", "month",  "category", "current_month", "current_year")
  #,  F.date_format(F.current_date(), "y").alias("current_year"),
#df_new1.display()
#df_new1.filter((df_new1["relyr"] >= 2024 ) & (df_new1["relyr"] <= 2025)) .display()           # worked
df_new1.filter((df_new1["year"] > 2024) & (df_new1["year"] <= 2025 )).display()                # worked

#display(df_new)


# COMMAND ----------

df = spark.table("workspace.default.09nov_movies")
#df.show(5)

#substring 
from pyspark.sql.functions import col, substring
df.select(substring(col("release_date"), 1, 5).alias("short_year")).display()


# COMMAND ----------

df = spark.table("workspace.default.cinemas")
#df.show()
#display(df.schema)
#display(df.summary)

#df.filter(df["year_of_release"].between(2000,2001)).display()

import pyspark.sql.functions as F
df.select("name","director_name","category","year_of_release").withColumn("User",F.lit("HHello")).filter(F.col("year_of_release").between(2002,2003)).orderBy(F.desc("year_of_release")).display()

#WithColumn("Sys_date", F.date_format(F.current_date(), "y")).display()


#df.columns

# COMMAND ----------

df = spark.table("workspace.default.cinemas")
#df.show()
#display(df.schema)
#display(df.summary)

#with columns
import pyspark.sql.functions as F
df.select("name","director_name","category","year_of_release").\
filter(F.col("year_of_release").between(2002,2003)).\
orderBy(F.desc("year_of_release")).\
withColumns({"hi":F.lit("hello"), "Sys_date":F.date_format(F.current_date(), "y")}).display()


#df.columns

# COMMAND ----------

