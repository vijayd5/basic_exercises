# Databricks notebook source
# MAGIC %md
# MAGIC ####  table from csv file

# COMMAND ----------

# MAGIC %md
# MAGIC ### ###new catalog raw_bronze is created 
# MAGIC ##### stocks.csv file loaded into volume vol_rawfiles
# MAGIC #### TABLE CREATED IN SAME CATALOG FOR TST 

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE or replace TABLE raw_bronze.default.rawbronze_stocks_delta
# MAGIC as
# MAGIC SELECT *
# MAGIC FROM read_files(
# MAGIC     '/Volumes/raw_bronze/default/vol_rawfiles/stocks.csv',
# MAGIC     format => 'csv',
# MAGIC     header => true,
# MAGIC     inferSchema => true
# MAGIC );
# MAGIC
# MAGIC select count(*) from raw_bronze.default.rawbronze_stocks_delta;

# COMMAND ----------

# MAGIC %md
# MAGIC #### bronze table
# MAGIC #### created ina different catalog from different catalog using direct sql
# MAGIC ### FOR TEST PURPOSE
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE or replace TABLE workspace.default.raw_stocks_bronze
# MAGIC as
# MAGIC SELECT *
# MAGIC FROM read_files(
# MAGIC     '/Volumes/raw_bronze/default/vol_rawfiles/',
# MAGIC     format => 'csv',
# MAGIC     header => true,
# MAGIC     inferSchema => true
# MAGIC );
# MAGIC select count(*) from workspace.default.raw_stocks_bronze

# COMMAND ----------

# '/Volumes/raw_bronze/default/vol_rawfiles/stocks.csv' means one file ,, in below folder under which all files read into df

df_tst = spark.read.csv('/Volumes/raw_bronze/default/vol_rawfiles/', header=True, inferSchema=True)
df_tst.createOrReplaceTempView("stocks_bronze_vs")
df_tst.select("company_name","symbol","tick_price","sensex_listed","company_industry").filter(df_tst.company_industry != "Information Technology").display()


# COMMAND ----------

# MAGIC %md
# MAGIC ### using delta
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE TABLE raw_bronze.default.raw_stocks_delta USING DELTA
# MAGIC as
# MAGIC SELECT *, input_file_name() as filenmame
# MAGIC FROM read_files(
# MAGIC     '/Volumes/raw_bronze/default/vol_rawfiles/',
# MAGIC     format => 'csv',
# MAGIC     header => true,
# MAGIC     inferSchema => true
# MAGIC );
# MAGIC
# MAGIC SELECT COUNT(*) FROM raw_bronze.default.raw_stocks_delta ;
# MAGIC select filenmame, count(*) from raw_bronze.default.raw_stocks_delta group by filenmame

# COMMAND ----------

# DBTITLE 1,Cell 9
# MAGIC
# MAGIC %sql
# MAGIC --writing and reading back fails ## by using view it works
# MAGIC INSERT OVERWRITE DIRECTORY '/Volumes/workspace/default/output_files/'
# MAGIC USING CSV OPTIONS (header 'true') 
# MAGIC SELECT *, input_file_name() as filen
# MAGIC FROM read_files(
# MAGIC     '/Volumes/raw_bronze/default/vol_rawfiles/*.csv',
# MAGIC     format => 'csv',
# MAGIC     header => true,
# MAGIC     inferSchema => true
# MAGIC );
# MAGIC
# MAGIC --read_files cannot read back the tid-named part files written by INSERT OVERWRITE DIRECTORY,
# MAGIC --so read back using the classic CSV data source instead
# MAGIC CREATE OR REPLACE TEMP VIEW output_files_v
# MAGIC USING csv
# MAGIC OPTIONS (
# MAGIC   path '/Volumes/workspace/default/output_files/',
# MAGIC   header 'true',
# MAGIC   inferSchema 'true'
# MAGIC );
# MAGIC
# MAGIC select * from output_files_v;

# COMMAND ----------

# MAGIC %sql
# MAGIC --select * from raw_bronze.default.raw_stocks_delta
# MAGIC --DESCRIBE EXTENDED raw_bronze.default.raw_stocks_delta
# MAGIC DESCRIBE FORMATTED raw_bronze.default.raw_stocks_delta
# MAGIC
# MAGIC --select * from raw_bronze.default.rawbronze_stocks
# MAGIC --DESCRIBE FORMATTED raw_bronze.default.rawbronze_stocks
# MAGIC
# MAGIC --DESCRIBE FORMATTED workspace.default.raw_stocks_bronze

# COMMAND ----------

# DBTITLE 1,Managed Delta example header
# MAGIC %md
# MAGIC ####  Delta table — time travel

# COMMAND ----------

# DBTITLE 1,Managed Delta table creation example
# MAGIC %sql
# MAGIC -- 1) A schema in your Databricks-managed catalog
# MAGIC CREATE SCHEMA IF NOT EXISTS raw_bronze.lakehouse_demo;
# MAGIC
# MAGIC -- 2) Managed Delta table: no LOCATION, no external location, no storage credential
# MAGIC CREATE OR REPLACE TABLE raw_bronze.lakehouse_demo.stocks_managed (
# MAGIC   company_name STRING,
# MAGIC   symbol       STRING,
# MAGIC   tick_price   DOUBLE,
# MAGIC   pe_ratio     DOUBLE
# MAGIC ) USING DELTA;
# MAGIC
# MAGIC -- 3) Load from a UC volume (also Databricks-managed — no IAM role required)
# MAGIC INSERT INTO raw_bronze.lakehouse_demo.stocks_managed
# MAGIC SELECT company_name, symbol, tick_price, pe_ratio
# MAGIC FROM read_files(
# MAGIC   '/Volumes/raw_bronze/default/vol_rawfiles/*.csv',
# MAGIC   format => 'csv',
# MAGIC   header => true,
# MAGIC   inferSchema => true
# MAGIC );
# MAGIC
# MAGIC SELECT count(*) AS rows_loaded FROM raw_bronze.lakehouse_demo.stocks_managed;

# COMMAND ----------

# DBTITLE 1,Delta history and time travel verification
# MAGIC %sql
# MAGIC -- 4) Proof it is a real Delta table: ACID transaction history comes for free
# MAGIC DESCRIBE HISTORY raw_bronze.lakehouse_demo.stocks_managed;
# MAGIC
# MAGIC -- Delta time travel: read the table as it was right after creation (version 0 = empty)
# MAGIC SELECT count(*) AS rows_at_version_0
# MAGIC FROM raw_bronze.lakehouse_demo.stocks_managed VERSION AS OF 0;