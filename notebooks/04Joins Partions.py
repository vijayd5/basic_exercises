# Databricks notebook source
# MAGIC %md
# MAGIC ### inner join

# COMMAND ----------

#imports
from  pyspark.sql import functions as F, types as T

# ddl_schema
order_sma = "order_id INT NOT NULL, order_date DATE, order_value DOUBLE, city STRING, customer_name STRING, sales_agent_name STRING"
order_detl_sma = "order_id INT NOT NULL, item_id INT, qty INT"
item_master_sma = "item_id INT NOT NULL, item_no STRING, unit_price DOUBLE, stock_in_hand INT, reorder_level INT"

# csv file from volume reading 
df_ord = spark.read.csv("/Volumes/workspace/default/raw_data_11nov/orders.csv",header=True,schema=order_sma)
df_ord_dtl = spark.read.csv("/Volumes/workspace/default/raw_data_11nov/order_details.csv",header=True, schema=order_detl_sma)
df_itms = spark.read.csv("/Volumes/workspace/default/raw_data_11nov/item_master.csv",header=True, schema=item_master_sma)
# df alias assigning
orders = df_ord.alias("orders")
order_details = df_ord_dtl.alias("order_details")
item_master = df_itms.alias("item_master")
#joining using alias name
order_master = order_details.join (orders,orders.order_id==order_details.order_id).join(item_master,item_master.    item_id==order_details.item_id).select(
    F.col("orders.order_id").alias("order_id"),
    F.col("orders.order_date").alias("order_date"),
        F.col("item_master.item_no").alias("item"),
    F.col("item_master.unit_price").alias("unit_price"),
    F.col("orders.order_value").alias("order_value"),
    F.col("order_details.qty").alias("qty"),F.col("orders.city").alias("city"),
    F.col("orders.customer_name").alias("customer_name"),
    F.col("orders.sales_agent_name").alias("sales_agent_name")
).filter(F.col("orders.order_id") == "1001").orderBy(F.col("item_master.item_no"))
order_master.createOrReplaceTempView("order_facts")
df_final = spark.sql("select order_id, item, qty, unit_price, qty*unit_price as item_value, order_value, customer_name from order_facts")
df_final.show(3)

#df_final = df_ord_dtl.join(df_itms,df_ord_dtl.item_id==df_itms.item_id).join(df_ord,df_ord.order_id==df_ord_dtl.order_id)\
     



# COMMAND ----------

# MAGIC %md
# MAGIC ###outter join demo

# COMMAND ----------

#outter join demo
#mul row array 
customers_data = [
    (1, "Alice", "New York", "555-0101", "123 Main St"),
    (2, "Bob", "Chicago", "555-0202", "456 State St"),
    (3, "Charlie", "Los Angeles", "555-0303", "789 Hollywood Blvd"),
    (4, "Diana", "Houston", "555-0404", None),
    (None, "Ethan", "Miami", "555-0505", "654 Ocean Dr")
]
cust_schema = "id integer, name string, city string, contact string, addres string"     #customer schema
orders_data = [
    (101, "2026-11-01", 1, 150.00, "delivered"),
    (102, "2026-11-02", 2, 75.50, "pending"),
    (103, "2026-11-03", 3, 200.00, "delivered"),
    (104, "2026-11-04", 4, 45.00, "canceled"),
    (105, "2026-11-05", None, 320.00, "delivered"),
    (106, "2026-11-06", 1, 85.00, "pending"),
    (107, "2026-11-07", 2, 110.00, "delivered"),
    (108, "2026-11-08", 3, 95.50, "canceled"),
    (109, "2026-11-09", 4, 300.00, "delivered"),
    (110, "2026-11-10", None, 60.00, "pending"),
    (111, "2026-11-10", 1, 125.00, "delivered"),
    (112, "2026-11-10", 2, 210.00, "delivered"),
    (113, "2026-11-11", None, 40.00, "pending"),
    (114, "2026-11-11", None, 155.00, "delivered"),
    (115, "2026-11-11", None, 500.00, "canceled")
]
order_schema = "order_no integer, order_date string, customer_id integer, order_value double, status string" #order schema
from  pyspark.sql import functions as F, types as T     #import
df_customer = spark.createDataFrame(customers_data, cust_schema)  #loading into data frame
#display(df_customer)
df_orders = spark.createDataFrame(orders_data, order_schema)\
    .withColumn("order_date", F.to_date(F.col("order_date"), "yyyy-MM-dd"))  #loading into data frame
#display(df_orders)

#without alias joining
df_orders.join(df_customer, df_orders.customer_id ==df_customer.id,"left")\
    .select(
        df_orders.order_no.alias("order_no"),\
        df_orders.order_date.alias("order_date"),\
        df_customer.name.alias("customer"),\
        df_orders.order_value.alias("order_value"),\
        df_orders.status.alias("status"),\
            df_customer.city.alias("city"),\
            df_customer.contact.alias("contact"),\
        df_customer.addres.alias("address"))\
    .display()


# COMMAND ----------

#outter join demo
#mul row array 
customers_data = [
    (1, "Alice", "New York", "555-0101", "123 Main St"),
    (2, "Bob", "Chicago", "555-0202", "456 State St"),
    (3, "Charlie", "Los Angeles", "555-0303", "789 Hollywood Blvd"),
    (4, "Diana", "Houston", "555-0404", None),
    (None, "Ethan", "Miami", "555-0505", "654 Ocean Dr")
]
cust_schema = "id integer, name string, city string, contact string, addres string"     #customer schema
orders_data = [
    (101, "2026-11-01", 1, 150.00, "delivered"),
    (102, "2026-11-02", 2, 75.50, "pending"),
    (103, "2026-11-03", 3, 200.00, "delivered"),
    (104, "2026-11-04", 4, 45.00, "canceled"),
    (105, "2026-11-05", None, 320.00, "delivered"),
    (106, "2026-11-06", 1, 85.00, "pending"),
    (107, "2026-11-07", 2, 110.00, "delivered"),
    (108, "2026-11-08", 3, 95.50, "canceled"),
    (109, "2026-11-09", 4, 300.00, "delivered"),
    (110, "2026-11-10", None, 60.00, "pending"),
    (111, "2026-11-10", 1, 125.00, "delivered"),
    (112, "2026-11-10", 2, 210.00, "delivered"),
    (113, "2026-11-11", None, 40.00, "pending"),
    (114, "2026-11-11", None, 155.00, "delivered"),
    (115, "2026-11-11", None, 500.00, "canceled")
]
order_schema = "order_no integer, order_date string, customer_id integer, order_value double, status string" #order schema
from  pyspark.sql import functions as F, types as T     #import
df_customer = spark.createDataFrame(customers_data, cust_schema)  #loading into data frame
#display(df_customer)
df_orders = spark.createDataFrame(orders_data, order_schema)\
    .withColumn("order_date", F.to_date(F.col("order_date"), "yyyy-MM-dd"))  #loading into data frame
#display(df_orders)

# df alias assigning
orders = df_orders.alias("orders")                  #alias
customers = df_customer.alias("customers")          #alias

# left outter join
df_tst = orders.join(customers, customers.id==orders.customer_id,"left")                      #worked
#display(df_tst)

#using on and how
df_orders_customers =(
    orders.join(customers, on=customers.id==orders.customer_id,how="fullouter").select(
    F.col("orders.order_no").alias("order_no"),
    F.col("orders.order_date").alias("order_date"),
    F.col("customers.name").alias("customer"),
    F.col("orders.order_value").alias("order_value"),
    F.col("orders.status").alias("status"),
    F.col("customers.city").alias("city"),
    F.col("customers.contact").alias("contact"),
    F.col("customers.addres").alias("address")
))
#df_orders_customers.show(3)
#if required create temp view as shown below
df_orders_customers.createOrReplaceTempView("orders_vw")
spark.sql("select * from orders_vw where address is null and order_value > 100").display()



# COMMAND ----------

# Department array: (dept_no, dept_name, mgr_id)
dept = [
    (1, "Engineering", 101),
    (2, "HR", 104),
    (3, "Sales", 106)
]
dept_schema = "dept_no integer, dept_name string, mgr_id integer"
# Employee array: (emp_no, name, salary, job_title, reporting_to, dept_no)
emp = [
    # ==========================================
    # DEPARTMENT 1 (15 Rows)
    # ==========================================
    # Level 1: Manager
    (101, "Alice", 140000.0, "manager", None, 1),
    
    # Level 2: Asst Managers (Report to 101)
    (102, "Bob", 100000.0, "asst manager", 101, 1),
    (103, "Carol", 98000.0, "asst manager", 101, 1),
    
    # Level 3: Supervisors (Report to Asst Managers)
    (104, "Charlie", 75000.0, "supervisor", 102, 1),
    (105, "Fiona", 72000.0, "supervisor", 102, 1),
    (106, "David", 74000.0, "supervisor", 103, 1),
    (107, "Emma", 71000.0, "supervisor", 103, 1),
    
    # Level 4: Technicians & Assistants (Report to Supervisors)
    (108, "Diana", 50000.0, "technician", 104, 1),
    (109, "Ethan", 45000.0, "asst", 104, 1),
    (110, "George", 48000.0, "technician", 105, 1),
    (111, "Hannah", 42000.0, "asst", 105, 1),
    (112, "Ian", 49000.0, "technician", 106, 1),
    (113, "Julia", 43000.0, "asst", 106, 1),
    (114, "Kevin", 47000.0, "technician", 107, 1),
    (115, "Laura", 41000.0, "asst", 107, 1),

    # ==========================================
    # DEPARTMENT 2 (15 Rows)
    # ==========================================
    # Level 1: Manager
    (116, "Marcus", 145000.0, "manager", None, 2),
    
    # Level 2: Asst Managers (Report to 116)
    (117, "Nina", 102000.0, "asst manager", 116, 2),
    (118, "Oscar", 99000.0, "asst manager", 116, 2),
    
    # Level 3: Supervisors (Report to Asst Managers)
    (119, "Paul", 76000.0, "supervisor", 117, 2),
    (120, "Rachel", 73000.0, "supervisor", 117, 2),
    (121, "Sam", 75000.0, "supervisor", 118, 2),
    (122, "Tina", 72000.0, "supervisor", 118, 2),
    
    # Level 4: Technicians & Assistants (Report to Supervisors)
    (123, "Uma", 51000.0, "technician", 119, 2),
    (124, "Victor", 46000.0, "asst", 119, 2),
    (125, "Wendy", 49000.0, "technician", 120, 2),
    (126, "Xander", 43000.0, "asst", 120, 2),
    (127, "Yara", 50000.0, "technician", 121, 2),
    (128, "Zack", 44000.0, "asst", 121, 2),
    (129, "Amber", 48000.0, "technician", 122, 2),
    (130, "Brian", 42000.0, "asst", 122, 2),

    # ==========================================
    # DEPARTMENT 3 (15 Rows)
    # ==========================================
    # Level 1: Manager
    (131, "Chloe", 142000.0, "manager", None, 3),
    
    # Level 2: Asst Managers (Report to 131)
    (132, "Daniel", 101000.0, "asst manager", 131, 3),
    (133, "Elena", 97000.0, "asst manager", 131, 3),
    
    # Level 3: Supervisors (Report to Asst Managers)
    (134, "Frank", 77000.0, "supervisor", 132, 3),
    (135, "Grace", 74000.0, "supervisor", 132, 3),
    (136, "Henry", 73000.0, "supervisor", 133, 3),
    (137, "Isabel", 70000.0, "supervisor", 133, 3),
    
    # Level 4: Technicians & Assistants (Report to Supervisors)
    (138, "Jack", 52000.0, "technician", 134, 3),
    (139, "Kelly", 45000.0, "asst", 134, 3),
    (140, "Leo", 47000.0, "technician", 135, 3),
    (141, "Mia", 41000.0, "asst", 135, 3),
    (142, "Nathan", 49000.0, "technician", 136, 3),
    (143, "Olivia", 44000.0, "asst", 136, 3),
    (144, "Peter", 46000.0, "technician", 137, 3),
    (145, "Queen", 40000.0, "asst", 137, 3)
]
emp_schema = "emp_no integer, name string, salary double, job_title string, reporting_to integer, dept_no integer"

df_dept = spark.createDataFrame(dept, dept_schema)
#df_dept.show(3)

df_dept.createOrReplaceTempView("dept_vw")
#spark.sql("select * from dept_vw").display()

df_emp = spark.createDataFrame(emp, emp_schema)
#df_emp.show(2)

df_emp.createOrReplaceTempView("emp_vw")
#spark.sql("select * from emp_vw").display()

#df_emp.join(df_dept, on=df_emp.dept_no==df_dept.dept_no, how="left").display()     #method1
employees = df_emp.join(df_dept, on="dept_no", how="left")                    #method 2
employees.createOrReplaceTempView("employees_vw")
#spark.sql("select * from employees_vw where salary >100000").display()

#getting manager details
emp = df_emp.alias ("emp")
dep = df_dept.alias("dep")
dept_mgr = dep.join(emp, dep.mgr_id==emp.emp_no).select(
    dep.dept_no, dep.dept_name, dep.mgr_id, emp.emp_no, emp.name.alias("manager")
)
#dept_mgr.show()
    
#self join
employees = df_emp.alias("employees")
managers = df_emp.alias("managers")

employees.join(managers, employees.reporting_to==managers.emp_no,"full_outer").join(dept_mgr, employees.dept_no==dept_mgr.dept_no).select(employees.emp_no,
    employees.name.alias("employee"),
    employees.job_title.alias("employee_job"),
    managers.name.alias("manager"),
    dept_mgr.dept_name.alias("department"),
    dept_mgr.manager.alias("department_manager"),
     dept_mgr.dept_no, dept_mgr.mgr_id, F.current_date().alias("Query_date")
).display()
#df_emp.join (df_emp.alias("e2"), df_emp.emp_no==df_emp.reporting_to, "inner").display()


# COMMAND ----------

# MAGIC %md
# MAGIC ### left semi & left anti join

# COMMAND ----------

customers_data = [
    (1, "Alice", "New York", "555-0101", "123 Main St"),
    (2, "Bob", "Chicago", "555-0202", "456 State St"),
    (3, "Charlie", "Los Angeles", "555-0303", "789 Hollywood Blvd"),
    (4, "Diana", "Houston", "555-0404", None),
    (None, "Ethan", "Miami", "555-0505", "654 Ocean Dr")
]
cust_schema = "id integer, name string, city string, contact string, addres string"     #customer schema
orders_data = [
    (101, "2026-11-01", 1, 150.00, "delivered"),
    (102, "2026-11-02", 2, 75.50, "pending"),
    (103, "2026-11-03", 3, 200.00, "delivered"),
    (104, "2026-11-04", 4, 45.00, "canceled"),
    (105, "2026-11-05", None, 320.00, "delivered"),
    (106, "2026-11-06", 1, 85.00, "pending"),
    (107, "2026-11-07", 2, 110.00, "delivered"),
    (108, "2026-11-08", 3, 95.50, "canceled"),
    (109, "2026-11-09", 4, 300.00, "delivered"),
    (110, "2026-11-10", None, 60.00, "pending"),
    (111, "2026-11-10", 1, 125.00, "delivered"),
    (112, "2026-11-10", 2, 210.00, "delivered"),
    (113, "2026-11-11", 6, 40.00, "pending"),
    (114, "2026-11-11", 5, 155.00, "delivered"),
    (115, "2026-11-11", None, 500.00, "canceled")
]
order_schema = "order_no integer, order_date string, customer_id integer, order_value double, status string" #order schema
from  pyspark.sql import functions as F, types as T     #import
df_customer = spark.createDataFrame(customers_data, cust_schema)  #loading into data frame
#display(df_customer)
df_orders = spark.createDataFrame(orders_data, order_schema)\
    .withColumn("order_date", F.to_date(F.col("order_date"), "yyyy-MM-dd"))  #loading into data frame

inner = df_orders.join(df_customer, df_orders.customer_id==df_customer.id, "inner").select(\
    "customer_id", "name", "city", "order_no", "order_date", "order_value", "status")  # 10 rows
left_outter = df_orders.join(df_customer, df_orders.customer_id==df_customer.id, "left_outer").select(\
    "customer_id", "name", "city", "order_no", "order_date", "order_value", "status")   # 15 rows
right_outter = df_orders.join(df_customer, df_orders.customer_id==df_customer.id, "right_outer").select(\
    "customer_id", "name", "city", "order_no", "order_date", "order_value", "status")    # 11rows
#right_outter.display()
fullouter = df_orders.join(df_customer, df_orders.customer_id==df_customer.id, "fullouter").select(\
    "customer_id", "name", "city", "order_no", "order_date", "order_value", "status")    # 16rows

left_anti = df_orders.join(df_customer, df_orders.customer_id==df_customer.id, "left_anti") # 16rows
left_anti.display()





# COMMAND ----------

# MAGIC %md 
# MAGIC ### explain plan

# COMMAND ----------

df_exp = df_orders.select("order_no","order_date","order_value").filter(df_orders["status"] == "pending")
#df_exp.explain(extended=True)
#df_exp.explain("formatted")
df_exp.explain()

# COMMAND ----------

# MAGIC %md
# MAGIC ### partitioning

# COMMAND ----------

from pyspark.sql import functions as F
# Get a DataFrame of active partition IDs

#df_orders.select(F.spark_partition_id().alias("partition_id")).distinct().orderBy("partition_id")
#                .display()  # df_orders originally has one partition

df_part = df_orders.repartition(2,"status")

#df_part.select(F.spark_partition_id().alias("partition_id")).distinct().orderBy("partition_id")\
    #.display() # df_part has 2 partions

#df_orders.select(F.spark_partition_id().alias("partition_id")).distinct().orderBy("partition_id")\
    #.display()  # df_orders has still only partition

df_parrt_c = df_part.coalesce(1)
df_parrt_c.select(F.spark_partition_id().alias("partition_id")).distinct().orderBy("partition_id").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### partition output writing to parquet

# COMMAND ----------

df_part_output = df_orders.repartition(2,"status")
out_path = ("/Volumes/workspace/default/partion_demo/repartition_2")
df_part_output.write.mode("overwrite").parquet(out_path) 

# COMMAND ----------

# MAGIC %md
# MAGIC ### repartitiioning inside query

# COMMAND ----------

#spark.sql("select name, category from cinemas").display()
df_cinemas = spark.read.table("workspace.default.cinemas").select("name", "category", "studio", "language","revenue") .repartition(10, "studio")
df_cinemas.write.mode("overwrite").parquet("/Volumes/workspace/default/partion_demo/repartition_studio")
df_cinemas.coalesce(3).write.mode("overwrite").parquet("/Volumes/workspace/default/partion_demo/repartition_studio_coalesce")

#wide1 = (
#    df_cinemas
#    .repartition(2, "studio")
#    .groupBy("studio")
#    .agg(F.count("*").alias("count"))
#    .orderBy(F.col("count").desc())
#    )


#%sql
#select studio, count(*) from cinemas group by studio

# COMMAND ----------

# MAGIC %md
# MAGIC ### calculation in sql

# COMMAND ----------

from pyspark.sql.functions import col
df_cinemas =spark.read.table("workspace.default.cinemas")\
    .select("name", "category", "studio", "language","revenue","budget")\
    .withColumn("Profit", (col("revenue") - col("budget"))/1000000)\
    .filter((col("category") == "action") & (col("profit").cast("int") > 1000))

df_cinemas.display()