# Databricks notebook source
# DBTITLE 1,importing the essiential libs
from pyspark.sql.functions import * 
from pyspark.sql.types import StructType,StructField,StringType,IntegerType,DateType,FloatType


# COMMAND ----------

##Initilizing the spark session

from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("SparkTransformatios").getOrCreate()


# COMMAND ----------

# /FileStore/tables/sales_csv.txt

# /FileStore/tables/menu_csv.txt

# COMMAND ----------

# MAGIC %md
# MAGIC ### Loading sales data

# COMMAND ----------

### The give data has no schema in it , but we got the schema from the business and we need to create the schema for the data

## The given schema is ad below

#Customer Data

#Product_id
#Customer_id
#order_date
#location
#source_order

#Product Data 

#Product_id
#Product_name
#price

# COMMAND ----------

# df = spark.read.format("csv")\
#     .option("header", "false")\
#     .load("/FileStore/tables/sales_csv.txt")
#     #
# df.display()

# COMMAND ----------

schema_sales = StructType([
    StructField("product_id", IntegerType(), True),
    StructField("customer_id", StringType(), True),
    StructField("order_date", DateType(), True),
    StructField("location", StringType(), True),
    StructField("source_order", StringType(), True)
])

# COMMAND ----------

df_sales = spark.read.format("csv")\
    .option("header", "false")\
    .schema(schema_sales)\
    .load("/FileStore/tables/sales_csv.txt")

df_sales.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## deriving the year,month,quarter from the date columns for further analysis

# COMMAND ----------

df_sales = (df_sales.withColumn("order_year", year(df_sales.order_date))
                    .withColumn("order_month", month(df_sales.order_date))
                    .withColumn("order_quarter", quarter(df_sales.order_date))
                    .withColumn("order_month_name", date_format(df_sales.order_date, 'MMMM')))


df_sales.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### loading the Menu data

# COMMAND ----------

# df_product = spark.read.format("csv")\
#        .load("/FileStore/tables/menu_csv.txt")

# df_product.display()

# COMMAND ----------

schema_product = StructType([
    StructField("product_id", IntegerType(), True),
    StructField("product_name", StringType(), True),
    StructField("price", FloatType(), True)
])

# COMMAND ----------

df_product = spark.read.format("csv")\
    .options(header="false")\
    .schema(schema_product)\
    .load("/FileStore/tables/menu_csv.txt")

df_product.display()

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ### Now find every KPI from business prospective

# COMMAND ----------

# Total Amount spent by each customer
# Total Amount spent by each food category
# Total amount of sales in each month
# Yearly sales
# quarterly sales
# How many times each product purchased
# top 5 ordered items
# top ordered items
# frequency of customer visited
# total sales by each country
# total sales by order source

# COMMAND ----------

 df_sales.createOrReplaceTempView("sales")
df_product.createOrReplaceTempView("products")

# COMMAND ----------

# MAGIC %sql
# MAGIC Select * from sales

# COMMAND ----------

# MAGIC %sql 
# MAGIC select * from products

# COMMAND ----------

# DBTITLE 1,Total Amount spent by each customer
# %sql
# Select 
# s.customer_id,
# sum(p.price) as total_amount
# from sales s join products p 
# on s.product_id = p.product_id
# group by s.customer_id 
# order by s.customer_id  asc


# COMMAND ----------

# DBTITLE 1,Total Amount spent by each customer-Pyspark

total_amount_spend = (df_sales.join(df_product,'product_id')).groupBy('customer_id').agg(sum('price').alias('total_amount')).orderBy('customer_id')
display(total_amount_spend)


# COMMAND ----------

# DBTITLE 1,Total Amount spent by each food category
total_amount_food_category = (df_sales.join(df_product,'product_id')).groupBy('product_name').agg(sum('price').alias('total_amt_food_cat')).orderBy('product_name')

total_amount_food_category.display()

# COMMAND ----------

# DBTITLE 1,Total amount of sales in each month
total_sales_each_month = (df_sales.join(df_product,'product_id')).groupBy('order_month').agg(sum('price').alias('total_sales_each_month')).orderBy('order_month')

total_sales_each_month.display()

# COMMAND ----------

# DBTITLE 1,Yearly sales
total_sales_each_year = (df_sales.join(df_product,'product_id')).groupBy('order_year').agg(sum('price').alias('total_sales_each_month')).orderBy('order_year')

total_sales_each_year.display()

# COMMAND ----------

total_sales_each_quarter = (df_sales.join(df_product,'product_id')).groupBy('order_quarter').agg(sum('price').alias('total_sales_each_month')).orderBy('order_quarter')

total_sales_each_quarter.display()

# COMMAND ----------

# DBTITLE 1,How many times each product purchased
product_purchased = (df_sales.join(df_product,'product_id').groupBy('product_id','product_name')
                     .agg(count('product_id').alias('product_count'))
                     .orderBy('product_count',ascending = 0)
                     .drop('product_id')
)
                     
product_purchased.display()

# COMMAND ----------

# DBTITLE 1,top 5 ordered items
# %sql
# with cte as(
# select s.product_id,
# p.product_name,
# sum(p.price) as total_price
# from sales s join products p on s.product_id = p.product_id
# group by s.product_id,
# p.product_name
# order by total_price desc)
#  , cte2 as(
# select *,
# rank() over (order by total_price desc) as rnk
# from cte)
# select *
# from cte2
# where rnk <= 5



# COMMAND ----------

# DBTITLE 1,top 5 ordered items
top_5_ordered_item = (df_sales.join(df_product,'product_id').groupBy('product_id','product_name')
                     .agg(count('product_id').alias('product_count'))
                     .orderBy('product_count',ascending = 0)
                     .drop('product_id').limit(5)
)
                     
top_5_ordered_item.display()

# COMMAND ----------

# DBTITLE 1,top ordered items
top_ordered_item = (df_sales.join(df_product,'product_id').groupBy('product_id','product_name')
                     .agg(count('product_id').alias('product_count'))
                     .orderBy('product_count',ascending = 0)
                     .drop('product_id').limit(1)
)
                     
top_ordered_item.display()

# COMMAND ----------

# DBTITLE 1,frequency of customer visited to restaurants
df_visits = df_sales.filter(df_sales.source_order == 'Restaurant').groupBy('customer_id').agg(countDistinct('order_date').alias('total_visits')).orderBy('customer_id')
df_visits.display()

# COMMAND ----------

# DBTITLE 1,Total Sales by each country
total_sales_by_country = (df_sales.join(df_product,'product_id').groupBy('location').agg(sum('price').alias ('total_sales')).orderBy('location'))

total_sales_by_country.display()

# COMMAND ----------

# DBTITLE 1,Total Sales by Order Source
total_sales_by_source = (df_sales.join(df_product,'product_id').groupBy('source_order').agg(sum('price').alias ('total_sales')))

total_sales_by_source.display()

# COMMAND ----------

