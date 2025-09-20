# Databricks notebook source
# DBTITLE 1,all imports
from pyspark.sql.functions import col

# COMMAND ----------

# DBTITLE 1,Dataframe
dfO=spark.read.format('csv').option('inferSchema',True).option('header',True).load('/Volumes/workspace/databricks-db/dev-env/Employee.csv')
display(dfO)
dfO.printSchema()

# COMMAND ----------

# DBTITLE 1,Transfomations :select
df=dfO.select('Education','JoiningYear','City')
display(df)

# COMMAND ----------

# DBTITLE 1,withColumn
dfW=df.withColumn("NewEx",col("JoiningYear")+2)
display(dfW)

# COMMAND ----------

# DBTITLE 1,filter
df_filter=dfW.filter(col('NewEx')>2017)
display(df_filter)

# COMMAND ----------

# DBTITLE 1,Drop
drop,distinct,aggregation (sum,count),join,orderby,





# COMMAND ----------

# DBTITLE 1,Drop
df=df_filter.drop('JoiningYear')
display(df)
print(df.count())

# COMMAND ----------

# DBTITLE 1,Distinct
# df=df.distinct()
df=df.dropDuplicates(['Education'])
display(df)

# COMMAND ----------

display(dfO.take(2))

# COMMAND ----------

# DBTITLE 1,Aggregation
df=dfO.groupBy("Education").count()
display(df)


# COMMAND ----------

# DBTITLE 1,Join
df=dfO.orderBy('Age').show()

# COMMAND ----------

# max  min avg
from pyspark.sql import functions as F 
df=dfO.agg(F.avg('Age')).show()


# COMMAND ----------

from pyspark.sql.functions import sum

sales = spark.createDataFrame(
    [("ProductA", 200), ("ProductB", 300), ("ProductA", 400)],
    ["product", "amount"]
)

sales.groupBy("product").agg(sum("amount").alias("total_sales")).show()


# COMMAND ----------

# WindowFunctions 
# lag lead 
