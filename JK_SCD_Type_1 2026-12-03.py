# Databricks notebook source
# MAGIC %sql
# MAGIC select * from jakeer_scd_catalog.jakeer_scd_schema.jakeer_scd_emp;

# COMMAND ----------

df=spark.read.format("csv").option("header","true").option("inferSchema","true").load("/Volumes/jakeer_scd_catalog/jakeer_scd_schema/jakeer_scd_type_1/emp _scd_type1.csv")
df.show()

# COMMAND ----------

df.printSchema()

# COMMAND ----------

df=df.withColumn("sal",df["sal"].cast("double"))
df.printSchema()
df.show()

# COMMAND ----------

df.write.mode("overwrite").option("mergeSchema","true").option("overwriteSchema","true").saveAsTable("jakeer_scd_catalog.jakeer_scd_schema.jakeer_scd_emp")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from jakeer_scd_catalog.jakeer_scd_schema.jakeer_scd_emp;
# MAGIC

# COMMAND ----------

df2=spark.read.format("csv").option("header","true").option("inferSchema","true").load("/Volumes/jakeer_scd_catalog/jakeer_scd_schema/jakeer_scd_type1_copy/emp _scd_type1 - Copy.csv")

# COMMAND ----------

from pyspark.sql.functions import col
df2.show()
df2.printSchema()
df2=df2.withColumn("sal",col("sal").cast("double"))
df2.printSchema()

# COMMAND ----------

df.show()
df2.show()

# COMMAND ----------


df2.show()

# COMMAND ----------

from delta.tables import DeltaTable
deltaTable = DeltaTable.forName(spark, "jakeer_scd_catalog.jakeer_scd_schema.jakeer_scd_emp")
target=deltaTable.alias("target")
source=df2.alias("source")
source.show()
# target=target.toDF()
# target.show()
result=target.merge(source,"target.eno=source.eno")\
    .whenMatchedUpdateAll()\
    .whenNotMatchedInsertAll()\
    .execute()

# COMMAND ----------

display(result)

# COMMAND ----------

#df10=spark.read.format("delta").load("jakeer_scd_catalog.jakeer_scd_schema.jakeer_scd_emp/_delta_log")
#df10.show()
df10=spark.table("jakeer_scd_catalog.jakeer_scd_schema.jakeer_scd_emp")
df10.show()


# COMMAND ----------

# MAGIC %sql
# MAGIC select * from jakeer_scd_catalog.jakeer_scd_schema.jakeer_scd_emp order by eno;

# COMMAND ----------

show catalogs;
# df12=jakeer_scd_catalog.jakeer_scd_schema.jakeer_scd_emp.toDF()
# df12.show()

# COMMAND ----------

df100= spark.sql("""SELECT * FROM jakeer_scd_catalog.jakeer_scd_schema.jakeer_scd_emp""")

df100.show()

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, col
windowSpec = Window.orderBy(col("sal").desc())
df100 = df100.withColumn("rank", row_number().over(windowSpec))
df100.show()

# COMMAND ----------

