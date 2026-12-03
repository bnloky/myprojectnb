SELECT client_code, is_current, is_active, COUNT(*) AS rows
FROM Control.column_mapping_config
GROUP BY client_code, is_current, is_active
ORDER BY client_code, is_current, is_active;



from pyspark.sql import functions as F

df = spark.table("Control.column_mapping_config")
print("Total mapping rows:", df.count())
df.groupBy("client_code", "is_current", "is_active").count().show(truncate=False)
print("Tables in Control:", [t.name for t in spark.catalog.listTables("Control")])
