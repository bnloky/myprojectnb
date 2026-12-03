SELECT client_code, is_current, is_active, COUNT(*) AS rows
FROM Control.column_mapping_config
GROUP BY client_code, is_current, is_active
ORDER BY client_code, is_current, is_active;



from pyspark.sql import functions as F

df = spark.table("Control.column_mapping_config")
print("Total mapping rows:", df.count())
df.groupBy("client_code", "is_current", "is_active").count().show(truncate=False)
print("Tables in Control:", [t.name for t in spark.catalog.listTables("Control")])



UPDATE Control.column_mapping_config
SET is_current = true, is_active = true
WHERE client_code IN ('Drexi_AMPS', 'CBG_Claims');

-- Keep the two known-bad Drexi mappings off:
-- paymentamount = column not in Drexi Bronze; brand_nam = column not in Drexi Bronze
UPDATE Control.column_mapping_config
SET is_active = false
WHERE client_code = 'Drexi_AMPS'
  AND lower(source_column_name) IN ('paymentamount', 'brand_nam');
