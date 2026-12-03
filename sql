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



INSERT INTO Control.column_mapping_config
(client_code, spec_version, source_header, source_column_name, target_column, target_data_type, transform_rule, transform_param, is_required, is_current, is_active, effective_from)
VALUES
-- CBG_Claims
('CBG_Claims','V1_LEGACY','claim_num','claim_num','claimNumber','varchar(30)','PASSTHROUGH',NULL,true,true,true,current_timestamp()),
('CBG_Claims','V1_LEGACY','auth_number','auth_number','authorizationNumber','varchar(30)','PASSTHROUGH',NULL,true,true,true,current_timestamp()),
('CBG_Claims','V1_LEGACY','ndc','ndc','ndc','char(11)','LPAD','11',true,true,true,current_timestamp()),
('CBG_Claims','V1_LEGACY','date_filled','date_filled','fillDate','date','DATE_YYYYMMDD',NULL,true,true,true,current_timestamp()),
('CBG_Claims','V1_LEGACY','fill_number','fill_number','fillNumber','int','INT',NULL,true,true,true,current_timestamp()),
('CBG_Claims','V1_LEGACY','rx_number','rx_number','rxNumber','varchar(16)','PASSTHROUGH',NULL,true,true,true,current_timestamp()),
('CBG_Claims','V1_LEGACY','daw_code','daw_code','dawCode','char(1)','PASSTHROUGH',NULL,true,true,true,current_timestamp()),
('CBG_Claims','V1_LEGACY','days_supply','days_supply','daysSupply','int','INT',NULL,true,true,true,current_timestamp()),
('CBG_Claims','V1_LEGACY','network_re','network_re','networkId','varchar(50)','PASSTHROUGH',NULL,true,true,true,current_timestamp()),
('CBG_Claims','V1_LEGACY','group_id','group_id','groupNumber','varchar(256)','PASSTHROUGH',NULL,false,true,true,current_timestamp()),
('CBG_Claims','V1_LEGACY','pcn','pcn','pcn','varchar(10)','PASSTHROUGH',NULL,false,true,true,current_timestamp()),
('CBG_Claims','V1_LEGACY','pharmacy_identifier','pharmacy_identifier','pharmacyNpi','char(10)','PASSTHROUGH',NULL,true,true,true,current_timestamp()),
('CBG_Claims','V1_LEGACY','mail_or_retail','mail_or_retail','dispensingChannel','varchar(20)','VALUE_MAP','Retail=Retail;Mail=Mail',true,true,true,current_timestamp()),
('CBG_Claims','V1_LEGACY','label_name','label_name','drugName','varchar(256)','PASSTHROUGH',NULL,false,true,true,current_timestamp()),
('CBG_Claims','V1_LEGACY','compound','compound','isCompound','bit','BOOL_01',NULL,false,true,true,current_timestamp()),
('CBG_Claims','V1_LEGACY','other_cove','other_cove','submittedOtherCoverageCode','char(1)','PASSTHROUGH',NULL,true,true,true,current_timestamp()),
('CBG_Claims','V1_LEGACY','copay','copay','copayAmount','decimal(19,2)','DECIMAL','19,2',false,true,true,current_timestamp()),
-- Drexi_AMPS
('Drexi_AMPS','V1_LEGACY','claim_id','claim_id','claimNumber','varchar(30)','PASSTHROUGH',NULL,true,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','product_id','product_id','ndc','char(11)','LPAD','11',true,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','quantity_dis','quantity_dis','quantityDispensed','decimal(12,4)','DECIMAL','12,4',true,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','days_supply','days_supply','daysSupply','int','INT',NULL,true,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','date_of_ser','date_of_ser','fillDate','date','DATE_YYYYMMDD',NULL,true,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','submitted_8','submitted_8','claimTransactionDate','date','DATE_YYYYMMDD',NULL,true,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','mail_retail_c','mail_retail_c','dispensingChannel','varchar(20)','VALUE_MAP','R=Retail;C=Mail',true,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','rx_number','rx_number','rxNumber','varchar(16)','PASSTHROUGH',NULL,true,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','fill_number','fill_number','fillNumber','int','INT',NULL,true,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','pharmacy_id','pharmacy_id','pharmacyNcpdpId','char(7)','LPAD','7',true,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','prescriber_id','prescriber_id','prescriberId','varchar(15)','PASSTHROUGH',NULL,true,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','prescriber_i','prescriber_i','prescriberIdQualifier','char(2)','LPAD','2',true,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','plan_copay','plan_copay','copayAmount','decimal(19,2)','DECIMAL','19,2',false,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','total_patien','total_patien','patientResponsibilityAmount','decimal(19,2)','DECIMAL','19,2',false,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','other_cover','other_cover','submittedOtherCoverageCode','char(1)','PASSTHROUGH',NULL,true,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','daw','daw','dawCode','char(1)','PASSTHROUGH',NULL,true,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','compound','compound','isCompound','bit','BOOL_01',NULL,false,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','member_nu','member_nu','subscriberId','varchar(20)','PASSTHROUGH',NULL,true,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','bin','bin','bin','char(6)','LPAD','6',true,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','pcn','pcn','pcn','varchar(10)','PASSTHROUGH',NULL,false,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','label_name','label_name','drugName','varchar(256)','PASSTHROUGH',NULL,false,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','pharmacy_n_text','pharmacy_n_text','pharmacyName','varchar(256)','PASSTHROUGH',NULL,false,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','brand_nam','brand_nam','brandType','char(1)','PASSTHROUGH',NULL,true,true,false,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','usual_and_c','usual_and_c','submittedUsualAndCustomaryCost','decimal(19,2)','DECIMAL','19,2',false,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','submitted_i','submitted_i','submittedIngredientCost','decimal(19,2)','DECIMAL','19,2',false,true,true,current_timestamp()),
('Drexi_AMPS','V1_LEGACY','multi_sourc','multi_sourc','multiSourceCode','char(1)','PASSTHROUGH',NULL,true,true,true,current_timestamp());
