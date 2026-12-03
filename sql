SELECT client_code, is_current, is_active, COUNT(*) AS rows
FROM Control.column_mapping_config
GROUP BY client_code, is_current, is_active
ORDER BY client_code, is_current, is_active;
