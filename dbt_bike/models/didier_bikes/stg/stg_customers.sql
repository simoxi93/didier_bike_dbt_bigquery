SELECT 
   customer_id,
   LOWER(first_name) AS first_name,
   UPPER(last_name) AS last_name,
   CONCAT('****@',split(email,'@')[offset(1)]) as anonymous_email,
   city
FROM {{source("Didier_Bikes","customers")}}