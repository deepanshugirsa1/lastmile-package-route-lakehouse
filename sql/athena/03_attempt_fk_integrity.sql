-- Every attempt must point at a package that exists in the dimension.
SELECT count(*) AS violations
FROM fct_delivery_attempt a
LEFT JOIN dim_package p ON a.package_id = p.package_id
WHERE a.service_day = DATE '{{service_day}}'
  AND p.package_id IS NULL
