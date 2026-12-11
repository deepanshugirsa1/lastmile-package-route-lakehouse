-- Packages in the delivery fact must reconcile to distinct packages in the raw
-- scans for the same day. A non-zero answer means the curation job dropped or
-- invented rows, which is the failure mode worth catching before anyone reads
-- a number off the mart.
WITH raw_packages AS (
    SELECT count(DISTINCT package_id) AS n
    FROM scan_events_raw
    WHERE dt = '{{service_day}}'
),
curated_packages AS (
    SELECT count(DISTINCT package_id) AS n
    FROM fct_package_delivery
    WHERE service_day = DATE '{{service_day}}'
)
SELECT abs(r.n - c.n) AS violations
FROM raw_packages r CROSS JOIN curated_packages c
