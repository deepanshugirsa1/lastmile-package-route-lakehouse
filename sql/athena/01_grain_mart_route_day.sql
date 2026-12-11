-- mart_route_day must hold exactly one row per route per service day.
SELECT count(*) AS violations
FROM (
    SELECT route_id, service_day, count(*) AS n
    FROM mart_route_day
    WHERE service_day = DATE '{{service_day}}'
    GROUP BY route_id, service_day
    HAVING count(*) > 1
)
