-- A rate outside [0,1] means the numerator and denominator disagree on grain.
SELECT count(*) AS violations
FROM mart_route_day
WHERE service_day = DATE '{{service_day}}'
  AND (on_time_delivery_rate < 0 OR on_time_delivery_rate > 1
       OR concession_rate < 0 OR concession_rate > 1
       OR attempts_per_package < 1)
