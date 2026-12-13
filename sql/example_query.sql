SELECT
  is_rainy,
  COUNT(*) AS days,
  ROUND(AVG(trip_count)) AS avg_daily_trips,
  ROUND(AVG(avg_trip_distance_miles), 2) AS avg_trip_distance_miles,
  ROUND(AVG(temperature_c), 1) AS avg_temperature_c
FROM daily_taxi_weather
GROUP BY is_rainy
ORDER BY is_rainy