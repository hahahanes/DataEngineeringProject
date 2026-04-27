CREATE TABLE IF NOT EXISTS aggregated_rides (
    ride_date DATE NOT NULL,
    ride_hour INT NOT NULL,
    weekday INT NOT NULL,
    ride_count BIGINT NOT NULL
);