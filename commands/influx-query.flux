import "timezone"

option location = timezone.location(name: "Europe/Prague")

daily = from(bucket: "upa_rain")
    |> range(start: 2023-12-31T23:00:00Z, stop: 2024-12-31T23:00:00Z)
    |> filter(fn: (r) => r._measurement == "daily_rain" and r.station_id == "D01" and r._field == "amount_mm")

daily
    |> aggregateWindow(every: 1mo, fn: sum, createEmpty: false, timeSrc: "_start")
    |> keep(columns: ["station_id", "_time", "_value"])
    |> yield(name: "monthly_mm")

daily
    |> aggregateWindow(every: 1mo, fn: count, createEmpty: false, timeSrc: "_start")
    |> keep(columns: ["station_id", "_time", "_value"])
    |> yield(name: "days")
