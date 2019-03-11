In this session you will learn how to write different kinds of queries on data streams.

# Streaming Queries

The following exercises process data based on the time when events have occurred. The queries consume an _append-only_ stream and produce an _append-only_ stream. Updates or deletions are not necessary.

## Windowed Ride Count

For continuously determining the city's taxi traffic situation, count the number of arriving and departing rides per area in a window of 5 minutes.

We are only interested in events that start or end in New York City and areas with at least 5 arriving or departing rides.

<details>
<summary>Click here for hints.</summary>

----
* Use the provided `toAreaId` to convert coordinates to an area id.
----
</details>

<br>
The output should look similar to:

```
area         isStart      t                             cnt
49282        true         2013-01-01 00:05:00.0           6
45881        true         2013-01-01 00:05:00.0           8
51781        true         2013-01-01 00:05:00.0           8
49551        true         2013-01-01 00:05:00.0           7
48540        true         2013-01-01 00:10:00.0           6
51795        true         2013-01-01 00:10:00.0           6
47550        true         2013-01-01 00:10:00.0           6
54285        true         2013-01-01 00:10:00.0           8
51781        true         2013-01-01 00:10:00.0          17
45548        true         2013-01-01 00:10:00.0          14
```

The `t` column represents the end of every 5-minute window.

<details>
<summary>Click to see the solution.</summary>

----
```sql
SELECT
  toAreaId(lon, lat) AS area,
  isStart,
  TUMBLE_END(rowTime, INTERVAL '5' MINUTE) AS t,
  COUNT(*) AS cnt
FROM TaxiRides
WHERE isInNYC(lon, lat)
GROUP BY
  toAreaId(lon, lat),
  isStart,
  TUMBLE(rowTime, INTERVAL '5' MINUTE)
HAVING COUNT(*) >= 5;
```

The query filters out events that do not start in New York City. It uses a tumbling window of 5 minutes on the `rowTime` time attribute. The result is grouped by the area id, the `isStart` flag, and the tumbling window. For every group, we return the area id, the `isStart` flag, the end boundary of the window, and the aggregated count. We only return counts that are equal or greater than 5.

----
</details>

## Compute the Ride Duration

In this exercise we want to compute the duration of every taxi ride, i.e., the time between its start and end event, in minutes. This means that we need to join start event and end event based on the ride id. 

We are only interested in rides that start and end in New York City and take less than two hours. 

<details>
<summary>Click here for hints.</summary>

----
* Filter the `TaxiRides` table to separate start and end events.
* Use a time-windowed join to associate the start and end events of a ride. Only join an end event if it arrives within 2 hours after a start event has arrived.
* Use the provided `timeDiff` function to return the difference of two timestamps in milliseconds.

----
</details>

<br>
The output should look similar to:

```
rideId        durationMin
 52693                 13
 46868                 24
 53226                 12
 53629                 11
 55651                  7
 43220                 31
 53082                 12
 54716                  9
 55125                  9
 57211                  4
 44795                 28
 53563                 12
```

<details>
<summary>Click to see the solution.</summary>

----
```sql
SELECT
  s.rideId,
  timeDiff(s.rowTime, e.rowTime) / 60000 AS durationMin
FROM
  (SELECT * FROM TaxiRides WHERE isStart AND isInNYC(lon, lat)) s,
  (SELECT * FROM TaxiRides WHERE NOT isStart AND isInNYC(lon, lat)) e
WHERE
  s.rideId = e.rideId AND
  e.rowTime BETWEEN s.rowTime AND s.rowTime + INTERVAL '2' HOUR;
```

This query performs a time-windowed join between two subqueries. The first subquery `s` returns the start events within New York City. The second subquery `e` returns the end events within New York City.

Both tables are joined on the `rideId` column. Additionally, the `WHERE` clause specifies time constraints between an end event and a start event. This ensures to only join two taxi rides if the end event arrives within 2 hours after the start event.

The resulting `durationMin` column contains the duration between both timestamps in minutes.

----
</details>

# Materializing Queries

The following exercises process data by continuously updating their results. Queries produce updates and/or deletions.

## Ride Count per Number of Passengers

For this exercise you should compute the number of rides per number of passengers, i.e., determine how many rides happened with 1, 2, 3, ... passengers.

We are only interested in counts for rides that started in New York City.

<details>
<summary>Click here for hints.</summary>

----
* Each ride is represented by two events. Filter out all end events for accurate counts.

----
</details>

<br>
The output should look similar to:

```
psgCnt         cnt
     4        6051
     2       31063
     3       10812
     6        5408
     5       11031
     1      100367
```

<details>
<summary>Click to see the solution.</summary>

----
```sql
SELECT
  psgCnt,
  COUNT(*) AS cnt
FROM TaxiRides
WHERE isInNYC(lon, lat) AND isStart
GROUP BY
  psgCnt;
```

----
</details>

## Ride Count per Area and Hour of Day

In this exercise we want to count the total number of arriving and departing rides per area for every hour of a day, i.e., the total number of rides per area that happen from 12pm to 1am, 1am to 2am, and so on. Hence, we do not want a separate count for every day but the combined counts of all days for every hour.

We are only interested in events that start or end in New York City. To limit the size of the result, return only areas with counts that include more than 60 events.

<details>
<summary>Click here for hints.</summary>

----
* The query is similar to the query of the _Windowed Ride Count_ exercise but differs in the GROUP BY clause, because it updates previous counts every day.
* Use the built-in `CEIL` function to round timestamps to the next full hour.
* Use the provided `toAreaId` to convert coordinates to an area id.

----
</details>

<br>
The output should look similar to:

```
area       isStart      t                               cnt
56295          true     2013-01-01 04:00:00.0            83
48559          true     2013-01-01 04:00:00.0           139
49792          true     2013-01-01 04:00:00.0            64
46048          true     2013-01-01 04:00:00.0            64
49552         false     2013-01-01 04:00:00.0            75
49792         false     2013-01-01 04:00:00.0           170
49789         false     2013-01-01 04:00:00.0            66
56294          true     2013-01-01 04:00:00.0            75
51300          true     2013-01-01 04:00:00.0            64
50041          true     2013-01-01 04:00:00.0            65
46290          true     2013-01-01 04:00:00.0            66
```

<details>
<summary>Click to see the solution.</summary>

----
```sql
SELECT
  toAreaId(lon, lat) AS area,
  isStart,
  CEIL(rowTime TO HOUR) AS t,
  COUNT(*) AS cnt
FROM TaxiRides
WHERE isInNYC(lon, lat)
GROUP BY
  toAreaId(lon, lat),
  isStart,
  CEIL(rowTime TO HOUR)
HAVING COUNT(*) > 60;
```

The query is a typical `SELECT FROM GROUP BY` query. After filtering by rides in New York City, the result is grouped by area id, `isStart` flag, and hour of the day (computed by the `CEIL(timestamp TO HOUR)` function). By using the `HAVING` clause, we only return counts that are greater than 60.

----
</details>

# Combining Streaming and Materializing Operations

The following exercises process data by continuously updating their results with input from streaming operations. Queries produce updates and deletions.

## Average Ride Duration per Area

For this exercise, you should compute the average duration of departing rides for each area in New York City. You can reuse the query of the previous _Compute the Ride Duration_ exercise.

<details>
<summary>Click here for hints.</summary>

----
* You can register the query of the _Compute the Ride Duration_ exercise as a `VIEW`.
* Use the provided `toAreaId` to convert coordinates to an area id.

----
</details>

<br>
The output should look similar to:

```
area            avgDurationMin
55787                       11
34327                       17
49329                       18
50548                       11
59826                       13
55551                       15
69314                       15
64323                       18
55566                       15
48061                       16
37828                        9
```

<details>
<summary>Click to see the solution.</summary>

----
```sql
SELECT
  toAreaId(s.lon, s.lat) AS area,
  AVG(timeDiff(s.rowTime, e.rowTime) / 60000) AS avgDurationMin
FROM
  (SELECT * FROM TaxiRides WHERE isStart AND isInNYC(lon, lat)) s,
  (SELECT * FROM TaxiRides WHERE NOT isStart AND isInNYC(lon, lat)) e
WHERE
  s.rideId = e.rideId AND
  e.rowTime BETWEEN s.rowTime AND s.rowTime + INTERVAL '2' HOUR
GROUP BY
  toAreaId(s.lon, s.lat);
```

This query performs a time-windowed join between two subqueries. The first subquery `s` returns the start events within New York City. The second subquery `e` returns the end events within New York City.

Both tables are joined on the `rideId` column. Additionally, the `WHERE` clause specifies time constraints between an end event and a start event. This ensures to only join two taxi rides if the end event arrives within 2 hours after the start event.

The joined records are grouped by the id of the departure area and the average ride duration is computed and updated from all rides of a departure area.

----
</details>

# Bonus

## Areas with Leaving People

In this exercise we want to return the areas from which more than 10 people left by taxi in the last 10 minutes. Return for each departure (start) event the area id, the timestamp, and the number of people that left the area in the last 10 minutes, if more than 10 people left.

We are only interested in rides that depart from New York City.

<details>
<summary>Click here for hints.</summary>

----
* First, filter for ride start events that happened in New York City.
* Because the query should return a new row with an updated count whenever a new start event arrives, use an `OVER` window to compute the running count per departure area.

----
</details>

<br>
The output should look similar to:

```
areaId                   rowTime       peopleCnt
  45881     2013-01-01 00:00:56.0              12
  45881     2013-01-01 00:01:02.0              14
  53283     2013-01-01 00:02:00.0              11
8252892     2013-01-01 00:02:33.0              11
8252892     2013-01-01 00:02:41.0              12
8252892     2013-01-01 00:02:55.0              13
8252892     2013-01-01 00:03:00.0              18
8252892     2013-01-01 00:03:00.0              18
  41819     2013-01-01 00:03:00.0              12
  45631     2013-01-01 00:03:00.0              13
  45881     2013-01-01 00:03:07.0              18
```

<details>
<summary>Click to see the solution.</summary>

----
```sql
SELECT
  areaId,
  rowTime,
  peopleCnt
FROM
  (
    SELECT
      areaId,
      rowTime,
      SUM(psgCnt) OVER w AS peopleCnt
    FROM
      (SELECT toAreaId(lon, lat) AS areaId, rowTime, psgCnt FROM TaxiRides WHERE isStart)
    WINDOW w AS (
      PARTITION BY areaId
      ORDER BY rowTime RANGE BETWEEN INTERVAL '10' MINUTE PRECEDING AND CURRENT ROW
    )
  )
WHERE peopleCnt > 10;
```

The subquery returns all start events with a converted area id. 

The result of the subquery is ordered by time (`rowTime`) and partitioned by area id to compute a running sum of all passengers that left the area within the last 10 minutes. 

Filter the result on records with a leaving persons count of at least 10.

----
</details>