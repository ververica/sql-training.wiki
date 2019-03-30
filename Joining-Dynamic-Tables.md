# Slides

Flink SQL supports three common ways to join streaming data:

* Regular (Fully-Materializing) Joins
* Time-Windowed Joins
* Temporal Table Joins

All join types are discussed and explained in the following slides

* [Joining Dynamic Table](https://github.com/ververica/sql-training/blob/master/slides/sql-training-04-joining-dynamic-tables.pdf).

The following exercises will show you how and when to use which type of join.

# Time-Windowed Joins

A [time-windowed join](https://ci.apache.org/projects/flink/flink-docs-release-1.7/dev/table/streaming/joins.html#time-windowed-joins) is a join with a temporal join window predicate. The window predicate defines for two records of both input tables how much their timestamps may be apart from each other to qualify for the join.

Due to the temporal relationship of the input tables, the join operator does not need to maintain any of the input tables completely in state. Instead, only the relevant tail of the stream is kept in state.

## Average Tip per Hour of Day

Compute the average tip per hour of day.

<details>
<summary>Click here for hints.</summary>

----
* The tip paid for a ride is contained in the `Fares` table.
* The payment event is expected to happen at most 5 minutes before the trip ends. Hence, the `payTime` timestamp of a `Fares` record is at most 5 minutes earlier and not later than the `rideTime` of the corresponding ride's end event.
* Use the built-in `CEIL` function to round timestamps to the next full hour. 
----
</details>

<br>
The output should look similar to:

```
           hourOfDay                    avgTip
2013-01-01 01:00:00.0                0.93595284
2013-01-01 02:00:00.0                 1.1023914
2013-01-01 03:00:00.0                 1.1757631
2013-01-01 04:00:00.0                 1.2181113
2013-01-01 05:00:00.0                 1.1652884
2013-01-01 06:00:00.0                 1.1640768
```

<details>
<summary>Click to see the solution.</summary>

----
```sql
SELECT
  CEIL(r.rideTime TO HOUR) AS hourOfDay,
  AVG(f.tip) AS avgTip
FROM
  Rides r,
  Fares f
WHERE 
  r.rideId = f.rideId AND
  NOT r.isStart AND
  f.payTime BETWEEN r.rideTime - INTERVAL '5' MINUTE AND r.rideTime
GROUP BY
  CEIL(r.rideTime TO HOUR);
```

The query joins ride end events of the `Rides` table with payment events of the `Fares` table on the `rideId` key and their timestamps. The window join condition joins a payment and a ride event if the `payTime` attribute is at most 5 minutes earlier than the `rideTime` attribute. After both tables are joined, the query groups by the hour of day (computed using the `CEIL` function) and computes the average tip.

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
  timeDiff(s.rideTime, e.rideTime) / 60000 AS durationMin
FROM
  (SELECT * FROM Rides WHERE isStart AND isInNYC(lon, lat)) s,
  (SELECT * FROM Rides WHERE NOT isStart AND isInNYC(lon, lat)) e
WHERE
  s.rideId = e.rideId AND
  e.rideTime BETWEEN s.rideTime AND s.rideTime + INTERVAL '2' HOUR;
```

This query performs a time-windowed join between two subqueries. The first subquery `s` returns the start events within New York City. The second subquery `e` returns the end events within New York City.

Both tables are joined on the `rideId` column. Additionally, the `WHERE` clause specifies time constraints between an end event and a start event. This ensures to only join two taxi rides if the end event arrives within 2 hours after the start event.

The resulting `durationMin` column contains the duration between both timestamps in minutes.

----
</details>

# Temporal Table Joins

A [temporal table join](https://ci.apache.org/projects/flink/flink-docs-release-1.7/dev/table/streaming/joins.html#join-with-a-temporal-table) joins a streaming table with a temporal table. A temporal table maintains the history of a table and is able to return the table's rows for a specific point in time. For each record of the streaming table, the join looks up the rows of the version of the temporal table that corresponds to the timestamp of current record and joins them according to additional join predicates. 

Due to the temporal condition, the join operator only holds the relevant history of the temporal table in state and does not store the streaming table at all.

## Identify Drivers with many Passengers

Identify all drivers who served in 15 minutes at least 10 passengers.

<details>
<summary>Click here for hints.</summary>

----
* The temporal table function `Drivers` gives provides the driver that operated a taxi at a specific point in time.
----
</details>

<br>
The output should look similar to:

```
  driverId                srvdPsgCnt                         t
2013000155                        12     2013-01-01 00:00:00.0
2013000233                        12     2013-01-01 00:00:00.0
2013000230                        31     2013-01-01 00:00:00.0
2013001174                        12     2013-01-01 00:00:00.0
2013000014                        12     2013-01-01 00:00:00.0
2013000595                        12     2013-01-01 00:00:00.0
2013002453                        12     2013-01-01 00:00:00.0
2013000124                        12     2013-01-01 00:00:00.0
2013000117                        18     2013-01-01 00:00:00.0
```

<details>
<summary>Click to see the solution.</summary>

----
```sql
SELECT 
  d.driverId, 
  SUM(r.psgCnt) AS srvdPsgCnt,
  TUMBLE_START(r.rideTime, INTERVAL '15' MINUTE) AS t
FROM
  Rides r, 
  LATERAL TABLE(Drivers(r.rideTime)) d
WHERE
  r.taxiId = d.taxiId AND
  r.isStart
GROUP BY
  d.driverId,
  TUMBLE(r.rideTime, INTERVAL '15' MINUTE)
HAVING SUM(r.psgCnt) >= 10;
```

The query joins each ride start event of the `Rides` table with the temporal `Drivers` table and enriches it with the driver who was driving the taxi when the ride started. Subsequently, the query groups the enriched data by the `driverId` and a 15 minute window and computes the number of served passengers. The final `HAVING` clause removes all drivers who did not serve at least 10 passengers.

----
</details>

# Regular  Joins

[Regular joins](https://ci.apache.org/projects/flink/flink-docs-release-1.7/dev/table/streaming/joins.html#regular-joins) are joins without a temporal join condition. Due to the lack of a temporal join condition, both input tables of the join need to be fully materialized as query state. This can become a problem if one (or both) of the tables infinitely grows unless you configure a query to [automatically cleanup stale rows](https://ci.apache.org/projects/flink/flink-docs-release-1.7/dev/table/streaming/query_configuration.html#idle-state-retention-time) (rows that have not been joined or updated for a certain time).

Regular joins work fine if both input tables are continuously updated but are bounded in sized.

## Compute Per-Taxi Statistics

Compute for each taxi the total number of shifts (i.e., driver changes) and the number of served passengers.

<details>
<summary>Click here for hints.</summary>

----
* Compute the number of shifts and passengers in two separate subqueries and join the results on the `taxiId` attribute.
----
</details>

<br>
The output should look similar to:

```
   taxiId                  shiftCnt                    psgCnt
2013009497                         1                        26
2013009261                         1                         8
2013003937                         2                        27
2013008238                         1                        30
2013006197                         1                        12
2013001680                         1                        29
2013005414                         2                        10
2013004937                         1                        16
```

<details>
<summary>Click to see the solution.</summary>

----
```sql
SELECT s.taxiId, s.shiftCnt, p.psgCnt
FROM 
    (SELECT taxiId, COUNT(*) AS shiftCnt
     FROM DriverChanges
     GROUP BY taxiId) s 
  JOIN
    (SELECT taxiId, SUM(psgCnt) AS psgCnt
     FROM Rides
     WHERE isStart
     GROUP BY taxiId) p
  ON s.taxiId = p.taxiId;
```

The first subquery computes the number of shifts by counting the number of driver changes per taxi. The second subquery sums the number of passengers per taxi. Finally, the outer query joins the result of both subqueries.

Since both subqueries produce updating tables, which are bounded by the number of distinct `taxiId` values, we can join their results with a fully materializing join without running into state size issue.

----
</details>
