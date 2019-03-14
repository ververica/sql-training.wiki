Flink SQL supports three common ways to join streaming data:

* Regular (Fully-Materializing) Joins
* Time-Windowed Joins
* Temporal Table Joins

The following exercises will teach you when and how to use them.

# Regular (Fully-Materializing) Joins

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

# Windowed Join

Compute the average tip per hour of day.

<details>
<summary>Click here for hints.</summary>

----
* The tip paid for a ride is contained in the `Fares` table.
* The `payTime` attribute of the `Fares` record corresponds to the `rideTime` of the corresponding ride's end event.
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

The query joins ride end events of the `Rides` table with payment events of the `Fares` table on the `rideId` key and their timestamps (the query shown here assumes that a rides is paid within a 5 minute window before the ride end timestamp). After both tables are joined, the query groups by the hour of day (computed using the `CEIL` function) and computes the average tip.

----
</details>

# Temporal Table Join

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

