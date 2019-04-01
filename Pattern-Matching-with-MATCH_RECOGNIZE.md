This session discusses how to write SQL queries that detect patterns in streaming data.

Specifically, you will learn about

* The `MATCH_RECOGNIZE` clause defined in SQL:2016
* Supported semantics and limitations of Flink's implementation
* Examples of how to perform pattern matching on append tables

# Slides

* [Pattern Matching with MATCH_RECOGNIZE](https://github.com/ververica/sql-training/blob/master/slides/sql-training-04-pattern-matching.pdf)

# Hands-On Exercise

This exercises will teach you how to detect a pattern in data streams and to perform a computation on the matching set of rows.

## Rides and Rest

In this exercise, we want to detect how long taxi rides rest before they start a new ride.

Use the `MATCH_RECOGNIZE` clause to detect a pattern of:
* a start event,
* an arbitrary number of intermediate events for the same taxi,
* an end event,
* and the next start event.

Compute the resting times in minutes.

<details>
<summary>Click here for hints.</summary>

----
* Use a `AFTER MATCH SKIP TO LAST variable` strategy to include the last start event in the next pattern matching.
* Use the built-in `TIMESTAMPDIFF` function to calculate the difference in minutes.
----
</details>

<details>
<summary>Click to see the solution.</summary>

----
```sql
SELECT * FROM Rides
MATCH_RECOGNIZE(
  PARTITION BY taxiId
  ORDER BY rideTime
  MEASURES
    START_RIDE.rideTime AS ride_start,
    END_RIDE.rideTime AS ride_end,
    NEXT_RIDE.rideTime AS next_ride_start,
    TIMESTAMPDIFF(MINUTE, END_RIDE.rideTime, NEXT_RIDE.rideTime) AS minutes_of_rest
  AFTER MATCH SKIP TO LAST NEXT_RIDE
  PATTERN (START_RIDE M* END_RIDE NEXT_RIDE)
  DEFINE
    START_RIDE AS START_RIDE.isStart = true,
    M AS M.rideId <> START_RIDE.rideId,
    END_RIDE AS END_RIDE.isStart = false,
    NEXT_RIDE AS NEXT_RIDE.isStart = true
);
```

The query matches the pattern mentioned above. The variable `START_RIDE` detects the start event. `M` defines a greedy set of ride events that don't belong to the same ride of the start event. The `END_RIDE` detects the end event. The `NEXT_RIDE` variable defines the following start event for computing the resting time. Once a match has been detected, we compute the difference in minutes and return it.

----
</details>