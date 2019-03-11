In this session you will learn to how to use the Flink SQL CLI client and get to know the training environment.

# Basics

The SQL CLI client is configured with an environment configuration file that specifies existing (source and sink) tables and user-defined functions. At the current state, tables or functions can only be registered by adding them to the environment file. For this training, we use a fixed environment file and will not change it. That means, you will not be able to add or remove tables or functions.

In the following, we show how to use the CLI client and present the tables and functions of the training environment.

# Provided Tables

You can list all available tables using the `SHOW TABLES` command. It lists table sources and sinks as well as views.

```bash
Flink SQL> SHOW TABLES;
AreaCnts_sink
TaxiRides
TenMinPsgCnts_sink
```

## Source Tables

Source tables *can* be used in the `FROM` clause of a SQL query. 

They *cannot* be used as the target of an `INSERT INTO` clause in a SQL query.

### TaxiRides

The `TaxiRides` table is the only source table of the training environment. We will write all queries against this table. The `TaxiRides` table contains information about taxi rides that took place in New York City in the beginning of 2013. Each ride is represented by two records, a start ride records and an end ride record.

You can get information about the schema of `TaxiRides` using the `DESCRIBE` statement.

```bash
Flink SQL> DESCRIBE TaxiRides;
root
 |-- rideId: Long
 |-- taxiId: Long
 |-- driverId: Long
 |-- isStart: Boolean
 |-- lon: Float
 |-- lat: Float
 |-- rowTime: TimeIndicatorTypeInfo(rowtime)
 |-- psgCnt: Integer
```

The fields contain the following information:

```
rideId      // a unique id for each ride
taxiId      // a unique id for each taxi
driverId    // a unique id for each driver
isStart     // flag for pick-up (true) or drop-off (false) event
lon         // the longitude of the pick-up or drop-off location
lat         // the latitude of the pick-up or drop-off location
rowTime     // time of pick-up or drop-off event
psgCnt      // number of passengers on the ride
```

`TaxiRides` is an external table stored in an Apache Kafka topic. The Kafka records are encoded in JSON. Each record that is produced into the topic is appended to the `TaxiRides` table. 

**Note**: The complete `TaxiRides` table are not immediately available when the training environment is started. Its records are continuously ingested into the Kafka topic. The ingestion starts when the training environment is started (`docker-compose up -d`) and runs at 10x fast-forward speed, i.e., it takes 1 minute to ingest 10 minutes of data (based on the `rowTime` timestamp of the records).

## Sink Tables

Sink tables *can* be used as the target of an `INSERT INTO` clause in a SQL query.

They *cannot* be used in the `FROM` clause of a SQL query. 

### TenMinPsgCnts_sink

The `TenMinPsgCnts_sink` table represents an external _append sink_ that writes to the Apache Kafka topic `TenMinPsgCnts`.

It consists of a start time, end time, and count:

```bash
Flink SQL> DESCRIBE TenMinPsgCnts_sink;
root
 |-- cntStart: Timestamp
 |-- cntEnd: Timestamp
 |-- cnt: Long
```

You can monitor the Kafka topic of the `TenMinsPsgCnts` table by running the following command in the folder that contains the `docker-compose.yml` file:

```
docker-compose exec sql-client /opt/kafka-client/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic TenMinPsgCnts --from-beginning
```

### AreaCnts_sink

The `AreaCnts_sink` table represents an external _upsert sink_ that writes to the Elasticsearch index `area-cnts`.

It consists of an area identifier and count:

```bash
Flink SQL> DESCRIBE AreaCnts_sink;
root
 |-- areaId: Integer
 |-- cnt: Long
```

You can check the state of the sink index by accessing Elasticsearch's REST API:

* Show available indicies: [ttp://localhost:9200/_cat/indices?v](http://localhost:9200/_cat/indices?v) 
* Show details of the `area-cnts` index: [http://localhost:9200/area-cnt](http://localhost:9200/area-cnt)
* Show stats of the `area-cnts` index: [http://localhost:9200/area-cnt/_stats](http://localhost:9200/area-cnt/_stats)
* Peeking into the `area-cnts` index: [http://localhost:9200/area-cnt/_search](http://localhost:9200/area-cnt/_search)

**Note**: The `area-cnts` index is automatically created when the first query writes to it.

# Say "Hello" to the World

In order to lean more about the two result visualization modes of the SQL Client and to verify your setup, please follow the steps in the [SQL Client beginner section](https://ci.apache.org/projects/flink/flink-docs-stable/dev/table/sqlClient.html#running-sql-queries). These queries show the result modes without using any external data sources or sinks.

# Explore the Training Data

In order to explore the data of the `TaxiRides` table, execute a simple query:

```sql
SELECT * FROM TaxiRides;
```

The CLI client will enter the result visualization mode and display the results.

```bash
rideId                    taxiId                  driverId                   isStart                       lon                       lat                   rowTime                    psgCnt
  9002                2013005566                2013005563                      true                 -73.97846                 40.734467     2013-01-01 00:23:00.0                         5
  9003                2013003795                2013003792                      true                   -73.974                 40.791603     2013-01-01 00:23:00.0                         3
  9004                2013000895                2013000892                      true                 -73.95546                 40.779606     2013-01-01 00:23:00.0                         1
  9005                2013002232                2013002229                      true                 -73.93547                 40.815697     2013-01-01 00:23:00.0                         1
  9006                2013002618                2013002615                      true                       0.0                       0.0     2013-01-01 00:23:00.0                         1
  9007                2013006963                2013006959                      true                -73.973404                  40.76393     2013-01-01 00:23:00.0                         1
  9008                2013006964                2013006960                      true                -74.004845                 40.718998     2013-01-01 00:23:00.0                         1
```

You can leave the result visualization mode by pressing `q`. The mode provides more functionality, such as skipping through pages or in/decreasing the update rate, as shown at the bottom.

# Custom Functions

The training environment includes a set of user-defined functions for the training data. 

In order to list all user-defined functions use the `SHOW FUNCTIONS` statement: 

```bash
Flink SQL> SHOW FUNCTIONS
timeDiff
toCoords
isInNYC
toAreaId
```

The functions are defined as follows:

* `timeDiff(t1: TIMESTAMP, t2: TIMESTAMP): BIGINT`: Converts two timestamps into UTC, subtracts `t1 - t2` and returns the time difference in milliseconds.

* `isInNYC(lon: FLOAT, lat: FLOAT): BOOLEAN`: Checks if a location is within the NYC area.

* `toAreaId(lon: FLOAT, lat: FLOAT): INT`: Maps a location (longitude, latitude) to an area id that represents a cell of approximately 100x100 meters size.

* `toCoords(areaId: INT): [lon: FLOAT, lat: FLOAT]`: Reverse method of `getAreaId` to compute the longitude and latitude of the center of an area cell.

# Views

Views allow to define virtual tables from SQL queries. The view definition is parsed and syntactically validated immediately. However, the view is executed when it is referenced by a `SELECT` or `INSERT INTO` statement that is executed.

Views can be created within a CLI session using the `CREATE VIEW` statement:

`CREATE VIEW MyNewView AS SELECT MyField2 FROM MyTableSource;`

Views created within a CLI session can be removed again using the `DROP VIEW` statement:

`DROP VIEW MyNewView;`

# Exercises

## Find a Particular Ride

Write a query that outputs the start and end event of ride `123`.

The output should look similar to:

```
isStart                   rowTime
   true     2013-01-01 00:01:00.0
  false     2013-01-01 00:07:00.0
```

<details>
<summary>Click to see the solution.</summary>

----
```sql
SELECT isStart, rowTime FROM TaxiRides WHERE rideId=123;
```

The query filters by the ride id.

----
</details>

## Cleanse the Rides

The task of this exercise is to cleanse a stream of `TaxiRide` events by removing events that do not start or end in New York City.

The output should look similar to:

```
rideId           taxiId         driverId          isStart              lon              lat          rowTime
     1       2013000001       2013000001             true        -73.99078         40.76088     2013-01-01 00:00:00.0
     2       2013000002       2013000002             true       -73.978325         40.77809     2013-01-01 00:00:00.0
     3       2013000003       2013000003             true        -73.98962         40.72999     2013-01-01 00:00:00.0
     4       2013000004       2013000004             true       -73.981575         40.76763     2013-01-01 00:00:00.0
     5       2013000005       2013000005             true        -74.00053        40.737343     2013-01-01 00:00:00.0
     6       2013000006       2013000006             true       -73.866135         40.77109     2013-01-01 00:00:00.0
     7       2013000007       2013000007             true        -74.00693        40.740765     2013-01-01 00:00:00.0
     8       2013000008       2013000008             true       -73.955925        40.781887     2013-01-01 00:00:00.0
     9       2013000009       2013000009             true        -73.99988        40.743343     2013-01-01 00:00:00.0
    10       2013000010       2013000010             true       -73.989845         40.75804     2013-01-01 00:00:00.0
    11       2013000011       2013000011             true       -73.870834         40.77377     2013-01-01 00:00:00.0
```

<details>
<summary>Click to see the solution.</summary>

----
```sql
SELECT * FROM TaxiRides WHERE isInNYC(lon, lat);
```

The query filters by using the UDF `isInNYC`.

----
</details>

## NYC Rides View

Create a view `nyc_view` for all ride events that happened in New York City.

The output of `SELECT * FROM nyc_view` should be equal to the output of the previous exercise.

<details>
<summary>Click to see the solution.</summary>

----
```sql
CREATE VIEW nyc_view AS SELECT * FROM TaxiRides WHERE isInNYC(lon, lat);
```

The statement creates a view from the query of the previous exercise.

----
</details>

## NYC Areas Rides View

Create a view `nyc_area_view` and enrich all ride events with their area id.

The output of `SELECT * FROM nyc_area_view` should look similar to:

```
rideId            taxiId          driverId           isStart            areaId                   rowTime      psgCnt
      1        2013000001        2013000001              true             47792     2013-01-01 00:00:00.0         1
      2        2013000002        2013000002              true             44301     2013-01-01 00:00:00.0         5
      3        2013000003        2013000003              true             54043     2013-01-01 00:00:00.0         1
      4        2013000004        2013000004              true             46298     2013-01-01 00:00:00.0         2
      5        2013000005        2013000005              true             52535     2013-01-01 00:00:00.0         4
      6        2013000006        2013000006              true             45881     2013-01-01 00:00:00.0         6
      7        2013000007        2013000007              true             51780     2013-01-01 00:00:00.0         6
      8        2013000008        2013000008              true             43567     2013-01-01 00:00:00.0         3
      9        2013000009        2013000009              true             51285     2013-01-01 00:00:00.0         1
     10        2013000010        2013000010              true             48292     2013-01-01 00:00:00.0         3
```

<details>
<summary>Click to see the solution.</summary>

----
```sql
CREATE VIEW nyc_area_view AS
SELECT rideId, taxiId, driverId, isStart, toAreaId(lon, lat) AS areaId, rowTime, psgCnt
FROM nyc_view;
```

The statement creates a view using the view from the previous exercise. The UDF converts the coordinates to area ids.

----
</details>
