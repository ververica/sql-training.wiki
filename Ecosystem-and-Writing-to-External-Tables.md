This session discusses the ecosystem of Flink's Table API and SQL support and how to write query results to external tables.

Specifically, you will learn 

* how to embed SQL and Table API queries in DataStream or DataSet programs.
* how to define source and sink tables
* how to write query results to external tables.

# Slides

* [SQL and Table API Ecosystem](https://github.com/ververica/sql-training/blob/master/slides/sql-training-05-SQL-ecosystem.pdf).

# Hands-On Exercises

Flink SQL and the SQL CLI client support the `INSERT INTO` clause to write the result of a `SELECT` query into a table. The table must have been previously registered as a _sink table_. The training environment provides two sink tables, `Sink_TenMinPsgCnts` and `Sink_AreaCnts`, which are described in more details [here](../wiki/Introduction-to-SQL-on-Flink#sink-tables).

## Writing an Append-only Table to Kafka

Specify a query that computes the number of rides that started within the last 10 minutes and write the result of the query to the `Sink_TenMinPsgCnts` table.

The `Sink_TenMinPsgCnts` table is an append-only table stored in an Apache Kafka topic. Being an append-only table, `Sink_TenMinPsgCnts` only accepts append-only results, i.e., streams that do not update previously emitted results.

The schema of the query result must exactly match with the schema of the result table. The schema of the `Sink_TenMinPsgCnts` table is shown below.

```
Flink SQL> DESCRIBE Sink_TenMinPsgCnts;
root
 |-- cntStart: Timestamp
 |-- cntEnd: Timestamp
 |-- cnt: Long
```

You can run the following command (from the folder containing the `docker-compose.yml` file) to print what a query writes to the Kafka sink topic.

```bash
docker-compose exec sql-client /opt/kafka-client/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic TenMinPsgCnts --from-beginning
```

The result is encoded as JSON and should look as follows.

```bash
{"cntStart":1356998400000,"cntEnd":1356999000000,"cnt":2864}
{"cntStart":1356999000000,"cntEnd":1356999600000,"cnt":6884}
{"cntStart":1356999600000,"cntEnd":1357000200000,"cnt":9391}
{"cntStart":1357000200000,"cntEnd":1357000800000,"cnt":10158}
{"cntStart":1357000800000,"cntEnd":1357001400000,"cnt":10702}
{"cntStart":1357001400000,"cntEnd":1357002000000,"cnt":10817}
{"cntStart":1357002000000,"cntEnd":1357002600000,"cnt":10958}
{"cntStart":1357002600000,"cntEnd":1357003200000,"cnt":10946}

```

**Note:** An `INSERT INTO` query cannot be stopped from the CLI client yet. Please use the Flink web UI (at [http://localhost:8081](http://localhost:8081)) to inspect the query and cancel it.

<details>
<summary>Click to see the solution.</summary>

----
```sql
INSERT INTO Sink_TenMinPsgCnts 
SELECT 
  TUMBLE_START(rideTime, INTERVAL '10' MINUTE) AS cntStart, 
  TUMBLE_END(rideTime, INTERVAL '10' MINUTE) AS cntEnd,
  COUNT(*) AS cnt 
FROM Rides 
GROUP BY TUMBLE(rideTime, INTERVAL '10' MINUTE);
```

----
</details>

## Writing a Continuously Updating Table to Elasticsearch

Specify a query that computes the number of departing rides per area and write the results to the `Sink_AreaCnts` table.

The `Sink_AreaCnts` table is an upsert table stored in an Elasticsearch index. Being an upsert table, `Sink_AreaCnts` only accepts append-only results or results which can be updated based on a key.

The schema of the query result must exactly match with the schema of the result table. The schema of the `Sink_AreaCnts` table is shown below.

```
Flink SQL> DESCRIBE Sink_AreaCnts;
root
 |-- areaId: Integer
 |-- cnt: Long
```

Elasticsearch offers a REST API that can be accessed at [http://localhost:9200](http://localhost:9200). You can check the status of the `area-cnts` index that backs the `Sink_AreaCnts` with the following REST calls:

**Note:** Elasticsearch automatically creates the `area-cnts` index when the first query writes to the `Sink_AreaCnts` table, i.e., the index stats are not available before the first query is executed.

* List all indicies: [http://localhost:9200/_cat/indices?v](http://localhost:9200/_cat/indices?v)
* Show details of `area-cnts` index: [http://localhost:9200/area-cnts](http://localhost:9200/area-cnts)
* Show statistics of `area-cnts` index: [http://localhost:9200/area-cnts/_stats](http://localhost:9200/area-cnts/_stats)
* Return content of the `area-cnts` index: [http://localhost:9200/area-cnts/_search](http://localhost:9200/area-cnts/_search)
* Show count for the Madison Square Garden area (AreaId `49791`): [http://localhost:9200/area-cnts/_search?q=areaId:49791](http://localhost:9200/area-cnts/_search?q=areaId:49791)

While a query is running, you should see that the document counters (`_all.primaries.docs.count` and `_all.primaries.docs.deleted`, see below) are growing when refreshing the stats of the `area-cnts` index ([http://localhost:9200/area-cnts/_stats](http://localhost:9200/area-cnts/_stats)).

```
{
  "_shards": {
    "total": 10,
    "successful": 5,
    "failed": 0
  },
  "_all": {
    "primaries": {
      "docs": {
        "count": 15233,
        "deleted": 78447
      },
      "store": {
        "size_in_bytes": 3576466
      },
      ...
```

**Note:** An `INSERT INTO` query cannot be stopped from the CLI client yet. Please use the Flink web UI (at [http://localhost:8081](http://localhost:8081)) to inspect the query and cancel it.

<details>
<summary>Click to see the solution.</summary>

----
```sql
INSERT INTO Sink_AreaCnts
SELECT
  toAreaId(lon, lat) AS areaId,
  COUNT(*) AS cnt
FROM Rides
GROUP BY toAreaId(lon, lat);
```

----
</details>