# Примеры KSQL Stateful processing

Group by
```sql
-- Окно 1
create stream s1 (k varchar, v int) with (kafka_topic='s1');
-- Окно 2
select k, sum(v) as v from s1 group by k emit changes;
-- Окно 1
insert into s1 (k, v) values ('a', 1);
insert into s1 (k, v) values ('b', 1);
insert into s1 (k, v) values ('c', 2);
insert into s1 (k, v) values ('a', 3);
insert into s1 (k, v) values ('b', 4);
insert into s1 (k, v) values ('a', 1);

drop stream s1 delete topic;
```

Tumbling window with grace period
```sql
-- Окно 1
create stream s2 (t timestamp, v int) with (kafka_topic='s2', value_format='json', partitions=1, timestamp='t');
--Окно 2
select sum(v) as sum, 
       format_timestamp(from_unixtime(windowstart), 'mm:ss') as w_start, 
       format_timestamp(from_unixtime(windowend), 'mm:ss') as w_end
from s2 window tumbling (SIZE 5 seconds, grace period 5 seconds) 
group by 1 emit changes;
--Окно 3
select sum(v) as sum, 
       format_timestamp(from_unixtime(windowstart), 'mm:ss') as w_start, 
       format_timestamp(from_unixtime(windowend), 'mm:ss') as w_end
from s2 window tumbling (SIZE 5 seconds, grace period 5 seconds) 
group by 1 emit final;
-- Окно 1
insert into s2 (t, v) values (from_unixtime(1000), 1);
insert into s2 (t, v) values (from_unixtime(2000), 2);
insert into s2 (t, v) values (from_unixtime(3000), 3);
insert into s2 (t, v) values (from_unixtime(9000), 9);
insert into s2 (t, v) values (from_unixtime(4000), 4);
insert into s2 (t, v) values (from_unixtime(7000), 7);
-- To emit final value for window 00:00-00:05, emit event with t > time window_size+grace 
insert into s2 (t, v) values (from_unixtime(10000), 7);
-- To emit final value for window 00:05-00:10, emit event with t > time window_size+grace
insert into s2 (t, v) values (from_unixtime(15000), 7);

drop stream s2 delete topic;
```

Table/Stream
```sql
-- Окно 1
create stream s3 (k varchar key, v int) with (kafka_topic='s3', value_format='json', partitions=1);
-- Окно 1
create table t3 as select k, latest_by_offset(v) as v from s3 group by k;
-- Окно 2
select * from s3 emit changes;
-- Окно 3
select * from t3 emit changes;
-- Окно 1
insert into s3 (k, v) values ('a', 1);
insert into s3 (k, v) values ('b', 1);
insert into s3 (k, v) values ('c', 2);
insert into s3 (k, v) values ('a', 3);
select * from t3;
insert into s3 (k, v) values ('b', 4);
insert into s3 (k, v) values ('a', 1);
select * from t3;

-- Удаление не работает
--CREATE STREAM s3_deleted (k varchar key, dummy int) 
--  WITH (kafka_topic='T3', value_format='KAFKA');

--INSERT INTO s3_deleted (k, dummy) VALUES ('a', null); 

drop stream if exists s3_deleted;
drop table if exists t3 delete topic;
drop stream if exists s3 delete topic;
```