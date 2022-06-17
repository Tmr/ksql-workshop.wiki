## Описание [Binance Spot Websocket API](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md) 
Формат сообщения
```javascript
{
  "e": "trade",     // Event type
  "E": 123456789,   // Event time
  "s": "BNBBTC",    // Symbol
  "t": 12345,       // Trade ID
  "p": "0.001",     // Price
  "q": "100",       // Quantity
  "b": 88,          // Buyer order ID
  "a": 50,          // Seller order ID
  "T": 123456785,   // Trade time
  "m": true,        // Is the buyer the market maker?
  "M": true         // Ignore
}
```

## Очистка, если нужно начать сначала
Удалить объекты
```sql
DROP TABLE IF EXISTS trades_agg_last_t DELETE TOPIC;
DROP STREAM IF EXISTS trades_agg_changes_t;
DROP TABLE IF EXISTS trades_agg_t DELETE TOPIC;
DROP STREAM IF EXISTS trades_s DELETE TOPIC;
DROP STREAM IF EXISTS trades_raw_s DELETE TOPIC;
DROP CONNECTOR IF EXISTS binance_source;
DROP TABLE IF EXISTS clients_t DELETE TOPIC;
DROP TABLE IF EXISTS clients_raw_t DELETE TOPIC;
```

## Шаги
Посмотреть настройки
```sql
SHOW PROPERTIES;
```

Создать коннектор
```sql
CREATE SOURCE CONNECTOR binance_source WITH (
  'connector.class' = 'com.tmr.connector.binance.BinanceStreamSourceConnector',
  'topic'           = 'binance_source',
  'stream.names'    = 'btcusdt@trade');
```

Содержимое топика
```sql
PRINT binance_source;
```

 Действия с коннектором
 ```sql
SHOW CONNECTORS;
DESCRIBE CONNECTOR binance_source;
--DROP CONNECTOR binance_source; 
```

Cоздать Stream
```sql
-- Использовать время сделки как время события
SET 'auto.offset.reset' = 'earliest';
CREATE OR REPLACE STREAM trades_raw_s (`e` VARCHAR, `E` TIMESTAMP, `s` VARCHAR, `t` INT, `p` VARCHAR, `q` VARCHAR, `b` BIGINT, `a` BIGINT, `T` TIMESTAMP, `m` BOOLEAN) 
  WITH (kafka_topic='binance_source', value_format='json', timestamp='T');

-- Использовать время получения как время события
--CREATE OR REPLACE STREAM trades_stream_raw (`e` VARCHAR, `E` TIMESTAMP, `s` -VARCHAR, `t` INT, `p` VARCHAR, `q` VARCHAR, `b` BIGINT, `a` BIGINT, `T` TIMESTAMP, `m` BOOLEAN) 
--  WITH (kafka_topic='binance_source', value_format='json');

```

Stream  с переименованными полями и искусственным "client id"
```sql
SET 'auto.offset.reset' = 'earliest';
CREATE OR REPLACE STREAM trades_s AS
SELECT `s` as Symbol,
       `t` as Trade_ID,
       CAST(`p` as DOUBLE) as Price,
       CAST(`q` as DOUBLE) as Quantity,
       `b` as Buyer_Order_ID,
       `a` as Seller_Order_ID,
        T as Trade_Time,
       (`t` % 10) + 1 as Client_Id -- Исскуственный Client ID
  FROM trades_raw_s
  EMIT CHANGES;
```

Pull запрос стрима
```sql
SELECT TIMESTAMPTOSTRING(ROWTIME, 'HH:mm:ss.SSS') as RTime, -- Time of event
       Symbol,
       Trade_ID,
       Price,
       Quantity,
       Buyer_Order_ID,
       Seller_Order_ID,
       FORMAT_TIMESTAMP(Trade_Time, 'HH:mm:ss:SSS') as Trade_Time,
       Client_Id
  FROM trades_s
  LIMIT 5;
```

Посмотреть список топиков
```shell
docker compose exec -it broker /usr/bin/kafka-topics --bootstrap-server broker:29092 --list
```

Посмотреть информацию по топику
```shell
docker compose exec -it broker /usr/bin/kafka-topics --bootstrap-server broker:29092 --topic binance_source --describe
```

Push запрос статистики по сделкам в окне за 30 сек
```sql
SET 'auto.offset.reset' = 'latest';
SELECT Symbol,
       ROUND(SUM(Quantity) * SUM(Price), 4) as Total_Amount_Spent,
       ROUND(SUM(Quantity), 4) as Total_Quantity,
       ROUND(AVG(Price), 4) as Average_Price,
       ROUND(AVG(Quantity), 4) as Average_Quantity,
       ROUND(MIN(Price), 4) as Min_Price,
       ROUND(MAX(Price), 4) as Max_Price,
       ROUND(LATEST_BY_OFFSET(Price), 4) as Last_Price,
       from_unixtime(WINDOWSTART) as Window_Start, 
       from_unixtime(WINDOWEND) as Window_End
  FROM trades_s
  WINDOW HOPPING (SIZE 30 SECONDS, ADVANCE BY 5 SECONDS)
  --WINDOW TUMBLING (SIZE 20 SECONDS)
  GROUP BY symbol
  EMIT FINAL
  LIMIT 10;
```

Сделать "спрвочник" клиентов 
```sql
CREATE OR REPLACE TABLE clients_raw_t (Client_ID INT PRIMARY KEY, Client_Name VARCHAR) 
 WITH (kafka_topic='clients_raw', value_format='json', partitions=1);

INSERT INTO clients_raw_t (Client_ID, Client_Name) VALUES (1, 'Shenzhen Longteng Electronics');
INSERT INTO clients_raw_t (Client_ID, Client_Name) VALUES (2, 'Silicon Zeroes Inc');
INSERT INTO clients_raw_t (Client_ID, Client_Name) VALUES (3, 'Tessellated Intelligence Systems Ltd');
INSERT INTO clients_raw_t (Client_ID, Client_Name) VALUES (4, 'Jarait Corp');
INSERT INTO clients_raw_t (Client_ID, Client_Name) VALUES (5, 'Romashka PAO');

SET 'auto.offset.reset' = 'earliest';
CREATE OR REPLACE TABLE clients_t AS
	SELECT Client_ID, Client_Name
	  FROM clients_raw_t;
	       
```

Cджоинить правочник клиентов
```sql
-- Статистика по Shenzhen Longteng Electronics
UNSET 'auto.offset.reset';
SELECT t.Client_ID,
	   IFNULL(Client_Name, 'No name') as Client_Name,
       ROUND(SUM(Quantity) * SUM(Price), 4)  as Total_Amount_Spent,
       ROUND(SUM(Quantity), 4) as Total_Quantity,
       ROUND(AVG(Price), 4) as Average_Price,
       ROUND(AVG(Quantity), 4) as Average_Quantity,
       ROUND(MIN(Price), 4) as Min_Price,
       ROUND(MAX(Price), 4) as Max_Price,
       ROUND(LATEST_BY_OFFSET(Price), 4) as Last_Price
       --from_unixtime(WINDOWSTART) as Window_Start, 
       --from_unixtime(WINDOWEND) as Window_End
  FROM trades_s t LEFT JOIN clients_t c ON t.Client_ID = c.Client_ID 
  WINDOW HOPPING (SIZE 30 SECONDS, ADVANCE BY 1 SECONDS)
  --WINDOW TUMBLING (SIZE 5 SECONDS)
  WHERE t.Client_ID = 1
  GROUP BY t.Client_ID, IFNULL(Client_Name, 'No name')
  EMIT FINAL;
```

Создадим таблицу с агрегатами. Ключ таблицы: client_id, windowstart, windowend. Поэтому, фактически, это таблица изменений агрегатов (change log).
```sql
SET 'auto.offset.reset' = 'earliest';
CREATE OR REPLACE TABLE trades_agg_t WITH (KEY_FORMAT='JSON', value_format='json')
AS
SELECT Client_ID,
       AS_VALUE(Client_ID) as c_id,
       SUM(Quantity) * SUM(Price)  as Total_Amount_Spent,
       SUM(Quantity) as Total_Quantity,
       AVG(Price) as Average_Price,
       AVG(Quantity) as Average_Quantity,
       MIN(Price) as Min_Price,
       MAX(Price) as Max_Price,
       LATEST_BY_OFFSET(Price) as Last_Price
  FROM trades_s
  WINDOW HOPPING (SIZE 1 MINUTES, ADVANCE BY 3 SECONDS, RETENTION 5 MINUTES)
  GROUP BY Client_ID
  EMIT FINAL;
```

Если нужно иметь возможность запрашивать (Pull) данные последних значений окна, с агрегатами, то можно сделать следующие шаги:
Превратим таблицу агрегатов с сключем (client_id, windowstart, windowend) в поток изменений для таблицы с ключем client_id, которую сделаем следующим шагом
```sql
SET 'auto.offset.reset' = 'earliest';
CREATE STREAM trades_agg_changes_t (
  c_id INT, 
  Total_Amount_Spent DOUBLE, 
  Total_Quantity DOUBLE, 
  Average_Price DOUBLE,
  Average_Quantity DOUBLE,
  Min_Price DOUBLE,
  Max_Price DOUBLE,
  Last_Price DOUBLE)
WITH (kafka_topic='TRADES_AGG_T', value_format='json');
```
Создадим Table (с join справочника клиентов), который хранит последние значения агрегатов
```sql
CREATE OR REPLACE TABLE trades_agg_last_t WITH (KEY_FORMAT='JSON')
AS
SELECT c_id as client_id,
       IFNULL(Client_Name, '') as Client_Name,
       LATEST_BY_OFFSET(Total_Amount_Spent) as Total_Amount_Spent,
       LATEST_BY_OFFSET(Total_Quantity) as Total_Quantity,
       LATEST_BY_OFFSET(Average_Price) as Average_Price,
       LATEST_BY_OFFSET(Average_Quantity) as Average_Quantity,
       LATEST_BY_OFFSET(Min_Price) as Min_Price,
       LATEST_BY_OFFSET(Max_Price) as Max_Price,
       LATEST_BY_OFFSET(Last_Price) as Last_Price
FROM trades_agg_changes_t a LEFT JOIN clients_t c ON a.c_id = c.client_id
 GROUP BY c_id, IFNULL(Client_Name, '');
```

Собрать список изменений цен за последние 5  мин в поле, как массив.

Визуализация запроса:
`(` - to expand,  `Shift-F` - histogram, `Shift-I` - descriptive stat
```bash
export KSQL_Q="SELECT * FROM trades_agg_t;"
curl --http1.1 \
     -X "POST" "http://localhost:8088/query" \
     -d "{ \"ksql\": \"$KSQL_Q\", \"streamsProperties\":{} }" \
| jq -c '[if type=="array" then . else .columnNames end]' \
| vd -f json 
```

[[KSQL Binance построение стакана BTCUSDT]]



Удаление топика
```bash
docker compose exec -it broker /usr/bin/kafka-topics --bootstrap-server broker:29092 --delete --topic binance_source
```
#### PS
Поток для Binance UI
```sql
CREATE OR REPLACE TABLE trades_all_agg_t WITH (value_format='json')
AS
SELECT --SUM(Quantity) * SUM(Price)  as Total_Amount_Spent,
       --SUM(Quantity) as Total_Quantity,
       symbol,
       AVG(Price) as Average_Price,
       --AVG(Quantity) as Average_Quantity,
       MIN(Price) as Min_Price,
       MAX(Price) as Max_Price,
       LATEST_BY_OFFSET(Price) as Last_Price,
       WINDOWSTART as start_t, 
       WINDOWEND as end_t
  FROM trades_s
  WINDOW HOPPING (SIZE 1 MINUTES, ADVANCE BY 1 SECONDS, RETENTION 5 MINUTES)
  GROUP BY symbol
  EMIT FINAL;
```
