# KSQL Binance построение стакана BTCUSDT
## Описание [Binance Spot Websocket API](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md) 
Формат сообщения
```javascript
{
  "e": "depthUpdate", // Event type
  "E": 123456789,     // Event time
  "s": "BNBBTC",      // Symbol
  "U": 157,           // First update ID in event
  "u": 160,           // Final update ID in event
  "b": [              // Bids to be updated
    [
      "0.0024",       // Price level to be updated
      "10"            // Quantity
    ]
  ],
  "a": [              // Asks to be updated
    [
      "0.0026",       // Price level to be updated
      "100"           // Quantity
    ]
  ]
}
```

## Шаги
Удалить объекты, если нужно начать заново
```sql
DROP TABLE IF EXISTS bids_t DELETE TOPIC;
DROP STREAM IF EXISTS bids_s DELETE TOPIC;
DROP STREAM IF EXISTS bid_pair_s DELETE TOPIC;
DROP STREAM IF EXISTS orderbook_s DELETE TOPIC;
DROP CONNECTOR IF EXISTS binance_orderbook_source;
```

Создать коннектор
```sql
CREATE SOURCE CONNECTOR binance_orderbook_source WITH (
  'connector.class' = 'com.tmr.connector.binance.BinanceStreamSourceConnector',
  'topic'           = 'binance_orderbook_source',
  'stream.names'    = 'btcusdt@depth');
```

Cоздать Stream
```sql
CREATE OR REPLACE STREAM orderbook_s (
  `e` VARCHAR, 
  E TIMESTAMP, 
  s VARCHAR, 
  U INT, 
  `u` INT, 
  b ARRAY<ARRAY<DOUBLE>>, 
  a ARRAY<ARRAY<DOUBLE>>) 
WITH (kafka_topic='binance_orderbook_source', value_format='json');
```


```sql
CREATE STREAM bid_pair_s AS SELECT EXPLODE(b) as pair FROM orderbook_s;
```

```sql
CREATE STREAM bids_s AS 
SELECT pair[1] as price,
       pair[2] as quantity
--       CASE 
--         WHEN pair[2] = 0 THEN NULL 
--         ELSE pair[2] 
--       END as quantity
  FROM bid_pair_s;  
```

```sql
CREATE TABLE bids_t AS
SELECT price, 
       LATEST_BY_OFFSET(quantity) as quantity 
  FROM bids_s 
 GROUP BY price
HAVING LATEST_BY_OFFSET(quantity) > 0.0
EMIT CHANGES;
```

```sql
SELECT COUNT(*) FROM bids_t GROUP BY 1 EMIT CHANGES;
```