# Kafka/ksqlDB Workshop 

## Подготовка
- Клонируйте репозиторий с Docker Compose, в котором объявлен Kafka брокер (без ZooKeeper: на KRaft), ksqlDB, Confluent Control Center, ksqldb-cli.
- Запустите Docker Compose
```bash
git clone https://github.com/Tmr/ksql-workshop
cd ksql-workshop
docker compose up -d
```
- В отдельном окне запустите ksqldb-cli
```bash
./ksql-cli.sh
```

## Далее

- [Примеры KSQL Stateful processing](https://github.com/Tmr/ksql-workshop/wiki/%D0%9F%D1%80%D0%B8%D0%BC%D0%B5%D1%80%D1%8B-KSQL-Stateful-processing)

- [KSQL обработки Binance (btcusdt@trade)](https://github.com/Tmr/ksql-workshop/wiki/KSQL-%D0%BE%D0%B1%D1%80%D0%B0%D0%B1%D0%BE%D1%82%D0%BA%D0%B8-Binance-(btcusdt@trade))

- [KSQL Binance построение стакана BTCUSDT](https://github.com/Tmr/ksql-workshop/wiki/KSQL-Binance-%D0%BF%D0%BE%D1%81%D1%82%D1%80%D0%BE%D0%B5%D0%BD%D0%B8%D0%B5-%D1%81%D1%82%D0%B0%D0%BA%D0%B0%D0%BD%D0%B0-BTCUSDT)

- [KSQL Streams Example](https://github.com/Tmr/ksql-workshop/wiki/KSQL-Streams-Example)

- [KSQL Table Example](https://github.com/Tmr/ksql-workshop/wiki/KSQL-Table-Example)
