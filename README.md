# ДЗ 6. Smart Warehouse

```text
WMS → Kafka warehouse-events → Consumer → Cassandra
                                  └────→ Kafka warehouse-events-dlq

Consumer + Lag Monitor → Prometheus → Grafana
```

## Запуск

```bash
docker compose up -d --wait
```

Compose поднимает три узла Cassandra и автоматически применяет миграции. Первый запуск может занять несколько минут. WMS создаёт топики и регистрирует схемы, которые Schema Registry хранит в Kafka.

| Компонент | Адрес |
| --- | --- |
| WMS | [localhost:8060/docs](http://localhost:8060/docs) |
| Consumer | [health](http://localhost:8061/health) · [metrics](http://localhost:8061/metrics) |
| Grafana | [Smart Warehouse](http://localhost:3000/d/warehouse) |
| Prometheus | [Alerts](http://localhost:9090/alerts) |

## События склада

WMS принимает операцию в JSON, кодирует её в Avro и отправляет в `warehouse-events`. Если в запросе нет `event_id` или `timestamp`, WMS добавляет UUID или время UTC. Ответ `201` означает, что Kafka приняла событие. Остатки обновляются, когда consumer прочитает его.

```bash
SKU="demo-$(date +%s)"
curl -fsS http://localhost:8060/events -H 'Content-Type: application/json' -d @- <<JSON
{"event_type":"PRODUCT_RECEIVED","product_id":"$SKU","zone_id":"ZONE-A","quantity":100}
JSON
```

| Событие | Поля операции | Изменение |
| --- | --- | --- |
| `PRODUCT_RECEIVED` | `product_id`, `zone_id`, `quantity` | Увеличивает доступный остаток |
| `PRODUCT_SHIPPED` | `product_id`, `zone_id`, `quantity` | Уменьшает доступный остаток |
| `PRODUCT_MOVED` | `product_id`, `zone_id`, `to_zone_id`, `quantity` | Переносит доступный остаток в другую зону |
| `PRODUCT_RESERVED` | `product_id`, `zone_id`, `quantity` | Переводит доступное количество в резерв |
| `PRODUCT_RELEASED` | `product_id`, `zone_id`, `quantity` | Возвращает резерв в доступный остаток |
| `INVENTORY_COUNTED` | `product_id`, `zone_id`, `counted_quantity` | Устанавливает доступный остаток |
| `ORDER_CREATED` | `order_id`, `items` с полями `product_id`, `zone_id`, `quantity` | Создаёт заказ и резервирует все позиции |
| `ORDER_COMPLETED` | `order_id` | Завершает заказ и списывает резерв по сохранённым позициям |

Вместимость зоны учитывает доступный остаток и резерв. В миграции заведены `ZONE-A`, `ZONE-B`, `ZONE-C`.

## Модель Cassandra

| Таблица | Partition key | Clustering key | Запрос |
| --- | --- | --- | --- |
| `inventory_by_product_zone` | `product_id` | `zone_id` | Один товар в конкретной зоне или во всех его зонах |
| `inventory_by_product` | `product_id` | — | Суммарный остаток и резерв товара по всем зонам |
| `inventory_by_zone` | `zone_id` | `product_id` | Все товары в зоне |
| `zones` | `zone_id` | — | Вместимость зоны |
| `orders` | `order_id` | — | Статус и позиции заказа |
| `processed_events` | `event_id` | — | Результат обработки и данные приёмки |

По `product_id` можно прочитать все зоны товара, а по `zone_id` — все товары в зоне. Это два запроса с разными ключами, поэтому для них нужны две таблицы. Clustering key уточняет запрос до одной строки. Суммарный остаток хранится в отдельной таблице, где на товар приходится одна строка. [Миграции CQL](migrations)

## Порядок, повторы и DLQ

Группа `warehouse-state-consumer` читает `warehouse-events`. У склада одна партиция Kafka, поэтому один consumer меняет остатки последовательно, в том числе для заказов на несколько товаров. Consumer подтверждает offset после записи в Cassandra или отправки ошибки в DLQ. После сбоя Kafka может отдать сообщение повторно. Это семантика at-least-once. В логе видны `event_id`, `event_type`, партиция, offset и результат.

При обработке consumer ищет `event_id` в `processed_events`. Для нового события он рассчитывает итоговые остатки и сохраняет их со статусом `PENDING`. Затем записывает все изменения одним logged batch и ставит `APPLIED`. Если Kafka повторно отдаёт `PENDING`, consumer записывает те же числа. События с `APPLIED` и `STALE` пропускаются. Timestamp записи в Cassandra берётся из offset исходного события, поэтому запоздалый повтор записи не перезапишет более свежие остатки.

При сбое Cassandra использует batchlog, чтобы дописать оставшиеся изменения. Успешный ответ означает, что весь пакет записан с `QUORUM`. Изоляция при одновременном чтении гарантируется внутри одной партиции Cassandra. [Документация Cassandra по BATCH](https://cassandra.apache.org/doc/latest/cassandra/developing/cql/cql_singlefile.html#batch)

Если время события не новее последней операции по товару или заказу, consumer ставит `STALE` и оставляет остаток прежним. Ошибочная операция, например отгрузка с `quantity=-5`, попадает в `warehouse-events-dlq`. Там сохраняются полное событие, код и причина ошибки, время, партиция и offset. При временной недоступности Kafka или Cassandra consumer заново начинает чтение с сохранённого offset.

## Кластер Cassandra

Узлы `cassandra-1`, `cassandra-2` и `cassandra-3` входят в `dc1`. Keyspace `warehouse` использует `NetworkTopologyStrategy` с RF=3. Чтение и запись с `QUORUM` требуют ответа двух реплик. Чтение может занять больше времени, чем с `ONE`. Зато среди двух реплик, которые ответят, есть хотя бы одна с последней подтверждённой записью. Consumer видит свежий остаток перед следующим изменением.

После приёмки 100 штук из примера выше остановите один узел и отгрузите 50 штук того же товара.

```bash
docker compose exec -T cassandra-1 nodetool status
docker compose stop cassandra-2
curl -fsS http://localhost:8061/health
curl -fsS http://localhost:8060/events -H 'Content-Type: application/json' -d @- <<JSON
{"event_type":"PRODUCT_SHIPPED","product_id":"$SKU","zone_id":"ZONE-A","quantity":50}
JSON
docker compose logs --tail 8 consumer
```

После `outcome=applied` в логе запросы с `ONE` и `QUORUM` возвращают остаток 50. Для `ALL` нужны три узла, поэтому он вернёт ошибку доступности.

```bash
for level in ONE QUORUM ALL; do
  docker compose exec -T cassandra-1 cqlsh -e \
    "CONSISTENCY $level; SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='$SKU' AND zone_id='ZONE-A';"
done

docker compose start --wait cassandra-2
docker compose exec -T cassandra-1 nodetool status
```

## Мониторинг

Prometheus читает `/metrics` у consumer. Там видны отставание по партициям (`consumer_lag`), счётчик по типам применённых событий (`events_processed_total`), гистограмма длительности (`event_processing_duration_seconds`) и ошибки записи (`cassandra_write_errors_total`). `/health` возвращает `200`, когда consumer получил партицию Kafka и может читать Cassandra с `QUORUM`. При сбое подключения возвращает `503`.

В Grafana три графика — отставание, обработанные события в секунду и ошибки записи. Отставание равно разнице между концом партиции и сохранённой позицией чтения. `lag-monitor` измеряет её даже при остановленном consumer. Для проверки выполните `docker compose stop consumer` и отправьте десять операций. Если отставание выше 5 в течение 10 секунд, в Prometheus сработает `WarehouseConsumerLag`. После `docker compose start consumer` очередь должна опустеть.

## Версии Avro

Для `PRODUCT_RECEIVED` в Registry есть две версии subject `warehouse-events-ProductReceived`. Политика `BACKWARD` проверяет, сможет ли новая схема читать старые сообщения. В V2 поле `supplier_id` может быть строкой или `null`, по умолчанию это `null`. Обе версии идут в один топик. WMS отправляет V1 по умолчанию, а V2 через `POST /events?version=2`. Consumer читает ID схемы из сообщения и сохраняет поставщика в Cassandra. У V1 в этой колонке остаётся `null`.

```bash
docker compose exec -T schema-registry curl -fsS \
  http://localhost:8080/apis/ccompat/v7/subjects/warehouse-events-ProductReceived/versions
```

Порядок добавления новой версии

1. Скопируйте последнюю схему с теми же `name` и `namespace`. Добавьте поле со значением по умолчанию.
2. Если поле нужно хранить, добавьте CQL-миграцию с новой колонкой.
3. В `events.py` добавьте регистрацию схемы под тем же subject и определение версии при чтении. В `producer.py` разрешите номер новой версии, а в обработчике добавьте сохранение поля.
4. Пересоберите стенд через `docker compose up -d --build --wait`. Registry проверит совместимость при регистрации. Отправьте события обеих версий и проверьте значения в Cassandra.

## Проверка

```bash
docker compose run --build --rm test
```

Тесты проходят через HTTP, Kafka и Cassandra. Проверяются все складские операции, повтор, три представления остатков, старое событие, DLQ с последующей успешной записью, метрики и одновременная работа обеих версий Avro. Каждый прогон использует свои SKU и UUID.
