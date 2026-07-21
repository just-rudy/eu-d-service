# Rabbit-demo

Пример обмена событиями между `producer`, прямым `node-module`-consumer и `d-service` через RabbitMQ и PostgreSQL.

## Структура

- `docker-compose.yml` — запускает RabbitMQ и PostgreSQL
- `db/schema.sql` — схема БД
- `d-service/d-service.ts` — основной сервис
- `d-service/init-subs.js` — инициализация тестовых подписок
- `producer/producer.js` — отправитель событий
- `node-module/consumer.js` — прямой consumer для `student.#`

## Быстрый запуск

Выполняйте команды из корня репозитория (`rabbit-demo`).

```bash
docker-compose up -d
cd d-service && npm install
node init-subs.js
cd ../producer && npm install
cd ../node-module && npm install
cd ../d-service && npm run build && node dist/d-service.js
```

Отдельно в других терминалах запустить consumer и producer:

```bash
cd node-module && node consumer.js
cd producer && node producer.js
```

## Makefile

Основные цели:

```bash
make up
make build
make start
make init-subs
make producer
make test-empty
make test-filled
make test-bad2
make test-all
```

Что они делают:
- `make up` — запускает Docker-контейнеры
- `make build` — собирает `d-service`
- `make start` — безопасно запускает `d-service` (убивает старый процесс на `:3000`)
- `make init-subs` — инициализирует подписки в БД
- `make producer` — запускает `producer.js`
- `make test-*` — запускают сценарии и показывают полезный вывод
- `make test-all` — запускает все сценарии последовательно

## Наблюдение за сообщениями

Чтобы увидеть реальный поток событий:

```bash
tail -f /tmp/rabbit-demo-d-service.log
```

Или открыть RabbitMQ UI:

```text
http://localhost:15672
```

## Очистка

```bash
docker-compose down
docker-compose down -v
killall node
killall -9 node
```

## Как работает модуль

Модуль не подписывается напрямую на exchange. Он регистрируется через HTTP API `d-service`.

### 1. Регистрация модуля

`d-service` отвечает на `POST /register`.

Требуется:
- заголовок `x-d-secret` с секретом, который совпадает с `REGISTRATION_SECRET`
- JSON body:
  - `moduleId`
  - `url` — адрес, куда `d-service` должен отправить HTTP-уведомление
  - `topics` — список routing key, на которые модуль подписывается

Пример:

```bash
curl -X POST http://localhost:3000/register \
  -H 'Content-Type: application/json' \
  -H 'x-d-secret: d-service-secret' \
  -d '{
    "moduleId": "P1",
    "url": "http://localhost:4001/receive",
    "topics": ["student.updated", "student.expelled"]
  }'
```

### 2. Как `d-service` использует эту информацию

После успешной регистрации:
- создаётся RabbitMQ-очередь `q-<moduleId>`
- эта очередь привязывается к exchange `students` по указанным `topics`
- запись о подписке сохраняется в таблицу `subscriptions`

Для `moduleId = P1` очередь будет называться `q-P1`.

### 3. Как модуль хранит состояние

`d-service` читает активные подписки из PostgreSQL и запускает consumer'ы на соответствующих очередях.

То есть:
- `subscriptions` содержит `module_id`, `topic`, `url`, `queue_name`, `active`
- `d-service` на старте выбирает только `active = true`
- каждый модуль получает свою отдельную очередь, а не общий consumer

### 4. Отмена регистрации

Модуль может удалить свою подписку через `POST /unregister`:

```bash
curl -X POST http://localhost:3000/unregister \
  -H 'Content-Type: application/json' \
  -H 'x-d-secret: d-service-secret' \
  -d '{
    "moduleId": "P1"
  }'
```

При этом `d-service`:
- отвязывает все топики от очереди
- удаляет очередь RabbitMQ
- снимает consumer
- удаляет записи из `subscriptions`
