# Rabbit-demo

Пример обмена событиями между `producer`, прямым `node-module`-consumer и `d-service` через RabbitMQ и PostgreSQL.

## Структура

- `docker-compose.yml` — запускает RabbitMQ и PostgreSQL
- `db/schema.sql` — схема БД
- `d-service/d-service.ts` — основной сервис
- `d-service/init-subs.js` — инициализация тестовых подписок
- `producer/producer.js` — отправитель событий
- `node-module/consumer.js` — прямой consumer для `student.#`


## Ручной запуск по шагам

Перед первым поднять сервиc и инициализировать подписки:

```bash
docker-compose up -d
cd d-service && npm install && node init-subs.js
```

В разных терминалах выполнить:

#### d-service

```bash
cd d-service
npm install
```

- HTTP-only mode (регистрация/разрегистрация, но без обработки сообщений):

```bash
npm run start:ts -- --mode=http
```

- Worker режим (HTTP API + обработка сообщений, по умолчанию 4 воркера):

```bash
npm run start:ts -- --mode=worker --workers=4
```

> В этом режиме `d-service` запускается в foreground, и в терминале вы увидите:
> - `consumer started for ...`
> - `DELIVERED ...` или `delivery error ...`
> Если вы зарегистрировали модуль с URL `http://localhost:4001/receive`, то на этом адресе должен слушать HTTP-сервер.

- Если нужен старый вариант через собранный JS:

```bash
npm run build
node dist/d-service.js
```

- Альтернативно можно указать режим через env:

```bash
MODE=worker WORKERS=6 npm run start:ts
```

- Также доступны готовые npm-скрипты:

```bash
npm run start:http
npm run start:worker
```

#### producer
`cd producer && npm install && node producer.js`

#### node-module
`cd node-module && npm install && node consumer.js`

#### Проверка сообщений
Логи D-service: смотрите вывод терминала с make start
RabbitMQ UI: http://localhost:15672

#### Очистка
docker-compose down -v
killall node || true


## Запуск через `make`

Из корня репозитория (`rabbit-demo`):

```bash
make up
make build
make init-subs
make start
```

Для http и worker режимов:

```bash
make start-http
make start-worker WORKERS=4
```

`make start-http` и `make start-worker` теперь запускают `d-service` в foreground, поэтому логи видно сразу в терминале.

После этого:

```bash
make producer
```

Или, если нужен прямой consumer:

```bash
cd node-module && node consumer.js
```

## Наблюдение за сообщениями

Поток сообщений 
```bash
tail -f /tmp/rabbit-demo-d-service.log
```

Или RabbitMQ UI:

```text
http://localhost:15672
```

## Очистка

```bash
docker-compose down -v # или make down-v
killall node
```

## Работа сервиса, модулей и подписок

Модуль не подписывается напрямую на exchange. Вместо этого он регистрируется (подписывается) через HTTP API `d-service`.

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

