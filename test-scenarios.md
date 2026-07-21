# Тестовые сценарии для D-service

## Подготовка

Перед запуском тестов убедись, что:

* RabbitMQ запущен
* PostgreSQL запущен
* Таблица subscriptions создана
* D-service собран: npm run build
* Producer готов к запуску

---

## Сценарий 1. Запуск D-service с пустой БД подписок

### Подготовка

Очистить таблицу subscriptions:

```sql
DELETE FROM subscriptions;
```

### Запуск

```bash
node dist/d-service.js
```

### Ожидаемый результат

В логах:

```text
D-service started
HTTP API started on 3000
```

Не должно быть строк:

```text
consumer started for q-...
```

### Проверка

Запустить producer:

```bash
node producer.js
```

Сообщения не будут обработаны, так как нет очередей и binding.

---

## Сценарий 2. Запуск D-service с заполненной БД подписок

### Подготовка

Заполнить тестовые подписки:

```bash
node init-subs.js
```

### Запуск

```bash
node dist/d-service.js
```

### Ожидаемый результат

В логах должны появиться:

```text
consumer started for q-P1
consumer started for q-P2
consumer started for q-BAD1
consumer started for q-BAD2
```

BAD3 не должен запускаться, так как active = false.

### Проверка

Запустить producer:

```bash
node producer.js
```

Ожидается:

* P1 получит только student.updated
* P2 получит все события student.*
* BAD1 ничего не получит
* BAD2 уйдёт в retry
* BAD3 не будет обрабатываться

---

## Сценарий 3. Падение D-service во время обработки сообщения

### Подготовка

Убедиться, что BAD2 имеет URL:

```text
http://localhost:9999/receive
```

и sendHttp использует реальный fetch.

### Запуск

1. Запустить D-service
2. Запустить producer
3. Дождаться логов:

```text
sendHttp error -> http://localhost:9999/receive
RETRY ...
```

4. Во время RETRY нажать Ctrl+C.

### Ожидаемый результат

В RabbitMQ Management:

* Сообщение должно вернуться из Unacked в Ready.
* После повторного запуска D-service сообщение снова будет обработано.

---

## Сценарий 4. Падение между обработками

### Подготовка

Запустить D-service и producer.

### Действия

1. Дождаться успешной доставки первого сообщения:

```text
DELIVERED ...
```

2. Сразу после ACK завершить процесс D-service:

```bash
Ctrl+C
```

### Ожидаемый результат

* Последнее ACK-нутое сообщение не будет повторно обработано.
* Следующие сообщения останутся в очереди Ready.
* После перезапуска D-service они продолжат обрабатываться.

---

## Сценарий 5. Постоянная ошибка доставки

### Подготовка

Использовать BAD2 с несуществующим URL.

### Запуск

```bash
node dist/d-service.js
node producer.js
```

### Ожидаемый результат

В логах:

```text
sendHttp error -> http://localhost:9999/receive
RETRY ... in 2000 ms
RETRY ... in 4000 ms
RETRY ... in 8000 ms
```

Сообщение не должно ACK-аться и должно оставаться в очереди.

---

## Сценарий 6. Регистрация нового модуля во время работы

### Подготовка

Запустить D-service.

### Действия

Выполнить:

```bash
curl -X POST http://localhost:3000/register \
  -H "Content-Type: application/json" \
  -H "x-d-secret: TMP_SECRET" \
  -d '{
    "moduleId": "P3",
    "url": "http://localhost:4003/receive",
    "secret": "TMP_SECRET",
    "topics": ["student.updated"]
  }'
```

### Ожидаемый результат

В логах:

```text
consumer started for q-P3
```

Перезапуск D-service не требуется.

---

## Сценарий 7. Удаление модуля

### Подготовка

Убедиться, что очередь q-P1 содержит сообщения.

### Действия

```bash
curl -X POST http://localhost:3000/unregister \
  -H "Content-Type: application/json" \
  -H "x-d-secret: TMP_SECRET" \
  -d '{"moduleId":"P1"}'
```

### Ожидаемый результат

* Очередь q-P1 удаляется.
* Все сообщения в q-P1 удаляются вместе с очередью.
* Подписки P1 удаляются из БД.

---

## Сценарий 8. Проверка ACK

### Подготовка

Добавить в handleIncomingMessage лог перед ACK:

```ts
console.log("ACK", data.messageId, metadata.moduleId);
```

### Проверка

В RabbitMQ Management:

* До обработки: Ready = N, Unacked = 0
* Во время HTTP: Ready = N-1, Unacked = 1
* После HTTP 200: Ready = N-1, Unacked = 0
* После падения до ACK: Ready = N, Unacked = 0

Это подтверждает, что сообщение не теряется до ACK.
