# Примеры curl для проверки состояния d-service/Postgres

- Все сообщения (последние 100):

```bash
curl -s http://localhost:3000/messages
```

- Очередь доставок:

```bash
curl -s http://localhost:3000/deliveries
```

- Список php-модулей:

```bash
curl -s http://localhost:3000/php-modules
```

- Список подписок:

```bash
curl -s http://localhost:3000/subscriptions
```

