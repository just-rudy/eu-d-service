import * as amqp from "amqplib";
import express from "express";
import { pool } from "./db.js";
import { RABBIT_URL, EXCHANGE, HTTP_PORT, REGISTRATION_SECRET } from "./config.js";

const app = express();
app.use(express.json());

// ...existing code...

// Единая обработка ошибок
function sendError(res: any, status: number, error: string, details: unknown = null) {
  return res.status(status).json({ ok: false, error, details });
}

// Проверка x-d-secret
function isAuthorized(req: any): boolean {
  const headerSecret = String(req.header("x-d-secret") || "");
  return headerSecret && headerSecret === REGISTRATION_SECRET;
}

// Имя очереди RabbitMQ для модуля: q-<moduleId>
function moduleQueueName(moduleId: string): string {
  return `q-${moduleId}`;
}

// Привязка топиков (routing keys) к очереди
async function bindTopics(ch: amqp.Channel, queueName: string, topics: string[]) {
  for (const topic of topics) await ch.bindQueue(queueName, EXCHANGE, topic);
}

// Отвязка топиков от очереди
async function unbindTopics(ch: amqp.Channel, queueName: string, topics: string[]) {
  for (const topic of topics) {
    try {
      await ch.unbindQueue(queueName, EXCHANGE, topic);
    } catch {
      // игнорировать ошибки при отсутствии бинда
    }
  }
}

// Экспоненциальный таймаут max 20 минут
function nextRetry(attempts: number): Date {
  const delay = Math.min(1000 * Math.pow(2, attempts), 20 * 60 * 1000);
  return new Date(Date.now() + delay);
}

// Отправка HTTP-запроса к модулю
async function sendHttp(url: string, payload: any, topic?: string, messageId?: string): Promise<number> {
  const response = await fetch(url, {
    method: "POST",
    headers: {
      "content-type": "application/json",
    },
    body: JSON.stringify({
      messageId,
      topic,
      payload,
    }),
  });

  const responseText = await response.text();
  console.log(
    `sendHttp -> ${url} topic=${topic ?? "-"} messageId=${messageId ?? "-"} status=${response.status} body=${responseText || "<empty>"}`
  );

  if (!response.ok) {
    throw new Error(`module responded with status ${response.status}: ${responseText || "<empty>"}`);
  }

  return 200;
}

function sleep(ms: number) {
  return new Promise((r) => setTimeout(r, ms));
}

// --- Изменено: поддержка нескольких worker-каналов ---------------------------
// Теперь массив каналов: каждый воркер — свой канал; для каждой очереди создаём ровно одного consumer’а.
const consumerChannels: amqp.Channel[] = [];
type ConsumerRef = { channelIndex: number; consumerTag: string };
const queueConsumers: Record<string, ConsumerRef> = {};

function getQueueChannelIndex(queueName: string, workerCount: number) {
  let hash = 0;
  for (let i = 0; i < queueName.length; i++) {
    hash = (hash * 31 + queueName.charCodeAt(i)) >>> 0;
  }
  return hash % workerCount;
}

// consumeModuleQueue теперь создаёт consumer'а на одном worker-канале.
// Если каналов нет — функция ничего не делает (http-only режим).
async function consumeModuleQueue(
  queueName: string,
  moduleId: string,
  url: string,
  topics: string[] = []
) {
  if (consumerChannels.length === 0) return; // http-only mode — не создаём потребителей

  const channelIndex = getQueueChannelIndex(queueName, consumerChannels.length);
  const ch = consumerChannels[channelIndex];
  const existing = queueConsumers[queueName];
  if (existing && existing.channelIndex === channelIndex) return;

  await ch.assertQueue(queueName, { durable: true });
  if (topics.length > 0) {
    await bindTopics(ch, queueName, topics);
  }

  const { consumerTag } = await ch.consume(queueName, async (msg) => {
    if (!msg) return;
    await handleIncomingMessage(ch, msg, { moduleId, url, queueName });
  });

  queueConsumers[queueName] = { channelIndex, consumerTag };
  console.log(`consumer started for ${queueName} on worker ${channelIndex}`);
}

// Отмена consumer'а для очереди
async function cancelModuleConsumer(queueName: string) {
  const ref = queueConsumers[queueName];
  if (!ref) return;

  const ch = consumerChannels[ref.channelIndex];
  if (ch) {
    await ch.cancel(ref.consumerTag).catch(() => { });
    console.log(`consumer stopped for ${queueName} on worker ${ref.channelIndex}`);
  }

  delete queueConsumers[queueName];
}

// --- API: register / unregister ---------------------------------------------
// POST /register -- создать очередь q-<moduleId>, привязать топики и сохранить подписки
app.post("/register", async (req, res) => {
  if (!isAuthorized(req)) {
    return sendError(
      res,
      403,
      "invalid registration secret",
      "But now you come to me and say D Service, you must give me messages. And you don't ask in respect or with secret."
    );
  }

  const { moduleId, url, topics } = req.body as {
    moduleId?: string;
    url?: string;
    topics?: string[];
  };

  if (!moduleId || !url || !Array.isArray(topics) || topics.length === 0) {
    return sendError(res, 400, "moduleId, url and non-empty topics[] are required");
  }

  const queueName = moduleQueueName(moduleId);
  let conn: amqp.Connection | null = null;
  let ch: amqp.Channel | null = null;

  try {
    conn = (await amqp.connect(RABBIT_URL)) as any;
    ch = await (conn as any).createChannel();
    await ch.assertExchange(EXCHANGE, "topic", { durable: true });
    await ch.assertQueue(queueName, { durable: true });
    const oldClient = await pool.connect();
    try {
      const oldSubs = await oldClient.query(`SELECT topic FROM subscriptions WHERE module_id = $1`, [moduleId]);
      if (oldSubs.rowCount > 0) {
        const oldTopics = oldSubs.rows.map((r: any) => String(r.topic));
        await unbindTopics(ch, queueName, oldTopics);
      }
    } catch {
      // если не получилось получить старые топики -- продолжаем с текущими
    } finally {
      oldClient.release();
    }
    await bindTopics(ch, queueName, topics);

    // Сохраняем подписки в таблицу subscriptions
    const client = await pool.connect();
    try {
      await client.query("BEGIN");
      for (const topic of topics) {
        await client.query(
          `INSERT INTO subscriptions (module_id, topic, url, queue_name, active, created_at)
           VALUES ($1,$2,$3,$4,true, now())
           ON CONFLICT (module_id, topic) DO UPDATE
           SET url = EXCLUDED.url,
               queue_name = EXCLUDED.queue_name,
               active = true,
               updated_at = now()`,
          [moduleId, topic, url, queueName]
        );
      }
      await client.query("COMMIT");
    } catch (e) {
      await client.query("ROLLBACK");
      throw e;
    } finally {
      client.release();
    }

    // Если мы уже в worker-режиме — прикрепляем потребителей к новым/обновлённым очередям
    if (consumerChannels.length > 0) {
      await consumeModuleQueue(queueName, moduleId, url, topics);
    }

    console.log(`module registered: ${moduleId}, queue=${queueName}, topics=${topics.join(",")}`);
    return res.json({ ok: true, message: "module registered", moduleId, queueName, topics });
  } catch (e: any) {
    return sendError(res, 500, "registration failed", e?.message || String(e));
  } finally {
    if (ch) await ch.close().catch(() => { });
    if (conn) await (conn as any).close().catch(() => { });
  }
});

// POST /unregister -- удалить очередь, подписки и pending_messages модуля
app.post("/unregister", async (req, res) => {
  if (!isAuthorized(req)) {
    return sendError(
      res,
      403,
      "invalid registration secret",
      "But now you come to me and say D Service, you must give me messages. And you don't ask in respect or with secret."
    );
  }


  const { moduleId } = req.body as { moduleId?: string };
  if (!moduleId) return sendError(res, 400, "moduleId is required");

  const client = await pool.connect();
  let conn: amqp.Connection | null = null;
  let ch: amqp.Channel | null = null;

  try {
    // получаем все топики для отвязки
    const subsRes = await client.query(`SELECT topic, queue_name FROM subscriptions WHERE module_id = $1`, [moduleId]);
    if (subsRes.rowCount === 0) {
      await client.release();
      return res.json({ ok: true, message: "module not found or already removed", moduleId });
    }

    const topics = subsRes.rows.map((r: any) => String(r.topic));
    const queueName = String(subsRes.rows[0].queue_name);

    conn = (await amqp.connect(RABBIT_URL)) as any;
    ch = await (conn as any).createChannel();
    await ch.assertExchange(EXCHANGE, "topic", { durable: true });
    await unbindTopics(ch, queueName, topics);
    try {
      await ch.deleteQueue(queueName);
    } catch {
      // игнорируем ошибку удаления очереди
    }
    if (consumerChannels.length > 0) {
      await cancelModuleConsumer(queueName);
    }

    // удаляем подписки и ожидающие сообщения модуля
    try {
      await client.query("BEGIN");
      await client.query(`DELETE FROM subscriptions WHERE module_id = $1`, [moduleId]);
      await client.query(`DELETE FROM pending_messages WHERE module_id = $1`, [moduleId]);
      await client.query("COMMIT");
    } catch (e) {
      await client.query("ROLLBACK");
      throw e;
    }

    return res.json({ ok: true, message: "module unregistered", moduleId, queueName });
  } catch (e: any) {
    await client.query("ROLLBACK").catch(() => { });
    return sendError(res, 500, "unregistration failed", e?.message || String(e));
  } finally {
    client.release();
    if (ch) await ch.close().catch(() => { });
    if (conn) await (conn as any).close().catch(() => { });
  }
});

// --- Основная логика ----------------------------------------------------------

// Обработка входящих сообщений: создаём записи в pending_messages, потом ack
type QueueMetadata = {
  moduleId: string;
  url: string;
  queueName: string;
};

// Изменено: теперь handleIncomingMessage принимает канал, чтобы ack делать на правильном канале
async function handleIncomingMessage(
  ch: amqp.Channel,
  msg: amqp.ConsumeMessage,
  metadata: QueueMetadata
) {
  const data = JSON.parse(msg.content.toString());

  let attempts = 0;

  while (true) {
    try {
      const status = await sendHttp(
        metadata.url,
        data.payload,
        data.topic,
        data.messageId
      );

      if (status === 200) {
        ch.ack(msg);
        console.log(`DELIVERED ${data.messageId} -> ${metadata.moduleId}`);
        return;
      }

      attempts++;
      const delay = Math.min(1000 * Math.pow(2, attempts), 20 * 60 * 1000);

      console.log(
        `RETRY ${data.messageId} -> ${metadata.moduleId} in ${delay} ms`
      );

      await sleep(delay);
    } catch (e) {
      attempts++;
      const delay = Math.min(1000 * Math.pow(2, attempts), 20 * 60 * 1000);

      console.error(
        `delivery error ${data.messageId} -> ${metadata.moduleId}`,
        e
      );

      await sleep(delay);
    }
  }
}

// --- Запуск: разделение режимов ------------------------------------------------

// Простая парсилка аргументов: --mode=worker|http|http-only|all, --workers=N
function getArg(name: string) {
  const match = process.argv.find((a) => a.startsWith(`--${name}=`));
  return match ? match.split("=")[1] : undefined;
}

function normalizeMode(mode: string) {
  const value = mode.toLowerCase();
  if (value === "http" || value === "http-only") return "http";
  if (value === "worker") return "worker";
  return "all";
}

// startWorkers: создаём N каналов (один connection + channel per worker is fine, or multiple connections).
// Для простоты — один connection и N каналов.
async function startWorkers(workerCount = 4) {
  const count = workerCount > 0 ? workerCount : 4;

  const conn = await amqp.connect(RABBIT_URL);
  for (let i = 0; i < count; i++) {
    const ch = await conn.createChannel();
    await ch.assertExchange(EXCHANGE, "topic", { durable: true });
    consumerChannels.push(ch);
  }

  const client = await pool.connect();
  try {
    const rows = await client.query(
      `SELECT DISTINCT queue_name, module_id, url, array_agg(topic ORDER BY topic) as topics
       FROM subscriptions
       WHERE active = true
       GROUP BY queue_name, module_id, url`
    );

    for (const row of rows.rows as any[]) {
      const topics = Array.isArray(row.topics) ? row.topics : [];
      await consumeModuleQueue(row.queue_name, row.module_id, row.url, topics);
    }
  } finally {
    client.release();
  }

  console.log(`D-service workers started (${count} workers)`);
  app.listen(HTTP_PORT, () => console.log(`HTTP API started on ${HTTP_PORT}`));
}

// startHttpOnly: запускаем только HTTP API, не создаём потребителей
async function startHttpOnly() {
  console.log("D-service started in HTTP-only mode (no message processing)");
  app.listen(HTTP_PORT, () => console.log(`HTTP API started on ${HTTP_PORT}`));
}

// Сохраняем прежнее поведение по умолчанию: all = workers + HTTP
async function start() {
  const modeArg = getArg("mode") || process.env.MODE || "all";
  const mode = normalizeMode(modeArg);
  const workers = Number(getArg("workers") || process.env.WORKERS || "4");
  const workerCount = Number.isFinite(workers) && workers > 0 ? workers : 4;

  console.log(`starting d-service mode=${mode} workers=${workerCount}`);

  if (mode === "http") {
    await startHttpOnly();
    return;
  }

  await startWorkers(workerCount);
}

start().catch((e) => {
  console.error("fatal", e);
  process.exit(1);
});