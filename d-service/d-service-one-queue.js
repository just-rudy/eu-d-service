const amqp = require("amqplib");
const { Pool } = require("pg");

const { RABBIT_URL, EXCHANGE, PG_URL } = require("./config");

const pool = new Pool({ connectionString: PG_URL });

async function fakeHttp(url, message) {
  console.log(`fakeHttp -> ${url}`, message.topic, message.id);
  return Math.random() > 0.3 ? 200 : 500;
}

function nextRetry(attempts) {
  const delay = Math.min(1000 * Math.pow(2, attempts), 60000);
  return new Date(Date.now() + delay);
  
}

function matchTopic(pattern, topic) {
  if (pattern === topic) return true;
  const regexp = pattern
    .split(".")
    .map((part) => {
      if (part === "#") return ".*";
      if (part === "*") return "[^.]+";
      return part.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    })
    .join("\\.");

  return new RegExp(`^${regexp}$`).test(topic);
}

(async () => {
  const conn = await amqp.connect(RABBIT_URL);
  const ch = await conn.createChannel();

  const q = "d";

  await ch.assertExchange(EXCHANGE, "topic", { durable: true });
  await ch.assertQueue(q, { durable: true });
  await ch.bindQueue(q, EXCHANGE, "#");

  console.log("D-service started");

  ch.consume(q, async (msg) => {
    if (!msg) return;

    const data = JSON.parse(msg.content.toString());
    const client = await pool.connect();

    try {
      await client.query("BEGIN");

      const { messageId, topic, payload } = data;

      await client.query(
        `INSERT INTO messages (id, topic, payload)
         VALUES ($1, $2, $3)
         ON CONFLICT DO NOTHING`,
        [messageId, topic, payload]
      );

      const subsRes = await client.query(
        `SELECT m.id, m.url, s.topic
         FROM php_modules m
         JOIN subscriptions s ON s.module_id = m.id
         WHERE m.active = true`
      );

      const matched = subsRes.rows.filter((sub) => matchTopic(sub.topic, topic));

      for (const sub of matched) {
        await client.query(
          `INSERT INTO deliveries (message_id, module_id)
           VALUES ($1, $2)
           ON CONFLICT DO NOTHING`,
          [messageId, sub.id]
        );
      }

      await client.query("COMMIT");
      ch.ack(msg);

      if (matched.length > 0) {
        console.log(`enqueued ${matched.length} delivery(s) for ${topic}`);
      } else {
        console.log(`no php subscribers for ${topic}`);
      }
    } catch (e) {
      await client.query("ROLLBACK");
      console.error("consume error", e);
    } finally {
      client.release();
    }
  });

  setInterval(async () => {
    const client = await pool.connect();

    try {
      const jobs = await client.query(
        `SELECT d.*, m.url
         FROM deliveries d
         JOIN php_modules m ON m.id = d.module_id
         WHERE d.status IN ('pending', 'failed')
           AND d.next_retry <= now()
         LIMIT 50`
      );

      for (const job of jobs.rows) {
        const msgRes = await client.query(`SELECT * FROM messages WHERE id = $1`, [job.message_id]);
        const message = msgRes.rows[0];

        try {
          const status = await fakeHttp(job.url, message);

          if (status === 200) {
            await client.query(
              `UPDATE deliveries
               SET status='sent', updated_at=now()
               WHERE id = $1`,
              [job.id]
            );
            console.log("DELIVERED", job.message_id, job.module_id, job.url);
          } else {
            const attempts = job.attempts + 1;
            await client.query(
              `UPDATE deliveries
               SET status='failed', attempts=$1, last_error='http != 200', next_retry=$2, updated_at=now()
               WHERE id=$3`,
              [attempts, nextRetry(attempts), job.id]
            );
            console.log("RETRY", job.message_id, job.module_id, job.url);
          }
        } catch (err) {
          const attempts = job.attempts + 1;
          await client.query(
            `UPDATE deliveries
             SET status='failed', attempts=$1, last_error=$2, next_retry=$3, updated_at=now()
             WHERE id=$4`,
            [attempts, String(err.message), nextRetry(attempts), job.id]
          );
          console.error("delivery error", job.message_id, job.module_id, err.message);
        }
      }
    } catch (e) {
      console.error("retry loop error", e);
    } finally {
      client.release();
    }
  }, 2000);
})();