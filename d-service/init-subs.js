const { Pool } = require("pg");
const { PG_URL } = require("./config");

const pool = new Pool({ connectionString: PG_URL });

async function init() {
  const client = await pool.connect();

  try {
    await client.query("BEGIN");

    // --- Правильные подписки ---

    // Модуль P1: подписан только на student.updated
    await client.query(
      `INSERT INTO subscriptions
    (module_id, topic, url, queue_name, active)
   VALUES
    ('P1', 'student.updated',
     'http://localhost:4001/receive',
     'q-P1',
     true)
   ON CONFLICT (module_id, topic) DO NOTHING`
    );

    // Модуль P2: подписан на все события student.*
    await client.query(
      `INSERT INTO subscriptions
    (module_id, topic, url, queue_name, active)
   VALUES
    ('P2', 'student.#',
     'http://localhost:4002/receive',
     'q-P2',
     true)
   ON CONFLICT (module_id, topic) DO NOTHING`
    );

    //   // --- Неправильные подписки для тестов ---

    //   // Неправильный topic: producer никогда не отправляет student.deleted
    //   await client.query(
    //     `INSERT INTO subscriptions
    //   (module_id, topic, url, queue_name, active)
    //  VALUES
    //   ('BAD1', 'student.deleted',
    //    'http://localhost:4999/receive',
    //    'q-BAD1',
    //    true)
    //  ON CONFLICT (module_id, topic) DO NOTHING`
    //   );

    //   // Неправильный URL: сервис на localhost:9999 не существует
    //   await client.query(
    //     `INSERT INTO subscriptions
    //   (module_id, topic, url, queue_name, active)
    //  VALUES
    //   ('BAD2', 'student.updated',
    //    'http://localhost:9999/receive',
    //    'q-BAD2',
    //    true)
    //  ON CONFLICT (module_id, topic) DO NOTHING`
    //   );

    //   // Неактивная подписка: очередь не должна потребляться
    //   await client.query(
    //     `INSERT INTO subscriptions
    //   (module_id, topic, url, queue_name, active)
    //  VALUES
    //   ('BAD3', 'student.expelled',
    //    'http://localhost:4003/receive',
    //    'q-BAD3',
    //    false)
    //  ON CONFLICT (module_id, topic) DO NOTHING`
    //   );

    await client.query("COMMIT");

    console.log("subscriptions initialized");
  } catch (err) {
    await client.query("ROLLBACK");
    console.error("init failed", err);
    process.exit(1);
  } finally {
    client.release();
    await pool.end();
  }
}

init();