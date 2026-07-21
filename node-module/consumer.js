const amqp = require("amqplib");
const { RABBIT_URL, EXCHANGE } = require("./config");

async function run() {
  const conn = await amqp.connect(RABBIT_URL);
  const ch = await conn.createChannel();

  await ch.assertExchange(EXCHANGE, "topic", { durable: true });
  const q = "node-module-consumer";
  await ch.assertQueue(q, { durable: true });
  await ch.bindQueue(q, EXCHANGE, "student.#");

  console.log("Node module consumer started");

  ch.consume(q, (msg) => {
    if (!msg) return;
    const data = JSON.parse(msg.content.toString());
    console.log("Node module received:", data.topic, data.messageId, data.payload);
    ch.ack(msg);
  });
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});
