const amqp = require("amqplib");
const { v4: uuidv4 } = require("uuid");
const { RABBIT_URL, EXCHANGE } = require("./config");

async function run() {
  const conn = await amqp.connect(RABBIT_URL);
  const ch = await conn.createChannel();

  await ch.assertExchange(EXCHANGE, "topic", { durable: true });

  const events = [
    { type: "student.updated", id: 1 },
    { type: "student.expelled", id: 2 },
    { type: "student.academic_leave", id: 3 },
  ];

  for (const e of events) {
    const msg = {
      messageId: uuidv4(),
      topic: e.type,
      payload: e,
    };

    ch.publish(EXCHANGE, e.type, Buffer.from(JSON.stringify(msg)));
    console.log("sent", msg);
  }

  setTimeout(() => conn.close(), 500);
}

run();