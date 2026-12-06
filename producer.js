// Producer sends a message to the Kafka topic 'order.placed' when an order is placed.
const { Kafka, logLevel } = require('kafkajs');

const kafka = new Kafka({ brokers: ['localhost:9092'], logLevel: logLevel.ERROR });
const producer = kafka.producer();

async function main() {
  await producer.connect();

  // slip ka content
  const order = { orderId: 113, user: 'Rahul', item: 'Phone Cover' };

  // board (topic) pe slip laga di
  await producer.send({
    topic: 'order.placed',
    messages: [{ value: JSON.stringify(order) }],
  });

  console.log('Slip laga di:', order);
  await producer.disconnect();
}

main();