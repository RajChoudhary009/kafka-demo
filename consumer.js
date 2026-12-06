// Consumer ka kaam hai chef ke board pe nayi slip aate hi usko uthana aur email bhejna
const { Kafka, logLevel } = require('kafkajs');

const kafka = new Kafka({ brokers: ['localhost:9092'], logLevel: logLevel.ERROR });
const consumer = kafka.consumer({ groupId: 'email-simple' }); 

async function main() {
  await consumer.connect();
  await consumer.subscribe({ topic: 'order.placed', fromBeginning: true });

  // when a new order is placed, this function will be called for each message
  await consumer.run({
    eachMessage: async ({ message }) => {
      const order = JSON.parse(message.value.toString());
      console.log(`Email bhej raha hu ${order.user} ko: "${order.item}" ka order #${order.orderId} place ho gaya`);
    },
  });

  console.log('Chef slip ka intezaar kar raha hai...');
}

main();