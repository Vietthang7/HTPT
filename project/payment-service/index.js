const express = require('express');
const { Kafka } = require('kafkajs');
const { PrismaClient } = require('@prisma/client');
const chalk = require('chalk');

const cors = require('cors');
const app = express();
app.use(cors());
app.use(express.json());

const prisma = new PrismaClient();

const sseClients = [];
function broadcastLog(msg, color) {
  const data = JSON.stringify({ msg, color });
  sseClients.forEach(client => client.write(`data: ${data}\n\n`));
}

const kafka = new Kafka({
  clientId: 'payment-service',
  brokers: ['localhost:9094']
});

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: 'payment-group' });

async function runConsumer() {
  // Subscribe topic do Debezium Outbox Router tạo ra
  await consumer.subscribe({ topic: 'outbox.event.booking-events', fromBeginning: true });
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const rawValue = message.value ? message.value.toString() : null;
      if (!rawValue) return;

      // Debezium Outbox Event Router:
      // - message.headers.eventType = tên event (Buffer)
      // - message.value = payload JSON trực tiếp
      const eventType = message.headers && message.headers.eventType
        ? message.headers.eventType.toString()
        : null;

      let payload;
      try {
        const parsed = JSON.parse(rawValue);
        if (parsed.bookingId !== undefined) {
          // Case 1: Outbox EventRouter gửi payload trực tiếp {"bookingId":..., "userId":..., "price":...}
          payload = parsed;
        } else if (parsed.after !== undefined) {
          // Case 2: Raw CDC envelope {"before":null, "after":{id, aggregateType, payload, ...}, "op":"c"}
          const inner = parsed.after.payload;
          payload = typeof inner === 'string' ? JSON.parse(inner) : inner;
        } else if (parsed.payload !== undefined) {
          // Case 3: Schema envelope {"schema":{...}, "payload": "..." hoặc {...}}
          const inner = parsed.payload;
          if (typeof inner === 'string') {
            const innerParsed = JSON.parse(inner);
            if (innerParsed.after !== undefined) {
              const p = innerParsed.after.payload;
              payload = typeof p === 'string' ? JSON.parse(p) : p;
            } else {
              payload = innerParsed;
            }
          } else if (inner && inner.after !== undefined) {
            const p = inner.after.payload;
            payload = typeof p === 'string' ? JSON.parse(p) : p;
          } else {
            payload = inner;
          }
        } else {
          console.error(chalk.red('[PAYMENT_SERVICE] ⚠️ Unknown message format:', rawValue.substring(0, 300)));
          return;
        }
      } catch (e) {
        console.error(chalk.red('[PAYMENT_SERVICE] ⚠️ Parse payload error:', e.message));
        return;
      }

      if (!eventType) {
        console.error(chalk.red('[PAYMENT_SERVICE] ⚠️ Không tìm thấy eventType trong header. Headers:', JSON.stringify(message.headers)));
        return;
      }

      const event = { type: eventType, payload };

      console.log(chalk.cyan(`\n--------------------------------------------------`));
      console.log(chalk.cyan(`[PAYMENT_SERVICE] 📥 NHẬN EVENT TỪ KAFKA (via Debezium CDC) <- Topic [outbox.event.booking-events]: ${event.type}`));
      broadcastLog(`[PAYMENT] 📥 Kafka (CDC) ← outbox.event.booking-events: ${event.type}`, 'cyan');
      
      if (event.type === 'BookingCreated') {
        const bookingId = parseInt(event.payload.bookingId);
        const userId    = parseInt(event.payload.userId);
        const price     = parseFloat(event.payload.price);
        console.log(chalk.yellow(`[PAYMENT_SERVICE] ⚙️ Đang xử lý trừ tiền $${price} cho User #${userId}...`));
        broadcastLog(`[PAYMENT] ⚙️ Xử lý thanh toán $${price} cho User #${userId}`, 'orange');

        // Kiểm tra số dư
        const wallet = await prisma.wallet.findUnique({ where: { userId } });
        
        let paymentSuccess = false;
        if (wallet && wallet.balance >= price) {
          // Trừ tiền
          await prisma.wallet.update({
            where: { userId },
            data: { balance: wallet.balance - price }
          });
          paymentSuccess = true;
          console.log(chalk.green(`[PAYMENT_SERVICE] ✅ Trừ tiền thành công! Số dư còn lại: $${wallet.balance - price}`));
          broadcastLog(`[PAYMENT] ✅ Trừ tiền OK! Số dư còn: $${wallet.balance - price}`, 'limegreen');
        } else {
          console.log(chalk.red(`[PAYMENT_SERVICE] ❌ Từ chối: Số dư không đủ (hoặc không tìm thấy ví)!`));
          broadcastLog(`[PAYMENT] ❌ Từ chối: Số dư không đủ!`, 'tomato');
        }

        // Bắn event trả lại
        const responseEvent = {
          type: paymentSuccess ? 'PaymentSuccess' : 'PaymentFailed',
          payload: { bookingId, userId }
        };

        await producer.send({
          topic: 'payment-events',
          messages: [{ value: JSON.stringify(responseEvent) }],
        });
        
        const color = paymentSuccess ? chalk.magenta : chalk.redBright;
        console.log(color(`[PAYMENT_SERVICE] 📤 BẮN KAFKA EVENT -> Topic [payment-events]: "${responseEvent.type}" cho Đơn #${bookingId}`));
        broadcastLog(`[PAYMENT] 📤 Kafka → payment-events: ${responseEvent.type} (Đơn #${bookingId})`, paymentSuccess ? 'violet' : 'tomato');
        console.log(chalk.cyan(`--------------------------------------------------\n`));
      }
    },
  });
}

async function initKafka() {
  await producer.connect();
  console.log(chalk.green('[PAYMENT_SERVICE] ✅ Đã kết nối tới Kafka (Producer)'));

  await consumer.connect();
  console.log(chalk.green('[PAYMENT_SERVICE] ✅ Đã kết nối tới Kafka (Consumer)'));

  consumer.on(consumer.events.CRASH, async ({ payload: { error } }) => {
    console.error(chalk.red(`[PAYMENT_SERVICE] ⚠️ Consumer crash: ${error.message}. Reconnecting in 5s...`));
    setTimeout(async () => {
      try {
        await consumer.connect();
        await runConsumer();
      } catch (err) {
        console.error(chalk.red('[PAYMENT_SERVICE] ❌ Reconnect failed:', err.message));
      }
    }, 5000);
  });

  await runConsumer();
}

initKafka().catch(console.error);

app.get('/events', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders();
  sseClients.push(res);
  req.on('close', () => {
    const i = sseClients.indexOf(res);
    if (i !== -1) sseClients.splice(i, 1);
  });
});

// API nạp tiền vào ví ảo để test
app.post('/wallets', async (req, res) => {
  try {
    const { userId, balance } = req.body;
    const wallet = await prisma.wallet.upsert({
      where: { userId },
      update: { balance: { increment: balance } },
      create: { userId, balance }
    });
    console.log(chalk.blue(`[PAYMENT_SERVICE] 💰 User #${userId} vừa nạp thêm $${balance}. Tổng số dư: $${wallet.balance}`));
    res.json({ message: 'Wallet updated', wallet });
  } catch (error) {
    console.error(error);
    res.status(500).json({ error: error.message });
  }
});

app.get('/wallets/:userId', async (req, res) => {
  const wallet = await prisma.wallet.findUnique({ where: { userId: parseInt(req.params.userId) } });
  res.json(wallet);
});

app.get('/wallets', async (req, res) => {
  const wallets = await prisma.wallet.findMany({
    orderBy: {
      userId: 'asc'
    }
  });
  res.json(wallets);
});

const PORT = 3002;
app.listen(PORT, () => {
  console.log(chalk.blue(`[PAYMENT_SERVICE] 🚀 Server đang chạy tại http://localhost:${PORT}`));
});
