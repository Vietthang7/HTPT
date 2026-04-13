const express = require('express');
const { Kafka } = require('kafkajs');
const { PrismaClient } = require('@prisma/client');
const chalk = require('chalk');

const cors = require('cors');
const path = require('path');
const app = express();
app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

const sseClients = [];
function broadcastLog(msg, color) {
  const data = JSON.stringify({ msg, color });
  sseClients.forEach(client => client.write(`data: ${data}\n\n`));
}

const prisma = new PrismaClient();

const kafka = new Kafka({
  clientId: 'booking-service',
  brokers: ['localhost:9094']
});

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: 'booking-group' });

async function initKafka() {
  await producer.connect();
  console.log(chalk.green('[BOOKING_SERVICE] ✅ Đã kết nối tới Kafka (Producer)'));

  await consumer.connect();
  console.log(chalk.green('[BOOKING_SERVICE] ✅ Đã kết nối tới Kafka (Consumer)'));
  
  await consumer.subscribe({ topic: 'payment-events', fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const event = JSON.parse(message.value.toString());
      console.log(chalk.cyan(`\n[BOOKING_SERVICE] 📥 NHẬN EVENT TỪ KAFKA <- Topic [payment-events]: ${event.type}`));
      broadcastLog(`[BOOKING] 📥 Kafka ← payment-events: ${event.type}`, 'cyan');

      if (event.type === 'PaymentSuccess') {
        await prisma.booking.update({
          where: { id: event.payload.bookingId },
          data: { status: 'CONFIRMED' }
        });
        console.log(chalk.green(`[BOOKING_SERVICE] 🎉 ĐỒNG BỘ THÀNH CÔNG! Đã cập nhật Booking #${event.payload.bookingId} thành CONFIRMED`));
        broadcastLog(`[BOOKING] 🎉 Đơn #${event.payload.bookingId} → CONFIRMED`, 'limegreen');
      } else if (event.type === 'PaymentFailed') {
        await prisma.booking.update({
          where: { id: event.payload.bookingId },
          data: { status: 'CANCELLED' }
        });
        console.log(chalk.red(`[BOOKING_SERVICE] ❌ ĐỒNG BỘ THẤT BẠI! Đã cập nhật Booking #${event.payload.bookingId} thành CANCELLED do không đủ tiền`));
        broadcastLog(`[BOOKING] ❌ Đơn #${event.payload.bookingId} → CANCELLED (không đủ tiền)`, 'tomato');
      }
    },
  });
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

app.post('/bookings', async (req, res) => {
  try {
    const { userId, roomId, price } = req.body;
    
    console.log(chalk.blue(`\n[BOOKING_SERVICE] 🔵 Nhận API tạo đơn phòng từ khách hàng (User: ${userId}, Room: ${roomId}, Price: $${price})...`));
    broadcastLog(`[BOOKING] 🔵 Tạo Booking: User #${userId}, Phòng: ${roomId}, Giá: $${price}`, 'deepskyblue');

    // 1. Lưu DB trạng thái PENDING
    const booking = await prisma.booking.create({
      data: { userId, roomId, price, status: 'PENDING' }
    });
    console.log(chalk.yellow(`[BOOKING_SERVICE] 💾 Lưu Database: Đơn hàng #${booking.id} (Trạng thái: PENDING)`));
    broadcastLog(`[BOOKING] 💾 DB: Đơn #${booking.id} → PENDING`, 'orange');

    // 2. Bắn Kafka event
    const event = {
      type: 'BookingCreated',
      payload: {
        bookingId: booking.id,
        userId: booking.userId,
        price: booking.price
      }
    };

    await producer.send({
      topic: 'booking-events',
      messages: [{ value: JSON.stringify(event) }],
    });
    console.log(chalk.magenta(`[BOOKING_SERVICE] 📤 BẮN KAFKA EVENT -> Topic [booking-events]: "BookingCreated" cho Đơn #${booking.id}`));
    broadcastLog(`[BOOKING] 📤 Kafka → booking-events: BookingCreated (Đơn #${booking.id})`, 'violet');

    res.json({ message: 'Booking created, processing payment...', booking });
  } catch (error) {
    console.error(error);
    res.status(500).json({ error: error.message });
  }
});

app.get('/bookings/:id', async (req, res) => {
  const booking = await prisma.booking.findUnique({ where: { id: parseInt(req.params.id) } });
  res.json(booking);
});

app.get('/bookings', async (req, res) => {
  const bookings = await prisma.booking.findMany({
    orderBy: {
      id: 'desc'
    }
  });
  res.json(bookings);
});

const PORT = 3001;
app.listen(PORT, () => {
  console.log(chalk.blue(`[BOOKING_SERVICE] 🚀 Server đang chạy tại http://localhost:${PORT}`));
});
