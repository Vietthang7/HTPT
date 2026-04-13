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

// Kafka - chỉ cần Consumer (nhận payment-events)
// Producer đã được thay thế bằng Debezium CDC đọc bảng OutboxEvent
const kafka = new Kafka({
  clientId: 'booking-service',
  brokers: ['localhost:9094']
});

const consumer = kafka.consumer({ groupId: 'booking-group' });

async function initKafka() {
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

    // ✅ OUTBOX PATTERN: Dùng Transaction ghi Booking + OutboxEvent cùng lúc (Atomic)
    // Debezium CDC sẽ tự đọc bảng OutboxEvent và đẩy lên Kafka
    const result = await prisma.$transaction(async (tx) => {
      // 1. Lưu Booking
      const booking = await tx.booking.create({
        data: { userId, roomId, price, status: 'PENDING' }
      });

      // 2. Lưu OutboxEvent (cùng transaction → đảm bảo atomic)
      await tx.outboxEvent.create({
        data: {
          aggregateType: 'Booking',
          aggregateId: String(booking.id),
          eventType: 'BookingCreated',
          payload: JSON.stringify({
            bookingId: booking.id,
            userId: booking.userId,
            price: booking.price
          })
        }
      });

      return booking;
    });

    console.log(chalk.yellow(`[BOOKING_SERVICE] 💾 Transaction OK: Booking #${result.id} + OutboxEvent (PENDING)`));
    broadcastLog(`[BOOKING] 💾 Transaction: Đơn #${result.id} + OutboxEvent → DB (atomic)`, 'orange');

    console.log(chalk.magenta(`[BOOKING_SERVICE] 📡 Debezium CDC sẽ tự đọc OutboxEvent và đẩy lên Kafka...`));
    broadcastLog(`[BOOKING] 📡 Chờ Debezium CDC đọc OutboxEvent → Kafka...`, 'violet');

    res.json({ message: 'Booking created, processing payment via Outbox+CDC...', booking: result });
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
