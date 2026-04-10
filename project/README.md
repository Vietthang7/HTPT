# Kịch bản Demo Hệ Thống Phân Tán (Saga Pattern & Kafka)

Dự án này sử dụng Kafka để giao tiếp bất đồng bộ giữa `booking-service` và `payment-service`, đảm bảo Eventual Consistency (Nhất quán cuối) và Fault Tolerance (Bền vững trước lỗi).

## Mở hệ thống
1. Đảm bảo Docker Desktop đang chạy.
2. Mở terminal tại thư mục `project`, chạy lệnh: `docker-compose up -d` (Nếu chưa chạy).
3. Chạy file `run.bat` (click đúp hoặc gõ `.\run.bat` trong terminal) để mở 2 cửa sổ Terminal tương ứng với 2 Services.
4. Mở trình duyệt truy cập: **http://localhost:8080** (Kafka UI) để sẵn sàng show cho giảng viên xem các Topic và Message.

## Kịch Bản 1: Happy Path (Giao dịch thành công)
Giả định: Khách hàng (User ID: 1) nạp tiền vào ví và đặt phòng thành công.

**Bước 1: Nạp tiền vào ví ảo**
- Mở Postman hoặc Terminal mới, chạy lệnh nạp 1000$ vào tài khoản User 1:
```bash
curl -X POST http://localhost:3002/wallets -H "Content-Type: application/json" -d "{\"userId\": 1, \"balance\": 1000}"
```
- Bạn sẽ thấy log trong terminal PAYMENT SERVICE báo nạp tiền thành công.

**Bước 2: Tạo đơn đặt phòng**
- Chạy lệnh đặt phòng (giá 200$):
```bash
curl -X POST http://localhost:3001/bookings -H "Content-Type: application/json" -d "{\"userId\": 1, \"roomId\": \"ROOM-101\", \"price\": 200}"
```
- **Quan sát:** 
  1. Terminal BOOKING SERVICE in ra việc lưu đơn hàng PENDING và bắn event `BookingCreated`.
  2. Terminal PAYMENT SERVICE in ra việc nhận event, trừ tiền, và bắn lại event `PaymentSuccess`.
  3. Terminal BOOKING SERVICE in ra việc nhận `PaymentSuccess` và chuyển trạng thái đơn hàng thành CONFIRMED.
  4. Mở Kafka UI (http://localhost:8080), vào phần Topics, bạn sẽ thấy 2 topic `booking-events` và `payment-events` chứa nội dung tin nhắn dạng JSON cực xịn.

---

## Kịch Bản 2: Rollback (Không đủ tiền thanh toán)
Giả định: User 2 không có tiền nhưng cố tình đặt phòng.

**Bước 1:** Không nạp tiền cho User 2, lập tức đặt phòng (giá 500$):
```bash
curl -X POST http://localhost:3001/bookings -H "Content-Type: application/json" -d "{\"userId\": 2, \"roomId\": \"ROOM-999\", \"price\": 500}"
```
- **Quan sát:** 
  1. BOOKING SERVICE lưu đơn PENDING và bắn Kafka.
  2. PAYMENT SERVICE nhận event, kiểm tra thấy User 2 không có ví (hoặc số dư 0). Bắn event `PaymentFailed`.
  3. BOOKING SERVICE nhận `PaymentFailed`, tự động Rollback (hủy đơn) chuyển thành CANCELLED.

---

## Kịch Bản 3: Fault Tolerance (Service bị sập)
Giả định: PAYMENT SERVICE đột ngột bị chết (crash) khi đang chạy.

**Bước 1:** Đóng cửa sổ Terminal của **PAYMENT SERVICE** (Tắt nó đi).

**Bước 2:** Đặt phòng cho User 1 (đang còn dư 800$ lúc nãy):
```bash
curl -X POST http://localhost:3001/bookings -H "Content-Type: application/json" -d "{\"userId\": 1, \"roomId\": \"ROOM-102\", \"price\": 200}"
```
- **Quan sát:** BOOKING SERVICE vẫn tạo đơn PENDING và bắn event lên Kafka bình thường. Nhờ Kafka, event không bị mất mà được lưu trữ (Bền vững bản sao). Tuy nhiên đơn hàng vẫn kẹt ở PENDING vì Payment Service đã chết.

**Bước 3:** Khởi động lại Payment Service (Mở cmd tại thư mục payment-service và gõ `npx nodemon index.js` hoặc bấm chạy lại `run.bat`).
- **Quan sát thần kỳ:** Ngay khi PAYMENT SERVICE sống lại, nó sẽ tự động CHẠP tới Kafka để đọc lại tin nhắn cũ chưa được xử lý, lập tức tiến hành trừ 200$, và bắn event `PaymentSuccess`. Hệ thống tự động đồng bộ lại hoàn toàn (Eventual Consistency)! 

*(Đây là tính năng ăn tiền tuyệt đối đối với môn Hệ thống phân tán!)*