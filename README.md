# 🐰 RabbitMQ Exchange Demo — Hướng Dẫn Chi Tiết

## Tổng Quan

Ứng dụng demo đầy đủ **4 loại Exchange** trong RabbitMQ sử dụng Spring Boot 4.0 + Spring AMQP.

---

## 🚀 Cách Chạy

### Bước 1: Khởi động RabbitMQ (Docker)
```bash
docker-compose up -d
```

> [!TIP]
> Truy cập RabbitMQ Management UI tại **http://localhost:15672** (user: `guest`, pass: `guest`) để xem Exchange, Queue, Binding trực quan.

### Bước 2: Chạy ứng dụng Spring Boot
```bash
./mvnw spring-boot:run
```

### Bước 3: Mở Dashboard
Truy cập **http://localhost:8080** để sử dụng giao diện web test.

---

## 📐 Kiến Trúc 4 Loại Exchange

```mermaid
graph TB
    subgraph "1. DIRECT Exchange"
        P1["Producer"] -->|routing_key=order| DE["Direct Exchange"]
        P1 -->|routing_key=payment| DE
        DE -->|exact match: order| Q1["📦 Queue Order"]
        DE -->|exact match: payment| Q2["💳 Queue Payment"]
    end

    subgraph "2. FANOUT Exchange"
        P2["Producer"] --> FE["Fanout Exchange"]
        FE -->|broadcast| Q3["📧 Queue Email"]
        FE -->|broadcast| Q4["📱 Queue SMS"]
        FE -->|broadcast| Q5["🔔 Queue Push"]
    end

    subgraph "3. TOPIC Exchange"
        P3["Producer"] -->|log.error.order| TE["Topic Exchange"]
        TE -->|"log.#"| Q6["📋 All Logs"]
        TE -->|"log.error.*"| Q7["🔴 Error Logs"]
        TE -->|"log.*.order"| Q8["📦 Order Logs"]
    end

    subgraph "4. HEADERS Exchange"
        P4["Producer"] -->|"headers: type,format"| HE["Headers Exchange"]
        HE -->|"whereAll: type AND format"| Q9["📄 Report PDF"]
        HE -->|"whereAny: type OR format"| Q10["📊 Report Any"]
    end
```

---

## 📖 Chi Tiết Từng Exchange Type

### 1. 🎯 Direct Exchange — Exact Routing Key Match

| Thành phần | Giá trị |
|-----------|---------|
| Exchange | `demo.direct.exchange` |
| Queue Order | `demo.direct.queue.order` |
| Queue Payment | `demo.direct.queue.payment` |
| Routing Key | `order`, `payment` |

**Cách hoạt động:** Message được route tới queue có routing key **khớp chính xác**.

**Use case thực tế:**
- Xử lý đơn hàng vs thanh toán
- Routing command tới service cụ thể
- Task queue với worker chuyên biệt

**API Test:**
```bash
# Gửi tới queue order
curl -X POST "http://localhost:8080/api/rabbitmq/direct/order?message=Đơn hàng 12345"

# Gửi tới queue payment
curl -X POST "http://localhost:8080/api/rabbitmq/direct/payment?message=Thanh toán 100k"
```

> Source: [DirectExchangeProducer.java](file:///d:/DEV/source-code/Study/demo-rabbitMQ/src/main/java/me/khanhtq/demorabbitmq/producer/DirectExchangeProducer.java) | [DirectExchangeConsumer.java](file:///d:/DEV/source-code/Study/demo-rabbitMQ/src/main/java/me/khanhtq/demorabbitmq/consumer/DirectExchangeConsumer.java)

---

### 2. 📡 Fanout Exchange — Broadcast to All

| Thành phần | Giá trị |
|-----------|---------|
| Exchange | `demo.fanout.exchange` |
| Queue Email | `demo.fanout.queue.email` |
| Queue SMS | `demo.fanout.queue.sms` |
| Queue Push | `demo.fanout.queue.push` |

**Cách hoạt động:** Message được **broadcast** tới **tất cả** queue đã bind. Routing key bị **bỏ qua hoàn toàn**.

**Use case thực tế:**
- Gửi notification qua nhiều kênh đồng thời
- Event broadcasting (pub-sub pattern)
- Cache invalidation across services
- Real-time updates tới multiple subscribers

**API Test:**
```bash
curl -X POST "http://localhost:8080/api/rabbitmq/fanout?message=Hệ thống bảo trì lúc 2AM"
# → 3 consumer (email, SMS, push) đều nhận cùng message
```

> Source: [FanoutExchangeProducer.java](file:///d:/DEV/source-code/Study/demo-rabbitMQ/src/main/java/me/khanhtq/demorabbitmq/producer/FanoutExchangeProducer.java) | [FanoutExchangeConsumer.java](file:///d:/DEV/source-code/Study/demo-rabbitMQ/src/main/java/me/khanhtq/demorabbitmq/consumer/FanoutExchangeConsumer.java)

---

### 3. 🔀 Topic Exchange — Pattern Matching

| Thành phần | Giá trị |
|-----------|---------|
| Exchange | `demo.topic.exchange` |
| Queue All Logs | `demo.topic.queue.all-logs` (pattern: `log.#`) |
| Queue Error Logs | `demo.topic.queue.error-logs` (pattern: `log.error.*`) |
| Queue Order Logs | `demo.topic.queue.order-logs` (pattern: `log.*.order`) |

**Wildcard Rules:**
- `*` (star) = khớp đúng **1 từ**
- `#` (hash) = khớp **0 hoặc nhiều từ**

**Matching Matrix:**

| Routing Key | `log.#` | `log.error.*` | `log.*.order` |
|------------|---------|---------------|---------------|
| `log.error.order` | ✅ | ✅ | ✅ |
| `log.error.payment` | ✅ | ✅ | ❌ |
| `log.info.order` | ✅ | ❌ | ✅ |
| `log.info.payment` | ✅ | ❌ | ❌ |
| `log.warn.user` | ✅ | ❌ | ❌ |

**API Test:**
```bash
# error + order → tất cả 3 queue nhận
curl -X POST "http://localhost:8080/api/rabbitmq/topic?severity=error&module=order&message=NPE"

# info + payment → chỉ all-logs nhận
curl -X POST "http://localhost:8080/api/rabbitmq/topic?severity=info&module=payment&message=OK"
```

> Source: [TopicExchangeProducer.java](file:///d:/DEV/source-code/Study/demo-rabbitMQ/src/main/java/me/khanhtq/demorabbitmq/producer/TopicExchangeProducer.java) | [TopicExchangeConsumer.java](file:///d:/DEV/source-code/Study/demo-rabbitMQ/src/main/java/me/khanhtq/demorabbitmq/consumer/TopicExchangeConsumer.java)

---

### 4. 📋 Headers Exchange — Header-based Routing

| Thành phần | Giá trị |
|-----------|---------|
| Exchange | `demo.headers.exchange` |
| Queue Report PDF | `demo.headers.queue.report-pdf` (whereAll: type AND format) |
| Queue Report Any | `demo.headers.queue.report-any` (whereAny: type OR format) |

**Match Types:**
- `whereAll` (x-match=all): **TẤT CẢ** headers phải tồn tại
- `whereAny` (x-match=any): **BẤT KỲ** header nào tồn tại

**Matching Matrix:**

| Message Headers | whereAll (PDF) | whereAny (Any) |
|----------------|----------------|----------------|
| `{type:report, format:pdf}` | ✅ | ✅ |
| `{type:report, format:excel}` | ✅ | ✅ |
| `{type:report}` | ❌ (thiếu format) | ✅ |
| `{format:csv}` | ❌ (thiếu type) | ✅ |
| `{other:value}` | ❌ | ❌ |

**API Test:**
```bash
# type=report + format=pdf → cả 2 queue nhận
curl -X POST "http://localhost:8080/api/rabbitmq/headers?message=Báo cáo Q1" \
  -H "Content-Type: application/json" \
  -d '{"type":"report","format":"pdf"}'

# chỉ có type → chỉ queue "any" nhận
curl -X POST "http://localhost:8080/api/rabbitmq/headers?message=Hóa đơn" \
  -H "Content-Type: application/json" \
  -d '{"type":"invoice"}'
```

> Source: [HeadersExchangeProducer.java](file:///d:/DEV/source-code/Study/demo-rabbitMQ/src/main/java/me/khanhtq/demorabbitmq/producer/HeadersExchangeProducer.java) | [HeadersExchangeConsumer.java](file:///d:/DEV/source-code/Study/demo-rabbitMQ/src/main/java/me/khanhtq/demorabbitmq/consumer/HeadersExchangeConsumer.java)

---

## ⚠️ Error Handling Scenarios

### 5. 🔄 Retry → Dead Letter Queue (DLQ)

Consumer cố tình throw exception → retry 3 lần (đếm qua `x-death` header) → reject → DLQ.

```bash
curl -X POST "http://localhost:8080/api/rabbitmq/error/retry?message=Test lỗi"
# Xem console: 3 lần ❌ Failed → 💀 Max retries → ☠️ Dead Letter Received
```

### 6. ⏱️ TTL Expiration

Message gửi vào queue TTL=10s, không có consumer → 10 giây sau → DLQ.

```bash
curl -X POST "http://localhost:8080/api/rabbitmq/error/ttl?message=Sẽ hết hạn"
# Đợi 10s → message tự vào DLQ
```

### 7. 📦 Queue Overflow (Max-Length)

Queue max-length=3, gửi 5 messages → message thừa bị reject → DLQ.

```bash
curl -X POST "http://localhost:8080/api/rabbitmq/error/max-length?message=Stress test"
# Gửi 5 messages, queue chỉ chứa 3, msg 4+5 → DLQ
```

### 8. 👻 Message Lost (Publisher Confirms + Return Listener)

```bash
# Valid route → ACK ✅
curl -X POST "http://localhost:8080/api/rabbitmq/error/msg-lost/valid?message=Test"

# Bad routing key → RETURNED 🔙 (mandatory=true)
curl -X POST "http://localhost:8080/api/rabbitmq/error/msg-lost/bad-key?message=Test"

# Non-existent exchange → NACK ❌
curl -X POST "http://localhost:8080/api/rabbitmq/error/msg-lost/bad-exchange?message=Test"
```

---

## 🔬 Advanced Scenarios

### 9. 🚰 Prefetch / QoS (Consumer Overloaded)

Gửi 10 messages liên tục. Consumer xử lý chậm (2s/msg). Với `prefetch=3` → RabbitMQ chỉ gửi tối đa 3 msg chưa ACK.

```bash
curl -X POST "http://localhost:8080/api/rabbitmq/advanced/prefetch?message=Heavy task"
# Xem RabbitMQ UI: Unacked=3, Ready=7
```

### 10. 🔂 Idempotency (Chống trùng Message)

Gửi cùng message (cùng ID) 3 lần. Consumer chỉ xử lý lần đầu, 2 lần sau bị SKIP.

```bash
curl -X POST "http://localhost:8080/api/rabbitmq/advanced/idempotent?message=Pay order 123"
# Console: 1 processed, 2 duplicates skipped
```

### 11. 🔀 Message Ordering

Gửi 8 messages thứ tự 1→8. 3 consumers xử lý song song → thứ tự hoàn thành bị đảo.

```bash
curl -X POST "http://localhost:8080/api/rabbitmq/advanced/ordering?message=Step"
# Console: SEQ-3 done, SEQ-1 done, SEQ-5 done... (đảo lộn!)
```

### 12. 🔌 Connection Recovery (Auto-reconnect)

Cấu hình trong `application.properties`:
```properties
spring.rabbitmq.connection-timeout=10000
spring.rabbitmq.listener.simple.retry.enabled=true
spring.rabbitmq.listener.simple.retry.max-attempts=3
```
Spring AMQP tự động reconnect sau khi mất kết nối.

### 13. 🚧 Flow Control

Khi RAM/Disk của RabbitMQ chạm ngưỡng, Broker tự động **block Producer** (không cho gửi thêm). Đây là cơ chế built-in của RabbitMQ, không cần cấu hình ở ứng dụng.

---

## 📁 Cấu Trúc Project

```
src/main/java/me/khanhtq/demorabbitmq/
├── config/
│   ├── RabbitMQConfig.java          ← Exchange, Queue, Binding (4 loại)
│   ├── ErrorHandlingConfig.java     ← DLQ, TTL, Max-Length, Parking Queue
│   └── AdvancedErrorConfig.java     ← Prefetch, Idempotent, Ordering
├── controller/
│   └── RabbitMQController.java      ← REST API tất cả scenarios
├── dto/
│   └── MessagePayload.java          ← DTO message chung
├── producer/
│   ├── DirectExchangeProducer.java  ← Gửi Direct
│   ├── FanoutExchangeProducer.java  ← Gửi Fanout
│   ├── TopicExchangeProducer.java   ← Gửi Topic
│   ├── HeadersExchangeProducer.java ← Gửi Headers
│   ├── ErrorScenarioProducer.java   ← Gửi Error scenarios
│   ├── MessageLostProducer.java     ← Publisher Confirms + Return
│   └── AdvancedErrorProducer.java   ← Prefetch, Idempotent, Ordering
└── consumer/
    ├── DirectExchangeConsumer.java   ← Nhận Direct
    ├── FanoutExchangeConsumer.java   ← Nhận Fanout
    ├── TopicExchangeConsumer.java    ← Nhận Topic
    ├── HeadersExchangeConsumer.java  ← Nhận Headers
    ├── ErrorScenarioConsumer.java    ← Retry + DLQ Monitor
    └── AdvancedErrorConsumer.java    ← Prefetch, Idempotent, Ordering
```

---

## ⚡ So Sánh Nhanh

| Tiêu chí | Direct | Fanout | Topic | Headers |
|----------|--------|--------|-------|---------|
| **Routing mechanism** | Exact key | Broadcast | Pattern key | Headers |
| **Routing key** | Bắt buộc | Bỏ qua | Pattern | Bỏ qua |
| **Flexibility** | ⭐ | ⭐ | ⭐⭐⭐ | ⭐⭐⭐⭐ |
| **Performance** | ⭐⭐⭐⭐ | ⭐⭐⭐⭐⭐ | ⭐⭐⭐ | ⭐⭐ |
| **Use case** | Point-to-point | Pub/Sub | Log routing | Complex routing |

> [!IMPORTANT]
> Đảm bảo RabbitMQ đang chạy trước khi start ứng dụng Spring Boot!
