package me.khanhtq.demorabbitmq.controller;

import lombok.RequiredArgsConstructor;
import me.khanhtq.demorabbitmq.dto.MessagePayload;
import me.khanhtq.demorabbitmq.producer.DirectExchangeProducer;
import me.khanhtq.demorabbitmq.producer.FanoutExchangeProducer;
import me.khanhtq.demorabbitmq.producer.HeadersExchangeProducer;
import me.khanhtq.demorabbitmq.producer.TopicExchangeProducer;
import me.khanhtq.demorabbitmq.producer.ErrorScenarioProducer;
import me.khanhtq.demorabbitmq.producer.MessageLostProducer;
import me.khanhtq.demorabbitmq.producer.AdvancedErrorProducer;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * REST Controller để test gửi message qua các loại Exchange.
 * Tất cả API đều trả về MessagePayload đã gửi để xác nhận.
 *
 * Base URL: /api/rabbitmq
 */
@RestController
@RequestMapping("/api/rabbitmq")
@RequiredArgsConstructor
public class RabbitMQController {

    private final DirectExchangeProducer directProducer;
    private final FanoutExchangeProducer fanoutProducer;
    private final TopicExchangeProducer topicProducer;
    private final HeadersExchangeProducer headersProducer;
    private final ErrorScenarioProducer errorProducer;
    private final MessageLostProducer messageLostProducer;
    private final AdvancedErrorProducer advancedErrorProducer;

    // ──────────────────────────────────────────────────
    // 1. DIRECT EXCHANGE APIs
    // ──────────────────────────────────────────────────

    /**
     * POST /api/rabbitmq/direct/order?message=...
     * Gửi message tới queue ORDER qua Direct Exchange
     */
    @PostMapping("/direct/order")
    public ResponseEntity<MessagePayload> sendDirectOrder(
            @RequestParam String message) {
        return ResponseEntity.ok(directProducer.sendToOrder(message));
    }

    /**
     * POST /api/rabbitmq/direct/payment?message=...
     * Gửi message tới queue PAYMENT qua Direct Exchange
     */
    @PostMapping("/direct/payment")
    public ResponseEntity<MessagePayload> sendDirectPayment(
            @RequestParam String message) {
        return ResponseEntity.ok(directProducer.sendToPayment(message));
    }

    // ──────────────────────────────────────────────────
    // 2. FANOUT EXCHANGE API
    // ──────────────────────────────────────────────────

    /**
     * POST /api/rabbitmq/fanout?message=...
     * Broadcast message tới TẤT CẢ queue (email, SMS, push) qua Fanout Exchange
     */
    @PostMapping("/fanout")
    public ResponseEntity<MessagePayload> sendFanout(
            @RequestParam String message) {
        return ResponseEntity.ok(fanoutProducer.sendNotification(message));
    }

    // ──────────────────────────────────────────────────
    // 3. TOPIC EXCHANGE API
    // ──────────────────────────────────────────────────

    /**
     * POST /api/rabbitmq/topic?severity=error&module=order&message=...
     * Gửi log message qua Topic Exchange với routing key =
     * "log.{severity}.{module}"
     */
    @PostMapping("/topic")
    public ResponseEntity<MessagePayload> sendTopic(
            @RequestParam String severity,
            @RequestParam String module,
            @RequestParam String message) {
        return ResponseEntity.ok(topicProducer.sendLog(severity, module, message));
    }

    // ──────────────────────────────────────────────────
    // 4. HEADERS EXCHANGE API
    // ──────────────────────────────────────────────────

    /**
     * POST /api/rabbitmq/headers?message=...
     * Body: { "type": "report", "format": "pdf" }
     * Gửi message với custom headers qua Headers Exchange
     */
    @PostMapping("/headers")
    public ResponseEntity<MessagePayload> sendHeaders(
            @RequestBody Map<String, String> headers,
            @RequestParam String message) {
        return ResponseEntity.ok(headersProducer.sendWithHeaders(headers, message));
    }

    // ══════════════════════════════════════════════════
    // 5. ERROR SCENARIO APIs
    // ══════════════════════════════════════════════════

    /**
     * POST /api/rabbitmq/error/retry?message=...
     *
     * Demo: Consumer luôn lỗi → retry 3 lần → DLQ.
     * Xem console log để theo dõi quá trình retry.
     */
    @PostMapping("/error/retry")
    public ResponseEntity<MessagePayload> sendErrorRetry(
            @RequestParam String message) {
        return ResponseEntity.ok(errorProducer.sendRetryMessage(message));
    }

    /**
     * POST /api/rabbitmq/error/ttl?message=...
     *
     * Demo: Message có TTL 10 giây. Không có consumer lắng nghe queue này.
     * Sau 10s → message tự động vào DLQ.
     */
    @PostMapping("/error/ttl")
    public ResponseEntity<MessagePayload> sendErrorTtl(
            @RequestParam String message) {
        return ResponseEntity.ok(errorProducer.sendTtlMessage(message));
    }

    /**
     * POST /api/rabbitmq/error/max-length?message=...
     *
     * Demo: Gửi 5 messages vào queue chỉ chứa tối đa 3.
     * Message thừa (thứ 4, 5) sẽ bị reject → DLQ.
     */
    @PostMapping("/error/max-length")
    public ResponseEntity<List<MessagePayload>> sendErrorMaxLength(
            @RequestParam String message) {
        List<MessagePayload> results = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            results.add(errorProducer.sendMaxLengthMessage(message, i));
        }
        return ResponseEntity.ok(results);
    }

    // ══════════════════════════════════════════════════
    // 6. MESSAGE LOST SCENARIO APIs
    // ══════════════════════════════════════════════════

    /**
     * POST /api/rabbitmq/error/msg-lost/valid?message=...
     *
     * Gửi message tới Exchange ĐÚNG + Routing Key ĐÚNG.
     * → Broker ACK ✅, message vào queue thành công.
     */
    @PostMapping("/error/msg-lost/valid")
    public ResponseEntity<Map<String, Object>> sendMsgLostValid(
            @RequestParam String message) {
        return ResponseEntity.ok(messageLostProducer.sendToValidRoute(message));
    }

    /**
     * POST /api/rabbitmq/error/msg-lost/bad-key?message=...
     *
     * Gửi message tới Exchange ĐÚNG + Routing Key SAI.
     * → Broker ACK (Exchange nhận) nhưng RETURN (không tìm được queue).
     * → Nhờ mandatory=true + Return Listener, Producer biết message bị trả lại.
     */
    @PostMapping("/error/msg-lost/bad-key")
    public ResponseEntity<Map<String, Object>> sendMsgLostBadKey(
            @RequestParam String message) {
        return ResponseEntity.ok(messageLostProducer.sendToInvalidRoutingKey(message));
    }

    /**
     * POST /api/rabbitmq/error/msg-lost/bad-exchange?message=...
     *
     * Gửi message tới Exchange KHÔNG TỒN TẠI.
     * → Broker NACK ❌, message bị mất.
     * → Nhờ Publisher Confirms, Producer nhận NACK callback.
     */
    @PostMapping("/error/msg-lost/bad-exchange")
    public ResponseEntity<Map<String, Object>> sendMsgLostBadExchange(
            @RequestParam String message) {
        return ResponseEntity.ok(messageLostProducer.sendToNonExistentExchange(message));
    }

    // ══════════════════════════════════════════════════
    // 7. ADVANCED SCENARIO APIs
    // ══════════════════════════════════════════════════

    /**
     * POST /api/rabbitmq/advanced/prefetch?message=...
     *
     * Gửi 10 messages liên tục. Consumer xử lý 2s/msg.
     * Quan sát prefetch trên RabbitMQ Management UI:
     * Unacked=3 (prefetch), Ready=7 (queue)
     */
    @PostMapping("/advanced/prefetch")
    public ResponseEntity<List<MessagePayload>> sendPrefetch(
            @RequestParam String message) {
        return ResponseEntity.ok(advancedErrorProducer.sendPrefetchBatch(message));
    }

    /**
     * POST /api/rabbitmq/advanced/idempotent?message=...
     *
     * Gửi CÙNG message 3 lần (cùng ID).
     * Consumer chỉ xử lý lần đầu, 2 lần sau bị skip.
     */
    @PostMapping("/advanced/idempotent")
    public ResponseEntity<List<MessagePayload>> sendIdempotent(
            @RequestParam String message) {
        return ResponseEntity.ok(advancedErrorProducer.sendDuplicateMessages(message));
    }

    /**
     * POST /api/rabbitmq/advanced/ordering?message=...
     *
     * Gửi 8 messages theo thứ tự 1→8.
     * 3 consumer song song → thứ tự hoàn thành bị đảo.
     */
    @PostMapping("/advanced/ordering")
    public ResponseEntity<List<MessagePayload>> sendOrdering(
            @RequestParam String message) {
        return ResponseEntity.ok(advancedErrorProducer.sendOrderedMessages(message));
    }
}
