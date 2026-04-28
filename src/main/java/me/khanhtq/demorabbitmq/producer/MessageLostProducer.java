package me.khanhtq.demorabbitmq.producer;

import lombok.extern.slf4j.Slf4j;
import me.khanhtq.demorabbitmq.dto.MessagePayload;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * ═══════════════════════════════════════════════════════════
 * MESSAGE LOST PRODUCER
 * ═══════════════════════════════════════════════════════════
 *
 * Demo 2 cơ chế bảo vệ message không bị mất:
 *
 * ┌─────────────────────────────────────────────────────────┐
 * │ PUBLISHER CONFIRMS │
 * │ │
 * │ Producer ──► Exchange ──► Queue ──► Broker ACK ──► ✅ │
 * │ │
 * │ spring.rabbitmq.publisher-confirm-type=correlated │
 * │ → Broker gửi ACK/NACK callback cho mỗi message │
 * │ → ACK = message đã an toàn trong Queue/đĩa │
 * │ → NACK = Broker từ chối (queue đầy, lỗi nội bộ...) │
 * └─────────────────────────────────────────────────────────┘
 *
 * ┌─────────────────────────────────────────────────────────┐
 * │ RETURN LISTENER │
 * │ │
 * │ Producer ──► Exchange ──✗ (no matching queue) │
 * │ │ │
 * │ └─► RETURN callback (mandatory=true) │
 * │ │
 * │ spring.rabbitmq.publisher-returns=true │
 * │ → Nếu mandatory=true và không route được vào queue │
 * │ → RabbitMQ trả lại message cho Producer qua callback │
 * │ → Producer biết để xử lý (log, retry, alert...) │
 * └─────────────────────────────────────────────────────────┘
 *
 * ĐỒNG BỘ GIỮA CÁC THREAD:
 * Return callback chạy trên thread riêng (AMQP I/O thread).
 * Để tránh race condition, dùng CompletableFuture:
 * - Thread chính: tạo future TRƯỚC khi gửi message
 * - Return callback: complete(result) khi nhận returned message
 * - Thread chính: future.get(timeout) để đợi callback
 */
@Slf4j
@Service
public class MessageLostProducer {

    private final RabbitTemplate rabbitTemplate;

    /**
     * Map lưu CompletableFuture cho mỗi correlationId.
     * Return callback sẽ complete() future này khi message bị returned.
     * Thread chính sẽ get() với timeout ngắn.
     */
    private final Map<String, CompletableFuture<MessageConfirmResult>> returnFutures = new ConcurrentHashMap<>();

    public MessageLostProducer(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;

        // ═══════════════════════════════════════════
        // CẤU HÌNH RETURN LISTENER trên RabbitTemplate
        // ═══════════════════════════════════════════
        this.rabbitTemplate.setReturnsCallback(returned -> {
            String correlationId = returned.getMessage().getMessageProperties()
                    .getCorrelationId();

            log.error("🔙 ═══════════════════════════════════════════════");
            log.error("🔙  MESSAGE RETURNED (không route được!)");
            log.error("🔙  ReplyCode:  {}", returned.getReplyCode());
            log.error("🔙  ReplyText:  {}", returned.getReplyText());
            log.error("🔙  Exchange:   {}", returned.getExchange());
            log.error("🔙  RoutingKey: {}", returned.getRoutingKey());
            log.error("🔙 ═══════════════════════════════════════════════");

            // Complete future → thread chính sẽ nhận kết quả ngay
            if (correlationId != null) {
                CompletableFuture<MessageConfirmResult> future = returnFutures.get(correlationId);
                if (future != null) {
                    future.complete(new MessageConfirmResult(
                            false, true,
                            "RETURNED: replyCode=" + returned.getReplyCode()
                                    + ", replyText=" + returned.getReplyText()));
                }
            }
        });

        // Bật mandatory mặc định
        this.rabbitTemplate.setMandatory(true);
    }

    /**
     * ──────────────────────────────────────────────
     * SCENARIO A: GỬI TỚI EXCHANGE ĐÚNG + ROUTING KEY ĐÚNG
     * ──────────────────────────────────────────────
     */
    public Map<String, Object> sendToValidRoute(String content) {
        String correlationId = UUID.randomUUID().toString();
        MessagePayload payload = buildPayload(content, "MSG_LOST_TEST", "order");

        CorrelationData correlationData = new CorrelationData(correlationId);

        // Đăng ký future TRƯỚC khi gửi
        CompletableFuture<MessageConfirmResult> returnFuture = new CompletableFuture<>();
        returnFutures.put(correlationId, returnFuture);

        log.info("📤 [Message-Lost] Sending to VALID route: exchange='demo.direct.exchange', key='order'");

        rabbitTemplate.convertAndSend(
                "demo.direct.exchange",
                "order",
                payload,
                message -> {
                    message.getMessageProperties().setCorrelationId(correlationId);
                    return message;
                },
                correlationData);

        return waitAndBuildResponse(correlationId, correlationData, returnFuture, payload,
                "demo.direct.exchange", "order");
    }

    /**
     * ──────────────────────────────────────────────
     * SCENARIO B: GỬI TỚI EXCHANGE ĐÚNG + ROUTING KEY SAI
     * ──────────────────────────────────────────────
     */
    public Map<String, Object> sendToInvalidRoutingKey(String content) {
        String correlationId = UUID.randomUUID().toString();
        MessagePayload payload = buildPayload(content, "MSG_LOST_TEST", "wrong.routing.key");

        CorrelationData correlationData = new CorrelationData(correlationId);

        // Đăng ký future TRƯỚC khi gửi
        CompletableFuture<MessageConfirmResult> returnFuture = new CompletableFuture<>();
        returnFutures.put(correlationId, returnFuture);

        log.info("📤 [Message-Lost] Sending to INVALID routing key: " +
                "exchange='demo.direct.exchange', key='wrong.routing.key'");

        rabbitTemplate.convertAndSend(
                "demo.direct.exchange",
                "wrong.routing.key",
                payload,
                message -> {
                    message.getMessageProperties().setCorrelationId(correlationId);
                    return message;
                },
                correlationData);

        return waitAndBuildResponse(correlationId, correlationData, returnFuture, payload,
                "demo.direct.exchange", "wrong.routing.key");
    }

    /**
     * ──────────────────────────────────────────────
     * SCENARIO C: GỬI TỚI EXCHANGE KHÔNG TỒN TẠI
     * ──────────────────────────────────────────────
     */
    public Map<String, Object> sendToNonExistentExchange(String content) {
        String correlationId = UUID.randomUUID().toString();
        MessagePayload payload = buildPayload(content, "MSG_LOST_TEST", "any.key");

        CorrelationData correlationData = new CorrelationData(correlationId);

        // Đăng ký future TRƯỚC khi gửi
        CompletableFuture<MessageConfirmResult> returnFuture = new CompletableFuture<>();
        returnFutures.put(correlationId, returnFuture);

        log.info("📤 [Message-Lost] Sending to NON-EXISTENT exchange: " +
                "exchange='non.existent.exchange', key='any.key'");

        rabbitTemplate.convertAndSend(
                "non.existent.exchange",
                "any.key",
                payload,
                message -> {
                    message.getMessageProperties().setCorrelationId(correlationId);
                    return message;
                },
                correlationData);

        return waitAndBuildResponse(correlationId, correlationData, returnFuture, payload,
                "non.existent.exchange", "any.key");
    }

    // ──────────────────────────────────────────────
    // HELPER METHODS
    // ──────────────────────────────────────────────

    /**
     * Đợi Publisher Confirm + Return callback, trả về response chi tiết.
     *
     * THỨ TỰ ĐỒNG BỘ:
     * 1. Đợi confirm future (tối đa 5 giây) - block cho đến khi Broker ACK/NACK
     * 2. Đợi return future (tối đa 500ms) - Return callback luôn đến TRƯỚC confirm
     * trong AMQP protocol, nhưng thread scheduling có thể trễ.
     * 500ms là đủ để callback thread hoàn thành.
     * 3. Cleanup future khỏi map
     */
    private Map<String, Object> waitAndBuildResponse(
            String correlationId,
            CorrelationData correlationData,
            CompletableFuture<MessageConfirmResult> returnFuture,
            MessagePayload payload,
            String exchange,
            String routingKey) {
        // ── Bước 1: Đợi Publisher Confirm (ACK/NACK) ──
        CorrelationData.Confirm confirm = null;
        try {
            confirm = correlationData.getFuture().get(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            log.error("⏱️ [Message-Lost] Confirm timeout for: {}", correlationId);
        }

        boolean ack = confirm != null && confirm.isAck();
        String confirmReason = confirm != null ? confirm.getReason() : "timeout";

        // ── Bước 2: Đợi Return callback (nếu có) ──
        // Timeout 500ms: nếu callback chưa complete sau 500ms
        // → message KHÔNG bị returned (đúng logic cho valid route & bad exchange)
        MessageConfirmResult returnResult = null;
        try {
            returnResult = returnFuture.get(500, TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            // Timeout = không có return callback = message không bị returned
        }

        // ── Bước 3: Cleanup ──
        returnFutures.remove(correlationId);

        boolean returned = returnResult != null && returnResult.returned();

        // Log kết quả
        if (ack && !returned) {
            log.info("✅ [Message-Lost] Broker ACK → Message delivered successfully!");
        } else if (ack && returned) {
            log.warn("⚠️ [Message-Lost] Broker ACK but RETURNED → Message reached Exchange but NO matching queue!");
        } else {
            log.error("❌ [Message-Lost] Broker NACK → Message LOST! Reason: {}", confirmReason);
        }

        // Xây response chi tiết
        String status;
        String explanation;
        if (ack && !returned) {
            status = "✅ DELIVERED";
            explanation = "Message đã được Broker xác nhận (ACK) và route vào Queue thành công.";
        } else if (ack && returned) {
            status = "⚠️ RETURNED";
            explanation = "Broker ACK (Exchange nhận được) nhưng routing key không khớp queue nào. " +
                    "Nhờ mandatory=true, RabbitMQ trả message lại cho Producer qua Return callback. " +
                    "NẾU KHÔNG có Return Listener → message sẽ BỊ MẤT HOÀN TOÀN!";
        } else {
            status = "❌ NACK / LOST";
            explanation = "Exchange không tồn tại → Broker từ chối (NACK). " +
                    "Message KHÔNG BAO GIỜ tới được queue. " +
                    "Nhờ Publisher Confirms, Producer biết message bị mất để xử lý (retry, alert...).";
        }

        return Map.of(
                "status", status,
                "explanation", explanation,
                "exchange", exchange,
                "routingKey", routingKey,
                "publisherConfirm", Map.of(
                        "ack", ack,
                        "reason", confirmReason != null ? confirmReason : "none"),
                "returnCallback", Map.of(
                        "returned", returned,
                        "detail", returned ? returnResult.detail() : "none"),
                "message", Map.of(
                        "id", payload.getId(),
                        "content", payload.getContent()));
    }

    private MessagePayload buildPayload(String content, String exchangeType, String routingKey) {
        return MessagePayload.builder()
                .id(UUID.randomUUID().toString())
                .content(content)
                .exchangeType(exchangeType)
                .routingKey(routingKey)
                .timestamp(LocalDateTime.now())
                .build();
    }

    /**
     * Record nội bộ lưu kết quả return/confirm.
     */
    private record MessageConfirmResult(boolean ack, boolean returned, String detail) {
    }
}
