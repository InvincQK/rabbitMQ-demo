package me.khanhtq.demorabbitmq.consumer;

import com.rabbitmq.client.Channel;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import me.khanhtq.demorabbitmq.config.ErrorHandlingConfig;
import me.khanhtq.demorabbitmq.dto.MessagePayload;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * ═══════════════════════════════════════════════════════════
 * ERROR SCENARIOS CONSUMER
 * ═══════════════════════════════════════════════════════════
 *
 * RETRY FLOW (DLX-based retry loop):
 *
 * ┌──────────────────────────────────────────────────────────┐
 * │ │
 * │ [Retry Queue] ──► Consumer │
 * │ ▲ │ │
 * │ │ exception? │
 * │ │ │ │
 * │ │ ┌──────────┴──────────┐ │
 * │ │ │ │ │
 * │ │ retry < 3 retry >= 3 │
 * │ │ basicNack publish → DLQ │
 * │ │ (requeue=false) basicAck │
 * │ │ │ │ │
 * │ │ ▼ (DLX) ▼ │
 * │ │ [Parking Queue] [DLQ] → DLQ Monitor │
 * │ │ TTL = 5 giây │
 * │ │ │ │
 * │ │ ▼ (DLX sau TTL) │
 * │ └─────┘ │
 * │ │
 * └──────────────────────────────────────────────────────────┘
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ErrorScenarioConsumer {

    private static final int MAX_RETRY = 3;

    private final RabbitTemplate rabbitTemplate;

    /**
     * ──────────────────────────────────────────────
     * SCENARIO 1: RETRY LOOP → DLQ
     * ──────────────────────────────────────────────
     * Consumer cố tình throw exception để demo retry.
     *
     * Manual ACK (ackMode = MANUAL):
     * - channel.basicAck → xác nhận đã xử lý thành công
     * - channel.basicNack(requeue=false) → DLX → Parking Queue → đợi 5s → quay lại
     *
     * Đếm retry qua header "x-death":
     * - x-death chứa lịch sử dead-letter, mỗi lần message bị DLX thì count tăng
     * - Vì mỗi vòng retry = 2 lần DLX (RetryQ → Parking, Parking → RetryQ),
     * nên retryCount = tổng count / 2
     */
    @RabbitListener(queues = ErrorHandlingConfig.ERROR_RETRY_QUEUE, ackMode = "MANUAL")
    public void receiveWithRetry(
            MessagePayload payload,
            Channel channel,
            @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag,
            @Header(name = "x-death", required = false) List<Map<String, Object>> xDeath) throws IOException {

        int retryCount = getRetryCount(xDeath);
        log.info("📥 [Error-Retry] Attempt #{} / {} | id={}, content='{}'",
                retryCount + 1, MAX_RETRY, payload.getId(), payload.getContent());

        try {
            // ═══ SIMULATE: Business logic luôn lỗi ═══
            processWithError(payload);

            // Nếu thành công (không bao giờ tới đây trong demo)
            channel.basicAck(deliveryTag, false);
            log.info("✅ [Error-Retry] Successfully processed: {}", payload.getId());

        } catch (Exception e) {
            log.error("❌ [Error-Retry] Failed attempt #{}: {}", retryCount + 1, e.getMessage());

            if (retryCount >= MAX_RETRY - 1) {
                // ═══ ĐÃ HẾT RETRY → PUBLISH THỦ CÔNG VÀO DLQ ═══
                log.error("💀 [Error-Retry] Max retries ({}) reached! Publishing to DLQ: {}",
                        MAX_RETRY, payload.getId());

                // Publish message vào Dead Letter Exchange
                rabbitTemplate.convertAndSend(
                        ErrorHandlingConfig.DL_EXCHANGE,
                        ErrorHandlingConfig.DL_ROUTING_KEY,
                        payload);

                // ACK message gốc (xóa khỏi Retry Queue)
                channel.basicAck(deliveryTag, false);

            } else {
                // ═══ CHƯA HẾT RETRY → NACK → DLX → PARKING QUEUE ═══
                log.warn("🔄 [Error-Retry] Nack → Parking Queue (đợi 5s) → retry #{}: {}",
                        retryCount + 2, payload.getId());

                // basicNack(requeue=false) → DLX của Retry Queue
                // → Error Exchange → routing key "error.parking"
                // → Parking Queue (đợi 5s TTL)
                // → DLX của Parking Queue → Error Exchange → routing key "error.retry"
                // → Quay lại Retry Queue
                channel.basicNack(deliveryTag, false, false);
            }
        }
    }

    /**
     * ──────────────────────────────────────────────
     * DLQ MONITOR
     * ──────────────────────────────────────────────
     * Lắng nghe Dead Letter Queue để ghi log tất cả message lỗi.
     * Trong production, ở đây có thể:
     * - Gửi alert (email, Slack, PagerDuty)
     * - Lưu vào DB để phân tích sau
     * - Retry thủ công qua admin UI
     */
    @RabbitListener(queues = ErrorHandlingConfig.DL_QUEUE)
    public void receiveDeadLetter(
            MessagePayload payload,
            @Header(name = "x-death", required = false) List<Map<String, Object>> xDeath) {
        log.error("☠️ ═══════════════════════════════════════════════");
        log.error("☠️  DEAD LETTER RECEIVED");
        log.error("☠️  ID:      {}", payload.getId());
        log.error("☠️  Content: {}", payload.getContent());
        log.error("☠️  Type:    {}", payload.getExchangeType());

        if (xDeath != null && !xDeath.isEmpty()) {
            Map<String, Object> lastDeath = xDeath.getFirst();
            log.error("☠️  Reason:  {}", lastDeath.get("reason"));
            log.error("☠️  Queue:   {}", lastDeath.get("queue"));
            log.error("☠️  Count:   {}", lastDeath.get("count"));
        }

        log.error("☠️ ═══════════════════════════════════════════════");
    }

    // ──────────────────────────────────────────────
    // HELPER METHODS
    // ──────────────────────────────────────────────

    /**
     * Simulate business logic luôn lỗi.
     */
    private void processWithError(MessagePayload payload) {
        throw new RuntimeException(
                "Simulated error! Cannot process message: " + payload.getContent());
    }

    /**
     * Đếm số lần message đã retry dựa vào header "x-death".
     *
     * Mỗi vòng retry tạo ra 2 lần dead-letter:
     * 1. Retry Queue → (nack) → Parking Queue (count cho entry retry queue)
     * 2. Parking Queue → (TTL) → Retry Queue (count cho entry parking queue)
     *
     * Nên retryCount = tổng count các entry có queue = retry queue.
     */
    private int getRetryCount(List<Map<String, Object>> xDeath) {
        if (xDeath == null || xDeath.isEmpty()) {
            return 0;
        }

        // Tìm entry x-death cho retry queue để đếm số lần bị nack
        for (Map<String, Object> entry : xDeath) {
            String queue = String.valueOf(entry.get("queue"));
            if (ErrorHandlingConfig.ERROR_RETRY_QUEUE.equals(queue)) {
                Object count = entry.get("count");
                if (count instanceof Number) {
                    return ((Number) count).intValue();
                }
            }
        }

        return 0;
    }
}
