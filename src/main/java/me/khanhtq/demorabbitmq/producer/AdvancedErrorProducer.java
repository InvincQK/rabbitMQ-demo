package me.khanhtq.demorabbitmq.producer;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import me.khanhtq.demorabbitmq.config.AdvancedErrorConfig;
import me.khanhtq.demorabbitmq.dto.MessagePayload;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * ═══════════════════════════════════════════════════════════
 * ADVANCED ERROR SCENARIOS PRODUCER
 * ═══════════════════════════════════════════════════════════
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class AdvancedErrorProducer {

    private final RabbitTemplate rabbitTemplate;

    /**
     * ──────────────────────────────────────────────
     * PREFETCH / QoS DEMO
     * ──────────────────────────────────────────────
     * Gửi 10 messages liên tục.
     * Consumer sẽ xử lý mỗi message mất 2 giây (giả lập chậm).
     *
     * Nếu prefetch=1 → Consumer chỉ nhận 1 msg mỗi lần → queue còn 9 msg chờ.
     * Nếu prefetch=10 → Consumer nhận hết 10 msg → queue rỗng, consumer bận.
     *
     * Quan sát trên RabbitMQ Management:
     * - "Unacked" = số msg consumer đang giữ (chưa ACK)
     * - "Ready" = số msg còn trong queue chờ gửi
     */
    public List<MessagePayload> sendPrefetchBatch(String content) {
        List<MessagePayload> results = new ArrayList<>();

        for (int i = 1; i <= 10; i++) {
            MessagePayload payload = MessagePayload.builder()
                    .id(UUID.randomUUID().toString())
                    .content(content + " [msg #" + i + "/10]")
                    .exchangeType("PREFETCH_QOS")
                    .routingKey(AdvancedErrorConfig.PREFETCH_ROUTING_KEY)
                    .timestamp(LocalDateTime.now())
                    .build();

            rabbitTemplate.convertAndSend(
                    AdvancedErrorConfig.PREFETCH_EXCHANGE,
                    AdvancedErrorConfig.PREFETCH_ROUTING_KEY,
                    payload);

            log.info("📤 [Prefetch] Sent message #{}: {}", i, payload.getId());
            results.add(payload);
        }

        return results;
    }

    /**
     * ──────────────────────────────────────────────
     * IDEMPOTENCY DEMO
     * ──────────────────────────────────────────────
     * Gửi CÙNG MỘT message 3 lần (cùng ID).
     * Mô phỏng: Producer gửi tin nhắn, mạng đứt trước khi nhận ACK,
     * Producer tưởng lỗi → gửi lại → message bị trùng.
     *
     * Consumer phải tự phát hiện trùng bằng cách kiểm tra message ID.
     */
    public List<MessagePayload> sendDuplicateMessages(String content) {
        List<MessagePayload> results = new ArrayList<>();

        // Tạo 1 message với ID cố định
        String fixedId = "ORDER-" + UUID.randomUUID().toString().substring(0, 8);

        for (int attempt = 1; attempt <= 3; attempt++) {
            MessagePayload payload = MessagePayload.builder()
                    .id(fixedId) // CÙNG ID cho cả 3 lần gửi!
                    .content(content)
                    .exchangeType("IDEMPOTENT")
                    .routingKey(AdvancedErrorConfig.IDEMPOTENT_ROUTING_KEY)
                    .timestamp(LocalDateTime.now())
                    .build();

            rabbitTemplate.convertAndSend(
                    AdvancedErrorConfig.IDEMPOTENT_EXCHANGE,
                    AdvancedErrorConfig.IDEMPOTENT_ROUTING_KEY,
                    payload);

            log.info("📤 [Idempotent] Sent attempt #{} with SAME ID={}", attempt, fixedId);
            results.add(payload);
        }

        return results;
    }

    /**
     * ──────────────────────────────────────────────
     * MESSAGE ORDERING DEMO
     * ──────────────────────────────────────────────
     * Gửi 8 messages theo thứ tự 1→2→3→...→8.
     * Queue có 3 consumer xử lý song song, mỗi consumer mất
     * thời gian ngẫu nhiên (0-3 giây).
     *
     * → Thứ tự xử lý xong sẽ BỊ ĐẢO LỘN so với thứ tự gửi.
     */
    public List<MessagePayload> sendOrderedMessages(String content) {
        List<MessagePayload> results = new ArrayList<>();

        for (int seq = 1; seq <= 8; seq++) {
            MessagePayload payload = MessagePayload.builder()
                    .id("SEQ-" + seq)
                    .content(content + " [Thứ tự: " + seq + "/8]")
                    .exchangeType("ORDERING")
                    .routingKey(AdvancedErrorConfig.ORDERING_ROUTING_KEY)
                    .timestamp(LocalDateTime.now())
                    .build();

            rabbitTemplate.convertAndSend(
                    AdvancedErrorConfig.ORDERING_EXCHANGE,
                    AdvancedErrorConfig.ORDERING_ROUTING_KEY,
                    payload);

            log.info("📤 [Ordering] Sent SEQ #{}", seq);
            results.add(payload);
        }

        return results;
    }
}
