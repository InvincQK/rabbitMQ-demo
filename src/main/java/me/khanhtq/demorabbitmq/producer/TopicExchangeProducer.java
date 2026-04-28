package me.khanhtq.demorabbitmq.producer;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import me.khanhtq.demorabbitmq.config.RabbitMQConfig;
import me.khanhtq.demorabbitmq.dto.MessagePayload;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.UUID;

/**
 * ═══════════════════════════════════════════════════════════
 * TOPIC EXCHANGE PRODUCER
 * ═══════════════════════════════════════════════════════════
 *
 * Topic Exchange route message theo PATTERN trong routing key.
 * Sử dụng wildcard:
 * * (star) = khớp đúng 1 từ
 * # (hash) = khớp 0 hoặc nhiều từ
 *
 * Ví dụ routing key: "log.error.order"
 * → Khớp pattern "log.#" (all logs) ✓
 * → Khớp pattern "log.error.*" (error logs) ✓
 * → Khớp pattern "log.*.order" (order logs) ✓
 *
 * Ví dụ routing key: "log.info.payment"
 * → Khớp pattern "log.#" (all logs) ✓
 * → Khớp pattern "log.error.*" (error logs) ✗ (info ≠ error)
 * → Khớp pattern "log.*.order" (order logs) ✗ (payment ≠ order)
 *
 * Use case: Hệ thống logging phân cấp, event routing linh hoạt.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class TopicExchangeProducer {

    private final RabbitTemplate rabbitTemplate;

    /**
     * Gửi log message với routing key tùy chỉnh.
     *
     * @param severity Mức độ: info, warn, error
     * @param module   Module: order, payment, user, ...
     * @param content  Nội dung log
     *
     *                 Routing key format: "log.{severity}.{module}"
     *                 Ví dụ: "log.error.order", "log.info.payment"
     */
    public MessagePayload sendLog(String severity, String module, String content) {
        String routingKey = String.format("log.%s.%s", severity, module);

        MessagePayload payload = MessagePayload.builder()
                .id(UUID.randomUUID().toString())
                .content(content)
                .exchangeType("TOPIC")
                .routingKey(routingKey)
                .timestamp(LocalDateTime.now())
                .build();

        rabbitTemplate.convertAndSend(
                RabbitMQConfig.TOPIC_EXCHANGE,
                routingKey,
                payload);

        log.info("📤 [Topic] Sent with routingKey='{}': {}", routingKey, payload);
        return payload;
    }
}
