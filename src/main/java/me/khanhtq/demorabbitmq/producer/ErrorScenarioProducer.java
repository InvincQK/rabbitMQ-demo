package me.khanhtq.demorabbitmq.producer;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import me.khanhtq.demorabbitmq.config.ErrorHandlingConfig;
import me.khanhtq.demorabbitmq.dto.MessagePayload;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.UUID;

/**
 * ═══════════════════════════════════════════════════════════
 * ERROR SCENARIOS PRODUCER
 * ═══════════════════════════════════════════════════════════
 *
 * Gửi message tới các queue demo lỗi khác nhau.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ErrorScenarioProducer {

    private final RabbitTemplate rabbitTemplate;

    /**
     * Scenario 1: Gửi message sẽ gây lỗi ở consumer → retry → DLQ
     */
    public MessagePayload sendRetryMessage(String content) {
        MessagePayload payload = buildPayload(content, "ERROR_RETRY",
                ErrorHandlingConfig.ERROR_RETRY_ROUTING_KEY);

        rabbitTemplate.convertAndSend(
                ErrorHandlingConfig.ERROR_EXCHANGE,
                ErrorHandlingConfig.ERROR_RETRY_ROUTING_KEY,
                payload);

        log.info("📤 [Error-Retry] Sent error-prone message: {}", payload.getId());
        return payload;
    }

    /**
     * Scenario 2: Gửi message với TTL → sẽ hết hạn sau 10s nếu không consume
     * Lưu ý: Queue này KHÔNG có consumer đang lắng nghe!
     */
    public MessagePayload sendTtlMessage(String content) {
        MessagePayload payload = buildPayload(content, "ERROR_TTL",
                ErrorHandlingConfig.ERROR_TTL_ROUTING_KEY);

        rabbitTemplate.convertAndSend(
                ErrorHandlingConfig.ERROR_EXCHANGE,
                ErrorHandlingConfig.ERROR_TTL_ROUTING_KEY,
                payload);

        log.info("📤 [Error-TTL] Sent message with 10s TTL: {}. " +
                "Nếu không consume trong 10s → DLQ", payload.getId());
        return payload;
    }

    /**
     * Scenario 3: Gửi liên tục 5 messages vào queue chỉ chứa max 3
     * → Message thừa bị overflow → DLQ
     */
    public MessagePayload sendMaxLengthMessage(String content, int index) {
        MessagePayload payload = buildPayload(
                content + " [msg #" + index + "]",
                "ERROR_MAX_LENGTH",
                ErrorHandlingConfig.ERROR_MAX_LENGTH_ROUTING_KEY);

        rabbitTemplate.convertAndSend(
                ErrorHandlingConfig.ERROR_EXCHANGE,
                ErrorHandlingConfig.ERROR_MAX_LENGTH_ROUTING_KEY,
                payload);

        log.info("📤 [Error-MaxLen] Sent message #{}: {}", index, payload.getId());
        return payload;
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
}
