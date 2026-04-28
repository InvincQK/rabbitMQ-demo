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
 * FANOUT EXCHANGE PRODUCER
 * ═══════════════════════════════════════════════════════════
 *
 * Fanout Exchange BROADCAST message tới TẤT CẢ queue đã bind.
 * KHÔNG quan tâm routing key (bỏ qua hoàn toàn).
 *
 * Producer ──► [Fanout Exchange] ──► Queue Email
 * ──► Queue SMS
 * ──► Queue Push Notification
 *
 * Use case: Gửi notification đồng thời qua nhiều kênh (email, SMS, push).
 * Hoặc bất kỳ khi nào cần broadcast 1 event tới nhiều consumer.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class FanoutExchangeProducer {

    private final RabbitTemplate rabbitTemplate;

    /**
     * Gửi broadcast notification tới TẤT CẢ queue đã bind vào Fanout Exchange.
     * Routing key được set rỗng "" vì Fanout Exchange bỏ qua nó.
     */
    public MessagePayload sendNotification(String content) {
        MessagePayload payload = MessagePayload.builder()
                .id(UUID.randomUUID().toString())
                .content(content)
                .exchangeType("FANOUT")
                .routingKey("(ignored - fanout broadcasts to all)")
                .timestamp(LocalDateTime.now())
                .build();

        // Routing key = "" vì Fanout Exchange KHÔNG sử dụng routing key
        rabbitTemplate.convertAndSend(
                RabbitMQConfig.FANOUT_EXCHANGE,
                "",
                payload);

        log.info("📤 [Fanout] Broadcast notification: {}", payload);
        return payload;
    }
}
