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
 * DIRECT EXCHANGE PRODUCER
 * ═══════════════════════════════════════════════════════════
 *
 * Direct Exchange route message tới queue có routing key KHỚP CHÍNH XÁC.
 *
 * Producer ──► [Direct Exchange] ──routing_key="order"──► Queue Order
 * ──routing_key="payment"──► Queue Payment
 *
 * Use case: Khi cần gửi message tới 1 queue cụ thể, ví dụ xử lý đơn hàng
 * hoặc xử lý thanh toán riêng biệt.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class DirectExchangeProducer {

    private final RabbitTemplate rabbitTemplate;

    /**
     * Gửi message tới queue "order" thông qua Direct Exchange.
     * Message sẽ CHỈ được nhận bởi consumer lắng nghe queue order.
     */
    public MessagePayload sendToOrder(String content) {
        MessagePayload payload = MessagePayload.builder()
                .id(UUID.randomUUID().toString())
                .content(content)
                .exchangeType("DIRECT")
                .routingKey(RabbitMQConfig.DIRECT_ROUTING_KEY_ORDER)
                .timestamp(LocalDateTime.now())
                .build();

        rabbitTemplate.convertAndSend(
                RabbitMQConfig.DIRECT_EXCHANGE,
                RabbitMQConfig.DIRECT_ROUTING_KEY_ORDER,
                payload);

        log.info("📤 [Direct] Sent to ORDER queue: {}", payload);
        return payload;
    }

    /**
     * Gửi message tới queue "payment" thông qua Direct Exchange.
     * Message sẽ CHỈ được nhận bởi consumer lắng nghe queue payment.
     */
    public MessagePayload sendToPayment(String content) {
        MessagePayload payload = MessagePayload.builder()
                .id(UUID.randomUUID().toString())
                .content(content)
                .exchangeType("DIRECT")
                .routingKey(RabbitMQConfig.DIRECT_ROUTING_KEY_PAYMENT)
                .timestamp(LocalDateTime.now())
                .build();

        rabbitTemplate.convertAndSend(
                RabbitMQConfig.DIRECT_EXCHANGE,
                RabbitMQConfig.DIRECT_ROUTING_KEY_PAYMENT,
                payload);

        log.info("📤 [Direct] Sent to PAYMENT queue: {}", payload);
        return payload;
    }
}
