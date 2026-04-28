package me.khanhtq.demorabbitmq.consumer;

import lombok.extern.slf4j.Slf4j;
import me.khanhtq.demorabbitmq.config.RabbitMQConfig;
import me.khanhtq.demorabbitmq.dto.MessagePayload;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/**
 * ═══════════════════════════════════════════════════════════
 * DIRECT EXCHANGE CONSUMER
 * ═══════════════════════════════════════════════════════════
 *
 * Lắng nghe 2 queue riêng biệt:
 * - demo.direct.queue.order ← chỉ nhận message có routing_key="order"
 * - demo.direct.queue.payment ← chỉ nhận message có routing_key="payment"
 *
 * Mỗi queue chỉ nhận message khi routing key KHỚP CHÍNH XÁC.
 */
@Slf4j
@Component
public class DirectExchangeConsumer {

    @RabbitListener(queues = RabbitMQConfig.DIRECT_QUEUE_ORDER)
    public void receiveOrder(MessagePayload payload) {
        log.info("📥 [Direct → Order] Received: id={}, content='{}'",
                payload.getId(), payload.getContent());
        // Xử lý đơn hàng ở đây...
    }

    @RabbitListener(queues = RabbitMQConfig.DIRECT_QUEUE_PAYMENT)
    public void receivePayment(MessagePayload payload) {
        log.info("📥 [Direct → Payment] Received: id={}, content='{}'",
                payload.getId(), payload.getContent());
        // Xử lý thanh toán ở đây...
    }
}
