package me.khanhtq.demorabbitmq.consumer;

import lombok.extern.slf4j.Slf4j;
import me.khanhtq.demorabbitmq.config.RabbitMQConfig;
import me.khanhtq.demorabbitmq.dto.MessagePayload;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/**
 * ═══════════════════════════════════════════════════════════
 * FANOUT EXCHANGE CONSUMER
 * ═══════════════════════════════════════════════════════════
 *
 * Lắng nghe 3 queue, TẤT CẢ đều nhận CÙNG MỘT message khi
 * producer gửi vào Fanout Exchange (broadcast).
 *
 * - demo.fanout.queue.email → Gửi email notification
 * - demo.fanout.queue.sms → Gửi SMS notification
 * - demo.fanout.queue.push → Gửi push notification
 *
 * Khi 1 message được gửi qua Fanout Exchange, cả 3 consumer
 * đều nhận được bản copy của message đó.
 */
@Slf4j
@Component
public class FanoutExchangeConsumer {

    @RabbitListener(queues = RabbitMQConfig.FANOUT_QUEUE_EMAIL)
    public void receiveEmail(MessagePayload payload) {
        log.info("📥 [Fanout → Email] 📧 Sending email notification: id={}, content='{}'",
                payload.getId(), payload.getContent());
        // Gửi email ở đây...
    }

    @RabbitListener(queues = RabbitMQConfig.FANOUT_QUEUE_SMS)
    public void receiveSms(MessagePayload payload) {
        log.info("📥 [Fanout → SMS] 📱 Sending SMS notification: id={}, content='{}'",
                payload.getId(), payload.getContent());
        // Gửi SMS ở đây...
    }

    @RabbitListener(queues = RabbitMQConfig.FANOUT_QUEUE_PUSH)
    public void receivePush(MessagePayload payload) {
        log.info("📥 [Fanout → Push] 🔔 Sending push notification: id={}, content='{}'",
                payload.getId(), payload.getContent());
        // Gửi push notification ở đây...
    }
}
