package me.khanhtq.demorabbitmq.consumer;

import lombok.extern.slf4j.Slf4j;
import me.khanhtq.demorabbitmq.config.RabbitMQConfig;
import me.khanhtq.demorabbitmq.dto.MessagePayload;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/**
 * ═══════════════════════════════════════════════════════════
 * TOPIC EXCHANGE CONSUMER
 * ═══════════════════════════════════════════════════════════
 *
 * Lắng nghe 3 queue với các pattern khác nhau:
 *
 * ┌─────────────────────────────────────────────────────────────────┐
 * │ Queue │ Pattern │ Matches │
 * ├─────────────────┼───────────────┼──────────────────────────────┤
 * │ all-logs │ log.# │ log.info.order │
 * │ │ │ log.error.payment │
 * │ │ │ log.warn.user.auth │
 * ├─────────────────┼───────────────┼──────────────────────────────┤
 * │ error-logs │ log.error.* │ log.error.order │
 * │ │ │ log.error.payment │
 * │ │ │ ✗ log.info.order │
 * ├─────────────────┼───────────────┼──────────────────────────────┤
 * │ order-logs │ log.*.order │ log.info.order │
 * │ │ │ log.error.order │
 * │ │ │ ✗ log.error.payment │
 * └─────────────────┴───────────────┴──────────────────────────────┘
 */
@Slf4j
@Component
public class TopicExchangeConsumer {

    /**
     * Nhận TẤT CẢ log messages (pattern: log.#)
     * # khớp 0 hoặc nhiều từ → nhận mọi message bắt đầu bằng "log."
     */
    @RabbitListener(queues = RabbitMQConfig.TOPIC_QUEUE_ALL_LOGS)
    public void receiveAllLogs(MessagePayload payload) {
        log.info("📥 [Topic → All Logs] 📋 routingKey='{}', content='{}'",
                payload.getRoutingKey(), payload.getContent());
    }

    /**
     * Chỉ nhận ERROR log messages (pattern: log.error.*)
     * * khớp đúng 1 từ → chỉ nhận "log.error.{module}"
     */
    @RabbitListener(queues = RabbitMQConfig.TOPIC_QUEUE_ERROR_LOGS)
    public void receiveErrorLogs(MessagePayload payload) {
        log.info("📥 [Topic → Error Logs] 🔴 routingKey='{}', content='{}'",
                payload.getRoutingKey(), payload.getContent());
    }

    /**
     * Chỉ nhận ORDER log messages (pattern: log.*.order)
     * * khớp đúng 1 từ → chỉ nhận "log.{severity}.order"
     */
    @RabbitListener(queues = RabbitMQConfig.TOPIC_QUEUE_ORDER_LOGS)
    public void receiveOrderLogs(MessagePayload payload) {
        log.info("📥 [Topic → Order Logs] 📦 routingKey='{}', content='{}'",
                payload.getRoutingKey(), payload.getContent());
    }
}
