package me.khanhtq.demorabbitmq.config;

import org.springframework.amqp.core.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * ═══════════════════════════════════════════════════════════
 * CẤU HÌNH ADVANCED ERROR SCENARIOS
 * ═══════════════════════════════════════════════════════════
 *
 * Bổ sung các kịch bản nâng cao:
 *
 * ┌─────────────────────────────────────────────────────────┐
 * │ Scenario │ Cơ chế │
 * ├─────────────────────────────────────────────────────────┤
 * │ Prefetch/QoS │ Giới hạn msg chưa ACK tại consumer │
 * │ Idempotency │ Chống xử lý trùng bằng unique ID │
 * │ Message Ordering│ FIFO chỉ đảm bảo với 1 consumer │
 * └─────────────────────────────────────────────────────────┘
 */
@Configuration
public class AdvancedErrorConfig {

    // ============================================================
    // SCENARIO: PREFETCH / QoS
    // Giới hạn số message Consumer được giữ cùng lúc
    // ============================================================
    public static final String PREFETCH_EXCHANGE = "demo.prefetch.exchange";
    public static final String PREFETCH_QUEUE = "demo.prefetch.queue";
    public static final String PREFETCH_ROUTING_KEY = "prefetch";

    @Bean
    public DirectExchange prefetchExchange() {
        return new DirectExchange(PREFETCH_EXCHANGE);
    }

    @Bean
    public Queue prefetchQueue() {
        return QueueBuilder.durable(PREFETCH_QUEUE).build();
    }

    @Bean
    public Binding prefetchBinding(Queue prefetchQueue, DirectExchange prefetchExchange) {
        return BindingBuilder.bind(prefetchQueue)
                .to(prefetchExchange)
                .with(PREFETCH_ROUTING_KEY);
    }

    // ============================================================
    // SCENARIO: IDEMPOTENCY (Chống trùng)
    // Consumer phải tự đảm bảo xử lý mỗi message đúng 1 lần
    // ============================================================
    public static final String IDEMPOTENT_EXCHANGE = "demo.idempotent.exchange";
    public static final String IDEMPOTENT_QUEUE = "demo.idempotent.queue";
    public static final String IDEMPOTENT_ROUTING_KEY = "idempotent";

    @Bean
    public DirectExchange idempotentExchange() {
        return new DirectExchange(IDEMPOTENT_EXCHANGE);
    }

    @Bean
    public Queue idempotentQueue() {
        return QueueBuilder.durable(IDEMPOTENT_QUEUE).build();
    }

    @Bean
    public Binding idempotentBinding(Queue idempotentQueue, DirectExchange idempotentExchange) {
        return BindingBuilder.bind(idempotentQueue)
                .to(idempotentExchange)
                .with(IDEMPOTENT_ROUTING_KEY);
    }

    // ============================================================
    // SCENARIO: MESSAGE ORDERING
    // Demo thứ tự bị đảo lộn khi có > 1 consumer
    // ============================================================
    public static final String ORDERING_EXCHANGE = "demo.ordering.exchange";
    public static final String ORDERING_QUEUE = "demo.ordering.queue";
    public static final String ORDERING_ROUTING_KEY = "ordering";

    @Bean
    public DirectExchange orderingExchange() {
        return new DirectExchange(ORDERING_EXCHANGE);
    }

    @Bean
    public Queue orderingQueue() {
        return QueueBuilder.durable(ORDERING_QUEUE).build();
    }

    @Bean
    public Binding orderingBinding(Queue orderingQueue, DirectExchange orderingExchange) {
        return BindingBuilder.bind(orderingQueue)
                .to(orderingExchange)
                .with(ORDERING_ROUTING_KEY);
    }
}
