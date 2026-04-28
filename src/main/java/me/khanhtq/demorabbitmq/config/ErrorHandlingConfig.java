package me.khanhtq.demorabbitmq.config;

import org.springframework.amqp.core.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * ═══════════════════════════════════════════════════════════
 * CẤU HÌNH ERROR HANDLING - RETRY LOOP + DEAD LETTER QUEUE
 * ═══════════════════════════════════════════════════════════
 *
 * RETRY FLOW (Scenario 1):
 *
 * Producer ──► [Retry Queue] ──► Consumer
 * ▲ │
 * │ exception?
 * │ basicNack(requeue=false)
 * │ │
 * │ ▼ (DLX)
 * │ [Parking Queue]
 * │ TTL = 5 giây
 * │ │
 * └────────────────┘ (DLX sau khi TTL hết)
 *
 * Sau 3 vòng retry:
 * Consumer đếm x-death >= 3
 * → publish thủ công tới DLQ
 * → basicAck message gốc
 *
 * CÁC TRƯỜNG HỢP MESSAGE VÀO DLQ:
 * 1. Retry quá giới hạn (consumer publish thủ công)
 * 2. Message TTL hết hạn (Scenario 2)
 * 3. Queue đạt max-length (Scenario 3)
 */
@Configuration
public class ErrorHandlingConfig {

    // ============================================================
    // DEAD LETTER EXCHANGE & QUEUE
    // ============================================================
    public static final String DL_EXCHANGE = "demo.dlx.exchange";
    public static final String DL_QUEUE = "demo.dlx.queue";
    public static final String DL_ROUTING_KEY = "dead-letter";

    @Bean
    public DirectExchange deadLetterExchange() {
        return new DirectExchange(DL_EXCHANGE);
    }

    @Bean
    public Queue deadLetterQueue() {
        return QueueBuilder.durable(DL_QUEUE).build();
    }

    @Bean
    public Binding deadLetterBinding(Queue deadLetterQueue, DirectExchange deadLetterExchange) {
        return BindingBuilder.bind(deadLetterQueue)
                .to(deadLetterExchange)
                .with(DL_ROUTING_KEY);
    }

    // ============================================================
    // SCENARIO 1: RETRY & DLQ
    // Consumer xử lý lỗi → retry 3 lần → nếu vẫn lỗi → DLQ
    // ============================================================
    public static final String ERROR_EXCHANGE = "demo.error.exchange";
    public static final String ERROR_RETRY_QUEUE = "demo.error.queue.retry";
    public static final String ERROR_RETRY_ROUTING_KEY = "error.retry";

    @Bean
    public DirectExchange errorExchange() {
        return new DirectExchange(ERROR_EXCHANGE);
    }

    /**
     * Retry Queue: DLX trỏ tới PARKING QUEUE (không phải DLQ!).
     *
     * Khi message bị reject (basicNack, requeue=false):
     * → DLX chuyển tới ERROR_EXCHANGE với routing key "error.parking"
     * → Message vào Parking Queue → đợi 5s TTL → quay lại Retry Queue
     *
     * Đây là mấu chốt của vòng retry loop.
     */
    @Bean
    public Queue errorRetryQueue() {
        return QueueBuilder.durable(ERROR_RETRY_QUEUE)
                .withArgument("x-dead-letter-exchange", ERROR_EXCHANGE) // → Error Exchange
                .withArgument("x-dead-letter-routing-key", ERROR_PARKING_ROUTING_KEY) // → Parking Queue
                .build();
    }

    @Bean
    public Binding errorRetryBinding(Queue errorRetryQueue, DirectExchange errorExchange) {
        return BindingBuilder.bind(errorRetryQueue)
                .to(errorExchange)
                .with(ERROR_RETRY_ROUTING_KEY);
    }

    // ============================================================
    // SCENARIO 2: MESSAGE TTL
    // Message tự động hết hạn sau N giây → chuyển vào DLQ
    // ============================================================
    public static final String ERROR_TTL_QUEUE = "demo.error.queue.ttl";
    public static final String ERROR_TTL_ROUTING_KEY = "error.ttl";

    /**
     * Queue với TTL = 10 giây.
     * Nếu message không được consume trong 10s → chuyển vào DLQ.
     */
    @Bean
    public Queue errorTtlQueue() {
        return QueueBuilder.durable(ERROR_TTL_QUEUE)
                .withArgument("x-message-ttl", 10000) // 10 seconds
                .withArgument("x-dead-letter-exchange", DL_EXCHANGE)
                .withArgument("x-dead-letter-routing-key", DL_ROUTING_KEY)
                .build();
    }

    @Bean
    public Binding errorTtlBinding(Queue errorTtlQueue, DirectExchange errorExchange) {
        return BindingBuilder.bind(errorTtlQueue)
                .to(errorExchange)
                .with(ERROR_TTL_ROUTING_KEY);
    }

    // ============================================================
    // SCENARIO 3: QUEUE MAX LENGTH (Queue đầy)
    // Khi queue đạt giới hạn → message mới tới bị đẩy ra DLQ
    // ============================================================
    public static final String ERROR_MAX_LENGTH_QUEUE = "demo.error.queue.max-length";
    public static final String ERROR_MAX_LENGTH_ROUTING_KEY = "error.max-length";

    /**
     * Queue chỉ chứa tối đa 3 messages.
     * Message thứ 4 trở đi → message đầu (cũ nhất) bị đẩy ra DLQ.
     */
    @Bean
    public Queue errorMaxLengthQueue() {
        return QueueBuilder.durable(ERROR_MAX_LENGTH_QUEUE)
                .withArgument("x-max-length", 3)
                .withArgument("x-overflow", "reject-publish-dlx")
                .withArgument("x-dead-letter-exchange", DL_EXCHANGE)
                .withArgument("x-dead-letter-routing-key", DL_ROUTING_KEY)
                .build();
    }

    @Bean
    public Binding errorMaxLengthBinding(Queue errorMaxLengthQueue, DirectExchange errorExchange) {
        return BindingBuilder.bind(errorMaxLengthQueue)
                .to(errorExchange)
                .with(ERROR_MAX_LENGTH_ROUTING_KEY);
    }

    // ============================================================
    // SCENARIO 4: DELAYED RETRY (retry sau N giây)
    // Message lỗi → đợi 5s trong parking queue → retry lại
    // ============================================================
    public static final String ERROR_PARKING_QUEUE = "demo.error.queue.parking";
    public static final String ERROR_PARKING_ROUTING_KEY = "error.parking";

    /**
     * Parking Queue: message nằm đây 5 giây,
     * sau đó tự chuyển ngược lại ERROR_EXCHANGE để retry.
     *
     * Flow: Main Queue → (lỗi) → Parking Queue → (5s TTL) → Main Queue (retry)
     */
    @Bean
    public Queue errorParkingQueue() {
        return QueueBuilder.durable(ERROR_PARKING_QUEUE)
                .withArgument("x-message-ttl", 5000) // đợi 5 giây
                .withArgument("x-dead-letter-exchange", ERROR_EXCHANGE) // quay lại error exchange
                .withArgument("x-dead-letter-routing-key", ERROR_RETRY_ROUTING_KEY) // vào retry queue
                .build();
    }

    @Bean
    public Binding errorParkingBinding(Queue errorParkingQueue, DirectExchange errorExchange) {
        return BindingBuilder.bind(errorParkingQueue)
                .to(errorExchange)
                .with(ERROR_PARKING_ROUTING_KEY);
    }
}
