package me.khanhtq.demorabbitmq.config;

import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.JacksonJsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Cấu hình RabbitMQ: Khai báo tất cả Exchange, Queue, Binding
 * cho 4 loại exchange: Direct, Fanout, Topic, Headers.
 *
 * ┌────────────────────────────────────────────────────────────┐
 * │ RABBITMQ EXCHANGES │
 * ├──────────────┬─────────────────────────────────────────────┤
 * │ Direct │ Route theo exact routing key │
 * │ Fanout │ Broadcast tới TẤT CẢ queue đã bind │
 * │ Topic │ Route theo pattern (*, #) │
 * │ Headers │ Route theo message headers (không dùng key) │
 * └──────────────┴─────────────────────────────────────────────┘
 */
@Configuration
public class RabbitMQConfig {

    // ============================================================
    // 1. DIRECT EXCHANGE
    // Route message tới queue có routing key KHỚP CHÍNH XÁC
    // ============================================================
    public static final String DIRECT_EXCHANGE = "demo.direct.exchange";
    public static final String DIRECT_QUEUE_ORDER = "demo.direct.queue.order";
    public static final String DIRECT_QUEUE_PAYMENT = "demo.direct.queue.payment";
    public static final String DIRECT_ROUTING_KEY_ORDER = "order";
    public static final String DIRECT_ROUTING_KEY_PAYMENT = "payment";

    @Bean
    public DirectExchange directExchange() {
        return new DirectExchange(DIRECT_EXCHANGE);
    }

    @Bean
    public Queue directQueueOrder() {
        return QueueBuilder.durable(DIRECT_QUEUE_ORDER).build();
    }

    @Bean
    public Queue directQueuePayment() {
        return QueueBuilder.durable(DIRECT_QUEUE_PAYMENT).build();
    }

    @Bean
    public Binding directBindingOrder(Queue directQueueOrder, DirectExchange directExchange) {
        return BindingBuilder.bind(directQueueOrder).to(directExchange).with(DIRECT_ROUTING_KEY_ORDER);
    }

    @Bean
    public Binding directBindingPayment(Queue directQueuePayment, DirectExchange directExchange) {
        return BindingBuilder.bind(directQueuePayment).to(directExchange).with(DIRECT_ROUTING_KEY_PAYMENT);
    }

    // ============================================================
    // 2. FANOUT EXCHANGE
    // Broadcast message tới TẤT CẢ queue đã bind, KHÔNG quan tâm routing key
    // ============================================================
    public static final String FANOUT_EXCHANGE = "demo.fanout.exchange";
    public static final String FANOUT_QUEUE_EMAIL = "demo.fanout.queue.email";
    public static final String FANOUT_QUEUE_SMS = "demo.fanout.queue.sms";
    public static final String FANOUT_QUEUE_PUSH = "demo.fanout.queue.push";

    @Bean
    public FanoutExchange fanoutExchange() {
        return new FanoutExchange(FANOUT_EXCHANGE);
    }

    @Bean
    public Queue fanoutQueueEmail() {
        return QueueBuilder.durable(FANOUT_QUEUE_EMAIL).build();
    }

    @Bean
    public Queue fanoutQueueSms() {
        return QueueBuilder.durable(FANOUT_QUEUE_SMS).build();
    }

    @Bean
    public Queue fanoutQueuePush() {
        return QueueBuilder.durable(FANOUT_QUEUE_PUSH).build();
    }

    @Bean
    public Binding fanoutBindingEmail(Queue fanoutQueueEmail, FanoutExchange fanoutExchange) {
        return BindingBuilder.bind(fanoutQueueEmail).to(fanoutExchange);
    }

    @Bean
    public Binding fanoutBindingSms(Queue fanoutQueueSms, FanoutExchange fanoutExchange) {
        return BindingBuilder.bind(fanoutQueueSms).to(fanoutExchange);
    }

    @Bean
    public Binding fanoutBindingPush(Queue fanoutQueuePush, FanoutExchange fanoutExchange) {
        return BindingBuilder.bind(fanoutQueuePush).to(fanoutExchange);
    }

    // ============================================================
    // 3. TOPIC EXCHANGE
    // Route message theo PATTERN trong routing key
    // * (star) = khớp đúng 1 từ
    // # (hash) = khớp 0 hoặc nhiều từ
    // Ví dụ: log.info.order → khớp "log.*.order" và "log.#"
    // ============================================================
    public static final String TOPIC_EXCHANGE = "demo.topic.exchange";
    public static final String TOPIC_QUEUE_ALL_LOGS = "demo.topic.queue.all-logs";
    public static final String TOPIC_QUEUE_ERROR_LOGS = "demo.topic.queue.error-logs";
    public static final String TOPIC_QUEUE_ORDER_LOGS = "demo.topic.queue.order-logs";
    public static final String TOPIC_ROUTING_KEY_ALL = "log.#";
    public static final String TOPIC_ROUTING_KEY_ERROR = "log.error.*";
    public static final String TOPIC_ROUTING_KEY_ORDER = "log.*.order";

    @Bean
    public TopicExchange topicExchange() {
        return new TopicExchange(TOPIC_EXCHANGE);
    }

    @Bean
    public Queue topicQueueAllLogs() {
        return QueueBuilder.durable(TOPIC_QUEUE_ALL_LOGS).build();
    }

    @Bean
    public Queue topicQueueErrorLogs() {
        return QueueBuilder.durable(TOPIC_QUEUE_ERROR_LOGS).build();
    }

    @Bean
    public Queue topicQueueOrderLogs() {
        return QueueBuilder.durable(TOPIC_QUEUE_ORDER_LOGS).build();
    }

    @Bean
    public Binding topicBindingAll(Queue topicQueueAllLogs, TopicExchange topicExchange) {
        return BindingBuilder.bind(topicQueueAllLogs).to(topicExchange).with(TOPIC_ROUTING_KEY_ALL);
    }

    @Bean
    public Binding topicBindingError(Queue topicQueueErrorLogs, TopicExchange topicExchange) {
        return BindingBuilder.bind(topicQueueErrorLogs).to(topicExchange).with(TOPIC_ROUTING_KEY_ERROR);
    }

    @Bean
    public Binding topicBindingOrder(Queue topicQueueOrderLogs, TopicExchange topicExchange) {
        return BindingBuilder.bind(topicQueueOrderLogs).to(topicExchange).with(TOPIC_ROUTING_KEY_ORDER);
    }

    // ============================================================
    // 4. HEADERS EXCHANGE
    // Route message dựa trên HEADERS của message, KHÔNG dùng routing key
    // whereAll = tất cả headers phải khớp (AND)
    // whereAny = bất kỳ header nào khớp (OR)
    // ============================================================
    public static final String HEADERS_EXCHANGE = "demo.headers.exchange";
    public static final String HEADERS_QUEUE_REPORT_PDF = "demo.headers.queue.report-pdf";
    public static final String HEADERS_QUEUE_REPORT_ANY = "demo.headers.queue.report-any";

    @Bean
    public HeadersExchange headersExchange() {
        return new HeadersExchange(HEADERS_EXCHANGE);
    }

    @Bean
    public Queue headersQueueReportPdf() {
        return QueueBuilder.durable(HEADERS_QUEUE_REPORT_PDF).build();
    }

    @Bean
    public Queue headersQueueReportAny() {
        return QueueBuilder.durable(HEADERS_QUEUE_REPORT_ANY).build();
    }

    /**
     * whereAll: message phải CÓ CẢ 2 header keys:
     * - type (tồn tại)
     * - format (tồn tại)
     * Sử dụng exist() vì chỉ kiểm tra key có tồn tại, không kiểm tra value.
     */
    @Bean
    public Binding headersBindingPdf(Queue headersQueueReportPdf, HeadersExchange headersExchange) {
        return BindingBuilder.bind(headersQueueReportPdf)
                .to(headersExchange)
                .whereAll("type", "format")
                .exist();
    }

    /**
     * whereAny: message chỉ cần có BẤT KỲ 1 trong 2 headers:
     * - type = report
     * - format = excel
     */
    @Bean
    public Binding headersBindingAny(Queue headersQueueReportAny, HeadersExchange headersExchange) {
        return BindingBuilder.bind(headersQueueReportAny)
                .to(headersExchange)
                .whereAny("type", "format")
                .exist();
    }

    // ============================================================
    // MESSAGE CONVERTER - Sử dụng Jackson JSON
    // ============================================================

    @Bean
    public MessageConverter jsonMessageConverter() {
        return new JacksonJsonMessageConverter();
    }

    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory,
            MessageConverter jsonMessageConverter) {
        RabbitTemplate rabbitTemplate = new RabbitTemplate(connectionFactory);
        rabbitTemplate.setMessageConverter(jsonMessageConverter);
        return rabbitTemplate;
    }
}
