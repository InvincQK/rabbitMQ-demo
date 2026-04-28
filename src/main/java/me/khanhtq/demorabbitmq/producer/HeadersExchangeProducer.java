package me.khanhtq.demorabbitmq.producer;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import me.khanhtq.demorabbitmq.config.RabbitMQConfig;
import me.khanhtq.demorabbitmq.dto.MessagePayload;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.UUID;

/**
 * ═══════════════════════════════════════════════════════════
 * HEADERS EXCHANGE PRODUCER
 * ═══════════════════════════════════════════════════════════
 *
 * Headers Exchange route message dựa vào HEADERS của message,
 * KHÔNG sử dụng routing key.
 *
 * Có 2 kiểu matching:
 * - whereAll (x-match = all): TẤT CẢ headers phải khớp
 * - whereAny (x-match = any): BẤT KỲ header nào khớp
 *
 * Ví dụ binding "whereAll" với headers {type=report, format=pdf}:
 * Message headers {type=report, format=pdf} → Khớp ✓
 * Message headers {type=report, format=excel} → Không khớp ✗
 * Message headers {type=report} → Không khớp ✗
 *
 * Use case: Routing phức tạp dựa trên metadata của message,
 * khi routing key đơn giản không đủ diễn đạt điều kiện.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class HeadersExchangeProducer {

    private final RabbitTemplate rabbitTemplate;
    private final MessageConverter jsonMessageConverter;

    /**
     * Gửi message với custom headers tới Headers Exchange.
     *
     * @param headers Map các header key-value để routing
     * @param content Nội dung message
     */
    public MessagePayload sendWithHeaders(Map<String, String> headers, String content) {
        MessagePayload payload = MessagePayload.builder()
                .id(UUID.randomUUID().toString())
                .content(content)
                .exchangeType("HEADERS")
                .routingKey("(not used - routed by headers: " + headers + ")")
                .timestamp(LocalDateTime.now())
                .build();

        // Convert payload thành AMQP Message sử dụng Jackson
        Message message = jsonMessageConverter.toMessage(payload, new MessageProperties());

        // Thêm custom headers vào message properties
        headers.forEach((key, value) -> message.getMessageProperties().setHeader(key, value));

        // Routing key = "" vì Headers Exchange KHÔNG sử dụng routing key
        rabbitTemplate.send(RabbitMQConfig.HEADERS_EXCHANGE, "", message);

        log.info("📤 [Headers] Sent with headers={}: {}", headers, payload);
        return payload;
    }
}
