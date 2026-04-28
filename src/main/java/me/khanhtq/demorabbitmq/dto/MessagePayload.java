package me.khanhtq.demorabbitmq.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.LocalDateTime;

/**
 * DTO chung cho tất cả message được gửi qua RabbitMQ.
 * Sử dụng Serializable để có thể serialize/deserialize qua AMQP.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class MessagePayload implements Serializable {

    /** ID duy nhất của message */
    private String id;

    /** Nội dung message */
    private String content;

    /** Loại exchange đã sử dụng để gửi */
    private String exchangeType;

    /** Routing key đã sử dụng */
    private String routingKey;

    /** Thời gian gửi */
    private LocalDateTime timestamp;
}
