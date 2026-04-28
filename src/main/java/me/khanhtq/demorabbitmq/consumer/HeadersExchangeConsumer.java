package me.khanhtq.demorabbitmq.consumer;

import lombok.extern.slf4j.Slf4j;
import me.khanhtq.demorabbitmq.config.RabbitMQConfig;
import me.khanhtq.demorabbitmq.dto.MessagePayload;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/**
 * ═══════════════════════════════════════════════════════════
 * HEADERS EXCHANGE CONSUMER
 * ═══════════════════════════════════════════════════════════
 *
 * Lắng nghe 2 queue với điều kiện matching khác nhau:
 *
 * ┌──────────────────────────────────────────────────────────────────────┐
 * │ Queue │ Match Type │ Headers Required │
 * ├──────────────────────────────────────────────────────────────────────┤
 * │ report-pdf │ whereAll │ type=report AND format=pdf │
 * │ │ │ → Chỉ nhận khi CẢ 2 headers đều khớp │
 * ├──────────────────────────────────────────────────────────────────────┤
 * │ report-any │ whereAny │ type=report OR format=excel │
 * │ │ │ → Nhận khi BẤT KỲ header nào khớp │
 * └──────────────────────────────────────────────────────────────────────┘
 */
@Slf4j
@Component
public class HeadersExchangeConsumer {

    /**
     * Chỉ nhận message khi CẢ 2 headers khớp (whereAll):
     * - type = report
     * - format = pdf
     */
    @RabbitListener(queues = RabbitMQConfig.HEADERS_QUEUE_REPORT_PDF)
    public void receiveReportPdf(MessagePayload payload) {
        log.info("📥 [Headers → Report PDF] 📄 Received PDF report: id={}, content='{}'",
                payload.getId(), payload.getContent());
        // Xử lý tạo/xử lý báo cáo PDF ở đây...
    }

    /**
     * Nhận message khi BẤT KỲ header nào tồn tại (whereAny):
     * - type exists
     * - format exists
     */
    @RabbitListener(queues = RabbitMQConfig.HEADERS_QUEUE_REPORT_ANY)
    public void receiveReportAny(MessagePayload payload) {
        log.info("📥 [Headers → Report Any] 📊 Received report (any match): id={}, content='{}'",
                payload.getId(), payload.getContent());
        // Xử lý báo cáo chung ở đây...
    }
}
