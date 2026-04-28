package me.khanhtq.demorabbitmq.consumer;

import lombok.extern.slf4j.Slf4j;
import me.khanhtq.demorabbitmq.config.AdvancedErrorConfig;
import me.khanhtq.demorabbitmq.dto.MessagePayload;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * ═══════════════════════════════════════════════════════════
 * ADVANCED ERROR SCENARIOS CONSUMER
 * ═══════════════════════════════════════════════════════════
 *
 * ┌──────────────────────────────────────────────────────────┐
 * │ Scenario │ Cơ chế xử lý │
 * ├──────────────────────────────────────────────────────────┤
 * │ Prefetch/QoS │ prefetch=3, consumer xử lý chậm │
 * │ │ (2s mỗi msg). RabbitMQ chỉ gửi │
 * │ │ tối đa 3 msg chưa ACK cùng lúc. │
 * ├──────────────────────────────────────────────────────────┤
 * │ Idempotency │ Kiểm tra message ID trong Set. │
 * │ │ Nếu đã xử lý → bỏ qua (skip). │
 * │ │ Prod: dùng DB / Redis thay Set. │
 * ├──────────────────────────────────────────────────────────┤
 * │ Message Ordering │ 3 concurrent consumers với thời │
 * │ │ gian xử lý ngẫu nhiên → thứ tự │
 * │ │ hoàn thành bị đảo lộn. │
 * └──────────────────────────────────────────────────────────┘
 */
@Slf4j
@Component
public class AdvancedErrorConsumer {

    /**
     * ═══════════════════════════════════════════════
     * PREFETCH / QoS CONSUMER
     * ═══════════════════════════════════════════════
     *
     * prefetch = 3 (cấu hình trong containerFactory):
     * → RabbitMQ chỉ gửi tối đa 3 messages chưa ACK cho consumer này.
     * → Khi consumer ACK 1 msg → RabbitMQ mới gửi thêm 1 msg.
     *
     * Consumer xử lý chậm (2 giây mỗi msg) để bạn quan sát:
     * - Trên RabbitMQ Management UI:
     * + "Unacked" = 3 (bằng prefetch)
     * + "Ready" = 7 (10 - 3 = 7 msg đang đợi trong queue)
     *
     * NẾU KHÔNG có prefetch (hoặc prefetch quá lớn):
     * → Consumer nhận HẾT 10 msg vào bộ nhớ → có thể OOM nếu lượng msg lớn
     * → Queue hiển thị Ready=0, Unacked=10
     *
     * BEST PRACTICE:
     * - Workload nặng: prefetch = 1
     * - Workload nhẹ: prefetch = 10-50
     * - I/O-bound work: prefetch = 10-20
     */
    @RabbitListener(queues = AdvancedErrorConfig.PREFETCH_QUEUE, concurrency = "1" // 1 consumer duy nhất để thấy rõ
                                                                                   // prefetch
    )
    public void receivePrefetch(MessagePayload payload) throws InterruptedException {
        log.info("📥 [Prefetch] Received: id={}, content='{}' → processing (2s)...",
                payload.getId(), payload.getContent());

        // Giả lập xử lý chậm — 2 giây mỗi message
        Thread.sleep(2000);

        log.info("✅ [Prefetch] Done: id={}", payload.getId());
    }

    /**
     * ═══════════════════════════════════════════════
     * IDEMPOTENCY CONSUMER — CHỐNG TRÙNG MESSAGE
     * ═══════════════════════════════════════════════
     *
     * Trong hệ thống phân tán, RabbitMQ theo nguyên tắc
     * "At-least-once delivery" (gửi ít nhất 1 lần).
     * → Message CÓ THỂ ĐẾN TRÙNG vì:
     * 1. Producer gửi lại (mạng đứt trước khi nhận ACK)
     * 2. Consumer crash trước khi ACK → RabbitMQ gửi lại
     *
     * → Consumer PHẢI TỰ đảm bảo idempotency.
     *
     * CÁCH TRIỂN KHAI (từ đơn giản → production):
     *
     * 1. In-memory Set (demo này):
     * processedIds.add(id) → nếu đã có → skip
     * ⚠️ Chỉ dùng cho demo, mất data khi restart.
     *
     * 2. Database (production):
     * INSERT INTO processed_messages (message_id, processed_at)
     * ON CONFLICT (message_id) DO NOTHING;
     *
     * 3. Redis (high-performance):
     * SETNX message:{id} 1 EX 86400
     * → Nếu key đã tồn tại → skip
     * → TTL 24h tự xóa key cũ
     */
    private final Set<String> processedIds = ConcurrentHashMap.newKeySet();

    @RabbitListener(queues = AdvancedErrorConfig.IDEMPOTENT_QUEUE)
    public void receiveIdempotent(MessagePayload payload) {
        String messageId = payload.getId();

        // Kiểm tra đã xử lý chưa
        if (!processedIds.add(messageId)) {
            // add() trả false nếu ID đã tồn tại
            log.warn("⚠️ [Idempotent] DUPLICATE DETECTED! id={} → SKIP (đã xử lý trước đó)",
                    messageId);
            return;
        }

        // Xử lý bình thường (lần đầu)
        log.info("✅ [Idempotent] FIRST TIME processing: id={}, content='{}'",
                messageId, payload.getContent());

        // Trong production: lưu messageId vào DB/Redis ở đây
    }

    /**
     * ═══════════════════════════════════════════════
     * MESSAGE ORDERING CONSUMER — THỨ TỰ BỊ ĐẢO
     * ═══════════════════════════════════════════════
     *
     * ⚠️ concurrency = "3" → 3 consumer threads xử lý song song.
     *
     * Mỗi consumer mất thời gian NGẪU NHIÊN (0-3 giây).
     * → Msg thứ tự 1 có thể xử lý xong SAU msg thứ tự 5.
     *
     * THỨ TỰ CHỈ ĐƯỢC ĐẢM BẢO KHI:
     * - 1 Queue + 1 Consumer duy nhất
     * - HOẶC dùng Consistent Hashing Exchange
     * (route theo key → cùng key luôn vào cùng queue)
     *
     * KẾT QUẢ DEMO (ví dụ):
     * Gửi: SEQ-1, SEQ-2, SEQ-3, SEQ-4, SEQ-5, SEQ-6, SEQ-7, SEQ-8
     * Xong: SEQ-3, SEQ-1, SEQ-5, SEQ-2, SEQ-7, SEQ-4, SEQ-8, SEQ-6
     * ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
     * Thứ tự hoàn thành HOÀN TOÀN NGẪU NHIÊN!
     */
    private final Random random = new Random();

    @RabbitListener(queues = AdvancedErrorConfig.ORDERING_QUEUE, concurrency = "3" // 3 consumer song song!
    )
    public void receiveOrdering(MessagePayload payload) throws InterruptedException {
        String threadName = Thread.currentThread().getName();
        int processingTime = random.nextInt(3000); // 0-3 giây ngẫu nhiên

        log.info("📥 [Ordering] {} received {} → processing ({}ms)...",
                threadName, payload.getId(), processingTime);

        // Xử lý mất thời gian ngẫu nhiên
        Thread.sleep(processingTime);

        log.info("✅ [Ordering] {} DONE {} (took {}ms)",
                threadName, payload.getId(), processingTime);
    }
}
