package me.khanhtq.demorabbitmq.config;

import com.rabbitmq.client.ShutdownSignalException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.Connection;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.connection.ConnectionListener;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * ═══════════════════════════════════════════════════════════
 * CONNECTION RECOVERY — LOGGING & MONITORING
 * ═══════════════════════════════════════════════════════════
 *
 * Ghi log cho các sự kiện kết nối RabbitMQ:
 *
 * 🟢 CONNECTION CREATED — khi kết nối mới được thiết lập
 * 🔴 CONNECTION CLOSED — khi kết nối bị đóng
 * 🔴 CONNECTION SHUTDOWN — khi kết nối bị mất (mạng đứt, broker crash)
 *
 * RabbitMQ Java Client có automaticRecovery=true MẶC ĐỊNH:
 * → Mất kết nối → client tự reconnect mỗi ~5 giây
 * → Sau reconnect → Consumer listener containers tự restart
 * → Connection Listener sẽ ghi log 🟢 khi reconnect thành công
 *
 * CÁCH TEST:
 * 1. Chạy app bình thường
 * 2. Dừng RabbitMQ: docker-compose stop
 * → Console: 🔴 CONNECTION SHUTDOWN
 * → Console: (Spring AMQP retry reconnect logs)
 * 3. Khởi động lại: docker-compose start
 * → Console: 🟢 CONNECTION CREATED
 * → Consumers tự động hoạt động trở lại!
 */
@Slf4j
@Configuration
public class ConnectionRecoveryConfig {

    /**
     * ──────────────────────────────────────────────
     * CONNECTION LISTENER
     * ──────────────────────────────────────────────
     * Đăng ký listener trên CachingConnectionFactory
     * để ghi log mỗi khi kết nối thay đổi trạng thái.
     */
    @Bean
    public ConnectionListener rabbitConnectionListener(ConnectionFactory connectionFactory) {
        ConnectionListener listener = new ConnectionListener() {

            @Override
            public void onCreate(Connection connection) {
                log.info("🟢 ═══════════════════════════════════════════════");
                log.info("🟢  RABBITMQ CONNECTION CREATED");
                log.info("🟢  Connection: {}", connection);
                log.info("🟢 ═══════════════════════════════════════════════");
            }

            @Override
            public void onClose(Connection connection) {
                log.warn("🔴 ═══════════════════════════════════════════════");
                log.warn("🔴  RABBITMQ CONNECTION CLOSED");
                log.warn("🔴  Connection: {}", connection);
                log.warn("🔴 ═══════════════════════════════════════════════");
            }

            @Override
            public void onShutDown(ShutdownSignalException signal) {
                if (signal.isInitiatedByApplication()) {
                    log.info("🔵 [Connection] Shutdown initiated by application (graceful)");
                } else {
                    log.error("🔴 ═══════════════════════════════════════════════");
                    log.error("🔴  CONNECTION SHUTDOWN (unexpected!)");
                    log.error("🔴  Reason: {}", signal.getReason());
                    log.error("🔴  → RabbitMQ Client sẽ tự reconnect...");
                    log.error("🔴 ═══════════════════════════════════════════════");
                }
            }

            @Override
            public void onFailed(Exception exception) {
                log.error("🔴 ═══════════════════════════════════════════════");
                log.error("🔴  CONNECTION FAILED");
                log.error("�  Error: {}", exception.getMessage());
                log.error("🔴  → Kiểm tra RabbitMQ đã chạy chưa?");
                log.error("🔴  → docker-compose up -d");
                log.error("� ═══════════════════════════════════════════════");
            }
        };

        // Đăng ký listener vào CachingConnectionFactory
        if (connectionFactory instanceof CachingConnectionFactory cachingCf) {
            cachingCf.addConnectionListener(listener);
            log.info("📡 [Config] ConnectionListener registered on CachingConnectionFactory");
        }

        return listener;
    }
}
