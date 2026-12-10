package com.minishop.notification.observability;

import org.slf4j.MDC;

import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Correlation ID = "mã vụ việc": 1 giá trị cho CẢ luồng nghiệp vụ (HTTP → order → Kafka → inventory → ... → notification).
 * Lưu trong MDC của SLF4J → mọi dòng log trên thread hiện tại tự có {@code [cid=...]} (xem logging.pattern.correlation).
 *
 * <p>Cùng 1 class được copy sang mỗi service (giống outbox/idempotency) — xem CLAUDE.md "Current state".
 */
public final class Correlation {

    public static final String HTTP_HEADER = "X-Correlation-Id";
    public static final String KAFKA_HEADER = "correlationId";
    public static final String MDC_KEY = "correlationId";

    /** Chỉ chấp nhận ký tự an toàn, tối đa 64: header do client gửi → không tin tưởng (chống log injection). */
    private static final Pattern VALID = Pattern.compile("[A-Za-z0-9._-]{1,64}");

    private Correlation() {
    }

    /** correlationId của thread hiện tại, hoặc null. */
    public static String current() {
        return MDC.get(MDC_KEY);
    }

    /** Giá trị hợp lệ thì giữ, không thì sinh mới. */
    public static String sanitizeOrNew(String candidate) {
        return candidate != null && VALID.matcher(candidate).matches() ? candidate : UUID.randomUUID().toString();
    }

    /**
     * Gắn correlationId vào thread hiện tại cho tới khi đóng scope (try-with-resources).
     * Khôi phục giá trị CŨ khi đóng — thread của Kafka listener/HTTP được tái sử dụng, không được để "rò" sang việc sau.
     */
    public static Scope bind(String correlationId) {
        String previous = MDC.get(MDC_KEY);
        if (correlationId == null) {
            MDC.remove(MDC_KEY);
        } else {
            MDC.put(MDC_KEY, correlationId);
        }
        return () -> {
            if (previous == null) {
                MDC.remove(MDC_KEY);
            } else {
                MDC.put(MDC_KEY, previous);
            }
        };
    }

    @FunctionalInterface
    public interface Scope extends AutoCloseable {
        @Override
        void close();
    }
}
