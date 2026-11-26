package com.minishop.gateway;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Điểm SINH correlationId: mọi request vào hệ thống đều đi qua đây (Phase 5).
 * <ul>
 *   <li>Client đã gửi {@code X-Correlation-Id} hợp lệ → giữ nguyên (client tự truy vết được).</li>
 *   <li>Không có / không hợp lệ → sinh UUID mới. Header từ bên ngoài = dữ liệu KHÔNG tin cậy: chỉ nhận ký tự an toàn, ≤ 64.</li>
 *   <li>Gắn vào request gửi xuống service và vào response trả về client.</li>
 * </ul>
 * GlobalFilter áp dụng cho MỌI route, không cần khai báo trong YAML.
 */
@Component
class CorrelationIdGlobalFilter implements GlobalFilter, Ordered {

    static final String HEADER = "X-Correlation-Id";
    private static final Pattern VALID = Pattern.compile("[A-Za-z0-9._-]{1,64}");
    private static final Logger log = LoggerFactory.getLogger(CorrelationIdGlobalFilter.class);

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        String incoming = exchange.getRequest().getHeaders().getFirst(HEADER);
        String correlationId = incoming != null && VALID.matcher(incoming).matches() ? incoming : UUID.randomUUID().toString();

        ServerHttpRequest request = exchange.getRequest().mutate()
                .headers(h -> h.set(HEADER, correlationId))   // set = THAY THẾ giá trị không hợp lệ của client
                .build();
        // beforeCommit: đặt header ngay trước khi gửi response → ghi đè giá trị (nếu có) từ service phía sau, không bị nhân đôi
        exchange.getResponse().beforeCommit(() -> {
            exchange.getResponse().getHeaders().set(HEADER, correlationId);
            return Mono.empty();
        });

        log.info("→ {} {} cid={}", request.getMethod(), request.getURI().getRawPath(), correlationId);
        return chain.filter(exchange.mutate().request(request).build());
    }

    /** Chạy TRƯỚC mọi filter khác (kể cả filter định tuyến). */
    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE;
    }
}
