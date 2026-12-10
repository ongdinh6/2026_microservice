package com.minishop.notification.observability;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;

/**
 * Mỗi HTTP request: lấy {@code X-Correlation-Id} (gateway đã gắn) hoặc sinh mới nếu gọi thẳng service,
 * đưa vào MDC trong suốt request và trả lại cho client ở response header.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class CorrelationIdFilter extends OncePerRequestFilter {

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String correlationId = Correlation.sanitizeOrNew(request.getHeader(Correlation.HTTP_HEADER));
        response.setHeader(Correlation.HTTP_HEADER, correlationId);
        try (Correlation.Scope ignored = Correlation.bind(correlationId)) {
            chain.doFilter(request, response);
        }
    }
}
