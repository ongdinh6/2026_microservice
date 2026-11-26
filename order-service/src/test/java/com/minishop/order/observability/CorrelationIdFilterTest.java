package com.minishop.order.observability;

import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/** Unit test thuần: không Spring context. */
class CorrelationIdFilterTest {

    private final CorrelationIdFilter filter = new CorrelationIdFilter();

    @Test
    void usesIncomingHeaderInMdcDuringRequestAndClearsAfter() throws Exception {
        var request = new MockHttpServletRequest("GET", "/api/orders/1");
        request.addHeader(Correlation.HTTP_HEADER, "abc-123");
        var response = new MockHttpServletResponse();
        var seenInsideRequest = new AtomicReference<String>();

        filter.doFilter(request, response, new MockFilterChain() {
            @Override
            public void doFilter(jakarta.servlet.ServletRequest req, jakarta.servlet.ServletResponse res) {
                seenInsideRequest.set(MDC.get(Correlation.MDC_KEY));
            }
        });

        assertThat(seenInsideRequest.get()).isEqualTo("abc-123");
        assertThat(response.getHeader(Correlation.HTTP_HEADER)).isEqualTo("abc-123");
        assertThat(MDC.get(Correlation.MDC_KEY)).as("không rò MDC sang request sau trên cùng thread").isNull();
    }

    @Test
    void generatesIdWhenMissingOrUnsafe() throws Exception {
        var missing = new MockHttpServletResponse();
        filter.doFilter(new MockHttpServletRequest(), missing, new MockFilterChain());

        var unsafeRequest = new MockHttpServletRequest();
        unsafeRequest.addHeader(Correlation.HTTP_HEADER, "line1\nFAKE LOG LINE");
        var unsafe = new MockHttpServletResponse();
        filter.doFilter(unsafeRequest, unsafe, new MockFilterChain());

        assertThat(missing.getHeader(Correlation.HTTP_HEADER)).matches("[0-9a-f-]{36}");
        assertThat(unsafe.getHeader(Correlation.HTTP_HEADER)).matches("[0-9a-f-]{36}");
    }

    @Test
    void bindRestoresPreviousValue() {
        try (Correlation.Scope outer = Correlation.bind("outer")) {
            try (Correlation.Scope inner = Correlation.bind("inner")) {
                assertThat(Correlation.current()).isEqualTo("inner");
            }
            assertThat(Correlation.current()).isEqualTo("outer");
        }
        assertThat(Correlation.current()).isNull();
    }
}
