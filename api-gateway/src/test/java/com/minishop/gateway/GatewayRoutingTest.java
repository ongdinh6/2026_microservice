package com.minishop.gateway;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Gateway thật + 3 "service giả" (HttpServer của JDK) trả về tên của chính nó và path nhận được.
 * Kiểm tra: mỗi path đi đúng service, path giữ nguyên, query giữ nguyên, path lạ → 404.
 * Không cần Docker.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class GatewayRoutingTest {

    static final HttpServer ORDER = stub("order-service");
    static final HttpServer INVENTORY = stub("inventory-service");
    static final HttpServer NOTIFICATION = stub("notification-service");
    static final HttpServer PAYMENT = stub("payment-service");

    @DynamicPropertySource
    static void serviceUrls(DynamicPropertyRegistry registry) {
        registry.add("services.order.url", () -> url(ORDER));
        registry.add("services.inventory.url", () -> url(INVENTORY));
        registry.add("services.notification.url", () -> url(NOTIFICATION));
        registry.add("services.payment.url", () -> url(PAYMENT));
    }

    @AfterAll
    static void stopStubs() {
        List.of(ORDER, INVENTORY, NOTIFICATION, PAYMENT).forEach(s -> s.stop(0));
    }

    @Autowired
    Environment env;

    HttpClient http;
    String gateway;

    @BeforeEach
    void setUp() {
        http = HttpClient.newHttpClient();
        gateway = "http://localhost:" + env.getProperty("local.server.port");
    }

    @Test
    void ordersGoToOrderService() throws Exception {
        assertThat(get("/api/orders/123").body()).isEqualTo("order-service GET /api/orders/123");
    }

    @Test
    void createOrderPostIsForwardedWithBody() throws Exception {
        HttpResponse<String> res = http.send(HttpRequest.newBuilder(URI.create(gateway + "/api/orders"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"quantity\":1}")).build(), HttpResponse.BodyHandlers.ofString());

        assertThat(res.body()).isEqualTo("order-service POST /api/orders {\"quantity\":1}");
    }

    @Test
    void productsGoToInventoryService() throws Exception {
        assertThat(get("/api/products").body()).isEqualTo("inventory-service GET /api/products");
    }

    @Test
    void notificationsGoToNotificationServiceKeepingQuery() throws Exception {
        assertThat(get("/api/notifications?orderId=abc").body())
                .isEqualTo("notification-service GET /api/notifications?orderId=abc");
    }

    @Test
    void paymentsGoToPaymentService() throws Exception {
        assertThat(get("/api/payments/42").body()).isEqualTo("payment-service GET /api/payments/42");
    }

    @Test
    void unknownPathIs404() throws Exception {
        assertThat(get("/api/unknown").statusCode()).isEqualTo(404);
    }

    @Test
    void routesAreVisibleOnActuator() throws Exception {
        assertThat(get("/actuator/gateway/routes").body())
                .contains("order-service", "inventory-service", "notification-service");
    }

    /** Không gửi header → gateway sinh UUID, gửi xuống service VÀ trả về client (cùng giá trị). */
    @Test
    void generatesCorrelationIdAndForwardsIt() throws Exception {
        HttpResponse<String> res = get("/api/orders/1");

        String returned = res.headers().firstValue("X-Correlation-Id").orElseThrow();
        assertThat(returned).matches("[0-9a-f-]{36}");
        assertThat(res.headers().firstValue("X-Seen-Correlation-Id")).contains(returned);
        assertThat(res.headers().allValues("X-Correlation-Id")).hasSize(1);
    }

    /** Client tự gửi header hợp lệ → giữ nguyên (client tự truy vết được request của mình). */
    @Test
    void keepsValidClientCorrelationId() throws Exception {
        HttpResponse<String> res = getWithHeader("/api/products", "my-trace-42");

        assertThat(res.headers().firstValue("X-Correlation-Id")).contains("my-trace-42");
        assertThat(res.headers().firstValue("X-Seen-Correlation-Id")).contains("my-trace-42");
    }

    /** Header độc hại (khoảng trắng, ký tự xuống dòng giả mạo log...) → bị thay bằng UUID mới. */
    @Test
    void replacesUnsafeClientCorrelationId() throws Exception {
        HttpResponse<String> res = getWithHeader("/api/products", "evil value; DROP TABLE");

        String seen = res.headers().firstValue("X-Seen-Correlation-Id").orElseThrow();
        assertThat(seen).isNotEqualTo("evil value; DROP TABLE").matches("[0-9a-f-]{36}");
    }

    private HttpResponse<String> getWithHeader(String path, String correlationId) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create(gateway + path)).header("X-Correlation-Id", correlationId)
                .GET().build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String path) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create(gateway + path)).GET().build(), HttpResponse.BodyHandlers.ofString());
    }

    /** Service giả: trả về "<tên> <method> <path>[?query] [body]". */
    private static HttpServer stub(String name) {
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
            server.createContext("/", exchange -> {
                String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                String reply = name + " " + exchange.getRequestMethod() + " " + exchange.getRequestURI()
                        + (body.isEmpty() ? "" : " " + body);
                byte[] bytes = reply.getBytes(StandardCharsets.UTF_8);
                // Cho test biết service phía sau NHẬN được correlationId nào
                String cid = exchange.getRequestHeaders().getFirst("X-Correlation-Id");
                exchange.getResponseHeaders().set("X-Seen-Correlation-Id", cid == null ? "<none>" : cid);
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
                exchange.close();
            });
            server.start();
            return server;
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String url(HttpServer server) {
        return "http://localhost:" + server.getAddress().getPort();
    }
}
