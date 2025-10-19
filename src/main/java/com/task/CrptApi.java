package com.task;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * CrptApi — минимальный, расширяемый, thread-safe клиент для работы с API "Честного знака".
 * <p>
 * - Ограничение запросов задаётся в конструкторе как (TimeUnit, requestLimit).
 * Интервал считается как "1 x timeUnit" (например, 1 MINUTE) — максимально requestLimit запросов за этот интервал.
 * - При превышении лимита поток блокируется до тех пор, пока не освободится слот.
 * - Все дополнительные классы — внутренние.
 * <p>
 */
public class CrptApi {

    private final String baseUrl;
    private static final String CREATE_DOCUMENT_PATH = "/lk/documents/create";
    private final HttpClient httpClient;
    private final ObjectMapper objectMapper;

    private final long windowMillis;
    private final int requestLimit;
    private final Deque<Long> recentRequestTimestamps = new ArrayDeque<>();

    private final Object rateLock = new Object();

    /**
     * @param baseUrl      Базовый URL API (например "<a href="https://ismp.crpt.ru/api/v3">...</a>")
     * @param timeUnit     единица времени для ограничений (например TimeUnit.MINUTES)
     * @param requestLimit положительное количество запросов разрешённых в 1 * timeUnit
     */
    public CrptApi(String baseUrl, TimeUnit timeUnit, int requestLimit) {
        Objects.requireNonNull(baseUrl, "Базовый URL-адрес не может быть пустым");
        if (requestLimit <= 0) throw new IllegalArgumentException("Лимит запросов должен быть больше 0");
        Objects.requireNonNull(timeUnit, "Время ограничения запроса не может быть пустым");

        this.baseUrl = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        this.requestLimit = requestLimit;
        this.windowMillis = timeUnit.toMillis(1);

        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .version(HttpClient.Version.HTTP_1_1)
                .build();

        this.objectMapper = new ObjectMapper();
        this.objectMapper.setDefaultPropertyInclusion(JsonInclude.Value.construct(JsonInclude.Include.NON_NULL, JsonInclude.Include.NON_NULL));
    }

    /**
     * Блокирует текущий поток до тех пор, пока не будет доступен слот для отправки запроса.
     * Реализовано через очередь временных меток (скользящее окно).
     */
    private void acquirePermit() throws InterruptedException {
        synchronized (rateLock) {
            while (true) {
                long now = System.currentTimeMillis();
                while (!recentRequestTimestamps.isEmpty() && (now - recentRequestTimestamps.peekFirst() >= windowMillis)) {
                    recentRequestTimestamps.removeFirst();
                }

                if (recentRequestTimestamps.size() < requestLimit) {
                    recentRequestTimestamps.addLast(now);
                    return;
                } else {
                    long oldest = Objects.requireNonNull(recentRequestTimestamps.peekFirst());
                    long waitMillis = windowMillis - (now - oldest);
                    if (waitMillis <= 0) {
                        continue;
                    }
                    rateLock.wait(waitMillis);
                }
            }
        }
    }

    /**
     * Вызывается после завершения запроса — чтобы разбудить другие ожидающие потоки.
     * Здесь мы просто уведомляем всех — т.к. освобождение слота произойдёт по истечении windowMillis,
     * но notify дает шанс вновь просмотреть очередь (независимо от таймаута). В текущей логике
     * notify не обязателен, но помогает уменьшить задержки при ручном удалении/очистке.
     */
    private void notifyWaiting() {
        synchronized (rateLock) {
            rateLock.notifyAll();
        }
    }

    /**
     * Создание документа "Ввод в оборот товара, произведенного в РФ".
     * Метод блокируется, если превышен лимит запросов, до освобождения слота.
     *
     * @param doc       документ типа IntroduceGoodsDocument (вложенный класс)
     * @param signature подпись документа (строка)
     * @return ApiResponse с кодом и телом ответа
     * @throws IOException          при проблемах с сетью/сер. JSON
     * @throws InterruptedException при прерывании ожидания/запроса
     */
    public ApiResponse createIntroduceGoods(IntroduceGoodsDocument doc, String signature)
            throws IOException, InterruptedException {

        Objects.requireNonNull(doc, "doc must not be null");
        Objects.requireNonNull(signature, "signature must not be null");

        // Блокировка по лимитам
        acquirePermit();

        try {
            String json = objectMapper.writeValueAsString(doc);
            String endpoint = baseUrl + CREATE_DOCUMENT_PATH;

            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(endpoint))
                    .timeout(Duration.ofSeconds(30))
                    .header("Content-Type", "application/json; charset=UTF-8")
                    .header("Accept", "application/json")
                    .header("X-Signature", signature)
                    .POST(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8))
                    .build();

            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());

            return new ApiResponse(response.statusCode(), response.body());
        } finally {
            // notify waiting threads (даёт шанс другим раньше проверить очередь)
            notifyWaiting();
        }
    }

    /**
     * Вспомогательный POJO: ответ API.
     */
    public static final class ApiResponse {
        public final int statusCode;
        public final String body;

        public ApiResponse(int statusCode, String body) {
            this.statusCode = statusCode;
            this.body = body;
        }

        @Override
        public String toString() {
            return "ApiResponse{" +
                    "statusCode=" + statusCode +
                    ", body='" + body + '\'' +
                    '}';
        }
    }

    /**
     * Модель документа "Ввод в оборот".
     * Поля сопоставлены с примером JSON в задаче. При необходимости — дополняйте.
     */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class IntroduceGoodsDocument {
        @JsonProperty("description")
        public Description description;

        @JsonProperty("doc_id")
        public String docId;

        @JsonProperty("doc_status")
        public String docStatus;

        @JsonProperty("doc_type")
        public String docType;

        @JsonProperty("importRequest")
        public String importRequest;

        @JsonProperty("owner_inn")
        public String ownerInn;

        @JsonProperty("participant_inn")
        public String participantInn;

        @JsonProperty("producer_inn")
        public String producerInn;

        /**
         * Формат даты: "YYYY-MM-DD" или полный datetime.
         * Можно сериализовать Date/LocalDate, но для простоты — строка.
         */
        @JsonProperty("production_date")
        public String productionDate;

        @JsonProperty("production_type")
        public ProductionType productionType;

        @JsonProperty("products")
        public List<Product> products;

        @JsonProperty("reg_date")
        public String regDate;

        @JsonProperty("reg_number")
        public String regNumber;

        public IntroduceGoodsDocument() {
            this.products = new ArrayList<>();
        }

        public void addProduct(Product p) {
            this.products.add(p);
        }
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class Description {
        @JsonProperty("participantInn")
        public String participantInn;

        public Description() {
        }

        public Description(String participantInn) {
            this.participantInn = participantInn;
        }
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class Product {
        @JsonProperty("certificate_document")
        public CertificateDocumentType certificateDocument;

        @JsonProperty("certificate_document_date")
        public String certificateDocumentDate;

        @JsonProperty("certificate_document_number")
        public String certificateDocumentNumber;

        @JsonProperty("owner_inn")
        public String ownerInn;

        @JsonProperty("producer_inn")
        public String producerInn;

        @JsonProperty("production_date")
        public String productionDate;

        @JsonProperty("tnved_code")
        public String tnvedCode;

        @JsonProperty("uit_code")
        public String uitCode;

        @JsonProperty("uitu_code")
        public String uituCode;

        public Product() {
        }
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public enum ProductionType {
        OWN_PRODUCTION,
        CONTRACT_PRODUCTION
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public enum CertificateDocumentType {
        CONFORMITY_CERTIFICATE,
        CONFORMITY_DECLARATION
    }

    public static class CrptApiException extends RuntimeException {
        public CrptApiException(String message) {
            super(message);
        }

        public CrptApiException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    public static void main(String[] args) throws Exception {
        CrptApi api = new CrptApi("https://ismp.crpt.ru/api/v3", TimeUnit.MINUTES, 100);

        IntroduceGoodsDocument doc = new IntroduceGoodsDocument();
        doc.docId = "doc-123";
        doc.docStatus = "NEW";
        doc.docType = "LP_INTRODUCE_GOODS";
        doc.ownerInn = "1234567890";
        doc.participantInn = "1234567890";
        doc.producerInn = "1234567890";
        doc.productionDate = "2020-01-23";
        doc.productionType = ProductionType.OWN_PRODUCTION;
        doc.description = new Description("1234567890");
        Product p = new Product();
        p.tnvedCode = "0123456789";
        p.uitCode = "UIT-001";
        p.ownerInn = "1234567890";
        p.productionDate = "2020-01-23";
        doc.addProduct(p);

        ApiResponse resp = api.createIntroduceGoods(doc, "BASE64_SIGNATURE_STRING");
        System.out.println(resp);
    }
}

