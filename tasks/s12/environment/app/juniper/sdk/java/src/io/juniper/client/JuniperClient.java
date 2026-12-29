// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package io.juniper.client;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;

/** Java client of the Juniper inference API. Thread-safe; share one instance per process. */
public final class JuniperClient {
    private static final Pattern ADAPTER_NAME = Pattern.compile("[A-Za-z0-9._-]{1,64}");
    private static final long BACKOFF_MS = 500;

    private final URI base;
    private final String apiKey;
    private final Duration timeout;
    private final int maxRetries;
    private final HttpClient http;

    public JuniperClient(String baseUrl, String apiKey, long timeoutMs, int maxRetries) {
        String trimmed = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        this.base = URI.create(trimmed);
        this.apiKey = apiKey;
        this.timeout = Duration.ofMillis(timeoutMs);
        this.maxRetries = maxRetries;
        this.http = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(5))
                .build();
    }

    /** Parameters of a chat completion. */
    public static final class ChatRequest {
        public String model = "sim-7b-v1";
        public String adapter;
        public List<Map<String, Object>> messages = new ArrayList<>();
        public Integer maxTokens;
        public Double temperature;
        public Double topP;
        public Long seed;
        public boolean stream;
        public boolean includeUsage;
        public String idempotencyKey;
        public String requestId;
    }

    private static JuniperException failure(String code, int status, boolean retryable, int attempts, String message) {
        JuniperException error = new JuniperException(code, status, retryable, message == null ? "" : message);
        error.setAttempts(attempts);
        return error;
    }

    private static void pause() {
        try {
            Thread.sleep(BACKOFF_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String readAll(InputStream body) {
        try (InputStream in = body) {
            ByteArrayOutputStream buffer = new ByteArrayOutputStream();
            in.transferTo(buffer);
            return buffer.toString(StandardCharsets.UTF_8);
        } catch (IOException e) {
            return "";
        }
    }

    private HttpRequest.Builder request(String path) {
        return HttpRequest.newBuilder(URI.create(base.toString() + path))
                .timeout(timeout)
                .header("Authorization", "Bearer " + apiKey);
    }

    public ChatResult chat(ChatRequest request) throws JuniperException {
        if (request.adapter != null && !ADAPTER_NAME.matcher(request.adapter).matches()) {
            throw failure("invalid_adapter_ref", 0, false, 0, "invalid adapter name");
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("model", request.model);
        if (request.adapter != null) {
            body.put("adapter", request.adapter);
        }
        body.put("messages", request.messages);
        if (request.maxTokens != null) {
            body.put("max_tokens", request.maxTokens);
        }
        if (request.temperature != null) {
            body.put("temperature", request.temperature);
        }
        if (request.topP != null) {
            body.put("top_p", request.topP);
        }
        if (request.seed != null) {
            body.put("seed", request.seed);
        }
        body.put("stream", request.stream);
        if (request.stream && request.includeUsage) {
            Map<String, Object> options = new LinkedHashMap<>();
            options.put("include_usage", Boolean.TRUE);
            body.put("stream_options", options);
        }
        String payload = Json.write(body);
        String key = request.idempotencyKey != null ? request.idempotencyKey : UUID.randomUUID().toString();
        int attempts = 0;
        while (true) {
            attempts++;
            HttpRequest.Builder builder = request("/v1/chat/completions")
                    .header("Content-Type", "application/json")
                    .header("Idempotency-Key", key)
                    .POST(HttpRequest.BodyPublishers.ofString(payload, StandardCharsets.UTF_8));
            if (request.requestId != null) {
                builder.header("X-Juniper-Request-Id", request.requestId);
            }
            HttpResponse<InputStream> response;
            try {
                response = http.send(builder.build(), HttpResponse.BodyHandlers.ofInputStream());
            } catch (HttpTimeoutException e) {
                throw failure("timeout", 0, false, attempts, e.getMessage());
            } catch (IOException e) {
                if (attempts <= maxRetries) {
                    pause();
                    continue;
                }
                throw failure("connection", 0, false, attempts, e.getMessage());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw failure("connection", 0, false, attempts, "interrupted");
            }
            int status = response.statusCode();
            if (status != 200) {
                JuniperException error = JuniperException.fromStatus(status, readAll(response.body()));
                error.setAttempts(attempts);
                if (error.isRetryable() && attempts <= maxRetries) {
                    pause();
                    continue;
                }
                throw error;
            }
            String tag = response.headers().firstValue("X-Juniper-Request-Id").orElse(request.requestId);
            try {
                if (request.stream) {
                    return readStream(response.body(), tag, key, attempts);
                }
                return readBody(response.body(), tag, key, attempts);
            } catch (IOException e) {
                throw failure("connection", 200, false, attempts, e.getMessage());
            }
        }
    }

    private static int count(Object usage, String key) {
        if (usage instanceof Map<?, ?> map && map.get(key) instanceof Number n) {
            return n.intValue();
        }
        return 0;
    }

    @SuppressWarnings("unchecked")
    private ChatResult readBody(InputStream body, String tag, String key, int attempts) throws JuniperException {
        String text = readAll(body);
        try {
            Map<String, Object> value = (Map<String, Object>) Json.parse(text);
            Map<String, Object> choice = (Map<String, Object>) ((List<Object>) value.get("choices")).get(0);
            Map<String, Object> message = (Map<String, Object>) choice.get("message");
            Object usage = value.get("usage");
            return new ChatResult(String.valueOf(message.get("content")), String.valueOf(choice.get("finish_reason")),
                    count(usage, "prompt_tokens"), count(usage, "completion_tokens"), count(usage, "total_tokens"),
                    null, tag, key, attempts);
        } catch (RuntimeException e) {
            throw failure("protocol", 200, false, attempts, e.getMessage());
        }
    }

    @SuppressWarnings("unchecked")
    private ChatResult readStream(InputStream body, String tag, String key, int attempts)
            throws IOException, JuniperException {
        StringBuilder text = new StringBuilder();
        List<String> events = new ArrayList<>();
        String finish = null;
        Object usage = null;
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(body, StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (!line.startsWith("data:")) {
                    continue;
                }
                String data = line.substring(5).trim();
                if (data.equals("[DONE]")) {
                    break;
                }
                Map<String, Object> value;
                try {
                    value = (Map<String, Object>) Json.parse(data);
                } catch (RuntimeException e) {
                    throw failure("protocol", 200, false, attempts, e.getMessage());
                }
                if (value.get("usage") != null) {
                    usage = value.get("usage");
                }
                Object choices = value.get("choices");
                if (!(choices instanceof List<?> list)) {
                    continue;
                }
                for (Object item : list) {
                    Map<String, Object> choice = (Map<String, Object>) item;
                    Object delta = choice.get("delta");
                    if (delta instanceof Map<?, ?> fields && fields.containsKey("content")) {
                        String piece = String.valueOf(fields.get("content"));
                        events.add(piece);
                        text.append(piece);
                    }
                    if (choice.get("finish_reason") != null) {
                        finish = String.valueOf(choice.get("finish_reason"));
                    }
                }
            }
        }
        return new ChatResult(text.toString(), finish, count(usage, "prompt_tokens"), count(usage, "completion_tokens"),
                count(usage, "total_tokens"), events, tag, key, attempts);
    }

    /** Usage of the caller's tenant since the router started. */
    @SuppressWarnings("unchecked")
    public List<UsageRow> usage() throws JuniperException {
        HttpResponse<InputStream> response;
        try {
            response = http.send(request("/v1/usage").GET().build(), HttpResponse.BodyHandlers.ofInputStream());
        } catch (HttpTimeoutException e) {
            throw failure("timeout", 0, false, 1, e.getMessage());
        } catch (IOException e) {
            throw failure("connection", 0, false, 1, e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw failure("connection", 0, false, 1, "interrupted");
        }
        String text = readAll(response.body());
        if (response.statusCode() != 200) {
            throw JuniperException.fromStatus(response.statusCode(), text);
        }
        try {
            Map<String, Object> value = (Map<String, Object>) Json.parse(text);
            List<UsageRow> rows = new ArrayList<>();
            for (Object row : (List<Object>) value.get("data")) {
                rows.add(UsageRow.from((Map<String, Object>) row));
            }
            return rows;
        } catch (RuntimeException e) {
            throw failure("protocol", 200, false, 1, e.getMessage());
        }
    }
}
