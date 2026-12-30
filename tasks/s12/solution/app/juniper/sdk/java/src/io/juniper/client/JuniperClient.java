// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package io.juniper.client;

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
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.regex.Pattern;

/**
 * Juniper client: chat completions, the adapter catalog and usage. Threads can share a client. Each call keeps its
 * identity and its time budget across the attempts.
 */
public final class JuniperClient {
    private static final String NAME = "[a-z0-9](?:[a-z0-9-]{0,46}[a-z0-9])?";
    private static final Pattern REF = Pattern.compile(NAME + "(?:@(?:latest|[1-9][0-9]{0,5}))?");
    private static final HttpClient HTTP = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    private final String base;
    private final String apiKey;
    private final Duration timeout;
    private final int maxRetries;

    public JuniperClient(String baseUrl, String apiKey, long timeoutMs, int maxRetries) {
        this.base = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        this.apiKey = apiKey;
        this.timeout = Duration.ofMillis(timeoutMs);
        this.maxRetries = maxRetries;
    }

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

    /** The value of an operation and the number of HTTP requests that it took. */
    public record Reply<T>(int attempts, T value) {}

    /** A successful response. */
    private record Wire(int attempts, int status, String body) {}

    private static JuniperException error(String code, int status, int attempts, String message) {
        JuniperException error = new JuniperException(code, status, false, message);
        error.setAttempts(attempts);
        return error;
    }

    private static String tag() {
        return "jr-" + UUID.randomUUID().toString().replace("-", "");
    }

    private Wire exchange(String method, String path, Map<String, Object> body, String id, String key)
            throws JuniperException {
        String payload = body == null ? null : Json.write(body);
        long deadline = System.nanoTime() + timeout.toNanos();
        for (int attempts = 1; ; attempts++) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                throw error("timeout", 0, attempts - 1, "logical request deadline");
            }
            HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(base + path))
                    .timeout(Duration.ofNanos(remaining)).header("Authorization", "Bearer " + apiKey)
                    .header("Content-Type", "application/json").header("X-Juniper-Request-Id", id);
            if (key != null) {
                request.header("Idempotency-Key", key);
            }
            request.method(method, payload == null ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(payload, StandardCharsets.UTF_8));
            AtomicInteger status = new AtomicInteger(0);
            var pending = HTTP.sendAsync(request.build(), info -> {
                status.set(info.statusCode());
                return HttpResponse.BodySubscribers.ofString(StandardCharsets.UTF_8);
            });
            try {
                var response = pending.get(Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                if (status.get() >= 200 && status.get() < 300) {
                    return new Wire(attempts, status.get(), response.body());
                }
                boolean definite = response.headers().firstValue("X-Juniper-Definite").orElse("").equals("true");
                JuniperException failed = JuniperException.fromStatus(status.get(), response.body(), definite);
                failed.setAttempts(attempts);
                long waitMs = 500;
                try {
                    var hint = response.headers().firstValue("Retry-After");
                    if (hint.isPresent() && hint.get().matches("[0-9]+")) {
                        waitMs = Math.multiplyExact(Long.parseLong(hint.get()), 1000L);
                    }
                } catch (ArithmeticException | NumberFormatException tooLong) {
                    throw failed;
                }
                if (!failed.isRetryable() || attempts > maxRetries
                        || TimeUnit.MILLISECONDS.toNanos(waitMs) >= deadline - System.nanoTime()) {
                    throw failed;
                }
                Thread.sleep(waitMs);
            } catch (TimeoutException expired) {
                pending.cancel(true);
                throw error("timeout", status.get(), attempts, expired.toString());
            } catch (ExecutionException failed) {
                Throwable cause = failed.getCause();
                throw error(cause instanceof HttpTimeoutException ? "timeout" : "connection",
                        status.get(), attempts, cause.toString());
            } catch (InterruptedException interrupted) {
                pending.cancel(true);
                Thread.currentThread().interrupt();
                throw error("connection", status.get(), attempts, "interrupted");
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> object(Object value) {
        if (!(value instanceof Map<?, ?>)) {
            throw new IllegalArgumentException("expected JSON object");
        }
        return (Map<String, Object>) value;
    }

    private static long count(Map<String, Object> usage, String name) {
        return usage == null ? 0 : (Long) usage.get(name);
    }

    public ChatResult chat(ChatRequest request) throws JuniperException {
        if (request.adapter != null && !REF.matcher(request.adapter).matches()) {
            throw error("invalid_adapter_ref", 0, 0, "invalid adapter reference");
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("model", request.model);
        body.put("messages", request.messages);
        body.put("stream", request.stream);
        if (request.adapter != null) body.put("adapter", request.adapter);
        if (request.maxTokens != null) body.put("max_tokens", request.maxTokens);
        if (request.temperature != null) body.put("temperature", request.temperature);
        if (request.topP != null) body.put("top_p", request.topP);
        if (request.seed != null) body.put("seed", request.seed);
        if (request.stream && request.includeUsage) body.put("stream_options", Map.of("include_usage", true));
        String id = request.requestId == null ? tag() : request.requestId;
        String key = request.idempotencyKey == null ? UUID.randomUUID().toString() : request.idempotencyKey;
        Wire wire = exchange("POST", "/v1/chat/completions", body, id, key);
        try {
            if (request.stream) return stream(wire, id, key);
            Map<String, Object> result = object(Json.parse(wire.body()));
            Map<String, Object> choice = object(((List<?>) result.get("choices")).get(0));
            Map<String, Object> usage = object(result.get("usage"));
            return new ChatResult(result.get("adapter") == null ? null : object(result.get("adapter")),
                    (String) object(choice.get("message")).get("content"), (String) choice.get("finish_reason"),
                    count(usage, "prompt_tokens"), count(usage, "completion_tokens"), count(usage, "total_tokens"),
                    null, id, key, wire.attempts());
        } catch (RuntimeException malformed) {
            throw error("protocol", wire.status(), wire.attempts(), malformed.toString());
        }
    }

    private static ChatResult stream(Wire wire, String id, String key) throws JuniperException {
        List<String> pieces = new ArrayList<>();
        String finish = null;
        Map<String, Object> adapter = null;
        Map<String, Object> usage = null;
        String[] blocks = wire.body().replace("\r\n", "\n").split("\n\n", -1);
        for (int i = 0; i + 1 < blocks.length; i++) {
            StringBuilder data = new StringBuilder();
            for (String line : blocks[i].split("\n")) {
                if (line.startsWith("data:")) {
                    if (!data.isEmpty()) data.append('\n');
                    data.append(line.substring(5).stripLeading());
                }
            }
            if (data.isEmpty()) continue;
            if (data.toString().equals("[DONE]")) {
                if (finish == null) throw new IllegalArgumentException("stream has no finish reason");
                return new ChatResult(adapter, String.join("", pieces), finish, count(usage, "prompt_tokens"),
                        count(usage, "completion_tokens"), count(usage, "total_tokens"), pieces, id, key, wire.attempts());
            }
            Map<String, Object> event = object(Json.parse(data.toString()));
            if (event.get("error") != null) {
                Map<String, Object> detail = object(event.get("error"));
                throw error((String) detail.get("code"), wire.status(), wire.attempts(),
                        String.valueOf(detail.get("message")));
            }
            if (event.get("adapter") != null) adapter = object(event.get("adapter"));
            if (event.get("usage") != null) usage = object(event.get("usage"));
            for (Object item : (List<?>) event.get("choices")) {
                Map<String, Object> choice = object(item);
                Map<String, Object> delta = object(choice.get("delta"));
                if (delta.get("content") != null) pieces.add((String) delta.get("content"));
                if (choice.get("finish_reason") != null) finish = (String) choice.get("finish_reason");
            }
        }
        throw error("connection", wire.status(), wire.attempts(), "stream ended before [DONE]");
    }

    private <T> Reply<T> call(String method, String path, Map<String, Object> body,
                              Function<Map<String, Object>, T> decode) throws JuniperException {
        Wire wire = exchange(method, path, body, tag(), null);
        try {
            return new Reply<>(wire.attempts(), decode.apply(object(Json.parse(wire.body()))));
        } catch (RuntimeException malformed) {
            throw error("protocol", wire.status(), wire.attempts(), malformed.toString());
        }
    }

    /** The rows of the tenant's usage in [from, to), which are seconds since the epoch. */
    public Reply<List<UsageRow>> usage(long from, long to) throws JuniperException {
        return call("GET", "/v1/usage/adapters?from=" + from + "&to=" + to, null, answer -> {
            List<UsageRow> rows = new ArrayList<>();
            for (Object row : (List<?>) answer.get("data")) {
                rows.add(UsageRow.from(object(row)));
            }
            return rows;
        });
    }

    private static long version(Object number) throws JuniperException {
        if (number == null || !number.toString().matches("[1-9][0-9]{0,5}")) {
            throw error("invalid_adapter_ref", 0, 0, "invalid version");
        }
        return Long.parseLong(number.toString());
    }

    /** Sends a catalog change. The value of the reply has the named fields of the answer. */
    private Reply<Map<String, Object>> change(String method, String path, Map<String, Object> body, String... fields)
            throws JuniperException {
        return call(method, path, body, answer -> {
            Map<String, Object> value = new LinkedHashMap<>();
            for (String field : fields) {
                value.put(field, Objects.requireNonNull(answer.get(field), field));
            }
            return value;
        });
    }

    /** Changes the catalog by publish, set_latest, delete_version, pin or unpin. */
    public Reply<Map<String, Object>> admin(String op, Map<String, Object> args) throws JuniperException {
        String name = (String) args.get("adapter");
        if (name == null || !name.matches(NAME)) {
            throw error("invalid_adapter_ref", 0, 0, "invalid adapter name");
        }
        String prefix = "/v1/adapters/" + name;
        switch (op) {
            case "publish": {
                Map<String, Object> artifact = new LinkedHashMap<>();
                for (String field : List.of("release", "blob_prefix", "manifest_sha256")) {
                    artifact.put(field, args.get(field));
                }
                artifact.put("base_model", "sim-7b-v1");
                return change("PUT", prefix + "/versions/" + version(args.get("version")), artifact, "created");
            }
            case "set_latest": {
                Map<String, Object> move = new LinkedHashMap<>();
                move.put("version", version(args.get("version")));
                if (args.get("expected_version") != null) {
                    move.put("expected_version", version(args.get("expected_version")));
                }
                return change("PUT", prefix + "/aliases/latest", move, "version", "previous");
            }
            case "delete_version":
                return change("DELETE", prefix + "/versions/" + version(args.get("version")), null, "already_deleted");
            case "pin":
                return change("PUT", prefix + "/pin", Map.of("version", version(args.get("version"))), "pinned");
            case "unpin":
                return change("DELETE", prefix + "/pin", null, "pinned");
            default:
                throw error("unsupported", 0, 0, "unknown operation " + op);
        }
    }
}
