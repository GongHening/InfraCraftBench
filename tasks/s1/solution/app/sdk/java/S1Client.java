// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public final class S1Client {
    private final URI endpoint;
    private final long timeoutMs;
    private final int maxAttempts;
    private final HttpClient http;

    public S1Client(String base, long timeoutMs, int maxAttempts) {
        if (timeoutMs <= 0 || maxAttempts < 1 || maxAttempts > 2)
            throw new IllegalArgumentException("invalid timeout or attempt limit");
        this.endpoint = URI.create(base.replaceAll("/+$", "") + "/v1/op");
        if (!("http".equals(endpoint.getScheme()) || "https".equals(endpoint.getScheme()))
                || endpoint.getHost() == null)
            throw new IllegalArgumentException("invalid base_url");
        this.timeoutMs = timeoutMs;
        this.maxAttempts = maxAttempts;
        this.http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    }

    private static Map<String,Object> failure(String code, boolean retryable) {
        return new LinkedHashMap<>(Map.of("status", "error", "code", code,
                "definite", false, "retryable", retryable));
    }

    public Map<String,Object> operation(Map<String,Object> request) {
        long start = System.nanoTime();
        long budget = TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        byte[] body = Json.stringify(request).getBytes(StandardCharsets.UTF_8);
        Map<String,Object> result = failure("TIMEOUT", true);
        int attempts = 0;
        while (attempts < maxAttempts) {
            long remaining = budget - (System.nanoTime() - start);
            if (remaining <= 0) {
                result = failure("TIMEOUT", true);
                break;
            }
            CompletableFuture<HttpResponse<String>> pending = null;
            try {
                HttpRequest wire = HttpRequest.newBuilder(endpoint)
                        .timeout(Duration.ofNanos(remaining)).header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofByteArray(body)).build();
                attempts++;
                pending = http.sendAsync(wire, HttpResponse.BodyHandlers.ofString());
                remaining = budget - (System.nanoTime() - start);
                HttpResponse<String> reply = pending.get(remaining, TimeUnit.NANOSECONDS);
                result = Json.object(Json.parse(reply.body()));
                if (!("ok".equals(result.get("status")) || "error".equals(result.get("status")))
                        || !(result.get("definite") instanceof Boolean)
                        || !(result.get("retryable") instanceof Boolean))
                    result = failure("PROTOCOL", false);
            } catch (TimeoutException exc) {
                result = failure("TIMEOUT", true);
            } catch (ExecutionException exc) {
                Throwable cause = exc.getCause();
                if (cause instanceof java.net.http.HttpTimeoutException)
                    result = failure("TIMEOUT", true);
                else if (cause instanceof IOException)
                    result = failure("CONNECTION", true);
                else
                    result = failure("PROTOCOL", false);
            } catch (InterruptedException exc) {
                Thread.currentThread().interrupt();
                result = failure("CONNECTION", true);
            } catch (RuntimeException exc) {
                result = failure("PROTOCOL", false);
            } finally {
                if (pending != null && !pending.isDone()) pending.cancel(true);
            }
            if (!"error".equals(result.get("status")) || !Boolean.TRUE.equals(result.get("definite"))
                    || !Boolean.TRUE.equals(result.get("retryable"))) break;
        }
        result.put("attempts", attempts);
        return result;
    }
}
