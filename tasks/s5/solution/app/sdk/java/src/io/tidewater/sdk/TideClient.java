// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package io.tidewater.sdk;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.zip.CRC32C;

/** Tidewater client. A logical operation retains its identity and deadline across retries. */
public final class TideClient {
    public static final int CHUNK_SIZE = 4 << 20;
    private static final int ATTEMPTS = 3;
    private static final char[] HEX = "0123456789ABCDEF".toCharArray();
    private final List<String> urls;
    private final long timeoutNanos;
    private final int maxRefreshes;
    private final HttpClient http;

    public TideClient(List<String> urls, long timeoutMs) {
        this(urls, timeoutMs, 2);
    }

    public TideClient(List<String> urls, long timeoutMs, int maxRefreshes) {
        if (urls.isEmpty() || timeoutMs <= 0 || maxRefreshes < 0) throw new IllegalArgumentException("invalid config");
        for (String url : urls) {
            URI uri = URI.create(url);
            if (!"http".equals(uri.getScheme()) || uri.getHost() == null) throw new IllegalArgumentException("invalid metadata URL");
        }
        this.urls = List.copyOf(urls);
        this.timeoutNanos = Duration.ofMillis(timeoutMs).toNanos();
        this.maxRefreshes = maxRefreshes;
        this.http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).connectTimeout(Duration.ofMillis(timeoutMs)).build();
    }

    public static final class PutResult {
        public final String objectId, version;
        public final long size;

        PutResult(Map<String, Object> result) {
            objectId = Json.str(result.get("object_id"));
            version = Json.str(result.get("version"));
            size = Long.parseUnsignedLong(Json.str(result.get("size")));
        }
    }

    public static final class ReadResult {
        public final String objectId, version;
        public final long size;
        public final byte[] data;

        ReadResult(Map<String, Object> view, byte[] data) {
            objectId = Json.str(view.get("object_id"));
            version = Json.str(view.get("version"));
            size = Long.parseUnsignedLong(Json.str(view.get("size")));
            this.data = data;
        }
    }

    static String keyPath(String key) {
        StringBuilder out = new StringBuilder("/v1/keys/");
        for (byte b : key.getBytes(StandardCharsets.UTF_8)) {
            int c = b & 255;
            if (c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || "-._~".indexOf(c) >= 0) {
                out.append((char)c);
            } else {
                out.append('%').append(HEX[c >> 4]).append(HEX[c & 15]);
            }
        }
        return out.toString();
    }

    private static String crc(byte[] data) {
        CRC32C sum = new CRC32C();
        sum.update(data, 0, data.length);
        return String.format("%08x", sum.getValue());
    }

    private static String token(String supplied) {
        return supplied == null ? UUID.randomUUID().toString().replace("-", "") : supplied;
    }

    private static Map<String, Object> json(HttpResponse<byte[]> response) {
        try {
            return Json.obj(Json.parse(new String(response.body(), StandardCharsets.UTF_8)));
        } catch (RuntimeException ex) {
            throw new TideException("PROTOCOL", "malformed response", false, false);
        }
    }

    private static TideException error(Map<String, Object> doc) {
        return new TideException(Json.str(doc.getOrDefault("code", "PROTOCOL")), Json.str(doc.get("message")),
                                 Boolean.TRUE.equals(doc.get("retryable")), Boolean.TRUE.equals(doc.get("definite")));
    }

    private final class Call {
        final long deadline = System.nanoTime() + timeoutNanos;
        final boolean read;

        Call(boolean read) { this.read = read; }

        Duration remaining() {
            long left = deadline - System.nanoTime();
            if (left <= 0) throw new TideException("TIMEOUT", "operation deadline elapsed", true, read);
            return Duration.ofNanos(left);
        }

        HttpResponse<byte[]> send(String method, String url, Object body, Map<String, String> headers) {
            HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(url)).timeout(remaining());
            headers.forEach(request::header);
            byte[] raw = null;
            if (body instanceof byte[]) {
                raw = (byte[])body;
            } else if (body != null) {
                request.header("Content-Type", "application/json");
                raw = Json.write(body).getBytes(StandardCharsets.UTF_8);
            }
            request.method(method, raw == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofByteArray(raw));
            try {
                HttpResponse<byte[]> response = http.send(request.build(), HttpResponse.BodyHandlers.ofByteArray());
                remaining();
                return response;
            } catch (java.net.http.HttpTimeoutException e) {
                throw new TideException("TIMEOUT", "request deadline elapsed", true, read);
            } catch (IOException e) {
                remaining();
                return null;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new TideException("UNAVAILABLE", e.toString(), true, read);
            }
        }

        Map<String, Object> meta(String method, String path, Object body, Map<String, String> headers) {
            TideException last = new TideException("UNAVAILABLE", "no metadata member answered", true, read);
            String hint = null;
            for (int i = 0; i < ATTEMPTS; i++) {
                String url = hint == null ? urls.get(i % urls.size()) : hint;
                hint = null;
                HttpResponse<byte[]> response = send(method, url + path, body, headers);
                if (response == null) continue;
                int status = response.statusCode();
                Map<String, Object> doc = json(response);
                if (status >= 200 && status < 300) return doc;
                last = error(doc);
                if ("NOT_PRIMARY".equals(last.code())) {
                    hint = response.headers().firstValue("x-tide-primary").orElse(null);
                } else if (!("UNAVAILABLE".equals(last.code()) && last.definite()) &&
                           !(!read && (status == 502 || status == 503))) {
                    throw last;
                }
            }
            if ("NOT_PRIMARY".equals(last.code()) || path.endsWith("/commit"))
                throw new TideException("UNAVAILABLE", "metadata operation unresolved", true, read);
            throw last;
        }
    }

    public PutResult put(String key, byte[] data) { return put(key, data, null); }

    public PutResult put(String key, byte[] data, String uploadToken) {
        Call call = new Call(false);
        var plan = call.meta("POST", "/v1/uploads",
                             Map.of("key", key, "size", Integer.toString(data.length), "upload_token", token(uploadToken)), Map.of());
        if (Boolean.TRUE.equals(plan.get("committed"))) return new PutResult(plan);
        String id = Json.str(plan.get("object_id"));
        String upload = Json.str(plan.get("upload_id"));
        List<Object> sums = new ArrayList<>();
        for (Object value : Json.list(plan.get("chunks"))) {
            var chunk = Json.obj(value);
            int i = Json.toInt(chunk.get("index"));
            int start = Math.multiplyExact(i, CHUNK_SIZE);
            byte[] piece = Arrays.copyOfRange(data, start, start + Json.toInt(chunk.get("length")));
            String checksum = crc(piece);
            var replicas = Json.list(chunk.get("replicas"));
            var nodes = replicas.stream().map(r -> Json.str(Json.obj(r).get("node"))).toList();
            var headers = Map.of("x-tide-crc32c", checksum, "x-tide-object-size", Integer.toString(data.length),
                                 "x-tide-replicas", String.join(",", nodes), "x-tide-upload-id", upload);
            String target = Json.str(Json.obj(replicas.get(0)).get("url")) + "/v1/chunks/" + id + "/" + i;
            boolean stored = false;
            for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
                var response = call.send("PUT", target, piece, headers);
                if (response == null) continue;
                int status = response.statusCode();
                if (status == 200 || status == 201) { stored = true; break; }
                if (status != 502 && status != 503) throw error(json(response));
            }
            if (!stored) throw new TideException("UNAVAILABLE", "chunk upload unresolved", true, false);
            sums.add(Map.of("index", i, "crc32c", checksum));
        }
        return new PutResult(call.meta("POST", "/v1/uploads/" + upload + "/commit", Map.of("chunks", sums), Map.of()));
    }

    public String delete(String key) { return delete(key, null); }

    public String delete(String key, String requestToken) {
        var result = new Call(false).meta("DELETE", keyPath(key), null, Map.of("x-tide-request-token", token(requestToken)));
        return Json.str(result.get("version"));
    }

    public Map<String, Object> stat(String key) { return new Call(true).meta("GET", keyPath(key), null, Map.of()); }
    public ReadResult get(String key) { return read(key, 0, null); }
    public ReadResult getRange(String key, long offset, long length) { return read(key, offset, length); }

    private static final class Stale extends RuntimeException { private static final long serialVersionUID = 1L; }

    private static byte[] verified(HttpResponse<byte[]> response, int length, boolean canRefresh) {
        if (response == null) return null;
        if (response.statusCode() == 410 && canRefresh) throw new Stale();
        if (response.statusCode() == 200 && response.body().length == length &&
            response.headers().firstValue("x-tide-crc32c").orElse("").equals(crc(response.body()))) return response.body();
        return null;
    }

    private ReadResult read(String key, long offset, Long requestedLength) {
        Call call = new Call(true);
        var original = call.meta("GET", keyPath(key), null, Map.of());
        var view = original;
        long size = Long.parseUnsignedLong(Json.str(view.get("size")));
        long length = requestedLength == null ? size : requestedLength;
        if (Long.compareUnsigned(offset, size) > 0 || (offset == size && length != 0)) {
            throw new TideException("INVALID_RANGE", "range starts outside object", false, true);
        }
        long available = size - offset;
        if (Long.compareUnsigned(length, available) > 0) length = available;
        if (Long.compareUnsigned(length, Integer.MAX_VALUE) > 0) throw new TideException("TOO_LARGE", "range exceeds byte-array size", false, true);
        byte[] result = new byte[(int)length];
        int copied = 0, refreshed = 0;
        while (copied < result.length) {
            long pos = offset + copied;
            int index = Math.toIntExact(Long.divideUnsigned(pos, CHUNK_SIZE));
            int within = (int)Long.remainderUnsigned(pos, CHUNK_SIZE);
            var chunk = Json.obj(Json.list(view.get("chunks")).get(index));
            int n = Math.min(result.length - copied, Json.toInt(chunk.get("length")) - within);
            if (n <= 0) throw new TideException("PROTOCOL", "invalid chunk length", false, false);
            try {
                byte[] piece = readChunk(call, view, index, chunk, within, n, refreshed < maxRefreshes);
                if (piece == null) throw unavailable();
                System.arraycopy(piece, 0, result, copied, n);
                copied += n;
            } catch (Stale stale) {
                refreshed++;
                String id = Json.str(original.get("object_id"));
                view = call.meta("GET", "/v1/objects/" + id + "/layout", null, Map.of());
                if (!id.equals(Json.str(view.get("object_id"))))
                    throw new TideException("PROTOCOL", "layout identity changed", false, false);
            }
        }
        call.remaining();
        return new ReadResult(original, result);
    }

    private static TideException unavailable() {
        return new TideException("DATA_UNAVAILABLE", "no verified chunk source", true, true);
    }

    private byte[] readChunk(Call call, Map<String, Object> view, int index, Map<String, Object> chunk,
                             int within, int n, boolean canRefresh) {
        String id = Json.str(view.get("object_id"));
        String query = "offset=" + within + "&length=" + n;
        var replicas = Json.list(chunk.get("replicas"));
        for (Object entry : replicas) {
            String url = Json.str(Json.obj(entry).get("url")) + "/v1/chunks/" + id + "/" + index + "?" + query;
            byte[] bytes = verified(call.send("GET", url, null, Map.of()), n, canRefresh);
            if (bytes != null) return bytes;
        }
        if (!replicas.isEmpty()) return null;
        int stripeIndex = index / 6, pos = index % 6;
        for (Object entry : Json.list(view.get("stripes"))) {
            var stripe = Json.obj(entry);
            if (Json.toInt(stripe.get("index")) != stripeIndex) continue;
            var holders = Json.list(stripe.get("fragments")).stream().map(Json::obj)
                            .sorted(Comparator.comparingInt(f -> Json.toInt(f.get("frag_index")))).toList();
            for (var holder : holders) {
                if (Json.toInt(holder.get("frag_index")) != pos) continue;
                String url = Json.str(holder.get("url")) + "/v1/fragments/" + id + "/" + stripeIndex + "/" + pos
                             + "?generation=" + Json.str(stripe.get("generation")) + "&" + query;
                byte[] bytes = verified(call.send("GET", url, null, Map.of()), n, canRefresh);
                if (bytes != null) return bytes;
            }
            var chunks = Json.list(view.get("chunks"));
            var lengths = chunks.subList(6 * stripeIndex, Math.min(6 * stripeIndex + 6, chunks.size())).stream()
                             .map(c -> Json.str(Json.obj(c).get("length"))).toList();
            Map<String, Object> request = new LinkedHashMap<>();
            request.put("object_id", id); request.put("object_size", Json.str(view.get("size")));
            request.put("stripe", stripeIndex); request.put("generation", stripe.get("generation")); request.put("frag_index", pos);
            request.put("offset", Integer.toString(within)); request.put("length", Integer.toString(n));
            request.put("data_count", lengths.size()); request.put("data_lengths", lengths); request.put("parity_length", lengths.get(0));
            request.put("chunk_crc32c", chunk.get("crc32c")); request.put("sources", holders);
            int attempts = 0;
            for (var holder : holders) {
                if (Json.toInt(holder.get("frag_index")) == pos) continue;
                if (attempts++ == 2) break;
                byte[] bytes = verified(call.send("POST", Json.str(holder.get("url")) + "/v1/reconstruct", request, Map.of()), n, canRefresh);
                if (bytes != null) return bytes;
            }
            break;
        }
        return null;
    }
}
