// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package io.tidewater.sdk;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.zip.CRC32C;

/** Java client for Tidewater. Each HTTP request gets the configured timeout. */
public final class TideClient {
    public static final int CHUNK_SIZE = 4 << 20;
    private static final int ATTEMPTS = 5;

    private final List<String> metaUrls;
    private final Duration timeout;
    private final HttpClient http;

    public TideClient(List<String> metaUrls, long timeoutMillis) {
        if (metaUrls.isEmpty()) {
            throw new IllegalArgumentException("at least one metadata URL is required");
        }
        this.metaUrls = new ArrayList<>(metaUrls);
        this.timeout = Duration.ofMillis(timeoutMillis);
        this.http = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(this.timeout)
                .build();
    }

    /** Result of a PUT. */
    public static final class PutResult {
        public final String objectId;
        public final String version;
        public final int size;

        PutResult(String objectId, String version, int size) {
            this.objectId = objectId;
            this.version = version;
            this.size = size;
        }
    }

    /** Result of a GET or ranged GET. */
    public static final class ReadResult {
        public final String objectId;
        public final String version;
        public final int size;
        public final byte[] data;

        ReadResult(String objectId, String version, int size, byte[] data) {
            this.objectId = objectId;
            this.version = version;
            this.size = size;
            this.data = data;
        }
    }

    private static final class Reply {
        final int status;
        final Map<String, List<String>> headers;
        final byte[] body;

        Reply(int status, Map<String, List<String>> headers, byte[] body) {
            this.status = status;
            this.headers = headers;
            this.body = body;
        }
    }

    private Reply send(String method, String url, byte[] body, Map<String, String> headers)
            throws IOException, InterruptedException {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(url)).timeout(timeout);
        for (Map.Entry<String, String> h : headers.entrySet()) {
            b.header(h.getKey(), h.getValue());
        }
        HttpRequest.BodyPublisher publisher = body == null
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofByteArray(body);
        b.method(method, publisher);
        HttpResponse<byte[]> r = http.send(b.build(), HttpResponse.BodyHandlers.ofByteArray());
        return new Reply(r.statusCode(), r.headers().map(), r.body());
    }

    private static TideException ioError(Exception e) {
        if (e instanceof InterruptedException) {
            Thread.currentThread().interrupt();
        }
        return new TideException("IO_ERROR", e.toString(), true, false);
    }

    private static TideException error(Map<String, Object> doc) {
        Object code = doc.get("code");
        return new TideException(code == null ? "IO_ERROR" : String.valueOf(code), String.valueOf(doc.get("message")),
                Boolean.TRUE.equals(doc.get("retryable")), !Boolean.FALSE.equals(doc.get("definite")));
    }

    private Map<String, Object> meta(String method, String path, Object body, Map<String, String> headers) {
        TideException last = new TideException("IO_ERROR", "no metadata member answered", true, false);
        for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
            for (String base : metaUrls) {
                Map<String, String> hs = new LinkedHashMap<>(headers);
                byte[] payload = null;
                if (body != null) {
                    payload = Json.write(body).getBytes(StandardCharsets.UTF_8);
                    hs.put("Content-Type", "application/json");
                }
                Reply r;
                try {
                    r = send(method, base + path, payload, hs);
                } catch (IOException | InterruptedException e) {
                    last = ioError(e);
                    continue;
                }
                Map<String, Object> doc = r.body.length == 0
                        ? new LinkedHashMap<>()
                        : Json.obj(Json.parse(new String(r.body, StandardCharsets.UTF_8)));
                if (r.status == 503) {
                    last = error(doc);
                    continue;
                }
                if (r.status >= 400) {
                    throw error(doc);
                }
                return doc;
            }
        }
        throw last;
    }

    static String keyPath(String key) {
        return "/v1/keys/" + URLEncoder.encode(key, StandardCharsets.UTF_8);
    }

    public PutResult put(String key, byte[] data) {
        for (int attempt = 0; ; attempt++) {
            try {
                return putOnce(key, data, UUID.randomUUID().toString().replace("-", ""));
            } catch (TideException e) {
                if (!e.retryable() || attempt + 1 >= ATTEMPTS) {
                    throw e;
                }
            }
        }
    }

    private PutResult putOnce(String key, byte[] data, String token) {
        Map<String, Object> begin = new LinkedHashMap<>();
        begin.put("key", key);
        begin.put("size", Integer.toString(data.length));
        begin.put("upload_token", token);
        Map<String, Object> plan = meta("POST", "/v1/uploads", begin, Collections.emptyMap());
        String objectId = Json.str(plan.get("object_id"));
        String uploadId = Json.str(plan.get("upload_id"));
        List<Object> sums = new ArrayList<>();
        for (Object item : Json.list(plan.get("chunks"))) {
            Map<String, Object> chunk = Json.obj(item);
            int index = Json.toInt(chunk.get("index"));
            int length = Json.toInt(chunk.get("length"));
            int offset = index * CHUNK_SIZE;
            byte[] piece = Arrays.copyOfRange(data, offset, offset + length);
            CRC32C crc = new CRC32C();
            crc.update(piece, 0, piece.length);
            String hex = String.format("%08x", crc.getValue());
            List<Object> replicas = Json.list(chunk.get("replicas"));
            List<String> nodes = new ArrayList<>();
            for (Object r : replicas) {
                nodes.add(Json.str(Json.obj(r).get("node")));
            }
            Map<String, String> hs = new LinkedHashMap<>();
            hs.put("x-tide-crc32c", hex);
            hs.put("x-tide-object-size", Integer.toString(data.length));
            hs.put("x-tide-replicas", String.join(",", nodes));
            hs.put("x-tide-upload-id", uploadId);
            String target = Json.str(Json.obj(replicas.get(0)).get("url")) + "/v1/chunks/" + objectId + "/" + index;
            Reply reply;
            try {
                reply = send("PUT", target, piece, hs);
            } catch (IOException | InterruptedException e) {
                throw ioError(e);
            }
            if (reply.status != 200 && reply.status != 201) {
                throw new TideException("UNAVAILABLE", "chunk upload returned " + reply.status, true, false);
            }
            Map<String, Object> sum = new LinkedHashMap<>();
            sum.put("index", index);
            sum.put("crc32c", hex);
            sums.add(sum);
        }
        Map<String, Object> commit = new LinkedHashMap<>();
        commit.put("chunks", sums);
        Map<String, Object> done = meta("POST", "/v1/uploads/" + uploadId + "/commit", commit, Collections.emptyMap());
        return new PutResult(Json.str(done.get("object_id")), Json.str(done.get("version")), Json.toInt(done.get("size")));
    }

    public String delete(String key) {
        Map<String, String> hs = new LinkedHashMap<>();
        hs.put("x-tide-request-token", UUID.randomUUID().toString().replace("-", ""));
        return Json.str(meta("DELETE", keyPath(key), null, hs).get("version"));
    }

    public Map<String, Object> stat(String key) {
        return meta("GET", keyPath(key), null, Collections.emptyMap());
    }

    public ReadResult get(String key) {
        Map<String, Object> view = stat(key);
        return read(view, 0, Json.toInt(view.get("size")));
    }

    public ReadResult getRange(String key, int offset, int length) {
        Map<String, Object> view = stat(key);
        int size = Json.toInt(view.get("size"));
        if (offset < 0 || length < 0 || offset + length > size) {
            throw new TideException("INVALID_RANGE", "range outside the object", false, true);
        }
        return read(view, offset, length);
    }

    private ReadResult read(Map<String, Object> view, int offset, int length) {
        String objectId = Json.str(view.get("object_id"));
        List<Object> chunks = Json.list(view.get("chunks"));
        byte[] out = new byte[length];
        int done = 0;
        while (done < length) {
            int position = offset + done;
            int index = position / CHUNK_SIZE;
            int within = position % CHUNK_SIZE;
            Map<String, Object> chunk = Json.obj(chunks.get(index));
            int n = Math.min(length - done, Json.toInt(chunk.get("length")) - within);
            byte[] part = readChunk(objectId, index, chunk, within, n);
            System.arraycopy(part, 0, out, done, n);
            done += n;
        }
        return new ReadResult(objectId, Json.str(view.get("version")), Json.toInt(view.get("size")), out);
    }

    private byte[] readChunk(String objectId, int index, Map<String, Object> chunk, int within, int n) {
        List<Object> replicas = Json.list(chunk.get("replicas"));
        for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
            for (Object item : replicas) {
                String url = Json.str(Json.obj(item).get("url")) + "/v1/chunks/" + objectId + "/" + index
                        + "?offset=" + within + "&length=" + n;
                try {
                    Reply r = send("GET", url, null, Collections.emptyMap());
                    if (r.status == 200 && r.body.length == n) {
                        return r.body;
                    }
                } catch (IOException | InterruptedException e) {
                    if (e instanceof InterruptedException) {
                        throw ioError(e);
                    }
                }
            }
        }
        throw new TideException("IO_ERROR", "no replica of chunk " + index + " answered", true, false);
    }
}
