// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package io.tidewater.sdk;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Framed stdin/stdout driver for the Java SDK (task/interfaces/sdk.md section 3). */
public final class SdkTestee {
    private static final Set<String> CONFIG_KEYS = Set.of("meta_urls", "timeout_ms", "max_layout_refreshes");

    private SdkTestee() {
    }

    public static void main(String[] args) throws IOException {
        DataInputStream in = new DataInputStream(new BufferedInputStream(System.in));
        DataOutputStream out = new DataOutputStream(new BufferedOutputStream(System.out));
        TideClient client = null;
        while (true) {
            int length;
            try {
                length = in.readInt();
            } catch (EOFException e) {
                return;
            }
            byte[] buffer = new byte[length];
            in.readFully(buffer);
            Map<String, Object> request = Json.obj(Json.parse(new String(buffer, StandardCharsets.UTF_8)));
            String op = Json.str(request.get("op"));
            Map<String, Object> reply = new LinkedHashMap<>();
            if ("hello".equals(op)) {
                reply.put("ok", Boolean.TRUE);
                reply.put("lang", "java");
                reply.put("sdk_version", "1.5.0");
            } else if ("connect".equals(op)) {
                Map<String, Object> config = Json.obj(request.get("config"));
                if (config == null || !CONFIG_KEYS.containsAll(config.keySet()) || config.get("meta_urls") == null) {
                    reply.put("ok", Boolean.FALSE);
                    reply.put("code", "INVALID_ARGUMENT");
                } else {
                    try {
                    List<String> urls = new ArrayList<>();
                    for (Object u : Json.list(config.get("meta_urls"))) {
                        urls.add(Json.str(u));
                    }
                    long timeout = config.get("timeout_ms") == null ? 30000 : Json.toInt(config.get("timeout_ms"));
                    client = new TideClient(urls, timeout, Json.toInt(config.getOrDefault("max_layout_refreshes", 2)));
                    reply.put("ok", Boolean.TRUE);
                    } catch (IllegalArgumentException ex) {
                        reply.put("ok", Boolean.FALSE);
                        reply.put("code", "INVALID_ARGUMENT");
                    }
                }
            } else if ("bye".equals(op)) {
                reply.put("ok", Boolean.TRUE);
                write(out, reply);
                return;
            } else {
                reply = run(client, request);
            }
            write(out, reply);
        }
    }

    private static void write(DataOutputStream out, Map<String, Object> reply) throws IOException {
        byte[] data = Json.write(reply).getBytes(StandardCharsets.UTF_8);
        out.writeInt(data.length);
        out.write(data);
        out.flush();
    }

    static Map<String, Object> run(TideClient client, Map<String, Object> request) {
        Map<String, Object> reply = new LinkedHashMap<>();
        reply.put("id", request.get("id"));
        String op = Json.str(request.get("op"));
        try {
            if (client == null) {
                throw new TideException("INVALID_ARGUMENT", "connect first", false, true);
            }
            String key = Json.str(request.get("key"));
            switch (op) {
                case "put": {
                    TideClient.PutResult r = client.put(key, data(Json.obj(request.get("data"))), Json.str(request.get("upload_token")));
                    reply.put("result", "ok");
                    reply.put("object_id", r.objectId);
                    reply.put("version", r.version);
                    reply.put("size", Long.toString(r.size));
                    break;
                }
                case "get":
                case "range": {
                    TideClient.ReadResult r = "get".equals(op)
                            ? client.get(key)
                            : client.getRange(key, Long.parseUnsignedLong(Json.str(request.get("offset"))), Long.parseUnsignedLong(Json.str(request.get("length"))));
                    reply.put("result", "ok");
                    reply.put("object_id", r.objectId);
                    reply.put("version", r.version);
                    reply.put("size", Long.toString(r.size));
                    reply.put("length", Integer.toString(r.data.length));
                    reply.put("sha256", sha256(r.data));
                    if (r.data.length <= 65536) {
                        reply.put("data_b64", Base64.getEncoder().encodeToString(r.data));
                    }
                    break;
                }
                case "delete":
                    reply.put("result", "ok");
                    reply.put("version", client.delete(key, Json.str(request.get("request_token"))));
                    break;
                case "stat": {
                    Map<String, Object> view = client.stat(key);
                    reply.put("result", "ok");
                    reply.put("object_id", Json.str(view.get("object_id")));
                    reply.put("version", Json.str(view.get("version")));
                    reply.put("size", Json.str(view.get("size")));
                    reply.put("state", view.get("state"));
                    break;
                }
                default:
                    throw new TideException("INVALID_ARGUMENT", "unknown op " + op, false, true);
            }
        } catch (TideException e) {
            reply.put("result", "error");
            reply.put("code", e.code());
            reply.put("retryable", e.retryable());
            reply.put("definite", e.definite());
        } catch (RuntimeException e) {
            reply.put("result", "error");
            reply.put("code", "PROTOCOL");
            reply.put("retryable", Boolean.FALSE);
            reply.put("definite", Boolean.FALSE);
            reply.put("message", e.toString());
        }
        return reply;
    }

    static byte[] data(Map<String, Object> spec) {
        if (spec.containsKey("b64")) {
            return Base64.getDecoder().decode(Json.str(spec.get("b64")));
        }
        if (!"tw-gen-v1".equals(spec.get("gen"))) {
            throw new TideException("INVALID_ARGUMENT", "unknown data generator", false, true);
        }
        int size = Json.toInt(spec.get("size"));
        byte[] seed = Json.str(spec.get("seed")).getBytes(StandardCharsets.UTF_8);
        byte[] out = new byte[size];
        MessageDigest md = sha();
        int at = 0;
        long block = 0;
        while (at < size) {
            md.reset();
            md.update(seed);
            byte[] counter = new byte[8];
            for (int k = 0; k < 8; k++) {
                counter[k] = (byte) (block >>> (56 - 8 * k));
            }
            md.update(counter);
            byte[] digest = md.digest();
            int n = Math.min(digest.length, size - at);
            System.arraycopy(digest, 0, out, at, n);
            at += n;
            block++;
        }
        return out;
    }

    static String sha256(byte[] data) {
        StringBuilder b = new StringBuilder();
        for (byte x : sha().digest(data)) {
            b.append(String.format("%02x", x & 0xff));
        }
        return b.toString();
    }

    private static MessageDigest sha() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
