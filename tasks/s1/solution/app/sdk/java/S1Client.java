// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;

public final class S1Client implements AutoCloseable {
    private static final int MAX_BODY = 24 << 20;
    // As in Python http.client, the limit includes CRLF.
    private static final int MAX_LINE = 65536;
    private final String host;
    private final int port;
    private final SSLSocketFactory tls;
    private final String headers;
    private final long budget;
    private final int maxAttempts;
    private Socket initial;

    public S1Client(String base, long timeoutMs, int maxAttempts) {
        if (timeoutMs <= 0 || maxAttempts < 1 || maxAttempts > 2)
            throw new IllegalArgumentException("invalid timeout or attempt limit");
        URI uri = URI.create(base.replaceAll("/+$", "") + "/v1/op");
        if (!("http".equals(uri.getScheme()) || "https".equals(uri.getScheme()))
                || uri.getHost() == null || uri.getRawQuery() != null || uri.getRawFragment() != null)
            throw new IllegalArgumentException("invalid base_url");
        tls = "https".equals(uri.getScheme()) ? (SSLSocketFactory) SSLSocketFactory.getDefault() : null;
        host = uri.getHost();
        port = uri.getPort() >= 0 ? uri.getPort() : (tls == null ? 80 : 443);
        if (port > 65535) throw new IllegalArgumentException("invalid port");
        String authority = host + (uri.getPort() < 0 ? "" : ":" + port);
        String path = URI.create(uri.toASCIIString()).getRawPath();
        headers = "POST " + path + " HTTP/1.1\r\nHost: " + authority + "\r\n"
                + "Connection: close\r\nContent-Type: application/json\r\nContent-Length: ";
        budget = TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        this.maxAttempts = maxAttempts;
        try {
            // Prepare the actual first socket. TCP and TLS only start inside the operation.
            initial = newSocket();
        } catch (IOException e) {
            throw new IllegalStateException("socket initialization", e);
        }
    }

    private static Socket newSocket() throws IOException {
        Socket peer = new Socket(Proxy.NO_PROXY);
        try {
            peer.setTcpNoDelay(true);
            return peer;
        } catch (IOException | RuntimeException e) {
            try {
                peer.close();
            } catch (IOException closeError) {
                e.addSuppressed(closeError);
            }
            throw e;
        }
    }

    private synchronized Socket acquire() throws IOException {
        if (initial == null) return newSocket();
        Socket peer = initial;
        initial = null;
        return peer;
    }

    @Override
    public synchronized void close() throws IOException {
        Socket peer = initial;
        initial = null;
        if (peer != null) peer.close();
    }

    private static Map<String,Object> failure(String code, boolean retryable) {
        return new LinkedHashMap<>(Map.of("status", "error", "code", code,
                "definite", false, "retryable", retryable));
    }

    private static String line(InputStream in) throws IOException {
        StringBuilder value = new StringBuilder();
        while (value.length() <= MAX_LINE - 2) {
            int c = in.read();
            if (c < 0) throw new EOFException();
            if (c == '\r') {
                if (in.read() != '\n') throw new IllegalArgumentException("bad HTTP line");
                return value.toString();
            }
            if (c == '\n') throw new IllegalArgumentException("bad HTTP line");
            value.append((char)c);
        }
        throw new IllegalArgumentException("oversize HTTP line");
    }

    private static byte[] exact(InputStream in, int count) throws IOException {
        if (count < 0 || count > MAX_BODY) throw new IllegalArgumentException("invalid body size");
        byte[] body = in.readNBytes(count);
        if (body.length != count) throw new EOFException();
        return body;
    }

    // One response on a dedicated HTTP/1.1 connection. Never follow redirects or replay a POST.
    private static byte[] response(InputStream in) throws IOException {
        int status, length;
        boolean chunked;
        do {
            String first = line(in);
            if (first.length() < 12 || !(first.startsWith("HTTP/1.1 ") || first.startsWith("HTTP/1.0 ")))
                throw new IllegalArgumentException("invalid HTTP status");
            status = Integer.parseInt(first.substring(9, 12));
            length = -1;
            chunked = false;
            for (String header; !(header = line(in)).isEmpty();) {
                int colon = header.indexOf(':');
                if (colon <= 0) throw new IllegalArgumentException("invalid HTTP header");
                String key = header.substring(0, colon);
                String value = header.substring(colon + 1).trim();
                if (key.equalsIgnoreCase("Content-Length")) {
                    if (length >= 0) throw new IllegalArgumentException("duplicate length");
                    length = Integer.parseInt(value);
                    if (length < 0) throw new IllegalArgumentException("negative length");
                } else if (key.equalsIgnoreCase("Transfer-Encoding")) {
                    if (chunked || !value.equalsIgnoreCase("chunked"))
                        throw new IllegalArgumentException("unsupported transfer encoding");
                    chunked = true;
                }
            }
        } while (status >= 100 && status < 200 && status != 101);
        if (chunked && length >= 0) throw new IllegalArgumentException("conflicting lengths");
        if (length >= 0) return exact(in, length);
        if (!chunked) {
            byte[] body = in.readNBytes(MAX_BODY + 1);
            if (body.length > MAX_BODY) throw new IllegalArgumentException("oversize response");
            return body;
        }
        var bytes = new ByteArrayOutputStream();
        while (true) {
            String size = line(in);
            int ext = size.indexOf(';');
            int n = Integer.parseInt((ext < 0 ? size : size.substring(0, ext)).trim(), 16);
            if (n == 0) {
                while (!line(in).isEmpty()) { /* trailers */ }
                return bytes.toByteArray();
            }
            if (n > MAX_BODY - bytes.size()) throw new IllegalArgumentException("oversize response");
            bytes.writeBytes(exact(in, n));
            if (!line(in).isEmpty()) throw new IllegalArgumentException("bad chunk");
        }
    }

    private static int remainingMillis(long end) throws SocketTimeoutException {
        long left = end - System.nanoTime();
        if (left <= 0 || Thread.currentThread().isInterrupted()) throw new SocketTimeoutException();
        // Round up because a zero socket timeout means no timeout.
        return (int)Math.min(Integer.MAX_VALUE, TimeUnit.NANOSECONDS.toMillis(left - 1) + 1);
    }

    private byte[] post(Socket raw, byte[] head, byte[] body, long end, AtomicInteger sent) throws IOException {
        // Resolve per attempt. A failed lookup must not pin this client to an unresolved address.
        InetSocketAddress address = new InetSocketAddress(host, port);
        raw.connect(address, remainingMillis(end));
        raw.setSoTimeout(remainingMillis(end));
        try (Socket peer = tls == null ? raw :
                tls.createSocket(raw, host, port, true)) {
            if (peer instanceof SSLSocket secure) {
                var parameters = secure.getSSLParameters();
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
                secure.setSSLParameters(parameters);
                secure.startHandshake();
            }
            remainingMillis(end);
            var out = peer.getOutputStream();
            out.write(head);
            out.write(body);
            out.flush();
            // Queuing a worker or connecting alone does not send a request.
            sent.incrementAndGet();
            byte[] reply = response(new BufferedInputStream(peer.getInputStream()));
            // Judge receipt on the reader, before decoding JSON or closing the connection.
            remainingMillis(end);
            return reply;
        }
    }

    private byte[] exchange(byte[] head, byte[] body, long end, AtomicInteger sent)
            throws IOException, InterruptedException, TimeoutException {
        // Closing the underlying TCP socket wakes stalled reads, writes and TLS handshakes.
        try (Socket raw = acquire()) {
            remainingMillis(end);
            FutureTask<byte[]> task = new FutureTask<>(new Callable<byte[]>() {
                @Override
                public byte[] call() throws IOException {
                    return post(raw, head, body, end, sent);
                }
            });
            Thread worker = new Thread(task, "s1-http");
            worker.setDaemon(true);
            worker.start();
            try {
                return task.get(end - System.nanoTime(), TimeUnit.NANOSECONDS);
            } catch (ExecutionException wrapped) {
                Throwable cause = wrapped.getCause();
                if (cause instanceof IOException io) throw io;
                if (cause instanceof RuntimeException error) throw error;
                if (cause instanceof Error error) throw error;
                throw new IllegalStateException(cause);
            } finally {
                task.cancel(true);
            }
        }
    }

    public Map<String,Object> operation(Map<String,Object> request) {
        long end = System.nanoTime() + budget;
        byte[] body = Json.stringify(request).getBytes(StandardCharsets.UTF_8);
        byte[] head = new StringBuilder(headers).append(body.length).append("\r\n\r\n")
                .toString().getBytes(StandardCharsets.US_ASCII);
        Map<String,Object> result = failure("TIMEOUT", true);
        AtomicInteger sent = new AtomicInteger();
        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            try {
                remainingMillis(end);
                byte[] reply = exchange(head, body, end, sent);
                result = Json.object(Json.parse(new String(reply, StandardCharsets.UTF_8)));
                if (!("ok".equals(result.get("status")) || "error".equals(result.get("status")))
                        || !(result.get("definite") instanceof Boolean)
                        || !(result.get("retryable") instanceof Boolean))
                    result = failure("PROTOCOL", false);
            } catch (TimeoutException | SocketTimeoutException exc) {
                result = failure("TIMEOUT", true);
            } catch (InterruptedException exc) {
                Thread.currentThread().interrupt();
                result = failure("CONNECTION", true);
            } catch (IOException exc) {
                result = failure("CONNECTION", true);
            } catch (RuntimeException exc) {
                result = failure("PROTOCOL", false);
            }
            if (!"error".equals(result.get("status")) || !Boolean.TRUE.equals(result.get("definite"))
                    || !Boolean.TRUE.equals(result.get("retryable"))) break;
        }
        result.put("attempts", sent.get());
        return result;
    }
}
