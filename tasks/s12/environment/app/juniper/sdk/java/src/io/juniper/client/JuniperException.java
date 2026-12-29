// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package io.juniper.client;

/** A failed Juniper call. {@link #getCode()} is stable; the message is for humans. */
public class JuniperException extends Exception {
    private static final long serialVersionUID = 1L;

    private final String code;
    private final int httpStatus;
    private final boolean retryable;
    private int attempts = 1;

    public JuniperException(String code, int httpStatus, boolean retryable, String message) {
        super(code + " (HTTP " + httpStatus + "): " + message);
        this.code = code;
        this.httpStatus = httpStatus;
        this.retryable = retryable;
    }

    public String getCode() {
        return code;
    }

    public int getHttpStatus() {
        return httpStatus;
    }

    public boolean isRetryable() {
        return retryable;
    }

    public int getAttempts() {
        return attempts;
    }

    public void setAttempts(int attempts) {
        this.attempts = attempts;
    }

    /** Error for a non-200 response. Conflicts and server errors are transient. */
    static JuniperException fromStatus(int status, String body) {
        String code;
        switch (status) {
            case 400: code = "invalid_request"; break;
            case 401: code = "unauthorized"; break;
            case 404: code = "not_found"; break;
            case 409: code = "conflict"; break;
            case 413: code = "payload_too_large"; break;
            case 429: code = "rate_limited"; break;
            default: code = status >= 500 ? "server_error" : "http_error";
        }
        boolean retryable = status == 409 || status == 429 || status >= 500;
        return new JuniperException(code, status, retryable, body == null ? "" : body);
    }
}
