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

    static JuniperException fromStatus(int status, String body) {
        return fromStatus(status, body, false);
    }

    static JuniperException fromStatus(int status, String body, boolean definite) {
        String wire = "";
        try {
            if (Json.parse(body) instanceof java.util.Map<?, ?> response
                    && response.get("error") instanceof java.util.Map<?, ?> error
                    && error.get("code") instanceof String code) {
                wire = code;
            }
        } catch (IllegalArgumentException ignored) {
            // HTTP status still determines the default typed error.
        }
        String code = switch (status) {
            case 400 -> wire.equals("invalid_adapter_ref") ? wire : "invalid_request";
            case 401 -> "unauthorized";
            case 404 -> java.util.Set.of("model_not_found", "adapter_not_found", "adapter_version_not_found")
                    .contains(wire) ? wire : "internal";
            case 409 -> java.util.Set.of("adapter_version_deleted", "version_conflict", "alias_target", "pin_quota")
                    .contains(wire) ? wire : "internal";
            case 413 -> "payload_too_large";
            case 429 -> "rate_limited";
            case 503 -> wire.equals("adapter_capacity") ? wire : "overloaded";
            default -> "internal";
        };
        return new JuniperException(code, status, definite && (status == 429 || status == 503), body);
    }
}
