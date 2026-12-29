// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package io.tidewater.sdk;

/** Error raised by {@link TideClient}; {@code code} follows the metadata error codes. */
public final class TideException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    private final String code;
    private final boolean retryable;
    private final boolean definite;

    public TideException(String code, String message, boolean retryable, boolean definite) {
        super(code + ": " + message);
        this.code = code;
        this.retryable = retryable;
        this.definite = definite;
    }

    public String code() {
        return code;
    }

    public boolean retryable() {
        return retryable;
    }

    public boolean definite() {
        return definite;
    }
}
