// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package io.juniper.client;

import java.util.List;
import java.util.Map;

/** Offline checks of the client's JSON handling and error mapping; exits 1 on the first failure. */
public final class SelfTest {
    private SelfTest() {
    }

    private static void check(boolean condition, String what) {
        if (!condition) {
            System.err.println("FAIL " + what);
            System.exit(1);
        }
        System.out.println("ok   " + what);
    }

    @SuppressWarnings("unchecked")
    public static void main(String[] args) {
        Map<String, Object> value = (Map<String, Object>) Json.parse("{\"a\":[1,2,{\"b\":\"\\u00e9\"}],\"c\":true,\"d\":null}");
        check(((List<Object>) value.get("a")).size() == 3, "arrays parse");
        check(Boolean.TRUE.equals(value.get("c")) && value.containsKey("d"), "literals parse");
        check(Json.write(Map.of("n", 42.0)).equals("{\"n\":42}"), "integral numbers are written without a fraction");
        check(Json.write(List.of("x\n")).equals("[\"x\\n\"]"), "strings are escaped");
        check(JuniperException.fromStatus(404, "{\"error\":{\"code\":\"adapter_not_found\"}}").getCode()
                .equals("adapter_not_found"), "the code of a 404 is kept");
        check(JuniperException.fromStatus(404, "").getCode().equals("internal"), "a 404 without a known code is internal");
        check(!JuniperException.fromStatus(400, "").isRetryable(), "400 is not retried");
        check(!JuniperException.fromStatus(503, "").isRetryable(), "an ambiguous 503 is final");
        check(JuniperException.fromStatus(503, "", true).isRetryable(), "a definite 503 can be retried");
        UsageRow row = UsageRow.from((Map<String, Object>) Json.parse("{\"adapter\":\"guide\",\"version\":2,"
                + "\"release\":\"ja-1-r2\",\"requests\":3,\"prompt_tokens\":10,\"completion_tokens\":5,"
                + "\"device_tokens\":9223372036854775807}"));
        check(row.version == 2 && row.requests == 3 && row.deviceTokens == Long.MAX_VALUE, "usage rows are exact");
    }
}
