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
        check(JuniperException.fromStatus(404, "").getCode().equals("not_found"), "404 maps to not_found");
        check(!JuniperException.fromStatus(400, "").isRetryable(), "400 is not retried");
        check(JuniperException.fromStatus(503, "").isRetryable(), "503 is retried");
        UsageRow row = UsageRow.from((Map<String, Object>) Json.parse("{\"model\":\"sim-7b-v1\",\"requests\":3,\"prompt_tokens\":10,\"completion_tokens\":5,\"total_tokens\":15}"));
        check(row.requests == 3 && row.totalTokens == 15, "usage rows parse");
    }
}
