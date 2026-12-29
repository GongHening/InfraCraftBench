// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package io.juniper.client;

import java.util.Map;

/** One row of a usage report. */
public final class UsageRow {
    public final String model;
    public final int requests;
    public final int promptTokens;
    public final int completionTokens;
    public final int totalTokens;

    public UsageRow(String model, int requests, int promptTokens, int completionTokens, int totalTokens) {
        this.model = model;
        this.requests = requests;
        this.promptTokens = promptTokens;
        this.completionTokens = completionTokens;
        this.totalTokens = totalTokens;
    }

    static int count(Map<String, Object> row, String key) {
        Object value = row.get(key);
        return value instanceof Number n ? n.intValue() : 0;
    }

    static UsageRow from(Map<String, Object> row) {
        return new UsageRow(String.valueOf(row.get("model")), count(row, "requests"), count(row, "prompt_tokens"),
                count(row, "completion_tokens"), count(row, "total_tokens"));
    }
}
