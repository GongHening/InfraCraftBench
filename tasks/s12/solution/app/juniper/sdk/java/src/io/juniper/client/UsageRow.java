// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package io.juniper.client;

import java.util.Map;

/** One row of a usage report. */
public final class UsageRow {
    public final String model;
    public final String adapter;
    public final long version;
    public final String release;
    public final long deviceTokens;
    public final long requests;
    public final long promptTokens;
    public final long completionTokens;
    public final long totalTokens;

    private UsageRow(Map<String, Object> row) {
        String model = (String) row.get("model");
        long requests = count(row, "requests");
        long promptTokens = count(row, "prompt_tokens");
        long completionTokens = count(row, "completion_tokens");
        long totalTokens = count(row, "total_tokens");
        this.adapter = (String) row.get("adapter");
        this.version = count(row, "version");
        this.release = (String) row.get("release");
        this.deviceTokens = count(row, "device_tokens");
        this.model = model;
        this.requests = requests;
        this.promptTokens = promptTokens;
        this.completionTokens = completionTokens;
        this.totalTokens = totalTokens;
    }

    static long count(Map<String, Object> row, String key) {
        Object value = row.get(key);
        return value instanceof Number n ? n.longValue() : 0;
    }

    static UsageRow from(Map<String, Object> row) {
        return new UsageRow(row);
    }
}
