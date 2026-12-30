// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package io.juniper.client;

import java.util.Map;

/** One row of a usage report: the counters of an adapter version. */
public final class UsageRow {
    public final String adapter;
    public final long version;
    public final String release;
    public final long requests;
    public final long promptTokens;
    public final long completionTokens;
    public final long deviceTokens;

    private UsageRow(Map<String, Object> row) {
        this.adapter = (String) row.get("adapter");
        this.version = (Long) row.get("version");
        this.release = (String) row.get("release");
        this.requests = (Long) row.get("requests");
        this.promptTokens = (Long) row.get("prompt_tokens");
        this.completionTokens = (Long) row.get("completion_tokens");
        this.deviceTokens = (Long) row.get("device_tokens");
    }

    /** Throws a RuntimeException if a counter is missing or a member has another type. */
    static UsageRow from(Map<String, Object> row) {
        return new UsageRow(row);
    }
}
