// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package io.juniper.client;

import java.util.List;
import java.util.Map;

/** Result of a chat completion. The token counts of a stream are 0 unless the request asked for them. */
public final class ChatResult {
    public final Map<String, Object> adapter;
    public final String text;
    public final String finishReason;
    public final long promptTokens;
    public final long completionTokens;
    public final long totalTokens;
    public final List<String> tokenEvents;
    public final String requestId;
    public final String idempotencyKey;
    public final int attempts;

    ChatResult(Map<String, Object> adapter, String text, String finishReason, long promptTokens,
               long completionTokens, long totalTokens, List<String> tokenEvents, String requestId,
               String idempotencyKey, int attempts) {
        this.adapter = adapter;
        this.text = text;
        this.finishReason = finishReason;
        this.promptTokens = promptTokens;
        this.completionTokens = completionTokens;
        this.totalTokens = totalTokens;
        this.tokenEvents = tokenEvents;
        this.requestId = requestId;
        this.idempotencyKey = idempotencyKey;
        this.attempts = attempts;
    }
}
