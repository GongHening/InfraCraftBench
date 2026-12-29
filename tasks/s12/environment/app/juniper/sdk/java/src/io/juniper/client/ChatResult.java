// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package io.juniper.client;

import java.util.List;

/** Result of a chat completion. */
public final class ChatResult {
    public final String text;
    public final String finishReason;
    public final int promptTokens;
    public final int completionTokens;
    public final int totalTokens;
    public final List<String> tokenEvents;
    public final String requestId;
    public final String idempotencyKey;
    public final int attempts;

    public ChatResult(String text, String finishReason, int promptTokens, int completionTokens, int totalTokens,
                      List<String> tokenEvents, String requestId, String idempotencyKey, int attempts) {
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
