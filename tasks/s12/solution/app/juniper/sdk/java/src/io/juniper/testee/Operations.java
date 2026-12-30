// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package io.juniper.testee;

import io.juniper.client.ChatResult;
import io.juniper.client.JuniperClient;
import io.juniper.client.JuniperException;
import io.juniper.client.UsageRow;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Maps sdk-testee operations onto the client and its results onto reply objects. */
final class Operations {
    private Operations() {
    }

    static Map<String, Object> ok() {
        Map<String, Object> reply = new LinkedHashMap<>();
        reply.put("result", "ok");
        return reply;
    }

    static Map<String, Object> error(Object id, JuniperException e) {
        Map<String, Object> reply = new LinkedHashMap<>();
        reply.put("id", id);
        reply.put("result", "error");
        reply.put("code", e.getCode());
        reply.put("http_status", e.getHttpStatus());
        reply.put("retryable", e.isRetryable());
        reply.put("attempts", e.getAttempts());
        return reply;
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> asMap(Object value) {
        return value instanceof Map<?, ?> ? (Map<String, Object>) value : new LinkedHashMap<>();
    }

    static String text(Object value) {
        return value == null ? null : String.valueOf(value);
    }

    @SuppressWarnings("unchecked")
    static JuniperClient.ChatRequest chatRequest(Map<String, Object> args) {
        JuniperClient.ChatRequest request = new JuniperClient.ChatRequest();
        request.model = String.valueOf(args.getOrDefault("model", "sim-7b-v1"));
        request.adapter = text(args.get("adapter"));
        Object messages = args.get("messages");
        if (messages instanceof List<?> list) {
            for (Object item : list) {
                request.messages.add((Map<String, Object>) item);
            }
        }
        if (args.get("max_tokens") instanceof Number n) {
            request.maxTokens = n.intValue();
        } else if (args.get("max_tokens") instanceof String s) {
            request.maxTokens = Integer.valueOf(s);
        }
        if (args.get("temperature") instanceof Number n) {
            request.temperature = n.doubleValue();
        }
        if (args.get("top_p") instanceof Number n) {
            request.topP = n.doubleValue();
        }
        if (args.get("seed") != null) {
            request.seed = Long.valueOf(String.valueOf(args.get("seed")));
        }
        request.stream = Boolean.TRUE.equals(args.get("stream"));
        request.includeUsage = Boolean.TRUE.equals(args.get("include_usage"));
        request.idempotencyKey = text(args.get("idempotency_key"));
        request.requestId = text(args.get("request_id"));
        return request;
    }

    static Map<String, Object> chatValue(ChatResult result) {
        Map<String, Object> usage = null;
        if (result.totalTokens > 0) {
            usage = new LinkedHashMap<>();
            usage.put("prompt_tokens", String.valueOf(result.promptTokens));
            usage.put("completion_tokens", String.valueOf(result.completionTokens));
            usage.put("total_tokens", String.valueOf(result.totalTokens));
        }
        Map<String, Object> value = new LinkedHashMap<>();
        value.put("text", result.text);
        value.put("finish_reason", result.finishReason);
        value.put("adapter", decimals(result.adapter));
        value.put("usage", usage);
        value.put("token_events", result.tokenEvents);
        value.put("request_id", result.requestId);
        value.put("idempotency_key", result.idempotencyKey);
        return value;
    }

    static List<Object> usageValue(List<UsageRow> rows) {
        List<Object> out = new ArrayList<>();
        for (UsageRow row : rows) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("adapter", row.adapter);
            item.put("version", String.valueOf(row.version));
            item.put("release", row.release);
            item.put("requests", String.valueOf(row.requests));
            item.put("prompt_tokens", String.valueOf(row.promptTokens));
            item.put("completion_tokens", String.valueOf(row.completionTokens));
            item.put("device_tokens", String.valueOf(row.deviceTokens));
            out.add(item);
        }
        return out;
    }

    static Object decimals(Object value) {
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> copy = new LinkedHashMap<>();
            map.forEach((key, item) -> copy.put(String.valueOf(key), decimals(item)));
            return copy;
        }
        return value instanceof Number ? value.toString() : value;
    }

    /** Runs one "op" command; never throws. */
    static Map<String, Object> run(JuniperClient client, Map<String, Object> command) {
        Object id = command.get("id");
        String op = String.valueOf(command.get("op"));
        Map<String, Object> args = asMap(command.get("args"));
        try {
            if (client == null) {
                throw new JuniperException("protocol", 0, false, "connect first");
            }
            Map<String, Object> reply = new LinkedHashMap<>();
            reply.put("id", id);
            reply.put("result", "ok");
            if (op.equals("chat")) {
                ChatResult result = client.chat(chatRequest(args));
                reply.put("attempts", result.attempts);
                reply.put("value", chatValue(result));
            } else if (op.equals("usage")) {
                JuniperClient.Reply<List<UsageRow>> report = client.usage(
                        Long.parseLong(text(args.get("from"))), Long.parseLong(text(args.get("to"))));
                reply.put("attempts", report.attempts());
                reply.put("value", usageValue(report.value()));
            } else {
                JuniperClient.Reply<Map<String, Object>> result = client.admin(op, args);
                reply.put("attempts", result.attempts());
                reply.put("value", decimals(result.value()));
            }
            return reply;
        } catch (JuniperException e) {
            return error(id, e);
        } catch (RuntimeException e) {
            JuniperException wrapped = new JuniperException("protocol", 0, false, String.valueOf(e.getMessage()));
            wrapped.setAttempts(0);
            return error(id, wrapped);
        }
    }
}
