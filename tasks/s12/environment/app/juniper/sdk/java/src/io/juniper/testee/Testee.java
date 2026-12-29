// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package io.juniper.testee;

import io.juniper.client.Json;
import io.juniper.client.JuniperClient;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** sdk-testee for the Java client: 4-byte big-endian length, then UTF-8 JSON, both directions. */
public final class Testee {
    private Testee() {
    }

    static void write(DataOutputStream out, Map<String, Object> reply) throws IOException {
        byte[] data = Json.write(reply).getBytes(StandardCharsets.UTF_8);
        out.writeInt(data.length);
        out.write(data);
        out.flush();
    }

    static JuniperClient connect(Map<String, Object> config) {
        long timeout = config.get("timeout_ms") instanceof Number n ? n.longValue() : 30000L;
        int retries = config.get("max_retries") instanceof Number n ? n.intValue() : 2;
        return new JuniperClient(String.valueOf(config.get("base_url")), String.valueOf(config.get("api_key")), timeout, retries);
    }

    public static void main(String[] args) throws IOException {
        DataInputStream in = new DataInputStream(new BufferedInputStream(System.in));
        DataOutputStream out = new DataOutputStream(new BufferedOutputStream(System.out));
        JuniperClient client = null;
        while (true) {
            int length;
            try {
                length = in.readInt();
            } catch (EOFException e) {
                return;
            }
            byte[] data = new byte[length];
            in.readFully(data);
            Map<String, Object> command = Operations.asMap(Json.parse(new String(data, StandardCharsets.UTF_8)));
            String cmd = String.valueOf(command.get("cmd"));
            Map<String, Object> reply;
            if (cmd.equals("hello")) {
                reply = new LinkedHashMap<>();
                reply.put("lang", "java");
                reply.put("sdk_version", "1.4.0");
                reply.put("features", List.of("chat", "stream", "usage"));
            } else if (cmd.equals("connect")) {
                client = connect(Operations.asMap(command.get("config")));
                reply = Operations.ok();
            } else if (cmd.equals("op")) {
                reply = Operations.run(client, command);
            } else if (cmd.equals("close")) {
                client = null;
                reply = Operations.ok();
            } else if (cmd.equals("bye")) {
                write(out, Operations.ok());
                return;
            } else {
                reply = new LinkedHashMap<>();
                reply.put("result", "error");
                reply.put("code", "protocol");
            }
            write(out, reply);
        }
    }
}
