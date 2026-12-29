// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package io.juniper.testee;

import io.juniper.client.Json;
import io.juniper.client.JuniperClient;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/** sdk-load for the Java client: JSON lines in, completions out, one shared client. */
public final class Load {
    private Load() {
    }

    private static final PrintStream OUT = new PrintStream(System.out, true, StandardCharsets.UTF_8);

    private static synchronized void emit(Map<String, Object> value) {
        OUT.println(Json.write(value));
    }

    public static void main(String[] args) throws IOException, InterruptedException {
        BufferedReader reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        ExecutorService pool = Executors.newFixedThreadPool(96);
        List<Future<?>> pending = new ArrayList<>();
        JuniperClient client = null;
        String line;
        while ((line = reader.readLine()) != null) {
            if (line.isBlank()) {
                continue;
            }
            Map<String, Object> command = Operations.asMap(Json.parse(line));
            String cmd = String.valueOf(command.get("cmd"));
            if (cmd.equals("connect")) {
                client = Testee.connect(Operations.asMap(command.get("config")));
            } else if (cmd.equals("submit")) {
                final JuniperClient shared = client;
                final Object id = command.get("id");
                pending.add(pool.submit(() -> {
                    Map<String, Object> result = Operations.run(shared, command);
                    Map<String, Object> output = new LinkedHashMap<>();
                    output.put("id", id);
                    output.put("sdk_result", result);
                    emit(output);
                }));
            } else if (cmd.equals("drain")) {
                for (Future<?> future : pending) {
                    try {
                        future.get();
                    } catch (ExecutionException e) {
                        System.err.println("sdk-load: " + e.getCause());
                    }
                }
                Map<String, Object> drained = new LinkedHashMap<>();
                drained.put("drained", pending.size());
                emit(drained);
                pending.clear();
            }
        }
        pool.shutdown();
    }
}
