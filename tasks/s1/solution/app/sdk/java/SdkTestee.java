// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

public final class SdkTestee {
    private static void release(S1Client client) {
        if (client == null) return;
        try {
            client.close();
        } catch (IOException e) {
            System.err.println("Could not close unused SDK socket: " + e);
        }
    }

    public static void main(String[] args) throws Exception {
        if(args.length!=2 || !args[0].equals("--endpoints")) throw new IllegalArgumentException("--endpoints FILE required");
        Map<String,Object> endpoints=Json.object(Json.parse(Files.readString(Path.of(args[1]))));
        DataInputStream in=new DataInputStream(System.in);
        DataOutputStream out=new DataOutputStream(System.out);
        S1Client client=null;
        try {
            while(true) {
                int length;
                try { length=in.readInt(); } catch(EOFException end) { break; }
                if(length<0 || length>24*1024*1024) throw new IllegalArgumentException("frame size");
                byte[] body=in.readNBytes(length);
                if(body.length!=length) throw new EOFException("truncated frame");
                Map<String,Object> command=Json.object(Json.parse(new String(body,StandardCharsets.UTF_8)));
                String cmd=(String)command.get("cmd");
                Map<String,Object> result=new LinkedHashMap<>();
                if("hello".equals(cmd)) {
                    result.put("lang","java"); result.put("sdk_version","0.7.0"); result.put("optional_features",java.util.List.of());
                } else if("connect".equals(cmd)) {
                    try {
                        Map<String,Object> config = Json.object(command.getOrDefault("config", Map.of()));
                        if (!java.util.Set.of("base_url", "timeout_ms", "max_attempts").containsAll(config.keySet()))
                            throw new IllegalArgumentException("unexpected configuration");
                        long timeout = (Long)config.getOrDefault("timeout_ms", 1000L);
                        long attempts = (Long)config.getOrDefault("max_attempts", 2L);
                        S1Client previous = client;
                        client = new S1Client((String)config.getOrDefault("base_url", endpoints.get("gateway")),
                                timeout, Math.toIntExact(attempts));
                        release(previous);
                        result.put("result", "ok");
                    } catch (RuntimeException exc) {
                        result.put("result", "error"); result.put("code", "INVALID_REQUEST");
                    }
                } else if("op".equals(cmd)) {
                    result.put("id",command.get("id"));
                    try {
                        Map<String,Object> request=new LinkedHashMap<>(Json.object(command.getOrDefault("args",Map.of())));
                        request.put("op",command.get("op"));
                        Map<String,Object> response=client.operation(request);
                        result.put("result",response.remove("status")); result.putAll(response);
                    } catch(Exception exc) { result.put("result","runtime_error"); result.put("detail",exc.toString()); }
                } else if("close".equals(cmd) || "bye".equals(cmd)) {
                    release(client);
                    client=null; result.put("result","ok");
                } else { result.put("result","runtime_error"); result.put("detail","unknown command"); }
                byte[] encoded=Json.stringify(result).getBytes(StandardCharsets.UTF_8);
                out.writeInt(encoded.length); out.write(encoded); out.flush();
                if("bye".equals(cmd)) break;
            }
        } finally {
            release(client);
        }
    }
}
