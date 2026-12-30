// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/** Harborstone's original dependency-free Java client. */
public final class S1Client {
    private final String base;
    private final int timeoutMs;
    private final int maxAttempts;
    private final HttpClient http;
    public S1Client(String base, int timeoutMs, int maxAttempts) {
        this.base=base.replaceAll("/$",""); this.timeoutMs=timeoutMs; this.maxAttempts=maxAttempts;
        this.http=HttpClient.newBuilder().connectTimeout(Duration.ofMillis(timeoutMs)).build();
    }
    private Map<String,Object> error(String code, boolean definite, boolean retryable) {
        Map<String,Object> result=new LinkedHashMap<>();
        result.put("status","error"); result.put("code",code);
        result.put("definite",definite); result.put("retryable",retryable);
        return result;
    }
    public Map<String,Object> operation(Map<String,Object> request) {
        Map<String,Object> result=error("CONNECTION",false,true);
        for(int attempt=1; attempt<=maxAttempts; attempt++) {
            try {
                HttpRequest wire=HttpRequest.newBuilder(URI.create(base+"/v1/op"))
                    .timeout(Duration.ofMillis(timeoutMs)).header("Content-Type","application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(Json.stringify(request))).build();
                HttpResponse<String> response=http.send(wire,HttpResponse.BodyHandlers.ofString());
                result=Json.object(Json.parse(response.body()));
            } catch(HttpTimeoutException exc) {
                result=error("TIMEOUT",false,true);
            } catch(IOException exc) {
                result=error("CONNECTION",false,true);
            } catch(InterruptedException exc) {
                Thread.currentThread().interrupt(); result=error("CANCELLED",false,false);
            } catch(RuntimeException exc) {
                result=error("PROTOCOL",false,false);
            }
            result.put("attempts",attempt);
            if("ok".equals(result.get("status")) || !Boolean.TRUE.equals(result.get("retryable"))) return result;
        }
        return result;
    }
}
