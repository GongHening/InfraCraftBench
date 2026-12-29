// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Small strict JSON codec; preserving decimal strings is part of the wire API. */
public final class Json {
    private final String source;
    private int position;
    private Json(String source) { this.source = source; }

    public static Object parse(String text) {
        Json parser = new Json(text);
        Object value = parser.value();
        parser.space();
        if (parser.position != text.length()) throw new IllegalArgumentException("trailing JSON");
        return value;
    }
    @SuppressWarnings("unchecked")
    public static Map<String,Object> object(Object value) {
        if (!(value instanceof Map)) throw new IllegalArgumentException("expected object");
        return (Map<String,Object>) value;
    }
    private void space() {
        while (position < source.length() && " \t\r\n".indexOf(source.charAt(position)) >= 0) position++;
    }
    private char take() {
        if (position == source.length()) throw new IllegalArgumentException("unexpected EOF");
        return source.charAt(position++);
    }
    private void expect(char c) { if (take() != c) throw new IllegalArgumentException("expected " + c); }
    private Object value() {
        space();
        if (position == source.length()) throw new IllegalArgumentException("missing value");
        char c = source.charAt(position);
        if (c == '"') return string();
        if (c == '{') {
            position++;
            Map<String,Object> map = new LinkedHashMap<>();
            space();
            if (position < source.length() && source.charAt(position) == '}') { position++; return map; }
            while (true) {
                space(); String key = string(); space(); expect(':');
                if (map.containsKey(key)) throw new IllegalArgumentException("duplicate key");
                map.put(key,value()); space(); c=take();
                if (c=='}') return map;
                if (c!=',') throw new IllegalArgumentException("object separator");
            }
        }
        if (c == '[') {
            position++; List<Object> result = new ArrayList<>(); space();
            if (position < source.length() && source.charAt(position) == ']') { position++; return result; }
            while (true) {
                result.add(value()); space(); c=take();
                if (c==']') return result;
                if (c!=',') throw new IllegalArgumentException("array separator");
            }
        }
        for (String token : new String[]{"true","false","null"}) {
            if (source.startsWith(token,position)) {
                position+=token.length();
                return token.equals("null") ? null : token.equals("true");
            }
        }
        int start=position;
        if (source.charAt(position)=='-') position++;
        while(position<source.length() && Character.isDigit(source.charAt(position))) position++;
        boolean decimal=false;
        if(position<source.length() && source.charAt(position)=='.') {
            decimal=true; position++;
            while(position<source.length() && Character.isDigit(source.charAt(position))) position++;
        }
        if(position<source.length() && "eE".indexOf(source.charAt(position))>=0) {
            decimal=true; position++;
            if(position<source.length() && "+-".indexOf(source.charAt(position))>=0) position++;
            while(position<source.length() && Character.isDigit(source.charAt(position))) position++;
        }
        String number=source.substring(start,position);
        if (!number.matches("-?(0|[1-9][0-9]*)(\\.[0-9]+)?([eE][+-]?[0-9]+)?")) throw new IllegalArgumentException("bad number");
        if (decimal) return Double.valueOf(number);
        return Long.valueOf(number);
    }
    private String string() {
        expect('"'); StringBuilder out=new StringBuilder();
        while(true) {
            char c=take();
            if(c=='"') return out.toString();
            if(c<' ') throw new IllegalArgumentException("control character");
            if(c!='\\') { out.append(c); continue; }
            char escaped=take();
            switch(escaped) {
                case '"': case '\\': case '/': out.append(escaped); break;
                case 'b': out.append('\b'); break;
                case 'f': out.append('\f'); break;
                case 'n': out.append('\n'); break;
                case 'r': out.append('\r'); break;
                case 't': out.append('\t'); break;
                case 'u':
                    if(position+4>source.length()) throw new IllegalArgumentException("unicode EOF");
                    out.append((char)Integer.parseInt(source.substring(position,position+4),16)); position+=4; break;
                default: throw new IllegalArgumentException("bad escape");
            }
        }
    }
    public static String stringify(Object value) {
        if(value==null) return "null";
        if(value instanceof String) {
            StringBuilder out=new StringBuilder("\"");
            for(char c:((String)value).toCharArray()) {
                if(c=='"' || c=='\\') out.append('\\').append(c);
                else if(c<' ') out.append(String.format("\\u%04x",(int)c));
                else out.append(c);
            }
            return out.append('"').toString();
        }
        if(value instanceof Number || value instanceof Boolean) return value.toString();
        if(value instanceof Map) {
            List<String> parts=new ArrayList<>();
            for(Map.Entry<?,?> entry:((Map<?,?>)value).entrySet()) parts.add(stringify(entry.getKey().toString())+":"+stringify(entry.getValue()));
            return "{"+String.join(",",parts)+"}";
        }
        if(value instanceof Iterable) {
            List<String> parts=new ArrayList<>();
            for(Object entry:(Iterable<?>)value) parts.add(stringify(entry));
            return "["+String.join(",",parts)+"]";
        }
        throw new IllegalArgumentException("unsupported JSON value");
    }
}
