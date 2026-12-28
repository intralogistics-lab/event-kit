package kit;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** 작은 JSON 읽기. 객체는 Map, 배열은 List, 숫자는 BigDecimal, 그 밖은 String·Boolean·null. */
final class Json {

    private final String s;
    private int p;

    private Json(String s) {
        this.s = s;
    }

    /** 형식이 틀리면 IllegalArgumentException. */
    static Object parse(String text) {
        Json j = new Json(text);
        j.space();
        Object v = j.value();
        j.space();
        if (j.p != text.length()) {
            throw j.error("값 뒤에 글자가 더 있습니다");
        }
        return v;
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> object(String text) {
        Object v = parse(text);
        if (!(v instanceof Map)) {
            throw new IllegalArgumentException("JSON 객체가 아닙니다");
        }
        return (Map<String, Object>) v;
    }

    private Object value() {
        if (p >= s.length()) {
            throw error("중간에 끝났습니다");
        }
        char c = s.charAt(p);
        if (c == '{') {
            return readObject();
        }
        if (c == '[') {
            return readArray();
        }
        if (c == '"') {
            return readString();
        }
        if (s.startsWith("true", p)) {
            p += 4;
            return Boolean.TRUE;
        }
        if (s.startsWith("false", p)) {
            p += 5;
            return Boolean.FALSE;
        }
        if (s.startsWith("null", p)) {
            p += 4;
            return null;
        }
        int start = p;
        while (p < s.length() && "+-0123456789.eE".indexOf(s.charAt(p)) >= 0) {
            p++;
        }
        try {
            return new BigDecimal(s.substring(start, p));
        } catch (NumberFormatException e) {
            throw error("알 수 없는 값");
        }
    }

    private Map<String, Object> readObject() {
        Map<String, Object> out = new LinkedHashMap<>();
        p++;
        space();
        if (peek() == '}') {
            p++;
            return out;
        }
        while (true) {
            space();
            if (peek() != '"') {
                throw error("필드 이름이 와야 합니다");
            }
            String key = readString();
            space();
            expect(':');
            space();
            out.put(key, value());
            space();
            char c = next();
            if (c == '}') {
                return out;
            }
            if (c != ',') {
                throw error("',' 또는 '}' 가 와야 합니다");
            }
        }
    }

    private List<Object> readArray() {
        List<Object> out = new ArrayList<>();
        p++;
        space();
        if (peek() == ']') {
            p++;
            return out;
        }
        while (true) {
            space();
            out.add(value());
            space();
            char c = next();
            if (c == ']') {
                return out;
            }
            if (c != ',') {
                throw error("',' 또는 ']' 가 와야 합니다");
            }
        }
    }

    private String readString() {
        p++;
        StringBuilder sb = new StringBuilder();
        while (true) {
            char c = next();
            if (c == '"') {
                return sb.toString();
            }
            if (c != '\\') {
                sb.append(c);
                continue;
            }
            char e = next();
            switch (e) {
                case 'n' -> sb.append('\n');
                case 't' -> sb.append('\t');
                case 'r' -> sb.append('\r');
                case 'b' -> sb.append('\b');
                case 'f' -> sb.append('\f');
                case 'u' -> {
                    if (p + 4 > s.length()) {
                        throw error("\\u 뒤에 네 자리가 와야 합니다");
                    }
                    sb.append((char) Integer.parseInt(s.substring(p, p + 4), 16));
                    p += 4;
                }
                default -> sb.append(e);
            }
        }
    }

    private void space() {
        while (p < s.length() && Character.isWhitespace(s.charAt(p))) {
            p++;
        }
    }

    private char peek() {
        if (p >= s.length()) {
            throw error("중간에 끝났습니다");
        }
        return s.charAt(p);
    }

    private char next() {
        char c = peek();
        p++;
        return c;
    }

    private void expect(char want) {
        if (next() != want) {
            throw error("'" + want + "' 가 와야 합니다");
        }
    }

    private IllegalArgumentException error(String what) {
        return new IllegalArgumentException("JSON " + p + "번째 글자: " + what);
    }
}
