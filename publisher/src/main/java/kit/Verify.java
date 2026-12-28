package kit;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** 서버의 조회 API 응답을 기대 결과 파일과 비교한다. */
final class Verify {

    enum Outcome { OK, OK_STATS_DIFFER, FAIL }

    record Result(Outcome outcome, List<String> lines) {
    }

    private static final ZoneOffset KST = ZoneOffset.ofHours(9);
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    private final String server;

    Verify(String server) {
        this.server = server.endsWith("/") ? server.substring(0, server.length() - 1) : server;
    }

    Result run(Path expectedFile) throws IOException, InterruptedException {
        Map<String, Object> expected = Json.object(Files.readString(expectedFile, StandardCharsets.UTF_8));
        List<String> state = new ArrayList<>();
        compareList("오더", "orderId", list(expected.get("transportOrders")), getList("/api/transport-orders"), state);
        compareList("로봇", "serialNumber", list(expected.get("robots")), getList("/api/robots"), state);

        List<String> stats = new ArrayList<>();
        List<String> notes = new ArrayList<>();
        HttpResponse<String> res = get("/api/events/stats");
        if (res.statusCode() == 404) {
            notes.add("(/api/events/stats 가 아직 없어 stats 는 비교하지 않았습니다)");
        } else if (res.statusCode() != 200) {
            stats.add("stats: GET /api/events/stats 가 " + res.statusCode() + " 로 응답");
        } else {
            compareStats(expected, Json.object(res.body()), stats);
        }

        List<String> lines = new ArrayList<>(state);
        lines.addAll(stats);
        lines.addAll(notes);
        if (!state.isEmpty()) {
            lines.add("FAIL (" + (state.size() + stats.size()) + "건 다름)");
            return new Result(Outcome.FAIL, lines);
        }
        if (!stats.isEmpty()) {
            lines.add("OK (stats differ)");
            return new Result(Outcome.OK_STATS_DIFFER, lines);
        }
        lines.add("OK");
        return new Result(Outcome.OK, lines);
    }

    /* ---------- 오더 · 로봇 ---------- */

    private void compareList(String label, String idField, List<Map<String, Object>> expected,
                             List<Map<String, Object>> actual, List<String> diff) {
        Map<String, Map<String, Object>> byId = new LinkedHashMap<>();
        for (Map<String, Object> row : actual) {
            byId.put(String.valueOf(row.get(idField)), row);
        }
        for (Map<String, Object> want : expected) {
            String id = String.valueOf(want.get(idField));
            Map<String, Object> got = byId.remove(id);
            if (got == null) {
                diff.add(label + " " + id + ": 서버에 없음");
                continue;
            }
            for (Map.Entry<String, Object> field : want.entrySet()) {
                Object w = field.getValue(), g = got.get(field.getKey());
                boolean same = field.getKey().equals("occurredAt") ? sameTime(w, g) : sameValue(w, g);
                if (!same) {
                    diff.add(label + " " + id + " " + field.getKey() + ": 기대 " + show(w) + ", 실제 " + show(g));
                }
            }
        }
        for (String extra : byId.keySet()) {
            diff.add(label + " " + extra + ": 기대 결과에 없는데 서버에 있음");
        }
    }

    static boolean sameValue(Object want, Object got) {
        if (want instanceof BigDecimal w && got instanceof BigDecimal g) {
            return w.compareTo(g) == 0;
        }
        return Objects.equals(want, got);
    }

    /** 같은 순간이면 표기가 달라도 같다고 본다(+09:00 · Z · 밀리초 생략). 시간대가 없으면 한국 시각으로 읽는다. */
    static boolean sameTime(Object want, Object got) {
        if (!(want instanceof String w) || !(got instanceof String g)) {
            return Objects.equals(want, got);
        }
        try {
            OffsetDateTime expected = OffsetDateTime.parse(w);
            try {
                return expected.toInstant().equals(OffsetDateTime.parse(g).toInstant());
            } catch (DateTimeParseException noOffset) {
                return expected.toInstant().equals(LocalDateTime.parse(g).toInstant(KST));
            }
        } catch (DateTimeParseException e) {
            return w.equals(g);
        }
    }

    /* ---------- stats ---------- */

    @SuppressWarnings("unchecked")
    private void compareStats(Map<String, Object> expected, Map<String, Object> actual, List<String> diff) {
        Map<String, Object> want = (Map<String, Object>) expected.get("stats");
        Map<String, Object> challenge = expected.get("challenge") instanceof Map<?, ?> c
                ? (Map<String, Object>) ((Map<String, Object>) c).get("stats") : null;
        exact("applied", want, actual, diff);
        exact("stale", want, actual, diff);
        // 서버가 conflicts 를 내주면 도전 Lv 7 을 한 것으로 보고 도전 기대값과 비교한다
        boolean lv7 = challenge != null && actual.get("conflicts") != null;
        Map<String, Object> dupWant = lv7 ? challenge : want;
        if (lv7) {
            exact("conflicts", challenge, actual, diff);
        }
        long w = number(dupWant.get("duplicates")), g = number(actual.get("duplicates"));
        if (g < w) {    // 재시작 실험에서는 더 올 수 있어 "이상" 이면 통과
            diff.add("stats duplicates: 기대 " + w + " 이상, 실제 " + show(actual.get("duplicates")));
        }
    }

    private static void exact(String field, Map<String, Object> want, Map<String, Object> actual, List<String> diff) {
        if (!sameValue(want.get(field), actual.get(field))) {
            diff.add("stats " + field + ": 기대 " + show(want.get(field)) + ", 실제 " + show(actual.get(field)));
        }
    }

    private static long number(Object v) {
        return v instanceof BigDecimal b ? b.longValue() : Long.MIN_VALUE;
    }

    /* ---------- HTTP ---------- */

    private HttpResponse<String> get(String path) throws IOException, InterruptedException {
        HttpRequest req = HttpRequest.newBuilder(URI.create(server + path))
                .timeout(Duration.ofSeconds(10)).header("Accept", "application/json").GET().build();
        return http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private List<Map<String, Object>> getList(String path) throws IOException, InterruptedException {
        HttpResponse<String> res = get(path);
        if (res.statusCode() != 200) {
            throw new IOException("GET " + path + " 가 " + res.statusCode() + " 로 응답했습니다");
        }
        Object body;
        try {
            body = Json.parse(res.body());
        } catch (IllegalArgumentException e) {
            throw new IOException("GET " + path + " 의 응답이 JSON 이 아닙니다: " + e.getMessage());
        }
        if (!(body instanceof List)) {
            throw new IOException("GET " + path + " 의 응답이 배열이 아닙니다 (페이지 객체로 감싸지 말고 배열 그대로)");
        }
        return list(body);
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> list(Object v) {
        return (List<Map<String, Object>>) v;
    }

    private static String show(Object v) {
        return v instanceof BigDecimal b ? b.stripTrailingZeros().toPlainString() : String.valueOf(v);
    }
}
