package kit;

import com.sun.net.httpserver.HttpServer;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/** gradle selfTest. 작업 폴더는 저장소 맨 위(samples/ 가 보이는 곳). */
public final class KitTest {

    private static final Path SAMPLES = Path.of("samples");
    private static int passed, failed;

    /* ---------- 기준 서버: 과제의 필수 규칙대로 처리해 조회 API 로 내준다 ---------- */

    static final class Reference implements AutoCloseable {
        boolean dedupe = true, versioned = true, lv7 = false, serveStats = true;
        Function<String, String> time = t -> t;
        int extraDuplicates = 0;
        final Map<String, Map<String, Object>> state = new LinkedHashMap<>();
        final Map<String, String> seen = new HashMap<>();
        int applied, stale, duplicates, conflicts;
        HttpServer server;

        Reference feed(String sample) throws Exception {
            for (String line : Files.readAllLines(SAMPLES.resolve(sample), StandardCharsets.UTF_8)) {
                Map<String, Object> e = Json.object(line);
                String id = (String) e.get("eventId");
                if (dedupe && seen.containsKey(id)) {
                    if (lv7 && !seen.get(id).equals(line)) {
                        conflicts++;
                    } else {
                        duplicates++;
                    }
                    continue;
                }
                seen.put(id, line);
                String key = (String) (e.containsKey("orderId") ? e.get("orderId") : e.get("serialNumber"));
                Map<String, Object> current = state.get(key);
                if (versioned && current != null
                        && ((BigDecimal) e.get("version")).compareTo((BigDecimal) current.get("version")) <= 0) {
                    stale++;
                    continue;
                }
                state.put(key, e);
                applied++;
            }
            return this;
        }

        String start() throws Exception {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/api/transport-orders", ex -> reply(ex, 200, rows("orderId")));
            server.createContext("/api/robots", ex -> reply(ex, 200, rows("serialNumber")));
            server.createContext("/api/events/stats", ex -> {
                if (!serveStats) {
                    reply(ex, 404, "{\"message\":\"not found\"}");
                    return;
                }
                reply(ex, 200, "{\"applied\":" + applied + ",\"stale\":" + stale + ",\"duplicates\":"
                        + (duplicates + extraDuplicates) + ",\"failed\":0" + (lv7 ? ",\"conflicts\":" + conflicts : "") + "}");
            });
            server.start();
            return "http://127.0.0.1:" + server.getAddress().getPort();
        }

        private String rows(String idField) {
            return state.values().stream().filter(e -> e.containsKey(idField)).map(e -> {
                StringBuilder sb = new StringBuilder("{");
                e.forEach((k, v) -> {
                    if (k.equals("eventId") || k.equals("eventType")) {
                        return;
                    }
                    Object out = k.equals("occurredAt") ? time.apply((String) v) : v;
                    sb.append('"').append(k).append("\":")
                            .append(out instanceof String s ? "\"" + s + "\"" : String.valueOf(out)).append(',');
                });
                return sb.append("\"updatedAt\":\"2027-04-29T10:30:00.000+09:00\"}").toString();
            }).collect(Collectors.joining(",", "[", "]"));
        }

        private static void reply(com.sun.net.httpserver.HttpExchange ex, int status, String body) throws java.io.IOException {
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.sendResponseHeaders(status, bytes.length);
            ex.getResponseBody().write(bytes);
            ex.close();
        }

        @Override
        public void close() {
            if (server != null) {
                server.stop(0);
            }
        }
    }

    /* ---------- 가짜 전송기 ---------- */

    static final class FakeSender implements Sender {
        record Sent(String topic, String key, Integer partition, String value) {
        }

        final List<Sent> sent = new ArrayList<>();
        boolean flushed, closed;

        @Override
        public int partitions(String topic) {
            return 3;
        }

        @Override
        public void send(String topic, String key, Integer partition, String value) {
            sent.add(new Sent(topic, key, partition, value));
        }

        @Override
        public void flush() {
            flushed = true;
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    /* ---------- 도구 ---------- */

    private interface Body {
        void run() throws Exception;
    }

    private static void test(String name, Body body) {
        try {
            body.run();
            passed++;
            System.out.println("  통과  " + name);
        } catch (Throwable t) {
            failed++;
            System.out.println("  실패  " + name + "\n        " + t);
        }
    }

    private static void eq(Object want, Object got, String what) {
        if (!String.valueOf(want).equals(String.valueOf(got))) {
            throw new AssertionError(what + ": 기대 " + want + ", 실제 " + got);
        }
    }

    private static void check(boolean ok, String what) {
        if (!ok) {
            throw new AssertionError(what);
        }
    }

    private static Verify.Result verify(Reference ref, String expected) throws Exception {
        try (ref) {
            return new Verify(ref.start()).run(SAMPLES.resolve(expected));
        }
    }

    private static String last(Verify.Result r) {
        return r.lines().get(r.lines().size() - 1);
    }

    /** Main.run 을 부르고 표준 출력·오류에 찍힌 것을 돌려준다. */
    private static String[] cli(String... args) {
        PrintStream out = System.out, err = System.err;
        ByteArrayOutputStream o = new ByteArrayOutputStream(), e = new ByteArrayOutputStream();
        int code;
        try {
            System.setOut(new PrintStream(o, true, StandardCharsets.UTF_8));
            System.setErr(new PrintStream(e, true, StandardCharsets.UTF_8));
            code = Main.run(args);
        } finally {
            System.setOut(out);
            System.setErr(err);
        }
        return new String[]{String.valueOf(code), o.toString(StandardCharsets.UTF_8), e.toString(StandardCharsets.UTF_8)};
    }

    public static void main(String[] args) {
        System.out.println("verify");
        for (String name : List.of("normal", "duplicate", "out-of-order")) {
            test("규칙대로 처리한 서버는 " + name + " 에서 OK", () -> {
                Verify.Result r = verify(new Reference().feed("events-" + name + ".jsonl"), "expected-" + name + ".json");
                eq(List.of("OK"), r.lines(), "출력");
            });
        }
        test("중복 방지가 없으면 duplicate 에서 틀린 오더를 줄 단위로 알려 준다", () -> {
            Reference ref = new Reference();
            ref.dedupe = false;
            ref.versioned = false;
            Verify.Result r = verify(ref.feed("events-duplicate.jsonl"), "expected-duplicate.json");
            eq(Verify.Outcome.FAIL, r.outcome(), "결과");
            check(r.lines().contains("오더 TO-0001 state: 기대 COMPLETED, 실제 IN_PROGRESS"), "TO-0001 줄: " + r.lines());
            check(last(r).startsWith("FAIL ("), "마지막 줄: " + last(r));
        });
        test("중복 방지만 있어도(Lv 3) duplicate 는 OK", () -> {
            Reference ref = new Reference();
            ref.versioned = false;
            eq("OK", last(verify(ref.feed("events-duplicate.jsonl"), "expected-duplicate.json")), "마지막 줄");
        });
        test("version 비교가 없으면 out-of-order 에서 오더와 로봇이 틀린다", () -> {
            Reference ref = new Reference();
            ref.versioned = false;
            Verify.Result r = verify(ref.feed("events-out-of-order.jsonl"), "expected-out-of-order.json");
            eq(Verify.Outcome.FAIL, r.outcome(), "결과");
            check(r.lines().stream().anyMatch(l -> l.startsWith("오더 TO-0004 state: 기대 COMPLETED, 실제 ASSIGNED")),
                    "TO-0004 줄: " + r.lines());
            check(r.lines().stream().anyMatch(l -> l.startsWith("로봇 AMR-03 displayState: 기대 IDLE, 실제 EXECUTING")),
                    "AMR-03 줄: " + r.lines());
        });
        test("현황은 같고 stats 만 다르면 OK (stats differ)", () -> {
            Reference ref = new Reference().feed("events-normal.jsonl");
            ref.applied -= 4;
            ref.stale += 4;
            Verify.Result r = verify(ref, "expected-normal.json");
            eq(Verify.Outcome.OK_STATS_DIFFER, r.outcome(), "결과");
            eq(List.of("stats applied: 기대 120, 실제 116", "stats stale: 기대 0, 실제 4", "OK (stats differ)"), r.lines(), "출력");
        });
        test("duplicates 는 기대값보다 많아도 통과, 적으면 다르다고 한다", () -> {
            Reference more = new Reference().feed("events-duplicate.jsonl");
            more.extraDuplicates = 3;
            eq("OK", last(verify(more, "expected-duplicate.json")), "많을 때");
            Reference less = new Reference().feed("events-duplicate.jsonl");
            less.extraDuplicates = -1;
            Verify.Result r = verify(less, "expected-duplicate.json");
            eq(List.of("stats duplicates: 기대 27 이상, 실제 26", "OK (stats differ)"), r.lines(), "적을 때");
        });
        test("stats 가 404 면 건너뛰고 OK", () -> {
            Reference ref = new Reference().feed("events-normal.jsonl");
            ref.serveStats = false;
            Verify.Result r = verify(ref, "expected-normal.json");
            eq(Verify.Outcome.OK, r.outcome(), "결과");
            eq(2, r.lines().size(), "안내 한 줄 + OK");
        });
        test("도전 Lv 7 을 한 서버(conflicts 2 · duplicates 25)도 OK", () -> {
            Reference ref = new Reference();
            ref.lv7 = true;
            ref.feed("events-duplicate.jsonl");
            eq(2, ref.conflicts, "conflicts");
            eq(25, ref.duplicates, "duplicates");
            eq(List.of("OK"), verify(ref, "expected-duplicate.json").lines(), "출력");
        });
        test("시각은 같은 순간이면 표기가 달라도 같다", () -> {
            Reference utc = new Reference().feed("events-normal.jsonl");
            utc.time = t -> OffsetDateTime.parse(t).withOffsetSameInstant(ZoneOffset.UTC).toString();   // Z, 밀리초 0 이면 생략
            eq("OK", last(verify(utc, "expected-normal.json")), "UTC");
            Reference local = new Reference().feed("events-normal.jsonl");
            local.time = t -> OffsetDateTime.parse(t).toLocalDateTime().format(DateTimeFormatter.ISO_LOCAL_DATE_TIME);
            eq("OK", last(verify(local, "expected-normal.json")), "시간대 없는 표기");
            Reference wrong = new Reference().feed("events-normal.jsonl");
            wrong.time = t -> OffsetDateTime.parse(t).plusSeconds(1).toString();
            eq(Verify.Outcome.FAIL, verify(wrong, "expected-normal.json").outcome(), "1초 다르면 실패");
        });
        test("서버에 없는 오더와 기대 결과에 없는 오더를 알려 준다", () -> {
            Reference ref = new Reference().feed("events-normal.jsonl");
            ref.state.remove("TO-0010");
            ref.state.put("TO-9003", Json.object("{\"orderId\":\"TO-9003\",\"version\":1}"));
            Verify.Result r = verify(ref, "expected-normal.json");
            check(r.lines().contains("오더 TO-0010: 서버에 없음"), "없는 오더: " + r.lines());
            check(r.lines().contains("오더 TO-9003: 기대 결과에 없는데 서버에 있음"), "남는 오더: " + r.lines());
        });
        test("서버가 꺼져 있으면 안내하고 끝낸다", () -> {
            String[] r = cli("verify", "--expected", "samples/expected-normal.json", "--server", "http://127.0.0.1:9");
            eq(2, r[0], "종료 코드");
            check(r[2].contains("서버에 연결할 수 없습니다"), "안내: " + r[2]);
        });

        System.out.println("publish");
        test("key auto: 파일 순서 그대로, 오더는 orderId · 로봇은 serialNumber 를 key 로", () -> {
            FakeSender fake = new FakeSender();
            Map<String, Integer> sent = Publish.run(Publish.plan(SAMPLES.resolve("events-normal.jsonl"), false), fake, 0, true);
            eq("{robot-events=60, transport-order-events=60}", new java.util.TreeMap<>(sent), "토픽별 건수");
            List<String> lines = Files.readAllLines(SAMPLES.resolve("events-normal.jsonl"));
            eq(lines, fake.sent.stream().map(FakeSender.Sent::value).toList(), "본문과 순서");
            for (FakeSender.Sent s : fake.sent) {
                Map<String, Object> e = Json.object(s.value());
                boolean order = e.containsKey("orderId");
                eq(order ? "transport-order-events" : "robot-events", s.topic(), "토픽");
                eq(order ? e.get("orderId") : e.get("serialNumber"), s.key(), "key");
                check(s.partition() == null, "파티션은 key 로 정해져야 함");
            }
            check(fake.flushed, "끝에서 flush");
        });
        test("key none: key 없이 파티션 0·1·2 를 돌아가며, 한 오더가 여러 파티션에 흩어진다", () -> {
            FakeSender fake = new FakeSender();
            Publish.run(Publish.plan(SAMPLES.resolve("events-normal.jsonl"), false), fake, 0, false);
            check(fake.sent.stream().allMatch(s -> s.key() == null), "key 는 null");
            Map<String, Set<Integer>> spread = new HashMap<>();
            for (FakeSender.Sent s : fake.sent) {
                Map<String, Object> e = Json.object(s.value());
                if (e.containsKey("orderId")) {
                    spread.computeIfAbsent((String) e.get("orderId"), k -> new HashSet<>()).add(s.partition());
                }
            }
            check(Set.of(0, 1, 2).equals(spread.get("TO-0001")), "TO-0001 의 파티션: " + spread.get("TO-0001"));
            long scattered = spread.values().stream().filter(p -> p.size() > 1).count();
            check(scattered >= 10, "흩어진 오더 수: " + scattered);
        });
        test("poison: 깨진 JSON · version 누락 · 모르는 state 가 중간에 한 건씩", () -> {
            List<Publish.Outgoing> plan = Publish.plan(SAMPLES.resolve("events-normal.jsonl"), true);
            eq(123, plan.size(), "건수");
            List<Integer> at = new ArrayList<>();
            for (int i = 0; i < plan.size(); i++) {
                if (plan.get(i).key().startsWith("TO-9")) {
                    at.add(i);
                }
            }
            eq(3, at.size(), "섞인 수");
            check(at.get(0) > 10 && at.get(2) < plan.size() - 10, "중간에 있어야 함: " + at);
            String broken = plan.get(at.get(0)).value();
            try {
                Json.parse(broken);
                throw new AssertionError("첫째는 깨진 JSON 이어야 함");
            } catch (IllegalArgumentException expected) {
                // 기대한 일
            }
            Map<String, Object> noVersion = Json.object(plan.get(at.get(1)).value());
            check(!noVersion.containsKey("version") && "CREATED".equals(noVersion.get("state")), "둘째는 version 누락");
            Map<String, Object> unknown = Json.object(plan.get(at.get(2)).value());
            eq("TELEPORTED", unknown.get("state"), "셋째는 모르는 state");
            check(plan.stream().filter(o -> o.key().startsWith("TO-9")).allMatch(o -> o.topic().equals(Publish.ORDER_TOPIC)), "오더 토픽");
        });
        test("--rate 는 초당 건수를 지킨다", () -> {
            List<Publish.Outgoing> some = Publish.plan(SAMPLES.resolve("events-normal.jsonl"), false).subList(0, 21);
            long start = System.nanoTime();
            Publish.run(some, new FakeSender(), 40, true);
            double took = (System.nanoTime() - start) / 1e9;
            check(took > 0.45 && took < 0.8, "21건을 초당 40건으로: " + took + "초");
        });
        test("명령줄: 가짜 전송기로 끝까지 보내고 건수를 찍는다", () -> {
            FakeSender fake = new FakeSender();
            Main.senders = broker -> fake;
            String[] r = cli("publish", "--file", "samples/events-duplicate.jsonl", "--rate=0", "--key", "none", "--poison");
            eq(0, r[0], "종료 코드: " + r[2]);
            eq(150, fake.sent.size(), "보낸 수");
            check(fake.closed, "전송기를 닫아야 함");
            check(r[1].contains("150건") && r[1].contains("transport-order-events"), "출력: " + r[1]);
        });
        test("명령줄: 잘못 쓰면 사용법을 보여 준다", () -> {
            eq(2, cli("publish")[0], "--file 없음");
            eq(2, cli("publish", "--file", "samples/nope.jsonl")[0], "없는 파일");
            eq(2, cli("publish", "--file", "samples/events-normal.jsonl", "--key", "random")[0], "모르는 key");
            eq(2, cli("verify", "--expected", "samples/expected-normal.json", "--sever", "x")[0], "오타 옵션");
            eq(2, cli("launch")[0], "모르는 명령");
            check(cli("launch")[2].contains("사용법"), "사용법 출력");
        });

        System.out.println("\n통과 " + passed + " · 실패 " + failed);
        System.exit(failed == 0 ? 0 : 1);
    }
}
