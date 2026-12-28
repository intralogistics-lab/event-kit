package kit;

import java.net.ConnectException;
import java.net.http.HttpConnectTimeoutException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

public final class Main {

    static final String USAGE = """
            사용법
              java -jar event-publisher.jar publish --file <샘플.jsonl> [--broker localhost:9092] [--rate 20] [--key auto|none] [--poison]
              java -jar event-publisher.jar verify --expected <기대결과.json> [--server http://localhost:8080]

            publish  샘플 파일을 위에서부터 한 줄씩 Kafka 로 보냅니다
              --rate N     초당 N건 (기본 20, 0 이면 쉬지 않고 보냄)
              --key auto   오더 이벤트는 orderId, 로봇 이벤트는 serialNumber 를 key 로 (기본)
              --key none   key 없이, 파티션을 차례로 돌아가며 보냄
              --poison     깨진 JSON 1 · version 누락 1 · 모르는 state 1 을 중간에 섞음

            verify   서버의 조회 API 응답을 기대 결과와 비교합니다. 전부 같으면 OK""";

    /** 실제 Kafka 전송기를 만드는 곳. 시험에서는 가짜로 바꾼다. */
    static Function<String, Sender> senders = KafkaSender::new;

    public static void main(String[] args) {
        System.exit(run(args));
    }

    static int run(String[] args) {
        try {
            if (args.length == 0 || Set.of("--help", "-h", "help").contains(args[0])) {
                System.out.println(USAGE);
                return args.length == 0 ? 2 : 0;
            }
            Map<String, String> opt = options(args);
            return switch (args[0]) {
                case "publish" -> publish(opt);
                case "verify" -> verify(opt);
                default -> throw new IllegalArgumentException("모르는 명령: " + args[0]);
            };
        } catch (IllegalArgumentException e) {
            System.err.println(e.getMessage());
            System.err.println();
            System.err.println(USAGE);
            return 2;
        } catch (ConnectException | HttpConnectTimeoutException e) {
            System.err.println("서버에 연결할 수 없습니다. 서버가 떠 있는지, --server 주소가 맞는지 확인하세요.");
            return 2;
        } catch (Exception e) {
            System.err.println("실패: " + (e.getMessage() == null ? e.toString() : e.getMessage()));
            return 2;
        }
    }

    private static int publish(Map<String, String> opt) throws Exception {
        allow(opt, "file", "broker", "rate", "key", "poison");
        Path file = existing(need(opt, "file"));
        String keyMode = opt.getOrDefault("key", "auto");
        if (!keyMode.equals("auto") && !keyMode.equals("none")) {
            throw new IllegalArgumentException("--key 는 auto 또는 none 입니다");
        }
        double rate;
        try {
            rate = Double.parseDouble(opt.getOrDefault("rate", "20"));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("--rate 는 숫자입니다");
        }
        if (rate < 0) {
            throw new IllegalArgumentException("--rate 는 0 이상입니다");
        }
        String broker = opt.getOrDefault("broker", "localhost:9092");
        List<Publish.Outgoing> records = Publish.plan(file, opt.containsKey("poison"));

        System.out.println(file.getFileName() + " " + records.size() + "건을 " + broker + " 로 보냅니다"
                + " (초당 " + (rate == 0 ? "최대" : trim(rate) + "건") + ", key " + keyMode
                + (opt.containsKey("poison") ? ", 깨진 레코드 3건 포함" : "") + ")");
        long start = System.nanoTime();
        Map<String, Integer> sent;
        try (Sender sender = senders.apply(broker)) {
            sent = Publish.run(records, sender, rate, keyMode.equals("auto"));
        }
        StringBuilder sb = new StringBuilder("보냄: ");
        sent.forEach((topic, n) -> sb.append(topic).append(' ').append(n).append("건 · "));
        sb.append(String.format("%.1f초", (System.nanoTime() - start) / 1e9));
        System.out.println(sb);
        return 0;
    }

    private static int verify(Map<String, String> opt) throws Exception {
        allow(opt, "expected", "server");
        Path expected = existing(need(opt, "expected"));
        Verify.Result result = new Verify(opt.getOrDefault("server", "http://localhost:8080")).run(expected);
        result.lines().forEach(System.out::println);
        return result.outcome() == Verify.Outcome.FAIL ? 1 : 0;
    }

    /* ---------- 옵션 ---------- */

    private static final Set<String> FLAGS = Set.of("poison");

    /** "--name value" 와 "--name=value" 를 모두 받는다. */
    static Map<String, String> options(String[] args) {
        Map<String, String> out = new HashMap<>();
        for (int i = 1; i < args.length; i++) {
            String a = args[i];
            if (!a.startsWith("--")) {
                throw new IllegalArgumentException("알 수 없는 인자: " + a);
            }
            int eq = a.indexOf('=');
            String name = eq < 0 ? a.substring(2) : a.substring(2, eq);
            if (FLAGS.contains(name)) {
                out.put(name, "true");
            } else if (eq >= 0) {
                out.put(name, a.substring(eq + 1));
            } else if (i + 1 < args.length && !args[i + 1].startsWith("--")) {
                out.put(name, args[++i]);
            } else {
                throw new IllegalArgumentException("--" + name + " 뒤에 값이 필요합니다");
            }
        }
        return out;
    }

    private static void allow(Map<String, String> opt, String... names) {
        for (String given : opt.keySet()) {
            if (!List.of(names).contains(given)) {
                throw new IllegalArgumentException("모르는 옵션: --" + given);
            }
        }
    }

    private static String need(Map<String, String> opt, String name) {
        String v = opt.get(name);
        if (v == null) {
            throw new IllegalArgumentException("--" + name + " 이 필요합니다");
        }
        return v;
    }

    private static Path existing(String name) {
        Path p = Path.of(name);
        if (!Files.isRegularFile(p)) {
            throw new IllegalArgumentException("파일이 없습니다: " + name);
        }
        return p;
    }

    private static String trim(double d) {
        return d == Math.rint(d) ? String.valueOf((long) d) : String.valueOf(d);
    }

    private Main() {
    }
}
