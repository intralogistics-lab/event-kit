package kit;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * gradle brokerTest. Kafka 브로커를 이 PC 안에 띄우고, 완성된 event-publisher.jar 를 명령줄 그대로 실행해
 * 실제로 들어간 레코드를 읽어 확인한다. 작업 폴더는 저장소 맨 위.
 */
public final class BrokerTest {

    private static final List<String> TOPICS = List.of("transport-order-events", "robot-events");
    private static final Path JAR = Path.of("publisher/build/libs/event-publisher.jar");
    private static String broker;
    private static KafkaConsumer<String, String> consumer;
    private static final Map<TopicPartition, Long> readUpTo = new HashMap<>();
    private static int passed, failed;

    private record Run(int code, String out, String err) {
    }

    private static Run publish(String... args) throws Exception {
        List<String> cmd = new ArrayList<>(List.of("java", "-Dstdout.encoding=UTF-8", "-Dstderr.encoding=UTF-8",
                "-jar", JAR.toString(), "publish"));
        cmd.addAll(List.of(args));
        Process p = new ProcessBuilder(cmd).start();
        String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        String err = new String(p.getErrorStream().readAllBytes(), StandardCharsets.UTF_8);
        if (!p.waitFor(60, TimeUnit.SECONDS)) {
            p.destroyForcibly();
            throw new AssertionError("60초 안에 끝나지 않음");
        }
        return new Run(p.exitValue(), out, err);
    }

    /** 지난번에 읽은 곳 뒤로 새로 들어온 레코드를 파티션 순서대로 읽는다. */
    private static List<ConsumerRecord<String, String>> fresh() {
        List<ConsumerRecord<String, String>> out = new ArrayList<>();
        Map<TopicPartition, Long> end = consumer.endOffsets(consumer.assignment());
        end.forEach((tp, e) -> consumer.seek(tp, readUpTo.getOrDefault(tp, 0L)));
        long need = end.entrySet().stream().mapToLong(e -> e.getValue() - readUpTo.getOrDefault(e.getKey(), 0L)).sum();
        long deadline = System.currentTimeMillis() + 10_000;
        while (out.size() < need && System.currentTimeMillis() < deadline) {
            consumer.poll(Duration.ofMillis(300)).forEach(out::add);
        }
        readUpTo.putAll(end);
        return out;
    }

    private static String eventKey(String json) {
        Map<String, Object> e = Json.object(json);
        return (String) (e.containsKey("orderId") ? e.get("orderId") : e.get("serialNumber"));
    }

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

    public static void main(String[] args) throws Exception {
        EmbeddedKafkaKraftBroker embedded = new EmbeddedKafkaKraftBroker(1, 3, TOPICS.toArray(String[]::new));
        embedded.afterPropertiesSet();
        broker = embedded.getBrokersAsString();
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumer = new KafkaConsumer<>(p);
        List<TopicPartition> all = new ArrayList<>();
        for (String t : TOPICS) {
            for (int i = 0; i < 3; i++) {
                all.add(new TopicPartition(t, i));
            }
        }
        consumer.assign(all);
        System.out.println("브로커 " + broker);

        test("기본(key auto): 파일의 모든 줄이 들어가고, 같은 대상은 한 파티션에 파일 순서대로", () -> {
            Run r = publish("--file", "samples/events-duplicate.jsonl", "--broker", broker, "--rate", "0");
            eq(0, r.code(), "종료 코드: " + r.err());
            check(r.out().contains("147건"), "출력: " + r.out());
            List<ConsumerRecord<String, String>> got = fresh();
            eq(147, got.size(), "레코드 수");
            List<String> lines = Files.readAllLines(Path.of("samples/events-duplicate.jsonl"));
            Map<String, List<String>> wantByKey = new HashMap<>(), gotByKey = new HashMap<>();
            for (String line : lines) {
                wantByKey.computeIfAbsent(eventKey(line), k -> new ArrayList<>()).add(line);
            }
            Map<String, Set<Integer>> partitionsOfKey = new HashMap<>();
            got.sort((a, b) -> a.partition() != b.partition() ? Integer.compare(a.partition(), b.partition())
                    : Long.compare(a.offset(), b.offset()));
            for (ConsumerRecord<String, String> rec : got) {
                eq(eventKey(rec.value()), rec.key(), "key");
                eq(rec.value().contains("orderId") ? "transport-order-events" : "robot-events", rec.topic(), "토픽");
                gotByKey.computeIfAbsent(rec.key(), k -> new ArrayList<>()).add(rec.value());
                partitionsOfKey.computeIfAbsent(rec.key(), k -> new HashSet<>()).add(rec.partition());
            }
            eq(15, gotByKey.size(), "대상 수(오더 12 + 로봇 3)");
            for (String key : wantByKey.keySet()) {
                eq(1, partitionsOfKey.get(key).size(), key + " 의 파티션 수");
                eq(wantByKey.get(key), gotByKey.get(key), key + " 의 순서");
            }
            Set<Integer> used = new HashSet<>();
            partitionsOfKey.forEach((k, v) -> {
                if (k.startsWith("TO-")) {
                    used.addAll(v);
                }
            });
            check(used.size() >= 2, "오더 12개가 파티션 여러 개에 나뉘어야 함: " + used);
        });

        test("--key none: key 없이 세 파티션에 고르게, 한 오더가 여러 파티션에 흩어진다", () -> {
            Run r = publish("--file", "samples/events-normal.jsonl", "--broker", broker, "--key", "none", "--rate", "0");
            eq(0, r.code(), "종료 코드: " + r.err());
            List<ConsumerRecord<String, String>> got = fresh();
            eq(120, got.size(), "레코드 수");
            check(got.stream().allMatch(rec -> rec.key() == null), "key 는 null");
            Map<String, Integer> perPartition = new HashMap<>();
            Map<String, Set<Integer>> spread = new HashMap<>();
            for (ConsumerRecord<String, String> rec : got) {
                perPartition.merge(rec.topic() + "-" + rec.partition(), 1, Integer::sum);
                spread.computeIfAbsent(eventKey(rec.value()), k -> new HashSet<>()).add(rec.partition());
            }
            eq(6, perPartition.size(), "쓰인 파티션 수");
            check(perPartition.values().stream().allMatch(n -> n == 20), "파티션마다 20건: " + perPartition);
            eq(3, spread.get("TO-0001").size(), "TO-0001 이 흩어진 파티션 수");
        });

        test("--poison: 깨진 레코드 3건이 오더 토픽에 더 들어간다", () -> {
            Run r = publish("--file", "samples/events-normal.jsonl", "--broker", broker, "--poison", "--rate", "0");
            eq(0, r.code(), "종료 코드: " + r.err());
            List<ConsumerRecord<String, String>> got = fresh();
            eq(123, got.size(), "레코드 수");
            List<ConsumerRecord<String, String>> bad = got.stream()
                    .filter(rec -> rec.key() != null && rec.key().startsWith("TO-9")).toList();
            eq(3, bad.size(), "깨진 레코드 수");
            check(bad.stream().allMatch(rec -> rec.topic().equals("transport-order-events")), "오더 토픽");
            eq(1, bad.stream().filter(rec -> {
                try {
                    Json.parse(rec.value());
                    return false;
                } catch (IllegalArgumentException e) {
                    return true;
                }
            }).count(), "JSON 이 깨진 것");
        });

        test("--rate 30: 120건에 약 4초", () -> {
            Run r = publish("--file", "samples/events-normal.jsonl", "--broker", broker, "--rate", "30");
            eq(0, r.code(), "종료 코드: " + r.err());
            Matcher m = Pattern.compile("([0-9.]+)초").matcher(r.out().substring(r.out().indexOf("보냄:")));
            check(m.find(), "걸린 시간 출력: " + r.out());
            double took = Double.parseDouble(m.group(1));
            check(took > 3.7 && took < 5.5, "걸린 시간: " + took);
            eq(120, fresh().size(), "레코드 수");
        });

        test("Kafka 가 없으면 이유를 알리고 끝난다", () -> {
            long start = System.currentTimeMillis();
            Run r = publish("--file", "samples/events-normal.jsonl", "--broker", "localhost:1", "--rate", "0");
            eq(2, r.code(), "종료 코드");
            check(r.err().contains("보내지 못했습니다"), "안내: " + r.err());
            check(System.currentTimeMillis() - start < 25_000, "25초 안에 끝나야 함");
        });

        System.out.println("\n통과 " + passed + " · 실패 " + failed);
        consumer.close();
        embedded.destroy();
        System.exit(failed == 0 ? 0 : 1);
    }
}
