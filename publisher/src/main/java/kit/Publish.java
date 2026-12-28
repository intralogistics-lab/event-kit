package kit;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** 샘플 파일(JSON Lines)을 위에서부터 한 줄씩 Kafka 로 보낸다. */
final class Publish {

    static final String ORDER_TOPIC = "transport-order-events";
    static final String ROBOT_TOPIC = "robot-events";

    record Outgoing(String topic, String key, String value) {
    }

    /** 파일을 읽어 보낼 레코드 목록을 만든다. poison 이면 깨진 레코드 3건을 사이에 끼운다. */
    static List<Outgoing> plan(Path file, boolean poison) throws IOException {
        List<Outgoing> out = new ArrayList<>();
        int lineNo = 0;
        for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
            lineNo++;
            if (line.isBlank()) {
                continue;
            }
            Map<String, Object> event;
            try {
                event = Json.object(line);
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException(file.getFileName() + " " + lineNo + "번째 줄: " + e.getMessage());
            }
            Object type = event.get("eventType");
            if ("TRANSPORT_ORDER_CHANGED".equals(type)) {
                out.add(new Outgoing(ORDER_TOPIC, (String) event.get("orderId"), line));
            } else if ("ROBOT_STATE_CHANGED".equals(type)) {
                out.add(new Outgoing(ROBOT_TOPIC, (String) event.get("serialNumber"), line));
            } else {
                throw new IllegalArgumentException(file.getFileName() + " " + lineNo + "번째 줄: 모르는 eventType " + type);
            }
        }
        if (poison) {
            List<Outgoing> bad = poison();
            for (int i = bad.size() - 1; i >= 0; i--) {      // 뒤에서부터 끼워야 앞 위치가 밀리지 않는다
                out.add(out.size() * (i + 1) / (bad.size() + 1), bad.get(i));
            }
        }
        return out;
    }

    /** 깨진 JSON 1 · version 누락 1 · 모르는 state 1. 샘플에 없는 오더 번호를 써서 현황에는 영향이 없다. */
    static List<Outgoing> poison() {
        String head = "\"eventType\":\"TRANSPORT_ORDER_CHANGED\",\"occurredAt\":\"2027-04-29T10:05:00.000+09:00\",";
        String tail = "\"type\":\"PICK\",\"robot\":null,\"from\":\"A-01-05\",\"to\":\"ST-01\",\"loadUnitId\":\"TOTE-0001\"}";
        return List.of(
                new Outgoing(ORDER_TOPIC, "TO-9001",
                        "{\"eventId\":\"poison-broken-json\"," + head + "\"orderId\":\"TO-9001\",\"version\":1,\"type\":\"PI"),
                new Outgoing(ORDER_TOPIC, "TO-9002",
                        "{\"eventId\":\"poison-no-version\"," + head + "\"orderId\":\"TO-9002\",\"state\":\"CREATED\"," + tail),
                new Outgoing(ORDER_TOPIC, "TO-9003",
                        "{\"eventId\":\"poison-unknown-state\"," + head
                                + "\"orderId\":\"TO-9003\",\"version\":1,\"state\":\"TELEPORTED\"," + tail));
    }

    /**
     * @param rate    초당 건수. 0 이면 쉬지 않고 보낸다
     * @param withKey false 면 key 없이, 파티션을 차례로 돌아가며 보낸다
     * @return 토픽별로 보낸 건수
     */
    static Map<String, Integer> run(List<Outgoing> records, Sender sender, double rate, boolean withKey)
            throws InterruptedException {
        Map<String, Integer> sent = new LinkedHashMap<>();
        Map<String, Integer> turn = new LinkedHashMap<>();
        long gapNanos = rate <= 0 ? 0 : Math.round(1_000_000_000L / rate);
        long due = System.nanoTime();
        for (Outgoing r : records) {
            if (gapNanos > 0) {
                long wait = due - System.nanoTime();
                if (wait > 0) {
                    Thread.sleep(wait / 1_000_000, (int) (wait % 1_000_000));
                }
                due += gapNanos;
            }
            if (withKey) {
                sender.send(r.topic(), r.key(), null, r.value());
            } else {
                int n = turn.merge(r.topic(), 1, Integer::sum) - 1;
                sender.send(r.topic(), null, n % sender.partitions(r.topic()), r.value());
            }
            sent.merge(r.topic(), 1, Integer::sum);
        }
        sender.flush();
        return sent;
    }

    private Publish() {
    }
}
