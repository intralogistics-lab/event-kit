package kit;

import java.util.Map;

/** 레코드를 Kafka 로 보내는 쪽. 시험에서는 가짜로 바꿔 끼운다. */
interface Sender extends AutoCloseable {

    /** 토픽마다 파티션 수. key 없이 보낼 때 파티션을 돌아가며 고르는 데 쓴다. */
    int partitions(String topic);

    /** key 와 partition 은 null 일 수 있다. partition 이 null 이면 key 로 파티션이 정해진다. */
    void send(String topic, String key, Integer partition, String value);

    /** 보낸 것이 모두 브로커에 닿을 때까지 기다린다. 하나라도 실패했으면 예외. */
    void flush();

    @Override
    void close();

    Map<String, Integer> NO_PARTITIONS = Map.of();
}
