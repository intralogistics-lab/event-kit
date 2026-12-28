package kit;

/** Kafka 로 보내는 전송기. (kafka-clients 를 붙인 뒤 채운다) */
final class KafkaSender implements Sender {

    KafkaSender(String broker) {
        throw new UnsupportedOperationException("Kafka 전송이 아직 연결되지 않았습니다");
    }

    @Override
    public int partitions(String topic) {
        return 0;
    }

    @Override
    public void send(String topic, String key, Integer partition, String value) {
    }

    @Override
    public void flush() {
    }

    @Override
    public void close() {
    }
}
