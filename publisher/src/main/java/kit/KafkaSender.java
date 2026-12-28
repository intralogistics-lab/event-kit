package kit;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;

/** Kafka 로 보내는 전송기. 보낸 순서가 바뀌지 않게 한 번에 하나씩만 내보낸다. */
final class KafkaSender implements Sender {

    private final KafkaProducer<String, String> producer;
    private final String broker;
    private final Map<String, Integer> partitions = new HashMap<>();
    private final AtomicReference<Exception> failure = new AtomicReference<>();

    KafkaSender(String broker) {
        this.broker = broker;
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.CLIENT_ID_CONFIG, "event-publisher");
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");      // 도구가 스스로 중복을 만들지 않게
        p.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "1");
        p.put(ProducerConfig.LINGER_MS_CONFIG, "0");
        p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "8000");            // 브로커가 없으면 8초 안에 알린다
        p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "15000");
        p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
        producer = new KafkaProducer<>(p);
    }

    @Override
    public int partitions(String topic) {
        return partitions.computeIfAbsent(topic, t -> {
            try {
                return producer.partitionsFor(t).size();
            } catch (RuntimeException e) {
                throw unreachable(t, e);
            }
        });
    }

    @Override
    public void send(String topic, String key, Integer partition, String value) {
        check();
        try {
            producer.send(new ProducerRecord<>(topic, partition, key, value), (meta, error) -> {
                if (error != null) {
                    failure.compareAndSet(null, unreachable(topic, error));
                }
            });
        } catch (RuntimeException e) {
            throw unreachable(topic, e);
        }
    }

    @Override
    public void flush() {
        producer.flush();
        check();
    }

    @Override
    public void close() {
        producer.close(Duration.ofSeconds(5));
    }

    private void check() {
        Exception e = failure.get();
        if (e != null) {
            throw new IllegalStateException(e.getMessage(), e);
        }
    }

    private IllegalStateException unreachable(String topic, Exception cause) {
        return new IllegalStateException("Kafka(" + broker + ")의 토픽 " + topic + " 에 보내지 못했습니다. "
                + "docker compose 로 Kafka 가 떠 있는지, 토픽이 만들어졌는지 확인하세요. (" + cause.getMessage() + ")", cause);
    }
}
