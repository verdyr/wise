package com.wise.eventstream.simulation;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import com.wise.eventstream.avro.Event;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.springframework.util.FileSystemUtils;

/** Plumbing around the embedded broker: topic names, service launcher, producer and topic followers. */
final class Backbone implements AutoCloseable {
    static final String TRANSFER_REQUESTS = "transfer.requests";
    static final String TRANSFER_EVENTS = "transfer.events";
    static final String FRAUD_DECISIONS = "fraud.decisions";
    static final String AUP_DECISIONS = "aup.decisions";
    static final String LEDGER_UPDATES = "ledger.updates";
    static final String REGISTRY_URL = "mock://backbone-sim";

    final List<String> serviceFailures = new CopyOnWriteArrayList<>();
    private final String bootstrapServers;
    private final Path stateDir;
    private final Deque<AutoCloseable> resources = new ConcurrentLinkedDeque<>();

    Backbone(String bootstrapServers) throws IOException {
        this.bootstrapServers = bootstrapServers;
        this.stateDir = Files.createTempDirectory("backbone-sim");
    }

    KafkaStreams service(String name, Topology topology) {
        var properties = new Properties();
        properties.put(StreamsConfig.APPLICATION_ID_CONFIG, "sim-" + name);
        properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.put("schema.registry.url", REGISTRY_URL);
        properties.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        properties.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, SpecificAvroSerde.class);
        properties.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        properties.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 100);
        properties.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 2);
        properties.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);
        properties.put(StreamsConfig.STATE_DIR_CONFIG, stateDir.resolve(name).toString());
        var streams = new KafkaStreams(topology, properties);
        streams.setUncaughtExceptionHandler(failure -> {
            serviceFailures.add(name + ": " + failure);
            return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
        });
        resources.push(() -> streams.close(Duration.ofSeconds(10)));
        streams.start();
        return streams;
    }

    KafkaProducer<String, Event> producer() {
        var producer = new KafkaProducer<>(
                Map.<String, Object>of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                        ProducerConfig.LINGER_MS_CONFIG, 5),
                new StringSerializer(), eventSerde().serializer());
        resources.push(producer);
        return producer;
    }

    <V> void follow(String topic, Deserializer<V> values, Consumer<ConsumerRecord<String, V>> handler) {
        // read_committed hides records from aborted exactly-once transactions
        var consumer = new KafkaConsumer<>(
                Map.<String, Object>of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                        ConsumerConfig.GROUP_ID_CONFIG, "sim-follower-" + UUID.randomUUID(),
                        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                        ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed"),
                new StringDeserializer(), values);
        consumer.subscribe(List.of(topic));
        var running = new AtomicBoolean(true);
        var thread = new Thread(() -> {
            try (consumer) {
                while (running.get()) {
                    consumer.poll(Duration.ofMillis(50)).forEach(handler);
                }
            }
        }, "sim-follower-" + topic);
        thread.setDaemon(true);
        thread.start();
        resources.push(() -> {
            running.set(false);
            thread.join(5_000);
        });
    }

    static Deserializer<Event> eventDeserializer() {
        return eventSerde().deserializer();
    }

    private static SpecificAvroSerde<Event> eventSerde() {
        var serde = new SpecificAvroSerde<Event>();
        serde.configure(Map.of("schema.registry.url", REGISTRY_URL), false);
        return serde;
    }

    @Override
    public void close() throws IOException {
        for (var resource : resources) {
            try {
                resource.close();
            } catch (Exception ignored) {
                // best-effort teardown
            }
        }
        FileSystemUtils.deleteRecursively(stateDir);
    }
}
