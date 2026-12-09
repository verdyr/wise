package com.wise.eventstream;

import java.util.List;
import java.util.Map;

import com.wise.eventstream.avro.EnterpriseObject;
import com.wise.eventstream.avro.Event;
import com.wise.eventstream.avro.Occurrence;
import com.wise.eventstream.avro.ProcessingReference;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.errors.StreamsException;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest(properties = {
        "spring.kafka.streams.auto-startup=false",
        "spring.kafka.streams.properties[schema.registry.url]=mock://event-topology-test",
        "topic.from=test.in",
        "topic.to=test.out"
})
class EventTopologyTest {
    @Autowired StreamsBuilderFactoryBean factory;
    @Autowired StreamsUncaughtExceptionHandler handler;
    private TopologyTestDriver driver;
    private final SpecificAvroSerde<Event> serde = new SpecificAvroSerde<>();
    private TestInputTopic<String, Event> input;
    private TestOutputTopic<String, Event> output;

    @BeforeEach
    void startTopology() {
        var properties = factory.getStreamsConfiguration();
        serde.configure(Map.of("schema.registry.url", properties.get("schema.registry.url")), false);
        driver = new TopologyTestDriver(factory.getTopology(), properties);
        input = driver.createInputTopic("test.in", Serdes.String().serializer(), serde.serializer());
        output = driver.createOutputTopic("test.out", Serdes.String().deserializer(), serde.deserializer());
    }

    @AfterEach
    void closeTopology() {
        if (driver != null) {
            driver.close();
        }
        serde.close();
    }

    @Test
    void forwardsUriAndIriWithoutChangingTheKeyOrEvent() {
        var event = new Event(new Occurrence(new EnterpriseObject(List.of(
                reference("1", "urn:example:receipt:42"), reference("2", "https://example.org/caf\u00e9")))));
        input.pipeInput("event-42", event);
        assertThat(output.readKeyValue()).isEqualTo(KeyValue.pair("event-42", event));
        assertThat(output.isEmpty()).isTrue();
    }

    @Test
    void preservesTombstones() {
        input.pipeInput("deleted", null);
        assertThat(output.readKeyValue()).isEqualTo(KeyValue.pair("deleted", null));
    }

    @Test
    void rejectsTheWholeEventWhenAReferenceIsRelative() {
        var event = new Event(new Occurrence(new EnterpriseObject(List.of(
                reference("1", "urn:example:valid"), reference("2", "relative/path")))));
        assertThatThrownBy(() -> input.pipeInput("bad-reference", event))
                .isInstanceOf(StreamsException.class)
                .hasRootCauseMessage("ProcessingReference at index 1 must contain an absolute URI or IRI");
        assertThat(output.isEmpty()).isTrue();
    }

    @Test
    void corruptAvroFailsInsteadOfBeingSkipped() {
        var raw = driver.createInputTopic("test.in", Serdes.String().serializer(), Serdes.ByteArray().serializer());
        assertThatThrownBy(() -> raw.pipeInput("invalid", new byte[]{9, 8, 7}))
                .isInstanceOf(StreamsException.class);
        assertThat(output.isEmpty()).isTrue();
    }

    @Test
    void uncaughtThreadFailureStopsThisClient() {
        assertThat(handler.handle(new IllegalStateException("test failure")))
                .isEqualTo(StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT);
    }

    private static ProcessingReference reference(String id, String address) {
        return new ProcessingReference(id, "document", address, "text/plain", "receipt");
    }
}
