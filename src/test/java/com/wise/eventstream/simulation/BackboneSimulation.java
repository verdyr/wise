package com.wise.eventstream.simulation;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.stream.Collectors;

import com.wise.eventstream.avro.Event;
import com.wise.eventstream.avro.ProcessingReference;
import com.wise.eventstream.simulation.Domain.Transfer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.streams.KafkaStreams;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

import static com.wise.eventstream.simulation.Backbone.AUP_DECISIONS;
import static com.wise.eventstream.simulation.Backbone.FRAUD_DECISIONS;
import static com.wise.eventstream.simulation.Backbone.LEDGER_UPDATES;
import static com.wise.eventstream.simulation.Backbone.TRANSFER_EVENTS;
import static com.wise.eventstream.simulation.Backbone.TRANSFER_REQUESTS;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Opt-in (not matched by surefire's default patterns):
 * {@code mvn test -Dtest=BackboneSimulation [-Dsim.transfers=300 -Dsim.subscribers=20]}
 *
 * <p>A real KRaft broker, the Spring ingest validator as the gate on {@code transfer.requests}, and four
 * independent Kafka Streams services (fraud, AUP, orchestrator, ledger) choreographed only through topics.
 */
@SpringBootTest(properties = {
        "topic.from=" + TRANSFER_REQUESTS,
        "topic.to=" + TRANSFER_EVENTS,
        "spring.kafka.streams.application-id=sim-ingest-validator",
        "spring.kafka.streams.properties[schema.registry.url]=" + Backbone.REGISTRY_URL,
        "spring.kafka.streams.properties[processing.guarantee]=exactly_once_v2",
        "spring.kafka.streams.properties[commit.interval.ms]=100",
        "logging.level.org.apache.kafka=WARN",
        "logging.level.kafka=WARN",
        "logging.level.state.change.logger=WARN",
        "logging.level.org.springframework.kafka=WARN",
        "logging.level.audit.events=WARN"
})
@EmbeddedKafka(partitions = 6,
        topics = {TRANSFER_REQUESTS, TRANSFER_EVENTS, FRAUD_DECISIONS, AUP_DECISIONS, LEDGER_UPDATES},
        bootstrapServersProperty = "spring.kafka.bootstrap-servers",
        brokerProperties = {"transaction.state.log.replication.factor=1", "transaction.state.log.min.isr=1",
                "offsets.topic.replication.factor=1"})
class BackboneSimulation {
    private static final int TRANSFERS = Integer.getInteger("sim.transfers", 300);
    private static final int SUBSCRIBERS = Integer.getInteger("sim.subscribers", 20);
    private static final RuleSet FRAUD_RULES = FraudRules.defaults();
    private static final RuleSet AUP_RULES = AupRules.defaults();

    @Autowired EmbeddedKafkaBroker broker;
    @Autowired StreamsBuilderFactoryBean ingest;

    @Test
    @Timeout(300)
    void simulate() throws Exception {
        var transfers = Domain.generate(TRANSFERS, 42);
        var expected = transfers.stream().collect(Collectors.toMap(Transfer::id, Function.identity()));
        long expectedCompleted = transfers.stream().filter(t -> expectedReasons(t).isEmpty()).count();
        var sentAt = new ConcurrentHashMap<String, Long>();
        var observed = new Observations();
        var report = new ArrayList<String>();

        try (var backbone = new Backbone(broker.getBrokersAsString())) {
            backbone.follow(TRANSFER_EVENTS, Backbone.eventDeserializer(), observed::onTransferEvent);
            backbone.follow(LEDGER_UPDATES, Backbone.eventDeserializer(), record ->
                    observed.postings.computeIfAbsent(record.key(), k -> new CopyOnWriteArrayList<>()).add(record.value()));
            backbone.follow(FRAUD_DECISIONS, Backbone.eventDeserializer(), record -> observed.fraudDecisions.incrementAndGet());
            backbone.follow(AUP_DECISIONS, Backbone.eventDeserializer(), record -> observed.aupDecisions.incrementAndGet());
            var subscribers = new ArrayList<AtomicLong>();
            for (int i = 0; i < SUBSCRIBERS; i++) {
                var counter = new AtomicLong();
                subscribers.add(counter);
                backbone.follow(TRANSFER_EVENTS, new ByteArrayDeserializer(), record -> counter.incrementAndGet());
            }

            var services = List.of(
                    backbone.service("fraud-check", Services.fraud(FRAUD_RULES)),
                    backbone.service("aup-check", Services.aup(AUP_RULES)),
                    backbone.service("orchestrator", Services.orchestrator()));
            var ledger = backbone.service("ledger", Services.ledger());
            await("services running", 60, () -> ingest.getKafkaStreams().state() == KafkaStreams.State.RUNNING
                    && ledger.state() == KafkaStreams.State.RUNNING
                    && services.stream().allMatch(s -> s.state() == KafkaStreams.State.RUNNING));

            var producer = backbone.producer();
            long startedAt = System.nanoTime();
            int cut = TRANSFERS * 2 / 5;
            send(producer, sentAt, TRANSFER_REQUESTS, transfers.subList(0, cut));

            // Fault injection: the ledger service dies while the rest of the platform keeps taking traffic.
            await("ledger healthy before outage", 60, () -> observed.count("COMPLETED") >= 1);
            ledger.close(Duration.ofSeconds(30));
            long completedAtOutage = observed.count("COMPLETED");
            send(producer, sentAt, TRANSFER_REQUESTS, transfers.subList(cut, TRANSFERS));
            await("all transfers decided while ledger is down", 90,
                    () -> observed.count("APPROVED") + observed.count("REJECTED") == TRANSFERS);
            long backlog = observed.count("APPROVED") - observed.count("COMPLETED");
            assertThat(backlog).as("approved transfers waiting for the stopped ledger").isPositive();

            var restartedLedger = backbone.service("ledger", Services.ledger());
            await("all transfers terminal after ledger restart", 90, () -> observed.terminalAt.size() == TRANSFERS);
            long elapsedMs = Duration.ofNanos(System.nanoTime() - startedAt).toMillis();
            Thread.sleep(1_000); // give any duplicate delivery a chance to show up
            long totalEvents = 2L * TRANSFERS + expectedCompleted;
            await("subscribers caught up", 60, () -> subscribers.stream().allMatch(c -> c.get() == observed.transferEvents.get()));

            var violations = verify(expected, observed, totalEvents);
            report.addAll(describe(transfers, observed, subscribers, sentAt, completedAtOutage, backlog, elapsedMs));
            assertThat(restartedLedger.state()).isEqualTo(KafkaStreams.State.RUNNING);
            assertThat(backbone.serviceFailures).as("service failures").isEmpty();

            report.addAll(poisonPill(producer, observed));
            report.forEach(line -> System.out.println("[SIM] " + line));
            assertThat(violations).as("invariant violations").isEmpty();
        }
    }

    private List<String> poisonPill(KafkaProducer<String, Event> producer, Observations observed) throws Exception {
        var poison = Domain.event(new ProcessingReference("poison", "document", "relative/path", "text/plain", "not a URI"));
        producer.send(new ProducerRecord<>(TRANSFER_REQUESTS, "POISON", poison)).get();
        await("ingest validator stops on the poison pill", 60,
                () -> ingest.getKafkaStreams().state() != KafkaStreams.State.RUNNING);

        var late = new Transfer("LATE-1", "S-1", new BigDecimal("10.00"), "EUR", "RENT");
        var direct = new Transfer("DIRECT-1", "S-1", new BigDecimal("10.00"), "EUR", "RENT");
        producer.send(new ProducerRecord<>(TRANSFER_REQUESTS, late.id(), late.created())).get();
        producer.send(new ProducerRecord<>(TRANSFER_EVENTS, direct.id(), direct.created())).get();
        await("downstream services still complete transfers", 60,
                () -> observed.history.getOrDefault(direct.id(), List.of()).contains("COMPLETED"));
        Thread.sleep(2_000);
        assertThat(observed.history).as("ingest is stalled behind the poison pill").doesNotContainKey(late.id());
        return List.of("poison pill: validator is %s; downstream still completed DIRECT-1; LATE-1 stalled at ingest"
                .formatted(ingest.getKafkaStreams().state()));
    }

    private static void send(KafkaProducer<String, Event> producer, Map<String, Long> sentAt, String topic,
            List<Transfer> batch) {
        for (var transfer : batch) {
            sentAt.put(transfer.id(), System.nanoTime());
            producer.send(new ProducerRecord<>(topic, transfer.id(), transfer.created()));
        }
        producer.flush();
    }

    private static List<String> verify(Map<String, Transfer> expected, Observations observed, long totalEvents) {
        var violations = new ArrayList<String>();
        for (var transfer : expected.values()) {
            var expectedReasons = expectedReasons(transfer);
            var rejected = !expectedReasons.isEmpty();
            var path = rejected ? List.of("CREATED", "REJECTED") : List.of("CREATED", "APPROVED", "COMPLETED");
            var history = observed.history.getOrDefault(transfer.id(), List.of());
            if (!history.equals(path)) {
                violations.add(transfer.id() + " state path " + history + ", expected " + path);
            }
            var reasons = observed.reasons.getOrDefault(transfer.id(), "");
            if (!reasons.equals(expectedReasons)) {
                violations.add(transfer.id() + " reasons '" + reasons + "', expected '" + expectedReasons + "'");
            }
            var postings = observed.postings.getOrDefault(transfer.id(), List.of());
            if (rejected && !postings.isEmpty()) {
                violations.add(transfer.id() + " was rejected but has ledger postings");
            } else if (!rejected) {
                violations.addAll(checkPostings(transfer, postings));
            }
        }
        if (observed.transferEvents.get() != totalEvents) {
            violations.add("transfer.events carried " + observed.transferEvents.get() + " records, expected " + totalEvents);
        }
        if (observed.fraudDecisions.get() != TRANSFERS || observed.aupDecisions.get() != TRANSFERS) {
            violations.add("decisions fraud=" + observed.fraudDecisions.get() + " aup=" + observed.aupDecisions.get()
                    + ", expected " + TRANSFERS + " each");
        }
        return violations;
    }

    private static String expectedReasons(Transfer transfer) {
        return Domain.reasons(FRAUD_RULES.reasons(transfer), AUP_RULES.reasons(transfer));
    }

    private static List<String> checkPostings(Transfer transfer, List<Event> postings) {
        if (postings.size() != 1) {
            return List.of(transfer.id() + " has " + postings.size() + " ledger posting events, expected 1");
        }
        var entries = Domain.all(postings.get(0), Domain.LEDGER).stream().map(Domain::attributes).toList();
        var amount = transfer.amount().toPlainString();
        boolean balanced = entries.size() == 2
                && entries.stream().anyMatch(e -> e.get("side").equals("DEBIT") && e.get("amount").equals(amount))
                && entries.stream().anyMatch(e -> e.get("side").equals("CREDIT") && e.get("amount").equals(amount));
        return balanced ? List.of() : List.of(transfer.id() + " ledger entries are not a balanced debit/credit of " + amount);
    }

    private List<String> describe(List<Transfer> transfers, Observations observed, List<AtomicLong> subscribers,
            Map<String, Long> sentAt, long completedAtOutage, long backlog, long elapsedMs) {
        long completed = observed.count("COMPLETED");
        long rejected = observed.count("REJECTED");
        var byReason = transfers.stream().filter(t -> !expectedReasons(t).isEmpty())
                .collect(Collectors.groupingBy(BackboneSimulation::expectedReasons, java.util.TreeMap::new, Collectors.counting()));
        var completedMs = latencies(observed, sentAt, "COMPLETED");
        var rejectedMs = latencies(observed, sentAt, "REJECTED");
        return List.of(
                "===== Event backbone simulation (embedded KRaft broker, 6 partitions, exactly_once_v2) =====",
                "transfers=%d completed=%d rejected=%d %s".formatted(TRANSFERS, completed, rejected, byReason),
                "records: transfer.events=%d fraud.decisions=%d aup.decisions=%d ledger.updates=%d".formatted(
                        observed.transferEvents.get(), observed.fraudDecisions.get(), observed.aupDecisions.get(),
                        observed.postings.size()),
                "ledger outage: %d completed before it died; %d approved transfers queued in Kafka until it restarted"
                        .formatted(completedAtOutage, backlog),
                "fan-out: %d independent subscriber groups each received all %d transfer.events records"
                        .formatted(subscribers.size(), observed.transferEvents.get()),
                "latency ms, checks-only path (rejected): " + summarize(rejectedMs),
                "latency ms, full path incl. ledger outage (completed): " + summarize(completedMs),
                "wall time %d ms from first send to last terminal state, including the ledger outage and restart"
                        .formatted(elapsedMs));
    }

    private static List<Long> latencies(Observations observed, Map<String, Long> sentAt, String state) {
        return observed.terminalState.entrySet().stream().filter(e -> e.getValue().equals(state))
                .map(e -> Duration.ofNanos(observed.terminalAt.get(e.getKey()) - sentAt.get(e.getKey())).toMillis())
                .sorted().toList();
    }

    private static String summarize(List<Long> sortedMillis) {
        if (sortedMillis.isEmpty()) {
            return "n/a";
        }
        int last = sortedMillis.size() - 1;
        return "n=%d p50=%d p95=%d max=%d".formatted(sortedMillis.size(), sortedMillis.get(last / 2),
                sortedMillis.get((int) Math.ceil(sortedMillis.size() * 0.95) - 1), sortedMillis.get(last));
    }

    private static void await(String what, int seconds, Callable<Boolean> condition) {
        Awaitility.await(what).atMost(Duration.ofSeconds(seconds)).pollInterval(Duration.ofMillis(50)).until(condition);
    }

    private static final class Observations {
        final Map<String, List<String>> history = new ConcurrentHashMap<>();
        final Map<String, String> reasons = new ConcurrentHashMap<>();
        final Map<String, String> terminalState = new ConcurrentHashMap<>();
        final Map<String, Long> terminalAt = new ConcurrentHashMap<>();
        final Map<String, List<Event>> postings = new ConcurrentHashMap<>();
        final AtomicLong transferEvents = new AtomicLong();
        final AtomicLong fraudDecisions = new AtomicLong();
        final AtomicLong aupDecisions = new AtomicLong();

        void onTransferEvent(ConsumerRecord<String, Event> record) {
            var state = Domain.state(record.value());
            history.computeIfAbsent(record.key(), k -> new CopyOnWriteArrayList<>()).add(state);
            if (state.equals("COMPLETED") || state.equals("REJECTED")) {
                terminalState.putIfAbsent(record.key(), state);
                terminalAt.putIfAbsent(record.key(), System.nanoTime());
            }
            var reason = Domain.attributes(record.value(), Domain.TRANSFER).getOrDefault("reason", "");
            if (!reason.isEmpty()) {
                reasons.put(record.key(), reason);
            }
            transferEvents.incrementAndGet();
        }

        long count(String state) {
            return history.values().stream().filter(states -> states.contains(state)).count();
        }
    }
}
