package com.wise.eventstream.simulation;

import java.time.Duration;

import com.wise.eventstream.avro.Event;
import com.wise.eventstream.simulation.Domain.Transfer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.JoinWindows;

import static com.wise.eventstream.simulation.Backbone.AUP_DECISIONS;
import static com.wise.eventstream.simulation.Backbone.FRAUD_DECISIONS;
import static com.wise.eventstream.simulation.Backbone.LEDGER_UPDATES;
import static com.wise.eventstream.simulation.Backbone.TRANSFER_EVENTS;
import static com.wise.eventstream.simulation.Domain.AUP;
import static com.wise.eventstream.simulation.Domain.FRAUD;
import static com.wise.eventstream.simulation.Domain.LEDGER;
import static com.wise.eventstream.simulation.Domain.TRANSFER;
import static com.wise.eventstream.simulation.Domain.kv;

/** Independent microservices; each is its own Kafka Streams application with its own consumer group. */
final class Services {
    private Services() {
    }

    static Topology fraud(RuleSet rules) {
        return check(rules, FRAUD_DECISIONS);
    }

    static Topology aup(RuleSet rules) {
        return check(rules, AUP_DECISIONS);
    }

    private static Topology check(RuleSet rules, String decisionsTopic) {
        var builder = new StreamsBuilder();
        builder.<String, Event>stream(TRANSFER_EVENTS)
                .filter((id, event) -> "CREATED".equals(Domain.state(event)))
                .mapValues(event -> decision(rules, event))
                .to(decisionsTopic);
        return builder.build();
    }

    static Topology orchestrator() {
        var builder = new StreamsBuilder();
        var fraud = builder.<String, Event>stream(FRAUD_DECISIONS);
        var aup = builder.<String, Event>stream(AUP_DECISIONS);
        fraud.join(aup, Services::decide, JoinWindows.ofTimeDifferenceAndGrace(Duration.ofMinutes(5), Duration.ofSeconds(30)))
                .to(TRANSFER_EVENTS);
        return builder.build();
    }

    // Both sinks commit in one transaction under exactly_once_v2: postings exist iff COMPLETED was emitted.
    static Topology ledger() {
        var builder = new StreamsBuilder();
        var approved = builder.<String, Event>stream(TRANSFER_EVENTS)
                .filter((id, event) -> "APPROVED".equals(Domain.state(event)));
        approved.mapValues(Services::postings).to(LEDGER_UPDATES);
        approved.mapValues(Services::completed).to(TRANSFER_EVENTS);
        return builder.build();
    }

    private static Event decision(RuleSet rules, Event created) {
        var transfer = Transfer.from(created);
        var reasons = rules.reasons(transfer);
        return Domain.event(Domain.ref(rules.decisionType(), transfer.id(), kv(
                "decision", reasons.isEmpty() ? "APPROVED" : "REJECTED", "reason", reasons,
                "amount", transfer.amount().toPlainString(), "currency", transfer.currency(),
                "sender", transfer.sender())));
    }

    private static Event decide(Event fraud, Event aup) {
        var fraudAttributes = Domain.attributes(fraud, FRAUD);
        var reasons = Domain.reasons(fraudAttributes.get("reason"), Domain.attributes(aup, AUP).get("reason"));
        return Domain.event(Domain.ref(TRANSFER, Domain.id(fraud, FRAUD), kv(
                "state", reasons.isEmpty() ? "APPROVED" : "REJECTED", "reason", reasons,
                "amount", fraudAttributes.get("amount"), "currency", fraudAttributes.get("currency"),
                "sender", fraudAttributes.get("sender"))));
    }

    private static Event postings(Event approved) {
        var transfer = Domain.attributes(approved, TRANSFER);
        var id = Domain.id(approved, TRANSFER);
        return Domain.event(
                Domain.ref(LEDGER, id + "-DEBIT", kv("transfer", id, "side", "DEBIT",
                        "account", "customer:" + transfer.get("sender"),
                        "amount", transfer.get("amount"), "currency", transfer.get("currency"))),
                Domain.ref(LEDGER, id + "-CREDIT", kv("transfer", id, "side", "CREDIT",
                        "account", "settlement:" + transfer.get("currency"),
                        "amount", transfer.get("amount"), "currency", transfer.get("currency"))));
    }

    private static Event completed(Event approved) {
        var transfer = Domain.attributes(approved, TRANSFER);
        return Domain.event(Domain.ref(TRANSFER, Domain.id(approved, TRANSFER), kv(
                "state", "COMPLETED", "reason", "", "amount", transfer.get("amount"),
                "currency", transfer.get("currency"), "sender", transfer.get("sender"))));
    }
}
