package com.wise.eventstream.simulation;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.wise.eventstream.avro.EnterpriseObject;
import com.wise.eventstream.avro.Event;
import com.wise.eventstream.avro.Occurrence;
import com.wise.eventstream.avro.ProcessingReference;

/**
 * Encodes the simulated payments domain in the existing Event contract: every fact is a
 * ProcessingReference whose type names the fact and whose description carries key=value pairs.
 */
final class Domain {
    static final String TRANSFER = "transfer";
    static final String FRAUD = "fraud-check";
    static final String AUP = "aup-check";
    static final String LEDGER = "ledger-entry";

    private Domain() {
    }

    record Transfer(String id, String sender, BigDecimal amount, String currency, String purpose) {
        Event created() {
            return event(ref(TRANSFER, id, kv("state", "CREATED", "amount", amount.toPlainString(),
                    "currency", currency, "sender", sender, "purpose", purpose)));
        }

        /** Reads a CREATED event; later states do not carry the purpose. */
        static Transfer from(Event created) {
            var attributes = Domain.attributes(created, TRANSFER);
            return new Transfer(Domain.id(created, TRANSFER), attributes.get("sender"),
                    new BigDecimal(attributes.get("amount")), attributes.get("currency"), attributes.get("purpose"));
        }
    }

    static List<Transfer> generate(int count, long seed) {
        var random = new Random(seed);
        var regular = List.of("FAMILY_SUPPORT", "SALARY", "RENT", "INVOICE", "TUITION");
        var prohibited = List.of("GAMBLING", "WEAPONS");
        var currencies = List.of("EUR", "GBP", "USD", "PLN");
        var transfers = new ArrayList<Transfer>(count);
        for (int i = 0; i < count; i++) {
            long cents = random.nextInt(100) < 8
                    ? 1_000_001 + random.nextInt(4_000_000)
                    : 1_000 + random.nextInt(500_000);
            String purpose = random.nextInt(100) < 8
                    ? prohibited.get(random.nextInt(prohibited.size()))
                    : regular.get(random.nextInt(regular.size()));
            transfers.add(new Transfer("T-%05d".formatted(i), "S-" + random.nextInt(50),
                    BigDecimal.valueOf(cents, 2), currencies.get(random.nextInt(currencies.size())), purpose));
        }
        return transfers;
    }

    /** Merges comma-separated reason lists into one sorted, de-duplicated list. */
    static String reasons(String... commaSeparated) {
        return Stream.of(commaSeparated).filter(reasons -> reasons != null && !reasons.isEmpty())
                .flatMap(reasons -> Stream.of(reasons.split(","))).distinct().sorted()
                .collect(Collectors.joining(","));
    }

    static Map<String, String> kv(String... pairs) {
        var map = new LinkedHashMap<String, String>();
        for (int i = 0; i < pairs.length; i += 2) {
            map.put(pairs[i], pairs[i + 1]);
        }
        return map;
    }

    static ProcessingReference ref(String type, String id, Map<String, String> attributes) {
        var description = attributes.entrySet().stream().map(entry -> entry.getKey() + "=" + entry.getValue())
                .collect(Collectors.joining(";"));
        return new ProcessingReference(id, type, "urn:wise:" + type + ":" + id,
                "application/vnd.wise." + type + "+kv", description);
    }

    static Event event(ProcessingReference... references) {
        return new Event(new Occurrence(new EnterpriseObject(List.of(references))));
    }

    static List<ProcessingReference> all(Event event, String type) {
        return event.getOccurrence().getEnterpriseObject().getProcessingReferences().stream()
                .filter(reference -> reference.getType().toString().equals(type)).toList();
    }

    static Optional<ProcessingReference> find(Event event, String type) {
        return all(event, type).stream().findFirst();
    }

    static Map<String, String> attributes(ProcessingReference reference) {
        var map = new LinkedHashMap<String, String>();
        for (String pair : reference.getDescription().toString().split(";")) {
            var parts = pair.split("=", 2);
            map.put(parts[0], parts.length > 1 ? parts[1] : "");
        }
        return map;
    }

    static Map<String, String> attributes(Event event, String type) {
        return find(event, type).map(Domain::attributes).orElse(Map.of());
    }

    static String id(Event event, String type) {
        return find(event, type).orElseThrow().getId().toString();
    }

    static String state(Event event) {
        return event == null ? "" : attributes(event, TRANSFER).getOrDefault("state", "");
    }
}
