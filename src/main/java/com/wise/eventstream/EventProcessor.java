package com.wise.eventstream;

import java.net.URI;
import java.net.URISyntaxException;

import com.wise.eventstream.avro.Event;
import org.apache.kafka.streams.processor.api.ContextualFixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;

final class EventProcessor extends ContextualFixedKeyProcessor<String, Event, Event> {
    @Override
    public void process(FixedKeyRecord<String, Event> record) {
        var source = context().recordMetadata().orElseThrow();
        Event event = record.value();
        int count = 0;
        if (event != null) {
            var references = event.getOccurrence().getEnterpriseObject().getProcessingReferences();
            for (var ref : references) {
                if (!isAbsoluteReference(ref.getReference())) {
                    EventTopology.AUDIT.warn("action=rejected topic={} partition={} offset={} referenceIndex={}",
                            source.topic(), source.partition(), source.offset(), count);
                    throw new IllegalArgumentException("ProcessingReference at index " + count
                            + " must contain an absolute URI or IRI");
                }
                count++;
            }
        }
        EventTopology.AUDIT.info("action={} topic={} partition={} offset={} referenceCount={}",
                event == null ? "tombstone" : "validated", source.topic(), source.partition(), source.offset(), count);
        context().forward(record);
    }

    private static boolean isAbsoluteReference(CharSequence value) {
        try {
            return new URI(value.toString()).isAbsolute();
        } catch (URISyntaxException invalidReference) {
            return false;
        }
    }
}
