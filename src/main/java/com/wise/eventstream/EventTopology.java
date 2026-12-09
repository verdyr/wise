package com.wise.eventstream;

import com.wise.eventstream.avro.Event;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Named;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.StreamsBuilderFactoryBeanConfigurer;

@Configuration(proxyBeanMethods = false)
class EventTopology {
    private static final Logger log = LoggerFactory.getLogger(EventTopology.class);
    static final Logger AUDIT = LoggerFactory.getLogger("audit.events");

    @Bean
    KStream<String, Event> eventStream(StreamsBuilder builder, Topics topics) {
        var source = builder.<String, Event>stream(topics.from());
        source.processValues(EventProcessor::new, Named.as("validate-references"))
                .to(topics.to());
        log.info("Configured event topology: {} -> {}", topics.from(), topics.to());
        return source;
    }

    @Bean
    StreamsUncaughtExceptionHandler streamFailureHandler() {
        return failure -> {
            String thread = Thread.currentThread().getName();
            log.error("Uncaught Kafka Streams failure on {}; shutting down this client", thread, failure);
            AUDIT.error("action=shutdown_client thread={} errorType={}", thread, failure.getClass().getName());
            return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
        };
    }

    @Bean
    StreamsBuilderFactoryBeanConfigurer configureStreamThreads(StreamsUncaughtExceptionHandler handler) {
        return factory -> factory.setStreamsUncaughtExceptionHandler(handler);
    }
}
