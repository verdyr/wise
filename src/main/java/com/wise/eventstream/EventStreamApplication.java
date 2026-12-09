package com.wise.eventstream;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.kafka.annotation.EnableKafkaStreams;

@SpringBootApplication
@EnableKafkaStreams
@EnableConfigurationProperties(Topics.class)
public class EventStreamApplication {
    public static void main(String[] args) {
        SpringApplication.run(EventStreamApplication.class, args);
    }
}
