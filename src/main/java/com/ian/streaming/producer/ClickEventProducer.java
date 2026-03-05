package com.ian.streaming.producer;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.Properties;

public class ClickEventProducer {

    private static final String TOPIC = "click-events";

    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        Producer<String, String> producer = new KafkaProducer<>(props);
        ObjectMapper mapper = new ObjectMapper();

        // Simulate 10 click events
        for (int i = 0; i < 10; i++) {
            ClickEvent event = new ClickEvent("user" + i, "product" + (i % 3), System.currentTimeMillis());
            String value = mapper.writeValueAsString(event); // Convert to JSON
            ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, event.getUserId(), value);
            producer.send(record, (metadata, exception) -> {
                if (exception != null)
                    exception.printStackTrace();
                else
                    System.out.println("Sent: " + value + " to partition " + metadata.partition());
            });
            Thread.sleep(500); // slow down a bit
        }

        producer.close();
    }
}