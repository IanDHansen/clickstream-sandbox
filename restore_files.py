#!/usr/bin/env python3
import os

files_content = {
    "src/main/java/com/ian/streaming/producer/ClickEvent.java": """package com.ian.streaming.producer;

import java.util.Objects;

public final class ClickEvent {

    private final String userId;
    private final String productId;
    private final long timestamp;

    public ClickEvent(String userId, String productId, long timestamp) {
        this.userId =userId;
        this.productId = productId;
        this.timestamp = timestamp;
    }

    public String getUserId() {
        return userId;
    }

    public String getProductId() {
        return productId;
    }

    public long getTimestamp() {
        return timestamp;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;

        ClickEvent that = (ClickEvent) o;

        if (timestamp != that.timestamp) return false;
        if (!Objects.equals(userId, that.userId)) return false;
        return Objects.equals(productId, that.productId);
    }

    @Override
    public int hashCode() {
        int result = userId != null ? userId.hashCode() : 0;
        result = 31 * result + (productId != null ? productId.hashCode() : 0);
        result = 31 * result + Long.hashCode(timestamp);
        return result;
    }
}
""",
    "src/main/java/com/ian/streaming/producer/ClickEventProducer.java": """package com.ian.streaming.producer;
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

        for (int i = 0; i < 10; i++) {
            ClickEvent event = new ClickEvent("user" + i, "product" + (i%3), System.currentTimeMillis());
            String value = mapper.writeValueAsString(event);
            ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, event.getUserId(), value);
            producer.send(record, (metadata, exception) -> {
                if (exception != null) exception.printStackTrace();
                else System.out.println("Sent: " + value + " to partition " + metadata.partition());
            });
            Thread.sleep(500);
        }

        producer.close();
    }
}
""",
    "src/main/java/com/ian/streaming/producer/Test.java": """package com.ian.streaming.producer;

public class Test {
    public static void main(String[] args) {
        System.out.println("Hello World");
    }
}
"""
}

for filepath, content in files_content.items():
    with open(filepath, 'w') as f:
        f.write(content)
    size = os.path.getsize(filepath)
    print(f"✓ {filepath} ({size} bytes)")

print("Done!")
