package com.example;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import java.util.Properties;
public class App 
{
    public static void main( String[] args )
    {
        String bootstrapServers = "localhost:9092";

        // Set the topic to which you want to send messages
        String topic = "Insertion";

        // Set the key and value serializers
        String keySerializer = "org.apache.kafka.common.serialization.StringSerializer";
        String valueSerializer = "org.apache.kafka.common.serialization.StringSerializer";

        // Create producer properties
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", bootstrapServers);
        properties.setProperty("key.serializer", keySerializer);
        properties.setProperty("value.serializer", valueSerializer);

        // Create a Kafka producer
        Producer<String, String> producer = new KafkaProducer<>(properties);

        try {
            // Produce a sample message to the topic
            String key = "key1";
            String value = "Hello, Kafka!";
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);

            // Send the record to the Kafka topic
            producer.send(record);

            System.out.println("Message sent successfully!");
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            // Close the producer
            producer.close();
        }
        System.out.println( "Hello World!" );
    }
}
