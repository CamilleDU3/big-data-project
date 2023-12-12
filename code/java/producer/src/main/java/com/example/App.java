package com.example;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import java.util.Properties;

import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;

public class App 
{
    public static void main( String[] args )
    {
        String bootstrapServers = "kafka1:9092";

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

        //read file 
        String filePath = "fr-esr-insertion_professionnelle-master_donnees_nationales.csv";

        // InputStream inputStream = MyFileReader.class.getClassLoader().getResourceAsStream(filePath);
        // BufferedReader reader = new BufferedReader(new InputStreamReader(inputStream, StandardCharsets.UTF_8));

        InputStream inputStream = App.class.getResourceAsStream("/" + filePath);
        //InputStream inputStream = Objects.requireNonNull(App.class.getClassLoader().getResourceAsStream(filePath));
        BufferedReader reader = new BufferedReader(new InputStreamReader(inputStream));


        String line;
        // Read each line from the file until the end is reached
        int key = 0;
        try{   
            while ((line = reader.readLine()) != null) {
                System.out.println("key = " + key + " | value = " + line);
                ProducerRecord<String, String> record = new ProducerRecord<>(topic, Integer.toString(key), line);
            
                producer.send(record);
                
                key = key + 1;
            }
          
        } catch (Exception e){
            e.printStackTrace();
        }
        /*
        // Produce a sample message to the topic
        String key = "key1";
        String value = "Hello, Kafka!";
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        System.out.println("\n---------------------------------------------------------------------\n");

        // Send the record to the Kafka topic
        producer.send(record);
        System.out.println("Message: \'" + value + "\' was sent successfully!");
        System.out.println("\n---------------------------------------------------------------------\n");
        */

        // Close the producer
        producer.close();


        
    }
}
