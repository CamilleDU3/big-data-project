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
        //String filePath = "test.csv";

        InputStream inputStream = App.class.getResourceAsStream("/" + filePath);
        BufferedReader reader = new BufferedReader(new InputStreamReader(inputStream));


        String line;
        // Read each line from the file until the end is reached
        int index = 0;
        try{   
            while ((line = reader.readLine()) != null) {
                if(index == 0){
                    index = index + 1;
                    System.out.println("index = "+ index);
                    continue;
                }
                System.out.println("index = " + index + " | value = " + line);
                ProducerRecord<String, String> record = new ProducerRecord<>(topic, line);
                producer.send(record);
                
            }
          
        } catch (Exception e){
            e.printStackTrace();
        }
        
        // Produce a sample message to the topic
        String keyTest = "key1";
        String valueTest = "Hello, Kafka!";
        ProducerRecord<String, String> record = new ProducerRecord<>("Test", keyTest, valueTest);
        System.out.println("\n---------------------------------------------------------------------\n");
        // Send the record to the Kafka topic
        producer.send(record);
        System.out.println("Test message: \'" + valueTest + "\' was sent successfully!");
        System.out.println("\n---------------------------------------------------------------------\n");
        
        // //valueTest = "2015;MASTER LMD;30 mois après le diplôme;femmes;Sciences humaines et sociales>Autres sciences humaines et sociales>Pluridisciplinaire sciences humaines et sociales;SHS;Sciences humaines et sociales;disc11;Autres sciences humaines et sociales;disc11_07;Pluridisciplinaire sciences humaines et sociales;289;83;;;75;48;32;54;90;1700;26500;1450;2000;39;;8.6;1865;SD66;1475;2280;disc11_07_30;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;";
        // record = new ProducerRecord<>("Test", keyTest, valueTest);
        // System.out.println("\n---------------------------------------------------------------------\n");
        // // Send the record to the Kafka topic
        // producer.send(record);
        // System.out.println("Test message: \'" + valueTest + "\' was sent successfully!");
        // System.out.println("\n---------------------------------------------------------------------\n");
        
        // Close the producer
        producer.close();


        
    }
}
