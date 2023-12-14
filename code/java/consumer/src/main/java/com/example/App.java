package com.example;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

import java.util.*;

import java.io.IOException;
import java.lang.Thread;

//the version with spark stream kafka
import org.apache.kafka.clients.consumer.*;

import org.apache.spark.*;
import org.apache.spark.api.java.JavaSparkContext;

import org.apache.spark.streaming.api.java.JavaStreamingContext;
import org.apache.spark.streaming.api.java.JavaPairInputDStream;
import org.apache.spark.streaming.kafka010.ConsumerStrategies;
import org.apache.spark.streaming.kafka010.KafkaUtils;
import org.apache.spark.streaming.kafka010.LocationStrategies;
import org.apache.spark.streaming.Duration;
import org.apache.spark.streaming.api.java.JavaInputDStream;



//the simple version with dataset that works
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

//import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

import org.apache.kafka.clients.consumer.ConsumerRecord;

//the version with the databyte
//import org.apache.spark.sql;

// import org.apache.spark.sql.*;
// import org.apache.spark.sql.streaming.*;
// import java.lang.reflect.Constructor;
// import java.nio.ByteBuffer;

public class App {
    public static void main(String[] args) throws Exception {
        //Properties properties = new Properties();
        Map<String, Object> properties = new HashMap<>();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "kafka1:9092");
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "my-group");
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");

        // Create Kafka consumer
        Consumer<String, String> consumer = new KafkaConsumer<>(properties);

        // Subscribe to the 'Insertion' topic
        consumer.subscribe(Arrays.asList("Test"));
        consumer.subscribe(Arrays.asList("Insertion"));

        SparkConf conf = new SparkConf().setAppName("project").setMaster("local[*]");
        JavaStreamingContext ssc = new JavaStreamingContext(conf, new Duration(250));
        final JavaInputDStream<ConsumerRecord<String, String>> stream =
            KafkaUtils.createDirectStream(
                    ssc,
                    LocationStrategies.PreferConsistent(),
                    ConsumerStrategies.<String, String>Subscribe(Arrays.asList("Insertion"), properties)
            );

        stream.foreachRDD(records -> {
            records.foreach(record -> {
                    //Poll for records
                    while (true) {
                        //ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                        //for (ConsumerRecord<String, String> record : records) {
                            System.out.println("(TEST)Key: " + record.key() + ", Value: " + record.value());
                            System.out.println("Partition: " + record.partition() + ", Offset:" + record.offset());
                            
                            String[] values = record.value().split(";");
                            if (values.length >= 31) {  // Ensure that the record has enough columns
                                String year = values[0].trim();
                                String genre = values[3].trim().replaceAll("'", "''");
                                String disciplines = values[4].trim().replaceAll("'", "''");
                                String domaine = values[6].trim().replaceAll("'", "''");
                                String secteurDisciplinaire = values[9].trim().replaceAll("'", "''");

                                int partEmploisStables = -1;
                                int partEmploisTempsPlein = -1;
                                int salaireNetMensuelTempsPlein = -1;
                                int salaireNetMensuelNational = -1;
                                try {
                                    partEmploisStables = Integer.parseInt(values[20].trim().replaceAll("ns", "-1"));
                                } catch (Exception e) {
                                    partEmploisStables = -1;
                                }
                                try {
                                    partEmploisTempsPlein = Integer.parseInt(values[21].trim().replaceAll("ns", "-1"));
                                } catch (Exception e) {
                                    partEmploisTempsPlein = -1;
                                }
                                try {
                                    salaireNetMensuelTempsPlein = Integer.parseInt(values[22].trim().replaceAll("ns", "-1"));
                                } catch (Exception e) {
                                    salaireNetMensuelTempsPlein = -1;
                                }
                                try {
                                    salaireNetMensuelNational = Integer.parseInt(values[27].trim().replaceAll("ns", "-1"));
                                } catch (Exception e) {
                                    salaireNetMensuelNational = -1;
                                }
                                // Create a string with the required values
                                String result = String.format("'%s','%s','%s','%s','%s',%d,%d,%d,%d",
                                        year, genre, disciplines, domaine, secteurDisciplinaire,
                                        partEmploisStables, partEmploisTempsPlein,
                                        salaireNetMensuelTempsPlein, salaireNetMensuelNational);
                                // Replace single quotes in strings with two consecutive single quotes
                                
                                
                                System.out.println("\n result = " + result + "\n");
                                writeInBDD(result);
                            }
                        //}
                    }
                });
            });

        
        try {
            ssc.start();
            ssc.awaitTermination();
        } catch (Exception e) {
            e.printStackTrace();
         }

















        // Map<String, Object> kafkaParams = new HashMap<>();
        // kafkaParams.put("bootstrap.servers", "kafka1:9092");
        // kafkaParams.put("group.id", "insertion-topic-consumer");
        // kafkaParams.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        // kafkaParams.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        // kafkaParams.put("ConsumerConfig.AUTO_OFFSET_RESET_CONFIG", "earliest");

        // Map<String, Object> kafkaParams = new HashMap<>();
        // kafkaParams.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "kafka1:9092");
        // kafkaParams.put(ConsumerConfig.GROUP_ID_CONFIG, "my-group");
        // kafkaParams.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        // kafkaParams.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        // kafkaParams.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");

        // String topic = "Insertion";
        // SparkConf conf = new SparkConf().setAppName("project").setMaster("local[*]");
        // JavaStreamingContext ssc = new JavaStreamingContext(conf, new Duration(250));
        // final JavaInputDStream<ConsumerRecord<String, String>> stream =
        //     KafkaUtils.createDirectStream(
        //             ssc,
        //             LocationStrategies.PreferConsistent(),
        //             ConsumerStrategies.<String, String>Subscribe(Arrays.asList(topic), kafkaParams)
        //     );

        // stream.foreachRDD(records -> {
        //     System.out.println("test1");
        //     records.foreach(record -> {
        //         System.out.println("test2");

        //         String[] values = record.value().split(";");
        //         if (values.length >= 31) {  // Ensure that the record has enough columns
        //             System.out.println("test3");

        //             String year = values[0].trim();
        //             String genre = values[3].trim();
        //             String disciplines = values[4].trim();
        //             String domaine = values[6].trim();
        //             String secteurDisciplinaire = values[9].trim();
        //             int partEmploisStables = Integer.parseInt(values[20].trim());
        //             int partEmploisTempsPlein = Integer.parseInt(values[21].trim());
        //             int salaireNetMensuelTempsPlein = Integer.parseInt(values[22].trim());
        //             int salaireNetMensuelNational = Integer.parseInt(values[27].trim());

        //             // Create a string with the required values
        //             String result = String.format("%s,%s,%s,%s,%s,%d,%d,%d,%d",
        //                     year, genre, disciplines, domaine, secteurDisciplinaire,
        //                     partEmploisStables, partEmploisTempsPlein,
        //                     salaireNetMensuelTempsPlein, salaireNetMensuelNational);
        //             System.out.println("");
        //             System.out.println("result = ");
        //             System.out.println(result);
        //             System.out.println("");
        //             writeInBDD(result);
        //         }
        //     });
        // });
        // try {
        //     ssc.start();
        //     ssc.awaitTermination();
        // } catch (Exception e) {
        //     e.printStackTrace();
        //  }


        // // Apply the reflective hack to make DirectByteBuffer constructor accessible
        // try {
        //     Constructor<ByteBuffer> constructor = ByteBuffer.class.getDeclaredConstructor(long.class, int.class);
        //     constructor.setAccessible(true);
        //     constructor.newInstance(0L, 10);
        // } catch (Exception e) {
        //     e.printStackTrace();
        // }

        // SparkSession spark = SparkSession.builder().appName("consumer").getOrCreate();

        // Dataset<Row> df = spark
        //         .readStream()
        //         .format("kafka")
        //         .option("kafka.bootstrap.servers", "kafka1:9092")
        //         .option("subscribe", "Insertion")
        //         .load();

        // // Select and cast the "key" and "value" columns to String
        // Dataset<Row> result = df.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)");

        // // Print the result to the console
        // StreamingQuery query = result
        // .writeStream()
        // .outputMode("append")  // You can change this based on your use case
        // .trigger(Trigger.ProcessingTime("5 seconds"))  // Adjust the trigger interval as needed
        // .foreach(new ForeachWriter<Row>() {
        //     @Override
        //     public boolean open(long partitionId, long version) {
        //         return true;
        //     }

        //     @Override
        //     public void process(Row value) {
        //         // Access the values and print them to the console
        //         String key = value.getString(0);
        //         String message = value.getString(1);
        //         System.out.println("Key: " + key + ", Value: " + message);
        //     }

        //     @Override
        //     public void close(Throwable errorOrNull) {
        //         // Close resources if needed
        //     }
        // })
        // .start();

        // // Wait for the termination of the streaming query
        // query.awaitTermination();

    // SparkConf conf = new SparkConf().setAppName("consumer").setMaster("local[*]");
    // JavaSparkContext sc = new JavaSparkContext(conf);
    // JavaStreamingContext ssc = new JavaStreamingContext(sc, new Duration(2000));

    // Map<String, Object> kafkaParams = new HashMap<>();
    // kafkaParams.put("bootstrap.servers", "kafka1:9092");

    // //kafkaParams.put("key.deserializer", org.apache.kafka.common.serialization.StringDeserializer);
    // //kafkaParams.put("value.deserializer", org.apache.kafka.common.serialization.StringDeserializer);
    // kafkaParams.put("group.id", "consumer1");
    // kafkaParams.put("format", "kafka");
    // //kafkaParams.put("auto.offset.reset", "latest");
    // //kafkaParams.put("enable.auto.commit", false);

    
    //     //     Map<String, Object> kafkaParams = new HashMap<>();
    //     // kafkaParams.put("bootstrap.servers", "kafka1:9092");
    //     // kafkaParams.put("group.id", "insertion-topic-consumer");
    //     // kafkaParams.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
    //     // kafkaParams.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
    //     // kafkaParams.put("ConsumerConfig.AUTO_OFFSET_RESET_CONFIG", "earliest");

    // Collection<String> topics = Arrays.asList("Insertion");

    // JavaInputDStream<ConsumerRecord<String, String>> stream =
    // KafkaUtils.createDirectStream(
    //     ssc,
    //     LocationStrategies.PreferConsistent(),
    //     ConsumerStrategies.<String, String>Subscribe(topics, kafkaParams)
    // );

    // stream.foreachRDD(records -> {
    //     System.out.println("test1");
    //     System.out.println(records.collect());
    //     records.saveAsTextFile("print.txt");
    // });
    //     Dataset<Row> df = spark
    //     .readStream()
    //     .format("kafka")
    //     .option("kafka.bootstrap.servers", "kafka1:9092")
    //     .option("subscribe", "topic1")
    //     .load();
    //   df.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)");
      
        
    // SparkConf conf = new SparkConf().setAppName("consumer").setMaster("local[*]");
    // JavaSparkContext sc = new JavaSparkContext(conf);
    // JavaStreamingContext ssc = new JavaStreamingContext(sc, new Duration(2000));

    // Set<String> topics = Collections.singleton("Insertion");
    
    // Map<String, String> kafkaParams = new HashMap<>();
    // kafkaParams.put("metadata.broker.list", "localhost:9092");

    // JavaPairInputDStream<String, String> directKafkaStream = KafkaUtils.createDirectStream(ssc,
    // String.class, String.class, StringDeserializer.class, StringDeserializer.class, kafkaParams, topics);

    // directKafkaStream.foreachRDD(rdd -> {
    //     System.out.println("--- New RDD with " + rdd.partitions().size()
    //         + " partitions and " + rdd.count() + " records");
    //     rdd.foreach(record -> System.out.println(record._2));
    // });
    
    // ssc.start();
    // ssc.awaitTermination();

        //     Map<String, Object> kafkaParams = new HashMap<>();
        // kafkaParams.put("bootstrap.servers", "kafka1:9092");
        // kafkaParams.put("group.id", "insertion-topic-consumer");
        // kafkaParams.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        // kafkaParams.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        // kafkaParams.put("ConsumerConfig.AUTO_OFFSET_RESET_CONFIG", "earliest");

        // String topic = "Insertion";
        // //Consumer<String, String> consumer = new KafkaConsumer<>(kafkaParams);
        // //consumer.subscribe(Arrays.asList(topic));

        // SparkConf conf = new SparkConf().setAppName("project").setMaster("local[*]");
        // JavaStreamingContext streamingContext = new JavaStreamingContext(conf, new Duration(250));
        // final JavaInputDStream<ConsumerRecord<String, String>> stream =
        //     KafkaUtils.createDirectStream(
        //             streamingContext,
        //             LocationStrategies.PreferConsistent(),
        //             ConsumerStrategies.<String, String>Subscribe(Arrays.asList(topic), kafkaParams)
        //     );

        // stream.foreachRDD(records -> {
        //     System.out.println("test1");
        //         System.out.println(
        //     records.collect()
        //         );
        //     records.saveAsTextFile("print.txt");
        //     records.foreach(record -> {
        //         System.out.println("test2");

        //         String[] values = record.value().split(";");
        //         if (values.length >= 31) {  // Ensure that the record has enough columns
        //             System.out.println("test3");

        //             String year = values[0].trim();
        //             String genre = values[3].trim();
        //             String disciplines = values[4].trim();
        //             String domaine = values[6].trim();
        //             String secteurDisciplinaire = values[9].trim();
        //             int partEmploisStables = Integer.parseInt(values[20].trim());
        //             int partEmploisTempsPlein = Integer.parseInt(values[21].trim());
        //             int salaireNetMensuelTempsPlein = Integer.parseInt(values[22].trim());
        //             int salaireNetMensuelNational = Integer.parseInt(values[27].trim());

        //             // Create a string with the required values
        //             String result = String.format("%s,%s,%s,%s,%s,%d,%d,%d,%d",
        //                     year, genre, disciplines, domaine, secteurDisciplinaire,
        //                     partEmploisStables, partEmploisTempsPlein,
        //                     salaireNetMensuelTempsPlein, salaireNetMensuelNational);
        //             System.out.println("");
        //             System.out.println("result = ");
        //             System.out.println(result);
        //             System.out.println("");
        //             writeInBDD(result);
        //         }
        //     });
        // });
        // try {
        //     ssc.start();
        //     ssc.awaitTermination();
        // } catch (Exception e) {
        //     e.printStackTrace();
        //  }
        //finally {

        //     while(true){
        //         Thread.sleep(1000);

        //     }
        // }

        
        // while (true) {
        //     ConsumerRecords<String, String> records =
        //             consumer.poll(Duration.ofMillis(100));

        //     for (ConsumerRecord<String, String> record : records) {

        //         System.out.println("Key: " + record.key() + ", Value: " + record.value());
        //         //System.out.println("Partition: " + record.partition() + ", Offset:" + record.offset());
        //         writeInBDD(record.key(), record.value());
        //     }
        // }
        
    }

    public static void writeInBDD(String value){
        
        String jdbcUrl = System.getenv("DATABASE_URL");
        String username = System.getenv("DATABASE_USER");
        String password = System.getenv("DATABASE_PASSWORD");
        
        try {
            // Load the PostgreSQL JDBC driver
            Class.forName("org.postgresql.Driver");

            // Establish a connection
            try (Connection connection = DriverManager.getConnection(jdbcUrl, username, password)) {
                System.out.println("Connected to the PostgreSQL server.");

                // Sample query
                String query = "INSERT INTO data VALUES ("+value+")";
                System.out.println("query:");
                System.out.println(query);
                try (PreparedStatement preparedStatement = connection.prepareStatement(query)) {
                    try (ResultSet resultSet = preparedStatement.executeQuery()) {
                        /*
                        while (resultSet.next()) {
                            // Process the result set
                            String columnName = resultSet.getString("name");
                            System.out.println("Value: " + columnName);
                        }*/
                    }
                }
            }
        } catch (ClassNotFoundException | SQLException e) {
            e.printStackTrace();
        }
    }
}
