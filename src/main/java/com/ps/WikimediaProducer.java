package com.ps;

import com.launchdarkly.eventsource.EventSource;
import okhttp3.Headers;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.launchdarkly.eventsource.EventHandler;
import java.net.URI;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

public class WikimediaProducer {
    private static final Logger logger = LoggerFactory.getLogger(WikimediaProducer.class);

    public static void main(String[] args) throws InterruptedException {
        // create Producer Properties
        Properties properties = new Properties();
        properties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
        properties.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // create the Producer
        KafkaProducer<String, String> producer = new KafkaProducer<>(properties);

        String topic = "wikimedia.recentchange";

        EventHandler eventHandler = new WikimediaEventHandler(producer, topic);
        String url = "https://stream.wikimedia.org/v2/stream/recentchange";
        Headers headers = new Headers.Builder()
                .add("User-Agent", "Wikimedia-Kafka-Producer/1.0 (your-email@example.com)")
                .build();
        EventSource.Builder builder = new EventSource.Builder(eventHandler, URI.create(url)).headers(headers);
                //.header("User-Agent", "Wikimedia-Kafka-Producer/1.0 (your-email@example.com)");

        EventSource eventSource = builder.build();


        // start the producer in another thread
        eventSource.start();

        // we produce for 10 minutes and block the program until then
        TimeUnit.MINUTES.sleep(10);
    }
}
