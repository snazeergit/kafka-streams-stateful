package com.booking.frauddetectionsystem.stream;


import com.booking.frauddetectionsystem.event.Transaction;
import com.booking.frauddetectionsystem.serde.TransactionSerde;
import com.booking.frauddetectionsystem.event.Item;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import tools.jackson.databind.ObjectMapper;


import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@Configuration
@EnableKafkaStreams
@Slf4j
public class TransactionWindowStream {

    @Value("${spring.kafka.source.topic.name}")
    private String sourceTopic;

    @Value("${spring.kafka.destination.topic.name}")
    private String destinationTopic;

    @Bean
    public KStream<String, Transaction> windowedTransactionStream(StreamsBuilder builder) {

        KStream<String, Transaction> stream = builder.stream(sourceTopic, Consumed.with(Serdes.String(), new TransactionSerde()));

        stream.groupBy((key, tx) -> tx.userId(),
                        Grouped.with(Serdes.String(),
                                new TransactionSerde()))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(10)))
                .count(Materialized.as("user-txn-count-window-store"))
                .toStream()
                .peek((windowedKey, count) -> {
                    String user = windowedKey.key();
                    log.info("🧾 User={} | Count={} | Window=[{} - {}]",
                            user,
                            count,
                            windowedKey.window().startTime(),
                            windowedKey.window().endTime());
                    if (count > 3) {
                        log.warn("🚨 FRAUD ALERT: User={} made {} transactions within 10 seconds!", user, count);
                    }
                })
                .to(destinationTopic,
                        Produced.with(WindowedSerdes.timeWindowedSerdeFrom(String.class, Duration.ofSeconds(10).toMillis()),
                                Serdes.Long()
                        )
                );
        return stream;
    }
}
