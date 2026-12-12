package com.booking.frauddetectionsystem.stream;


import com.booking.frauddetectionsystem.event.Transaction;
import com.booking.frauddetectionsystem.serde.TransactionSerde;
import com.booking.frauddetectionsystem.event.Item;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import tools.jackson.databind.ObjectMapper;


import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@Configuration
@EnableKafkaStreams
@Slf4j
public class FraudDetectionStream {

    @Value("${spring.kafka.source.topic.name}")
    private String sourceTopic;

    @Value("${spring.kafka.destination.topic.name}")
    private String destinationTopic;

    @Autowired
    private ObjectMapper objectMapper;

    @Bean
    public KStream<String, Transaction> fraudDetectStream(StreamsBuilder builder) {

        //1. Read messages from the input topic
        KStream<String, Transaction> stream = builder.stream(sourceTopic, Consumed.with(Serdes.String(), new TransactionSerde()));

        //2. Process the stream
        //filter(-)
        KStream<String, Transaction> kStream1 = stream
                .filter((key, tx) -> tx.amount() > 10000)
                .peek((key, tx) -> {
                    log.warn("⚠️ FRAUD ALERT- transactionId= {}, tx={}", key, tx);
                });

        //filterNot(-)
        KStream<String, Transaction> kStream2 = stream
                .filterNot((key, tx) -> tx.amount() < 10000)
                .peek((key, tx) -> {
                    log.warn("⚠️ FRAUD ALERT- transactionId= {}, tx={}", key, tx);
                });
        //

        //map((k,v)->KeyValue.pair(new_k,new_v))
        KStream<String, String> kStream3 = stream
                .map((key, tx) -> KeyValue.pair(tx.userId(), "user spent amount: " + tx.amount()))
                .peek((key, value) -> {
                    log.warn("✅ User transaction summary key={}, value={}", key, value);
                });

        //mapValues(v->new_v)
        KStream<String, String> kStream4 = stream
                .mapValues(tx -> "Transaction of " + tx.amount() + " by User : " + tx.userId())
                .peek((key, value) -> {
                    log.warn("✅ User transaction summary value only key={}, value={}", key, value);
                });

        //flatMap((k,v[])->k,v)
        KStream<String, Item> kStream5 = stream
                .flatMap((key, tx) -> {
                    List<KeyValue<String, Item>> results = new ArrayList<>();
                    for (Item item : tx.items()) {
                        results.add(KeyValue.pair(tx.transactionId(), item));
                    }
                    return results;
                })
                .peek((k, item) -> {
                    log.info("✅ Items purchased: Transaction Id:{}, Item:{}", k, item);
                });

        //flatMapValues((v[])->v)
        KStream<String, Item> kStream6 = stream
                .flatMapValues(Transaction::items)
                .peek((k, v) -> log.info("✅ Purchased Items: {}", v));

        //branch()
        Map<String, KStream<String, Transaction>> stringKStreamMap = stream.split()
                .branch((key, tx) -> "debit".equalsIgnoreCase(tx.type()),
                        Branched.withConsumer(debitStream -> debitStream
                                        .peek((key, tx) -> log.info("✅ Debit Transaction: Key: {}, Transaction: {}", key, tx))
                                        .to("debit_transactions", Produced.with(Serdes.String(), new TransactionSerde())),
                                "debit"))
                .branch((key, tx) -> "credit".equalsIgnoreCase(tx.type()),
                        Branched.withConsumer(creditStream -> creditStream
                                        .peek((key, tx) -> log.info("✅ Credit Transaction: Key: {}, Transaction: {}", key, tx))
                                        .to("credit_transactions", Produced.with(Serdes.String(), new TransactionSerde())),
                                "credit"))
                .noDefaultBranch();


        //groupBy()
        KStream<String, Long> kStream7 = stream.groupBy((key, tx) -> tx.location())
                .count()
                .toStream()
                .peek((loc, count) ->
                        log.info("🌍 Location {} has {} transactions", loc, count)
                );

        KStream<String, Long> kStream8 = stream.groupBy((key, tx) -> tx.userId())
                .count(Materialized.as("user-txn-count-store"))
                .toStream()
                .peek((userId, count) ->
                        log.info("👥 User {} made {} transactions", userId, count)
                );

        //aggregate()
        KStream<String, Double> kStream9 = stream.groupBy((key, tx) -> tx.type())
                .aggregate(
                        () -> 0.0,
                        (type, tx, currentSum) -> currentSum + tx.amount(),
                        Materialized.with(Serdes.String(), Serdes.Double())
                ).toStream()
                .peek((type, total) ->
                        log.info("CardType: {} | 💰 Running Total Amount: {}", type, total)
                );

        //3.Write to destination topic for further use

        return stream;
    }
}
