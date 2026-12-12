package com.booking.kafkatxproducer.producer;

import com.booking.kafkatxproducer.event.Transaction;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

import java.io.InputStream;
import java.util.List;

@Service
@Slf4j
public class TransactionPublisher {

    @Value("${spring.kafka.topic.name}")
    private String topicName;

    @Autowired
    private KafkaTemplate<String, Transaction> kafkaTemplate;

    @Autowired
    private ObjectMapper mapper;

    public String publishTransactions() {
        List<Transaction> transactions = readTransactionsFromResource();

        for (Transaction txn : transactions) {
            kafkaTemplate.send(topicName, txn.transactionId(), txn);
        }
        return "✅ Published " + transactions.size() + " transactions to Kafka!";
    }


    private List<Transaction> readTransactionsFromResource() {
        // open the resource stream for /transactions.json from the classpath
        try (InputStream inputStream = getClass().getResourceAsStream("/transactions.json")) {
            return mapper.readValue(inputStream, new TypeReference<List<Transaction>>() {
            });
        } catch (Exception e) {
            // wrap any parsing errors and rethrow as a runtime exception
            throw new RuntimeException("Failed to parse transactions.json", e);
        }
    }
}
