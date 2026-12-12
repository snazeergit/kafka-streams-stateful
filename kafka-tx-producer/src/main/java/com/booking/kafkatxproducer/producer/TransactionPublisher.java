package com.booking.kafkatxproducer.producer;

import com.booking.kafkatxproducer.event.Item;
import com.booking.kafkatxproducer.event.Transaction;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Service
@Slf4j
public class TransactionPublisher {

    @Value("${spring.kafka.topic.name}")
    private String topicName;

    @Autowired
    private KafkaTemplate<String, Transaction> kafkaTemplate;

    private final Random random = new Random();

    public String publishTransactions() throws InterruptedException {
        log.info("🚀 Starting to publish random transactions...");

        List<String> users = Arrays.asList("U1", "U2", "U3");
        List<String> locations = Arrays.asList("India", "USA", "UK", "China");
        List<String> types = Arrays.asList("debit", "credit");

        for (int i = 0; i < 15; i++) {
            String user = users.get(random.nextInt(users.size()));
            Transaction tx = new Transaction(
                    UUID.randomUUID().toString(),
                    user,
                    1000 + random.nextInt(9000),
                    locations.get(random.nextInt(locations.size())),
                    types.get(random.nextInt(types.size())),
                    List.of(
                            new Item("I-" + random.nextInt(1000), "Product-" + random.nextInt(50), random.nextInt(5000), 1)
                    )
            );
            kafkaTemplate.send(topicName, user, tx);
            log.info("📤 Sent transaction for {}: {}", user, tx);
            // Small delay between messages so they spread across windows
            TimeUnit.SECONDS.sleep(1);
        }
        log.info("✅ Finished sending transactions!");
        return "Transactions published successfully!";
    }
}
