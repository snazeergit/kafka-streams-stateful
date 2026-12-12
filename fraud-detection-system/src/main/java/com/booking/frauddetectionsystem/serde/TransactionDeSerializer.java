package com.booking.frauddetectionsystem.serde;

import com.booking.frauddetectionsystem.event.Transaction;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;
import tools.jackson.databind.ObjectMapper;

public class TransactionDeSerializer implements Deserializer<Transaction> {

    private ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public Transaction deserialize(String s, byte[] bytes) {
        try {
            return objectMapper.readValue(bytes, Transaction.class);
        } catch (Exception e) {
            throw new SerializationException("Encountered an error while deserializing a transaction", e);
        }

    }
}