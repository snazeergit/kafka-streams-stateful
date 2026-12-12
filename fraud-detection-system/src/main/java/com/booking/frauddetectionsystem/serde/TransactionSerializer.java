package com.booking.frauddetectionsystem.serde;

import com.booking.frauddetectionsystem.event.Transaction;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serializer;
import tools.jackson.databind.ObjectMapper;

public class TransactionSerializer implements Serializer<Transaction> {

    private ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public byte[] serialize(String s, Transaction transaction) {
        try {
            return objectMapper.writeValueAsBytes(transaction);
        } catch (Exception e) {
            throw new SerializationException("Encountered an error while serializing a transaction",e);
        }
    }
}