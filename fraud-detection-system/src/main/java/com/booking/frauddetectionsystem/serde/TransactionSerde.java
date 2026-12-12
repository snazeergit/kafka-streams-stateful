package com.booking.frauddetectionsystem.serde;

import com.booking.frauddetectionsystem.event.Transaction;
import org.apache.kafka.common.serialization.Serdes;

public class TransactionSerde extends Serdes.WrapperSerde<Transaction> {
    public TransactionSerde() {
        super(new TransactionSerializer(), new TransactionDeSerializer());
    }
}
