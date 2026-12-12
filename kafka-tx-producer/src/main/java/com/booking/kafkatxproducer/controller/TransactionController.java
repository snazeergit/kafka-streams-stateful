package com.booking.kafkatxproducer.controller;

import com.booking.kafkatxproducer.producer.TransactionPublisher;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/tx")
public class TransactionController {

    private final TransactionPublisher transactionPublisher;

    public TransactionController(TransactionPublisher transactionPublisher) {
        this.transactionPublisher = transactionPublisher;
    }

    @PostMapping("/publish")
    public ResponseEntity<String> publishTransactions() {
        return ResponseEntity.accepted().body(transactionPublisher.publishTransactions());
    }
}
