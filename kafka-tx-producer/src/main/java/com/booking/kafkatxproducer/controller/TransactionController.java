package com.booking.kafkatxproducer.controller;

import com.booking.kafkatxproducer.producer.TransactionPublisher;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/tx")
public class TransactionController {

    @Autowired
    private TransactionPublisher transactionPublisher;

    @PostMapping("/publish")
    public ResponseEntity<String> publishTransactions() throws InterruptedException {
        return ResponseEntity.accepted().body(transactionPublisher.publishTransactions());
    }
}
