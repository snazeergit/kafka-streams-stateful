package com.booking.kafkatxproducer.event;

public record Item(String itemId, String name, double price, int quantity) {
}