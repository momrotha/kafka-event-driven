package co.istad.producer.controller;

import co.istad.kafkaevents.OrderEvent;
import co.istad.kafkaevents.UserEvent;
import co.istad.producer.service.ProducerService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDateTime;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

@RestController
@RequestMapping("/api/v1/publish/")
@RequiredArgsConstructor
public class ProducerController {
    private final ProducerService producerService;

    @PostMapping("/order")
    public String sendSampleOrder() {
        OrderEvent order = OrderEvent.builder()
                .orderId(null) // will be generated
                .product("Laptop")
                .quantity(1)
                .price(1299.99)
                .customerId("CUST-001")
                .timestamp(LocalDateTime.now())
                .build();

        producerService.sendOrder(order);
        return "Order sent!";
    }

    @PostMapping("/user")
    public String sendSampleUser() {
        UserEvent user = UserEvent.builder()
                .username("matra")
                .email("matra@example.com")
                .action("created")
                .timestamp(LocalDateTime.now())
                .build();

        producerService.sendUser(user);
        return "User event sent!";
    }
}
