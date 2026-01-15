package co.istad.producer.service;

import co.istad.kafkaevents.OrderEvent;
import co.istad.kafkaevents.UserEvent;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

@Service
public class ProducerService {


    private static final Logger log = LoggerFactory.getLogger(ProducerService.class);

    private static final String ORDERS_TOPIC = "orders-topic";
    private static final String USERS_TOPIC = "users-topic";

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public ProducerService(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendOrder(OrderEvent order) {
        enrichOrder(order);

        String key = order.getCustomerId() != null
                ? order.getCustomerId()
                : order.getOrderId();

        ProducerRecord<String, Object> record =
                createRecord(
                        ORDERS_TOPIC,
                        key,
                        order,
                        "order.created",
                        "order-producer"
                );

        log.info("Sending order {} | Key={}", order.getOrderId(), key);

        kafkaTemplate.send(record)
                .whenComplete((result, ex) ->
                        handleCallback(result, ex, order.getOrderId()));
    }

    public void sendUser(UserEvent userEvent) {
        if (userEvent.getUserId() == null || userEvent.getUserId().isBlank()) {
            userEvent.setUserId("USER-" + UUID.randomUUID().toString().substring(0, 8));
        }
        if (userEvent.getTimestamp() == null) {
            userEvent.setTimestamp(LocalDateTime.now());
        }

        String key = userEvent.getUserId();

        ProducerRecord<String, Object> record =
                createRecord(
                        USERS_TOPIC,
                        key,
                        userEvent,
                        "user." + userEvent.getAction(),
                        "user-producer"
                );

        log.info("Sending user event {} | Action={}", key, userEvent.getAction());

        kafkaTemplate.send(record)
                .whenComplete((result, ex) ->
                        handleCallback(result, ex, key));
    }

    private ProducerRecord<String, Object> createRecord(
            String topic,
            String key,
            Object value,
            String eventType,
            String source
    ) {
        return new ProducerRecord<>(
                topic,
                null,
                System.currentTimeMillis(),
                key,
                value,
                List.of(
                        new RecordHeader("event-type", eventType.getBytes(StandardCharsets.UTF_8)),
                        new RecordHeader("source", source.getBytes(StandardCharsets.UTF_8)),
                        new RecordHeader("id", UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8))
                )
        );
    }

    private void handleCallback(
            org.springframework.kafka.support.SendResult<?, ?> result,
            Throwable ex,
            String id
    ) {
        if (ex == null) {
            var metadata = result.getRecordMetadata();
            log.info("Sent! topic={}, partition={}, offset={}, key={}",
                    metadata.topic(),
                    metadata.partition(),
                    metadata.offset(),
                    result.getProducerRecord().key()
            );
        } else {
            log.error("Failed to send message {}", id, ex);
        }
    }

    private void enrichOrder(OrderEvent order) {
        if (order.getOrderId() == null || order.getOrderId().isBlank()) {
            order.setOrderId("ORD-" + UUID.randomUUID().toString().substring(0, 8));
        }
    }
}