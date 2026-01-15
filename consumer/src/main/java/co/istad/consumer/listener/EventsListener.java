package co.istad.consumer.listener;

import co.istad.kafkaevents.OrderEvent;
import co.istad.kafkaevents.UserEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class EventsListener {
    private static final Logger log = LoggerFactory.getLogger(EventsListener.class);

    @KafkaListener(
            topics = "orders-topic",
            groupId = "order-processing-group",
            containerFactory = "orderKafkaListenerContainerFactory"
    )
    public void consumeOrder(
            OrderEvent order,
            @Header(KafkaHeaders.RECEIVED_KEY) String key,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(value = "event-type", required = false) String eventType,
            @Header(value = "source", required = false) String source,
            Acknowledgment ack) {

        log.info("RECEIVED ORDER → OrderId={}, Product={}, Qty={}, Customer={}, Key={}, [P={}, O={}] | event-type={}, source={}",
                order.getOrderId(), order.getProduct(), order.getQuantity(), order.getCustomerId(),
                key, partition, offset, eventType, source);

        log.info("PROCESSED ORDER SUCCESSFULLY → OrderId={}", order.getOrderId());
        ack.acknowledge();
    }

    @KafkaListener(
            topics = "users-topic",
            groupId = "user-processing-group",
            containerFactory = "userKafkaListenerContainerFactory"
    )
    public void consumeUser(
            UserEvent user,
            @Header(KafkaHeaders.RECEIVED_KEY) String key,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(value = "event-type", required = false) String eventType,
            @Header(value = "source", required = false) String source,
            Acknowledgment ack) {

        log.info("RECEIVED USER EVENT → UserId={}, Username={}, Action={}, Key={}, [P={}, O={}] | event-type={}, source={}",
                user.getUserId(), user.getUsername(), user.getAction(),
                key, partition, offset, eventType, source);

        log.info("PROCESSED USER EVENT SUCCESSFULLY → UserId={}, Action={}", user.getUserId(), user.getAction());
        ack.acknowledge();
    }

}
