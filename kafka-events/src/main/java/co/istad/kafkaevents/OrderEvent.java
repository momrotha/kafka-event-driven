package co.istad.kafkaevents;


import lombok.*;

import java.time.LocalDateTime;

@Builder
@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderEvent {

    private String orderId;
    private String product;
    private Integer quantity;
    private Double price;
    private String customerId;

    private LocalDateTime timestamp;

}
