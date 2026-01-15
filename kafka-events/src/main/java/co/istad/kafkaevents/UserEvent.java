package co.istad.kafkaevents;


import lombok.*;

import java.time.LocalDateTime;

@Builder
@Setter
@Getter
@NoArgsConstructor
@AllArgsConstructor
public class UserEvent {
    private String userId;
    private String username;
    private String email;
    private String action; // e.g., "created", "updated", "deleted"
    private LocalDateTime timestamp;
}
