package com.simple.reactive.model;

import lombok.Builder;
import lombok.Data;
import lombok.With;

@Data
@With
@Builder
public class Payment {

    private String id;
    private String userId;
    private PaymentStatus status;

    public enum PaymentStatus {
        PENDING, APPROVED
    }
}
