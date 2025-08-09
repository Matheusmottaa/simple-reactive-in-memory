package com.simple.reactive.controller;

import com.simple.reactive.model.Payment;
import com.simple.reactive.publisher.PaymentPublisher;
import com.simple.reactive.repository.PaymentRepository;
import lombok.Data;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;

@Slf4j
@RestController
@RequestMapping(path = "/payments")
@RequiredArgsConstructor
public class PaymentController {

    private final PaymentRepository paymentRepository;
    private final PaymentPublisher paymentPublisher;

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    public Mono<Payment> createPayment(@RequestBody final NewPaymentInput input) {
        final var userId = input.getUserId();
        log.info("Payment to be processed {}",userId);
        return this.paymentRepository.createPayment(userId)
                .flatMap(payment -> this.paymentPublisher.onPaymentCreate(payment))
                .flatMap(payment ->
                        Flux.interval(Duration.ofSeconds(1))
                                .doOnNext(it -> log.info("Next tick - {}", it))
                                .flatMap(tick -> this.paymentRepository.getPayment(userId))
                                .filter(it -> Payment.PaymentStatus.APPROVED == it.getStatus())
                                .next()
                )
                .doOnNext(next -> log.info("Payment processed {}", next.getUserId()));
    }

    @Data
    public static class NewPaymentInput {
        private String userId;
    }
}
