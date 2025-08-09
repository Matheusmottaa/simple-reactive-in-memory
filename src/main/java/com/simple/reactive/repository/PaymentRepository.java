package com.simple.reactive.repository;

import com.simple.reactive.model.Payment;
import com.simple.reactive.model.Payment.PaymentStatus;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentRepository {

    private final Database database;

    public Mono<Payment> createPayment(final String userId) {
        final var payment = Payment.builder()
                .id(UUID.randomUUID().toString())
                .userId(userId)
                .status(PaymentStatus.PENDING)
                .build();

        return Mono.fromCallable(()-> {
            log.info("Saving payment transaction for user {}", userId);
            return this.database.save(userId, payment);
        })
                .subscribeOn(Schedulers.boundedElastic())
                .doOnNext(next -> log.info("Payment received {}", next.getUserId()));
    }

    public Mono<Payment> getPayment(final String userId) {
        return Mono.defer(() -> {
            log.info("Getting payment from database - {}", userId);
            final Optional<Payment> payment =  this.database.get(userId, Payment.class);
            return Mono.justOrEmpty(payment);
        })
                .subscribeOn(Schedulers.boundedElastic())
                .doOnNext(next -> log.info("Payment received {}", userId))
                .timeout(Duration.ofSeconds(5))
                .retryWhen(
                        Retry.backoff(2, Duration.ofSeconds(1))
                                .doAfterRetry(signal -> log.info("Execution failed... retrying... {}", signal.totalRetries()))
                );
    }

    public Mono<Payment> processPayment(final String key, final PaymentStatus status) {
        log.info("On payment {} received to status {}", key, status);
        return getPayment(key)
                .flatMap(payment -> Mono.fromCallable(()-> {
                        log.info("Processing payment {} to status {}", key, status);
                        return this.database.save(key, payment.withStatus(status));
                    })
                        .subscribeOn(Schedulers.boundedElastic())
                );
    }
}
