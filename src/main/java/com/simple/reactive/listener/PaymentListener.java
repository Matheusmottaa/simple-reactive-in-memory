package com.simple.reactive.listener;

import com.simple.reactive.model.Payment;
import com.simple.reactive.model.PubSubMessage;
import com.simple.reactive.repository.PaymentRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Sinks;

@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentListener implements InitializingBean {

    private final Sinks.Many<PubSubMessage> sink;
    private final PaymentRepository paymentRepository;

    @Override
    public void afterPropertiesSet() throws Exception {
        this.sink.asFlux()
                .subscribe(
                        next -> {
                            log.info("On next message - {}", next.getKey());
                            this.paymentRepository.processPayment(next.getKey(), Payment.PaymentStatus.APPROVED);
                        },
                        error -> {
                            log.error("On pub-sub listener observer error", error);
                        },
                        () -> {
                            log.info("On pub-sub listener complete");
                        }
                );
    }
}
