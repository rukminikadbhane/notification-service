package com.service.notification_service;

import java.math.BigDecimal;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import tools.jackson.databind.json.JsonMapper;

@Component
public class NotificationListener {

    private static final Logger log = LoggerFactory.getLogger(NotificationListener.class);

    private final JsonMapper mapper = JsonMapper.builder().build();

    @JsonIgnoreProperties(ignoreUnknown = true)
    record OrderPlaced(Long orderId, String userEmail, BigDecimal totalAmount) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record PaymentResult(Long orderId, String status, String reason, BigDecimal amount) {
    }

    @KafkaListener(topics = "order-events", groupId = "notification-service")
    public void onOrderPlaced(String message) {
        try {
            OrderPlaced e = mapper.readValue(message, OrderPlaced.class);
            log.info("[EMAIL] To: {} | Your order #{} for {} was placed.",
                    e.userEmail(), e.orderId(), e.totalAmount());
        } catch (Exception ex) {
            log.error("Could not read order event: {}", message, ex);
        }
    }

    @KafkaListener(topics = "payment-events", groupId = "notification-service")
    public void onPaymentResult(String message) {
        try {
            PaymentResult e = mapper.readValue(message, PaymentResult.class);
            if ("COMPLETED".equals(e.status())) {
                log.info("[EMAIL] Payment of {} received for order #{}. Order confirmed.",
                        e.amount(), e.orderId());
            } else {
                log.info("[EMAIL] Payment FAILED for order #{}: {}. Order cancelled.",
                        e.orderId(), e.reason());
            }
        } catch (Exception ex) {
            log.error("Could not read payment event: {}", message, ex);
        }
    }
}