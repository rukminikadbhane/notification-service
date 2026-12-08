# Notification Service

Simulated notification service for the E-commerce Microservices project. Port **8085**.

## What it does
- Listens to `order-events` and `payment-events` (consumer group `notification-service`)
- Logs a fake email line such as `[EMAIL] ...` for each event. **No real email is sent.**
- It has no database.

## Why it exists
It shows the benefit of Kafka: this new service was added **without changing** order-service or payment-service. Each consumer group receives every message.

## Error handling
Messages are read as text and parsed with Jackson inside a try/catch, so one bad message is logged and skipped, and the consumer keeps running.

## Run
- Needs Kafka on `localhost:9092` and Eureka on `localhost:8761`.
- Run the main class in Eclipse (**Run As > Java Application**), or `./mvnw spring-boot:run`.

## Tech
Java 21, Spring Boot 4.1.2, Spring Kafka, Jackson 3, Eureka client.