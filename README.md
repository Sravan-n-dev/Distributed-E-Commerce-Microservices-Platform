# Distributed E-Commerce Microservices Platform — Build Progress

## Status: 2 of 7 services complete

### ✅ order-service — DONE
Saga orchestrator. State machine: PENDING → INVENTORY_RESERVED → PAYMENT_COMPLETED
→ CONFIRMED, with compensation paths on any failure.
- `saga/OrderSagaOrchestrator.java` — the core state machine, listens to
  inventory/payment events, drives forward + compensating transactions
- `config/KafkaConfig.java` — idempotent producer, manual-ack-safe consumer,
  DLQ recoverer with exponential backoff, cross-service type mappings
- `config/KafkaTopicConfig.java` — declares all topics this service owns
- `controller/OrderController.java`, `service/OrderService.java`,
  `service/ProductServiceClient.java`
- `exception/` — GlobalExceptionHandler + 3 domain exceptions
- `model/Order.java`, `OrderStatus.java`, `repository/OrderRepository.java`
- `event/` — 7 event/command records
- `application.yml`

### ✅ inventory-service — DONE
Stock reservation + compensation, idempotent against Kafka redelivery.
- `model/Stock.java` (optimistic @Version), `model/Reservation.java`,
  `ReservationStatus.java`
- `repository/StockRepository.java` — pessimistic write lock on reservation
  to prevent overselling under concurrent orders for the same product
- `service/InventoryService.java` — reserve/release/confirm, all idempotent
  (checked by reservation status before touching stock)
- `service/InventoryEventListener.java` — Kafka listeners with manual ack
- `config/KafkaConfig.java` — same DLQ/retry pattern as order-service
- `controller/StockController.java` — admin/seed endpoints for local testing
- `application.yml`, `InventoryServiceApplication.java`

**Cross-service Kafka gotcha fixed:** each service's event records live in
its own Java package, so Spring Kafka's default FQCN-based type header
would break deserialization across services. Fixed with explicit
`JsonSerializer/JsonDeserializer.TYPE_MAPPINGS` aliases that both
producer and consumer agree on — documented inline in both KafkaConfigs.

### ⏳ Not yet built
- **payment-service** — Stripe Test Mode, idempotency keys, listens to
  `inventory.reserved` → charges → publishes `payment.completed`/`failed`
- **product-service** — catalog/pricing, `product-db`
- **user-service** — auth, JWT issuing, `user-db`
- **api-gateway** — Spring Cloud Gateway, JWT validation, rate limiting
- **notification-service** — consumes `order.confirmed`/`cancelled`, mock email
- **Resilience4j** circuit breakers on synchronous calls (e.g.
  order→product-service price lookup)
- **Testcontainers** test suite (Mockito unit tests + integration tests
  against real Kafka/Postgres containers)
- **Terraform** (`infra/terraform/`) — ECS/RDS/ALB, LocalStack-first with
  a `use_localstack` switch for later real-AWS deploy
- **k6 load test script** + Prometheus/Grafana dashboards

## Run order once complete
```
docker compose up -d                    # Kafka, 6x Postgres, LocalStack, Prometheus/Grafana
cd inventory-service && mvn spring-boot:run &
cd order-service && mvn spring-boot:run &
# seed stock: POST /api/v1/stock on inventory-service (port 8083)
# create an order: POST /api/v1/orders on order-service
```
