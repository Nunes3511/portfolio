# orders-api (Java / Spring Boot)

Small REST API for orders, built to show a clean layered backend:
`controller → service → repository`, with validation and an in-memory store.

## Endpoints

| Method | Path | Description |
|---|---|---|
| `POST` | `/orders` | Create an order (201). Body: `customer`, `product`, `quantity` (≥ 1), `unitPrice`. |
| `GET` | `/orders` | List all orders. |
| `GET` | `/orders/{id}` | Get one order (404 when missing). |
| `GET` | `/orders/summary` | `{"totalRevenue": ...}` across all orders. |

The total is computed server-side (`quantity × unitPrice`) and the order is
stamped `CREATED` with a creation timestamp.

## Run it

Requires Java 17 and Maven.

```bash
mvn spring-boot:run
```

Then, for example:

```bash
curl -X POST localhost:8080/orders \
  -H 'Content-Type: application/json' \
  -d '{"customer":"Ana Souza","product":"Keyboard","quantity":2,"unitPrice":49.90}'

curl localhost:8080/orders
curl localhost:8080/orders/summary
```

## Tests

```bash
mvn test
```

Unit tests cover the service layer (total calculation, missing-order 404,
revenue sum) without starting a server.

## Tech

Java 17 · Spring Boot 3 · Spring MVC · Bean Validation · JUnit 5
