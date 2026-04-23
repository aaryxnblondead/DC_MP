# Distributed Flash Sale / Ticketing Engine

A mini distributed systems project that uses Kafka as a request buffer and ZooKeeper as an application-level distributed lock to prevent double-booking.

## Services

- `zookeeper`: coordination and ephemeral ticket locks
- `kafka`: `booking-requests` topic buffer
- `frontend`: Streamlit dashboard and flash-sale producer
- `consumer`: headless ticket processor
- `kafka-init`: creates the `booking-requests` topic at startup
- `ticket_state` volume: shared JSON-backed state store

## Run

1. Start the stack:

```bash
docker compose up --build
```

2. Open the dashboard:

```text
http://localhost:8501
```

3. Scale consumers:

```bash
docker compose up --build --scale consumer=3
```

## Flow

1. Click `Start Flash Sale` in the Streamlit app.
2. The frontend publishes booking requests to Kafka topic `booking-requests`.
3. Multiple consumer instances read requests.
4. Each consumer attempts to create an ephemeral ZooKeeper node at `/locks/ticket_{ticket_id}`.
5. If the lock is acquired, the consumer simulates processing and marks the ticket as sold in the shared JSON state.
6. If the lock already exists, the request is rejected as already processing or sold.

## Files

- [docker-compose.yml](docker-compose.yml)
- [frontend/app.py](frontend/app.py)
- [consumer/consumer.py](consumer/consumer.py)
