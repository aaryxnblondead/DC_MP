import json
import logging
import os
import signal
import sys
import tempfile
import time
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError
from filelock import FileLock
from kazoo.client import KazooClient
from kazoo.exceptions import NodeExistsError, NoNodeError

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "booking-requests")
KAFKA_GROUP_ID = os.environ.get("KAFKA_GROUP_ID", "ticket-consumers")
ZOOKEEPER_HOSTS = os.environ.get("ZOOKEEPER_HOSTS", "zookeeper:2181")
SHARED_STATE_FILE = os.environ.get("SHARED_STATE_FILE", "/shared/tickets.json")
SHARED_STATE_LOCK = f"{SHARED_STATE_FILE}.lock"
LOCK_ROOT = "/locks"
CONSUMER_ID = os.environ.get("CONSUMER_ID", f"consumer-{os.getpid()}")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("ticket-consumer")

running = True


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def ensure_state_file():
    os.makedirs(os.path.dirname(SHARED_STATE_FILE), exist_ok=True)
    with FileLock(SHARED_STATE_LOCK):
        if not os.path.exists(SHARED_STATE_FILE):
            default_state = {"tickets": {}, "updated_at": None}
            atomic_write_state(default_state)


def read_state():
    ensure_state_file()
    with FileLock(SHARED_STATE_LOCK):
        with open(SHARED_STATE_FILE, "r", encoding="utf-8") as handle:
            return json.load(handle)


def atomic_write_state(state):
    directory = os.path.dirname(SHARED_STATE_FILE)
    os.makedirs(directory, exist_ok=True)
    fd, temp_path = tempfile.mkstemp(prefix="tickets.", suffix=".json", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(state, handle, indent=2, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp_path, SHARED_STATE_FILE)
    finally:
        if os.path.exists(temp_path):
            try:
                os.remove(temp_path)
            except OSError:
                pass


def write_state(state):
    with FileLock(SHARED_STATE_LOCK):
        state["updated_at"] = utc_now()
        atomic_write_state(state)


def update_state(mutator):
    with FileLock(SHARED_STATE_LOCK):
        if not os.path.exists(SHARED_STATE_FILE):
            state = {"tickets": {}, "updated_at": None}
        else:
            with open(SHARED_STATE_FILE, "r", encoding="utf-8") as handle:
                state = json.load(handle)

        mutator(state)
        state["updated_at"] = utc_now()
        atomic_write_state(state)


def ensure_ticket_record(state, ticket_id):
    tickets = state.setdefault("tickets", {})
    ticket = tickets.get(ticket_id)
    if ticket is None:
        ticket = {
            "status": "available",
            "user_id": None,
            "locked_by": None,
            "locked_at": None,
            "sold_at": None,
        }
        tickets[ticket_id] = ticket
    return ticket


def ensure_zk_paths(zk):
    if not zk.exists(LOCK_ROOT):
        zk.create(LOCK_ROOT, b"", makepath=True)


def lock_path_for(ticket_id):
    return f"{LOCK_ROOT}/ticket_{ticket_id}"


def acquire_ticket_lock(zk, ticket_id):
    path = lock_path_for(ticket_id)
    try:
        zk.create(path, value=CONSUMER_ID.encode("utf-8"), ephemeral=True, makepath=True)
        return True
    except NodeExistsError:
        return False


def release_ticket_lock(zk, ticket_id):
    path = lock_path_for(ticket_id)
    try:
        zk.delete(path)
    except NoNodeError:
        pass


def mark_ticket_locked(ticket_id, user_id):
    def mutate(state):
        ticket = ensure_ticket_record(state, ticket_id)
        ticket["status"] = "locked"
        ticket["user_id"] = user_id
        ticket["locked_by"] = CONSUMER_ID
        ticket["locked_at"] = utc_now()
        ticket["sold_at"] = None

    update_state(mutate)


def mark_ticket_sold(ticket_id, user_id):
    def mutate(state):
        ticket = ensure_ticket_record(state, ticket_id)
        ticket["status"] = "sold"
        ticket["user_id"] = user_id
        ticket["locked_by"] = CONSUMER_ID
        ticket["sold_at"] = utc_now()

    update_state(mutate)


def handle_booking(message_value, zk):
    try:
        payload = json.loads(message_value.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        logger.warning("Discarding malformed message")
        return

    user_id = str(payload.get("user_id", "unknown"))
    ticket_id = str(payload.get("ticket_id", ""))
    if not ticket_id:
        logger.warning("Discarding booking request without ticket_id")
        return

    if not acquire_ticket_lock(zk, ticket_id):
        logger.info("Ticket already processing/sold. ticket_id=%s user_id=%s", ticket_id, user_id)
        return

    lock_created = True
    try:
        state = read_state()
        ticket = ensure_ticket_record(state, ticket_id)
        if ticket.get("status") == "sold":
            logger.info("Ticket already processing/sold. ticket_id=%s user_id=%s", ticket_id, user_id)
            return

        mark_ticket_locked(ticket_id, user_id)
        logger.info("Lock acquired. Processing ticket_id=%s user_id=%s consumer=%s", ticket_id, user_id, CONSUMER_ID)
        time.sleep(1)
        mark_ticket_sold(ticket_id, user_id)
        logger.info("Ticket sold. ticket_id=%s user_id=%s consumer=%s", ticket_id, user_id, CONSUMER_ID)
    finally:
        if lock_created:
            release_ticket_lock(zk, ticket_id)


def shutdown_handler(signum, frame):
    global running
    running = False
    logger.info("Shutdown signal received, stopping consumer...")


signal.signal(signal.SIGINT, shutdown_handler)
signal.signal(signal.SIGTERM, shutdown_handler)


def build_kafka_consumer():
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": KAFKA_GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([KAFKA_TOPIC])
    return consumer


def main():
    ensure_state_file()

    zk = KazooClient(hosts=ZOOKEEPER_HOSTS)
    zk.start(timeout=10)
    ensure_zk_paths(zk)
    logger.info("Connected to ZooKeeper at %s", ZOOKEEPER_HOSTS)

    consumer = build_kafka_consumer()
    logger.info(
        "Consumer started. consumer_id=%s kafka=%s topic=%s group=%s",
        CONSUMER_ID,
        KAFKA_BOOTSTRAP_SERVERS,
        KAFKA_TOPIC,
        KAFKA_GROUP_ID,
    )

    try:
        while running:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().code() != KafkaError._PARTITION_EOF:
                    logger.error("Kafka error: %s", message.error())
                continue

            try:
                handle_booking(message.value(), zk)
                consumer.commit(message=message)
            except Exception:
                logger.exception("Failed to process booking message")

    finally:
        logger.info("Closing consumer and ZooKeeper connections")
        try:
            consumer.close()
        finally:
            zk.stop()
            zk.close()


if __name__ == "__main__":
    main()
