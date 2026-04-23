import streamlit as st
import json
import time
import os
from confluent_kafka import Producer
import uuid
import random
import pandas as pd
from filelock import FileLock

# --- Configuration ---
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = "booking-requests"
SHARED_STATE_FILE = "/shared/tickets.json"
SHARED_STATE_LOCK = f"{SHARED_STATE_FILE}.lock"

# --- Kafka Producer Setup ---
def get_kafka_producer():
    """Initializes and returns a Kafka Producer."""
    try:
        producer_conf = {'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS}
        producer = Producer(producer_conf)
        return producer
    except Exception as e:
        st.error(f"Failed to connect to Kafka: {e}")
        return None

def delivery_report(err, msg):
    """Callback for Kafka message delivery reports."""
    if err is not None:
        st.warning(f'Message delivery failed: {err}')
    else:
        # Optionally log successful deliveries
        pass

# --- Shared State Management ---
def read_shared_state():
    """Reads the ticket state from the shared JSON file."""
    try:
        os.makedirs(os.path.dirname(SHARED_STATE_FILE), exist_ok=True)
        with FileLock(SHARED_STATE_LOCK):
            if not os.path.exists(SHARED_STATE_FILE):
                default_state = {"tickets": {}, "updated_at": None}
                with open(SHARED_STATE_FILE, 'w', encoding='utf-8') as f:
                    json.dump(default_state, f)
                return default_state

            with open(SHARED_STATE_FILE, 'r', encoding='utf-8') as f:
                return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        # If file is not found or corrupted, return a default state
        return {"tickets": {}, "updated_at": None}
    except Exception as e:
        st.error(f"Error reading shared state: {e}")
        return {"tickets": {}, "updated_at": None}


# --- Streamlit UI ---
st.set_page_config(layout="wide")
st.title("🎟️ Distributed Flash Sale Dashboard")

# --- Sidebar for Controls ---
with st.sidebar:
    st.header("Sale Configuration")
    total_tickets = st.number_input("Number of Tickets to Sell", min_value=1, max_value=100, value=10)
    num_users = st.number_input("Number of Simulated Users", min_value=1, max_value=1000, value=100)
    start_sale_button = st.button("🚀 Start Flash Sale")

# --- Main Dashboard Area ---
placeholder = st.empty()


STATUS_STYLES = {
    "available": {
        "label": "Available",
        "style": "background-color: #1f9d55; color: white;",
    },
    "locked": {
        "label": "Locked / Processing",
        "style": "background-color: #d97706; color: white;",
    },
    "sold": {
        "label": "Sold",
        "style": "background-color: #dc2626; color: white;",
    },
}


def render_status_legend():
    """Render a small visual legend for ticket state colors."""
    legend_cols = st.columns(3)
    for column, status_key in zip(legend_cols, ["available", "locked", "sold"]):
        entry = STATUS_STYLES[status_key]
        with column:
            st.markdown(
                f"""
                <div style="padding: 0.65rem 0.85rem; border-radius: 0.6rem; {entry['style']} font-weight: 600; text-align: center;">
                    {entry['label']}
                </div>
                """,
                unsafe_allow_html=True,
            )

def display_dashboard(ticket_state):
    """Renders the ticket dashboard."""
    
    tickets = ticket_state.get("tickets", {})
    if not tickets:
        st.info("No tickets available or sale has not started.")
        return

    # Convert to a list for easier processing
    ticket_list = [{"ticket_id": k, **v} for k, v in tickets.items()]
    
    # Create a DataFrame for better visualization
    df = pd.DataFrame(ticket_list)
    
    def normalize_status(raw_status):
        return str(raw_status).lower().strip()

    df["normalized_status"] = df["status"].apply(normalize_status)
    df["style"] = df["normalized_status"].apply(lambda status: STATUS_STYLES.get(status, STATUS_STYLES["available"])["style"])
    df["status_label"] = df["normalized_status"].apply(lambda status: STATUS_STYLES.get(status, STATUS_STYLES["available"])["label"])

    with placeholder.container():
        st.header("Ticket Status")
        render_status_legend()
        
        # Display metrics
        total = len(df)
        sold = df[df['normalized_status'] == 'sold'].shape[0]
        locked = df[df['normalized_status'] == 'locked'].shape[0]
        available = total - sold - locked
        
        col1, col2, col3, col4 = st.columns(4)
        col1.metric("Total Tickets", total)
        col2.metric("✅ Sold", sold)
        col3.metric("🔒 Processing", locked)
        col4.metric("🎟️ Available", available)

        st.progress(sold / total if total > 0 else 0)

        # Display tickets as styled cards
        st.write("---")
        
        cols = st.columns(5)
        for i, row in df.iterrows():
            col_index = i % 5
            with cols[col_index]:
                st.markdown(
                    f"""
                    <div style="padding: 10px; border-radius: 5px; margin-bottom: 10px; {row['style']};">
                        <strong>Ticket #{row['ticket_id']}</strong><br>
                        Status: {row['status_label']}<br>
                        <small>User: {row.get('user_id', 'N/A')}</small>
                    </div>
                    """,
                    unsafe_allow_html=True
                )
        
        st.caption(f"Last updated: {ticket_state.get('updated_at', 'N/A')}")


# --- Sale Logic ---
if start_sale_button:
    st.sidebar.info("Flash sale initiated! Generating load...")
    producer = get_kafka_producer()

    if producer:
        # 1. Initialize the shared state file for this sale
        initial_tickets = {str(i): {"status": "available", "user_id": None} for i in range(1, total_tickets + 1)}
        initialized_state = {"tickets": initial_tickets, "updated_at": time.strftime('%Y-%m-%d %H:%M:%S')}
        with FileLock(SHARED_STATE_LOCK):
            with open(SHARED_STATE_FILE, 'w', encoding='utf-8') as f:
                json.dump(initialized_state, f)
        
        st.sidebar.success("Ticket state initialized.")

        # 2. Generate a burst of requests
        # Simulate more requests than available tickets
        all_ticket_ids = list(range(1, total_tickets + 1))
        
        for i in range(num_users):
            try:
                # Each user attempts to buy one random ticket
                ticket_id = random.choice(all_ticket_ids)
                user_id = f"user_{uuid.uuid4().hex[:6]}"
                
                message = {
                    "user_id": user_id,
                    "ticket_id": str(ticket_id)
                }
                
                producer.produce(
                    KAFKA_TOPIC,
                    key=str(ticket_id),
                    value=json.dumps(message),
                    callback=delivery_report
                )
                
            except Exception as e:
                st.sidebar.error(f"Error producing message: {e}")

        producer.flush()
        st.sidebar.success(f"Sent {num_users} booking requests to Kafka!")

# --- Real-time Update Loop ---
while True:
    ticket_state = read_shared_state()
    display_dashboard(ticket_state)
    time.sleep(1) # Refresh every second
