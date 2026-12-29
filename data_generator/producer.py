import json
import random
import time
import uuid
from datetime import datetime, timezone
from faker import Faker
from kafka import KafkaProducer

fake = Faker("en_IN")

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPICS = {
    "orders": "retail_orders",
    "payments": "retail_payments",
    "inventory": "retail_inventory",
}

PRODUCTS = [
    {"product_id": "P101", "name": "Wireless Earbuds", "category": "Electronics", "price": 2499.0},
    {"product_id": "P102", "name": "Smart Watch", "category": "Electronics", "price": 4999.0},
    {"product_id": "P103", "name": "Running Shoes", "category": "Footwear", "price": 3299.0},
    {"product_id": "P104", "name": "Cotton Hoodie", "category": "Apparel", "price": 1599.0},
    {"product_id": "P105", "name": "Mechanical Keyboard", "category": "Accessories", "price": 3899.0},
]

PAYMENT_METHODS = ["UPI", "Credit Card", "Debit Card", "Net Banking", "COD"]
CITIES = ["Chennai", "Bengaluru", "Coimbatore", "Salem", "Hyderabad", "Mumbai"]


def create_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )


def generate_events():
    order_id = f"ORD-{uuid.uuid4().hex[:8].upper()}"
    customer_id = f"CUST-{random.randint(1000, 9999)}"
    product = random.choice(PRODUCTS)
    quantity = random.randint(1, 4)
    total_amount = round(product["price"] * quantity, 2)
    event_time = datetime.now(timezone.utc).isoformat()
    city = random.choice(CITIES)

    order_event = {
        "order_id": order_id,
        "customer_id": customer_id,
        "customer_name": fake.name(),
        "city": city,
        "product_id": product["product_id"],
        "product_name": product["name"],
        "category": product["category"],
        "quantity": quantity,
        "unit_price": product["price"],
        "total_amount": total_amount,
        "order_status": "PLACED",
        "event_time": event_time,
    }

    payment_status = random.choices(["SUCCESS", "FAILED", "PENDING"], weights=[85, 10, 5])[0]
    payment_event = {
        "payment_id": f"PAY-{uuid.uuid4().hex[:8].upper()}",
        "order_id": order_id,
        "customer_id": customer_id,
        "amount": total_amount,
        "payment_method": random.choice(PAYMENT_METHODS),
        "payment_status": payment_status,
        "event_time": event_time,
    }

    inventory_event = {
        "event_id": f"INV-{uuid.uuid4().hex[:8].upper()}",
        "product_id": product["product_id"],
        "warehouse_city": city,
        "quantity_change": -quantity if payment_status == "SUCCESS" else 0,
        "stock_remaining": random.randint(5, 150),
        "event_time": event_time,
    }

    return order_event, payment_event, inventory_event


def main():
    producer = create_producer()
    print("Streaming real-time retail events to Kafka... Press Ctrl+C to stop.")
    try:
        while True:
            order_event, payment_event, inventory_event = generate_events()
            producer.send(TOPICS["orders"], key=order_event["order_id"], value=order_event)
            producer.send(TOPICS["payments"], key=payment_event["order_id"], value=payment_event)
            producer.send(TOPICS["inventory"], key=inventory_event["product_id"], value=inventory_event)
            producer.flush()

            print(
                f"[SENT] {order_event['order_id']} | {order_event['product_name']} x{order_event['quantity']} "
                f"| INR {order_event['total_amount']} | Payment: {payment_event['payment_status']}"
            )
            time.sleep(2)
    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        producer.close()


if __name__ == "__main__":
    main()