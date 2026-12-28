"""Generate realistic, referentially consistent e-commerce datasets as JSON files.

Outputs (saved under ``data/raw/`` using UTF-8 encoding):
    - customers.json  (100 records)
    - products.json   (30 records)
    - orders.json     (500 records)
    - payments.json   (500 records)

Usage (from project root):
    python src/ingestion/generate_data.py
"""

from datetime import date, timedelta
from decimal import Decimal, ROUND_HALF_UP
import json
import logging
from pathlib import Path
import random
import re
from typing import Any

from faker import Faker

# Resolve project root relative to this script: src/ingestion/generate_data.py -> project root
PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DATA_DIR = PROJECT_ROOT / "data" / "raw"

# Deterministic seed keeps generated datasets reproducible across runs
RANDOM_SEED = 42

# Dataset volumes
NUM_CUSTOMERS = 100
NUM_PRODUCTS = 30
NUM_ORDERS = 500
NUM_PAYMENTS = 500

# Controlled domain values
CITIES = ["Chennai", "Madurai", "Coimbatore", "Bangalore", "Hyderabad"]
PAYMENT_METHODS = ["UPI", "Card", "Cash"]
ORDER_STATUSES = ["PLACED", "SHIPPED", "DELIVERED", "CANCELLED"]
PRODUCT_CATEGORIES = [
    "Electronics",
    "Fashion",
    "Home Appliances",
    "Books",
    "Accessories",
]

# Realistic product catalog: 6 distinct products per category (30 total)
PRODUCT_CATALOG: dict[str, list[tuple[str, float, float]]] = {
    "Electronics": [
        ("Wireless Bluetooth Earbuds", 1499.0, 4999.0),
        ("27-Inch Full HD Monitor", 10999.0, 18999.0),
        ("Mechanical Gaming Keyboard", 2499.0, 6999.0),
        ("Portable SSD 1TB", 5999.0, 9999.0),
        ("Smart Fitness Watch", 2999.0, 12999.0),
        ("USB-C Fast Charger 65W", 1199.0, 2999.0),
    ],
    "Fashion": [
        ("Cotton Slim-Fit Shirt", 799.0, 2199.0),
        ("Classic Denim Jeans", 1299.0, 3499.0),
        ("Lightweight Running Shoes", 1999.0, 5499.0),
        ("Hooded Fleece Sweatshirt", 1199.0, 2899.0),
        ("Formal Linen Trousers", 1499.0, 3299.0),
        ("Canvas Everyday Backpack", 999.0, 2799.0),
    ],
    "Home Appliances": [
        ("Electric Kettle 1.5L", 899.0, 2499.0),
        ("Mixer Grinder 750W", 2499.0, 5999.0),
        ("Digital Air Fryer 4L", 3999.0, 8999.0),
        ("Steam Iron 2000W", 1199.0, 3499.0),
        ("Automatic Drip Coffee Maker", 1999.0, 6499.0),
        ("HEPA Air Purifier", 6999.0, 15999.0),
    ],
    "Books": [
        ("Designing Data-Intensive Applications", 650.0, 1200.0),
        ("Fundamentals of Data Engineering", 599.0, 1100.0),
        ("Python for Data Analysis", 550.0, 1050.0),
        ("Learning Spark 2nd Edition", 699.0, 1250.0),
        ("Delta Lake: Up and Running", 599.0, 1150.0),
        ("Clean Code", 499.0, 950.0),
    ],
    "Accessories": [
        ("Polarized Aviator Sunglasses", 699.0, 2499.0),
        ("RFID Leather Wallet", 599.0, 1999.0),
        ("Insulated Steel Water Bottle 1L", 499.0, 1299.0),
        ("Laptop Sleeve 15.6-Inch", 549.0, 1599.0),
        ("Braided HDMI 2.1 Cable 2m", 349.0, 999.0),
        ("Ergonomic Aluminum Phone Stand", 399.0, 1199.0),
    ],
}

# ISO 8601 date regex used during validation (YYYY-MM-DD)
ISO_DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")

logger = logging.getLogger(__name__)


def configure_logging() -> None:
    """Configure consistent console logging for pipeline execution."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-8s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def _random_date_between(start_date: date, end_date: date) -> date:
    """Return a random date inclusively between start_date and end_date."""
    if start_date > end_date:
        raise ValueError(f"start_date ({start_date}) cannot be after end_date ({end_date})")
    delta_days = (end_date - start_date).days
    return start_date + timedelta(days=random.randint(0, delta_days))


def _round_currency(value: Decimal) -> float:
    """Round a Decimal monetary value to 2 decimal places using standard rounding."""
    return float(value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def _build_unique_email(name: str, customer_id: str, domains: list[str]) -> str:
    """Build a realistic, guaranteed-unique email address from name and customer ID."""
    cleaned = re.sub(r"[^a-z\s]", "", name.lower()).strip()
    local_part = ".".join(cleaned.split()) or "customer"
    # Appending the numeric suffix guarantees zero email collisions
    suffix = customer_id[-4:]
    return f"{local_part}.{suffix}@{random.choice(domains)}"


def generate_customers(
    fake: Faker,
    count: int,
    start_date: date,
    end_date: date,
) -> list[dict[str, Any]]:
    """Generate unique customer records with realistic names, emails, and dates."""
    email_domains = ["gmail.com", "outlook.com", "yahoo.in", "example.com"]
    customers: list[dict[str, Any]] = []

    for idx in range(1, count + 1):
        customer_id = f"CUST{idx:04d}"
        customer_name = fake.name()
        registration_date = _random_date_between(start_date, end_date)

        customers.append(
            {
                "customer_id": customer_id,
                "customer_name": customer_name,
                "email": _build_unique_email(customer_name, customer_id, email_domains),
                "city": random.choice(CITIES),
                "registration_date": registration_date.isoformat(),
            }
        )

    logger.info("Generated %d customer records.", len(customers))
    return customers


def generate_products(count: int) -> list[dict[str, Any]]:
    """Generate unique product records across all required e-commerce categories."""
    catalog_entries = [
        (category, name, min_price, max_price)
        for category in PRODUCT_CATEGORIES
        for name, min_price, max_price in PRODUCT_CATALOG[category]
    ]

    if count != len(catalog_entries):
        raise ValueError(
            f"Expected {len(catalog_entries)} catalog entries to match count={count}."
        )

    products: list[dict[str, Any]] = []
    for idx, (category, product_name, min_price, max_price) in enumerate(
        catalog_entries, start=1
    ):
        # Generate realistic price rounded to 2 decimal places
        raw_price = Decimal(str(random.uniform(min_price, max_price)))
        products.append(
            {
                "product_id": f"PROD{idx:04d}",
                "product_name": product_name,
                "category": category,
                "price": _round_currency(raw_price),
                "stock_quantity": random.randint(10, 500),
            }
        )

    logger.info("Generated %d product records.", len(products))
    return products


def generate_orders(
    customers: list[dict[str, Any]],
    products: list[dict[str, Any]],
    count: int,
    end_date: date,
) -> list[dict[str, Any]]:
    """Generate order records referencing valid customers and products."""
    # Realistic weighting keeps most orders completed/in-flight with some cancellations
    status_weights = [0.20, 0.20, 0.48, 0.12]
    orders: list[dict[str, Any]] = []

    for idx in range(1, count + 1):
        customer = random.choice(customers)
        product = random.choice(products)
        quantity = random.randint(1, 5)

        # Ensure orders never occur before the customer registered
        reg_date = date.fromisoformat(customer["registration_date"])
        order_date = _random_date_between(reg_date, end_date)

        # Use Decimal arithmetic to avoid binary floating-point rounding drift
        total_amount = _round_currency(Decimal(str(product["price"])) * quantity)

        orders.append(
            {
                "order_id": f"ORD{idx:05d}",
                "customer_id": customer["customer_id"],
                "product_id": product["product_id"],
                "quantity": quantity,
                "order_date": order_date.isoformat(),
                "order_status": random.choices(ORDER_STATUSES, weights=status_weights, k=1)[0],
                "total_amount": total_amount,
            }
        )

    logger.info("Generated %d order records.", len(orders))
    return orders


def _choose_payment_status(order_status: str, payment_method: str) -> str:
    """Assign a realistic payment_status aligned with the order's lifecycle status."""
    if order_status == "CANCELLED":
        return random.choices(["REFUNDED", "FAILED"], weights=[0.7, 0.3], k=1)[0]
    if order_status in ("SHIPPED", "DELIVERED"):
        if payment_method == "Cash" and order_status == "SHIPPED":
            # Cash-on-delivery orders are typically still pending until delivered
            return "PENDING"
        return "COMPLETED"
    # PLACED orders are mostly paid, with some awaiting confirmation (especially Cash)
    if payment_method == "Cash":
        return random.choices(["PENDING", "COMPLETED"], weights=[0.8, 0.2], k=1)[0]
    return random.choices(["COMPLETED", "PENDING", "FAILED"], weights=[0.75, 0.15, 0.10], k=1)[0]


def generate_payments(orders: list[dict[str, Any]], end_date: date) -> list[dict[str, Any]]:
    """Generate one payment record per order, preserving referential and date integrity."""
    payments: list[dict[str, Any]] = []

    for idx, order in enumerate(orders, start=1):
        order_date = date.fromisoformat(order["order_date"])
        # Payment occurs on the order date or up to 3 days later (capped at end_date)
        latest_payment_date = min(order_date + timedelta(days=3), end_date)
        payment_date = _random_date_between(order_date, latest_payment_date)
        payment_method = random.choice(PAYMENT_METHODS)

        payments.append(
            {
                "payment_id": f"PAY{idx:05d}",
                "order_id": order["order_id"],
                "payment_method": payment_method,
                "payment_status": _choose_payment_status(order["order_status"], payment_method),
                "payment_date": payment_date.isoformat(),
            }
        )

    logger.info("Generated %d payment records.", len(payments))
    return payments


def validate_datasets(
    customers: list[dict[str, Any]],
    products: list[dict[str, Any]],
    orders: list[dict[str, Any]],
    payments: list[dict[str, Any]],
) -> None:
    """Validate counts, uniqueness, referential integrity, totals, and date formats."""
    customer_map = {c["customer_id"]: c for c in customers}
    product_map = {p["product_id"]: p for p in products}
    order_map = {o["order_id"]: o for o in orders}

    # Verify expected counts and primary-key uniqueness
    assert len(customers) == len(customer_map) == NUM_CUSTOMERS, "Customer ID duplication or count mismatch."
    assert len(products) == len(product_map) == NUM_PRODUCTS, "Product ID duplication or count mismatch."
    assert len(orders) == len(order_map) == NUM_ORDERS, "Order ID duplication or count mismatch."
    assert len({p["payment_id"] for p in payments}) == len(payments) == NUM_PAYMENTS, (
        "Payment ID duplication or count mismatch."
    )

    # Verify customer date formats and cities
    for c in customers:
        assert ISO_DATE_PATTERN.match(c["registration_date"]), f"Invalid registration_date: {c}"
        assert c["city"] in CITIES, f"Invalid city: {c['city']}"

    # Verify product categories and positive pricing
    for p in products:
        assert p["category"] in PRODUCT_CATEGORIES, f"Invalid category: {p['category']}"
        assert p["price"] > 0, f"Non-positive price for {p['product_id']}"
        assert p["stock_quantity"] >= 0, f"Negative stock for {p['product_id']}"

    # Verify order foreign keys, totals, statuses, and chronological order dates
    for o in orders:
        assert o["customer_id"] in customer_map, f"Missing customer_id: {o['customer_id']}"
        assert o["product_id"] in product_map, f"Missing product_id: {o['product_id']}"
        assert o["order_status"] in ORDER_STATUSES, f"Invalid order_status: {o['order_status']}"
        assert ISO_DATE_PATTERN.match(o["order_date"]), f"Invalid order_date: {o}"

        expected_total = _round_currency(
            Decimal(str(product_map[o["product_id"]]["price"])) * o["quantity"]
        )
        assert o["total_amount"] == expected_total, (
            f"total_amount mismatch on {o['order_id']}: {o['total_amount']} != {expected_total}"
        )
        reg_date = customer_map[o["customer_id"]]["registration_date"]
        assert o["order_date"] >= reg_date, (
            f"order_date {o['order_date']} precedes registration_date {reg_date}"
        )

    # Verify payment foreign keys, methods, and chronological payment dates
    for pay in payments:
        assert pay["order_id"] in order_map, f"Missing order_id: {pay['order_id']}"
        assert pay["payment_method"] in PAYMENT_METHODS, f"Invalid payment_method: {pay['payment_method']}"
        assert ISO_DATE_PATTERN.match(pay["payment_date"]), f"Invalid payment_date: {pay}"
        ord_date = order_map[pay["order_id"]]["order_date"]
        assert pay["payment_date"] >= ord_date, (
            f"payment_date {pay['payment_date']} precedes order_date {ord_date}"
        )

    logger.info("Data quality validation passed for all four datasets.")


def save_json(records: list[dict[str, Any]], filepath: Path) -> None:
    """Write a list of records as a UTF-8 encoded JSON array with error handling."""
    try:
        filepath.parent.mkdir(parents=True, exist_ok=True)
        with filepath.open("w", encoding="utf-8") as file:
            json.dump(records, file, indent=2, ensure_ascii=False)
        logger.info("Saved %d records to %s", len(records), filepath)
    except (OSError, TypeError) as exc:
        logger.error("Failed to write JSON file %s: %s", filepath, exc)
        raise


def main() -> int:
    """Orchestrate dataset generation, validation, and JSON export."""
    configure_logging()
    logger.info("Starting e-commerce raw data generation (seed=%d)...", RANDOM_SEED)

    random.seed(RANDOM_SEED)
    Faker.seed(RANDOM_SEED)
    fake = Faker("en_IN")

    # Anchor dates to today; customers register at least 1 day prior to today
    end_date = date.today()
    customer_start_date = end_date - timedelta(days=730)
    customer_end_date = end_date - timedelta(days=1)

    try:
        customers = generate_customers(fake, NUM_CUSTOMERS, customer_start_date, customer_end_date)
        products = generate_products(NUM_PRODUCTS)
        orders = generate_orders(customers, products, NUM_ORDERS, end_date)
        payments = generate_payments(orders, end_date)

        validate_datasets(customers, products, orders, payments)

        outputs = {
            RAW_DATA_DIR / "customers.json": customers,
            RAW_DATA_DIR / "products.json": products,
            RAW_DATA_DIR / "orders.json": orders,
            RAW_DATA_DIR / "payments.json": payments,
        }
        for filepath, records in outputs.items():
            save_json(records, filepath)

    except Exception as exc:
        logger.exception("Data generation failed: %s", exc)
        return 1

    logger.info("All raw datasets generated successfully in %s", RAW_DATA_DIR)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
