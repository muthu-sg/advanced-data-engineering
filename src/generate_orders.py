
import pandas as pd
import random
from faker import Faker

fake = Faker("en_IN")

NUM_ORDERS = 1000

products = [
    "Laptop", "Mobile", "Headphones",
    "Keyboard", "Mouse"
]

cities = [
    "Chennai", "Madurai", "Coimbatore",
    "Bangalore", "Hyderabad"
]

payments = ["UPI", "Card", "Cash"]


def generate_orders(num_orders=NUM_ORDERS):

    orders = []

    for i in range(1, num_orders + 1):

        quantity = random.randint(1, 5)
        price = random.randint(500, 80000)

        order = {
            "order_id": i,
            "customer_name": fake.name(),
            "customer_email": fake.email(),
            "product": random.choice(products),
            "quantity": quantity,
            "price": price,
            "total_amount": quantity * price,
            "city": random.choice(cities),
            "payment_method": random.choice(payments),
            "order_date": fake.date_time_between(
                start_date="-90d",
                end_date="now"
            )
        }

        orders.append(order)

    return pd.DataFrame(orders)



if __name__ == "__main__":

    from datetime import datetime

    df = generate_orders(10)

    filename = (
        "orders_cdf_"
        + datetime.now().strftime("%Y%m%d_%H%M%S")
        + ".csv"
    )

    output_path = (
        "/Volumes/workspace/ecommerce/raw_orders/"
        + filename
    )

    df.to_csv(output_path, index=False)

    print("Orders generated:", len(df))
    print("CSV saved:", output_path)
    print(df.head())

