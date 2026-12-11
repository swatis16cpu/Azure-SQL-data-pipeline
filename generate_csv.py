"""Generate sample source files (customers, products, orders) with deliberate data problems.
Run:  python generate_csv.py   ->  creates ./data/*.csv
Standard library only.
"""
import csv
import os
import random
from datetime import date, timedelta

random.seed(42)
os.makedirs("data", exist_ok=True)

first = ["Asha", "Ravi", "Neha", "Arjun", "Meera", "Kabir", "Isha", "Rohan", "Priya", "Vikram"]
last = ["Patil", "Shah", "Rao", "Iyer", "Khan", "Joshi", "Nair", "Singh", "Mehta", "Kulkarni"]
cities = ["Pune", "Mumbai", "Bengaluru", "Nagpur", "Jalgaon", "Hyderabad"]
categories = ["Stationery", "Electronics", "Home", "Fitness", "Books"]

# ---- customers ----
customers = []
for i in range(1, 201):
    name = f"{random.choice(first)} {random.choice(last)}"
    email = f"{name.lower().replace(' ', '.')}{i}@example.com"
    signup = date(2023, 1, 1) + timedelta(days=random.randint(0, 900))
    customers.append([i, name, email, random.choice(cities), signup.isoformat()])

customers.append(customers[5][:])                          # duplicate customer_id
customers[10][2] = "not-an-email"                          # invalid email
customers[20][1] = "  " + customers[20][1].upper() + "  "  # messy name (fixed by TRIM)

# ---- products ----
products = []
for i in range(1, 31):
    products.append([i, f"Product {i}", random.choice(categories), round(random.uniform(5, 300), 2)])

products.append(products[2][:])  # duplicate product_id
products[3][3] = ""              # missing price
products[7][3] = -10             # invalid price

# ---- orders ----
orders = []
for i in range(1, 5001):
    d = date(2025, 1, 1) + timedelta(days=random.randint(0, 700))
    orders.append([i, random.randint(1, 200), random.randint(1, 30), d.isoformat(),
                   random.randint(1, 10), random.choice([0, 0, 0, 5, 10, 15])])

for idx in random.sample(range(len(orders)), 20):
    orders[idx][1] = 999                  # unknown customer
for idx in random.sample(range(len(orders)), 15):
    orders[idx][4] = random.choice([0, -1])  # invalid quantity
for idx in random.sample(range(len(orders)), 10):
    orders[idx][3] = "2025-02-30"         # impossible date
for idx in random.sample(range(len(orders)), 50):
    orders[idx][5] = ""                   # blank discount (treated as 0)
for idx in random.sample(range(len(orders)), 30):
    orders.append(orders[idx][:])         # duplicate order_id


def write(name, header, rows):
    with open(os.path.join("data", name), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)
    print(f"{name}: {len(rows)} rows")


write("customers.csv", ["customer_id", "customer_name", "email", "city", "signup_date"], customers)
write("products.csv", ["product_id", "product_name", "category", "unit_price"], products)
write("orders.csv", ["order_id", "customer_id", "product_id", "order_date", "quantity", "discount_pct"], orders)
