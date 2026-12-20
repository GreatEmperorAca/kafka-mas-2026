# generate_orders.py - simulira navalu porudzbina ("petak uvece")
# Pokretanje: python generate_orders.py 30
import random
import sys

import httpx

# Imena su izabrana tako da se po dva restorana hesiraju u svaku od 3 particije
# topica orders; redosled ih smenjuje, pa navala ravnomerno optereti sve particije.
RESTAURANTS = ["kafana-sumadija", "pizzeria-roma", "rostilj-centar",
               "cevabdzinica", "burger-bar", "burek-centar"]
CUSTOMERS = ["Ana", "Marko", "Jelena", "Nikola", "Milica", "Stefan"]
MENU = {"Capricciosa": 950, "Cheeseburger": 780, "Sushi set": 1600,
        "Pljeskavica": 690, "Falafel": 550, "Coca-Cola": 200}

count = int(sys.argv[1]) if len(sys.argv) > 1 else 30

for i in range(count):
    items = random.sample(list(MENU), 2)
    order = {
        "restaurant_id": RESTAURANTS[i % len(RESTAURANTS)],
        "customer": random.choice(CUSTOMERS),
        "items": items,
        "total": sum(MENU[item] for item in items),
    }
    response = httpx.post("http://localhost:8000/orders", json=order)
    print(i + 1, response.json())
