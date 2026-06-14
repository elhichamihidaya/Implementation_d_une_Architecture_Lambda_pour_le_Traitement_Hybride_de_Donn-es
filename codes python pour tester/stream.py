import time
import json

print("=== SPEED LAYER - Détection temps réel ===")
print("Surveillance des transactions...\n")

transactions = [
    {"client": "client1", "montant": 500, "type": "normal"},
    {"client": "client2", "montant": 20000, "type": "suspicious"},
    {"client": "client3", "montant": 1000, "type": "normal"},
    {"client": "client4", "montant": 15000, "type": "suspicious"},
    {"client": "client5", "montant": 800, "type": "normal"},
]

for tx in transactions:
    print(f"Transaction reçue: {tx['client']} - {tx['montant']}€")
    
    if tx["montant"] > 10000:
        alerte = {
            "type": "ALERTE",
            "client": tx["client"],
            "montant": tx["montant"],
            "raison": "Montant élevé détecté",
            "timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
        }
        print(f"🚨 ALERTE ENVOYÉE: {json.dumps(alerte, indent=2)}")
    else:
        print("✅ Transaction normale")
    
    print()
    time.sleep(1)

print("=== Surveillance terminée ===")