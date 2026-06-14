import pandas as pd
import time

print("=== BATCH LAYER - Calcul des scores de risque ===")
print("Chargement des données historiques...\n")

df = pd.read_csv("clients.csv")

print("Données brutes :")
print(df)
print()

print("Calcul du score de risque (revenue - loan)...")
df["score"] = df["revenue"] - df["loan"]

print("\nRésultats du traitement batch :")
print(df)

print("\nClassification des risques :")
for _, row in df.iterrows():
    risque = "ÉLEVÉ" if row["score"] < 0 else "FAIBLE"
    print(f"Client {row['id_client']}: Score = {row['score']}, Risque = {risque}")

print("\n=== Traitement batch terminé ===")