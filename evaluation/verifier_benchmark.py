
import yaml

with open("evaluation/questions_reference.yaml", encoding="utf-8") as f:
    data = yaml.safe_load(f)

print("Nombre de questions :", len(data["questions"]))
print("Profils :", sorted(data["profils"]))
print("\nDétail des questions :")

for q in data["questions"]:
    print(
        q["id"],
        "| profil =", q.get("profil"),
        "| table =", q.get("table"),
        "| SQL =", bool(q.get("sql"))
    )
