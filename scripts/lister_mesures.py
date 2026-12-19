import json

raw = open(r"powerbi\pbit_source\DataModelSchema", "rb").read()
model = None
for enc in ("utf-8-sig", "utf-16", "cp1252", "latin-1"):
    try:
        model = json.loads(raw.decode(enc))["model"]
        print("encodage lu :", enc)
        break
    except (UnicodeDecodeError, ValueError):
        continue
assert model, "Fichier illisible"

lignes = []
for t in model["tables"]:
    for m in t.get("measures", []):
        expr = m["expression"]
        expr = "\n".join(expr) if isinstance(expr, list) else expr
        lignes.append(f"[{t['name']}] {m['name']} = {expr}\n")
open("mesures.txt", "w", encoding="utf-8").write("\n".join(lignes))
print(len(lignes), "mesures écrites dans mesures.txt")