import json

CHEMIN = "notebooks/01_Agent_Ingestion_Privacy.ipynb"
REMPLACEMENTS = [
    ("        s = df[c].astype(object)\n",
     "        if str(c).strip().lower().startswith(\"id\"):\n"
     "            continue  # un identifiant reste du texte, jamais un float\n"
     "        s = df[c].astype(object)\n"),
    ('            if prefixe == "CND":  # Excel ne garde que 15 chiffres\n',
     '            if prefixe == "CND":  # Excel ne garde que 15 chiffres\n'
     '                vals = [v.replace(",", ".") for v in vals]\n'),
]

nb = json.load(open(CHEMIN, encoding="utf-8"))
for ancien, nouveau in REMPLACEMENTS:
    if any(nouveau in "".join(c["source"]) for c in nb["cells"]):
        continue
    cellules = [c for c in nb["cells"] if ancien in "".join(c["source"])]
    assert len(cellules) == 1, f"Texte introuvable : {ancien}"
    cellules[0]["source"] = "".join(cellules[0]["source"]).replace(ancien, nouveau, 1).splitlines(True)
json.dump(nb, open(CHEMIN, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
print("OK", CHEMIN)