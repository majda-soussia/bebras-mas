import json

CHEMIN = "notebooks/02_Agent_Quality_Imputation.ipynb"
ANCIEN = '"gabes": "Gabès",'
NOUVEAU = '"gabes": "Gabès", "gaba s": "Gabès",'

nb = json.load(open(CHEMIN, encoding="utf-8"))
if not any(NOUVEAU in "".join(c["source"]) for c in nb["cells"]):
    cellules = [c for c in nb["cells"] if ANCIEN in "".join(c["source"])]
    assert len(cellules) == 1, "Texte introuvable"
    cellules[0]["source"] = "".join(cellules[0]["source"]).replace(ANCIEN, NOUVEAU, 1).splitlines(True)
    json.dump(nb, open(CHEMIN, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
print("OK", CHEMIN)