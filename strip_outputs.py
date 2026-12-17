import json
import glob

for p in glob.glob("notebooks/*.ipynb"):
    with open(p, encoding="utf-8") as f:
        nb = json.load(f)
    n = 0
    for c in nb["cells"]:
        if c["cell_type"] == "code":
            n += len(c.get("outputs", []))
            c["outputs"] = []
            c["execution_count"] = None
    with open(p, "w", encoding="utf-8") as f:
        json.dump(nb, f, indent=1, ensure_ascii=False)
    print(f"nettoyé : {p} ({n} sorties supprimées)")