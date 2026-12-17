import json

CHEMIN = "notebooks/01_Agent_Ingestion_Privacy.ipynb"
ANCIEN = "    s = str(nom).lower().strip()\n"
NOUVEAU = '''    s = str(nom)
    if "\\u00c3" in s:  # UTF-8 lu comme du latin-1
        for enc in ("cp1252", "latin-1"):
            try:
                s = s.encode(enc).decode("utf-8")
                break
            except UnicodeError:
                pass
    s = s.lower().strip()
'''

nb = json.load(open(CHEMIN, encoding="utf-8"))
if not any(NOUVEAU in "".join(c["source"]) for c in nb["cells"]):
    cellules = [c for c in nb["cells"] if ANCIEN in "".join(c["source"])]
    assert len(cellules) == 1, "Texte introuvable"
    cellules[0]["source"] = "".join(cellules[0]["source"]).replace(ANCIEN, NOUVEAU, 1).splitlines(True)
    json.dump(nb, open(CHEMIN, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
print("OK", CHEMIN)