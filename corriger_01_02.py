import json

def corriger(chemin, remplacements):
    nb = json.load(open(chemin, encoding="utf-8"))
    for ancien, nouveau in remplacements:
        cellules = [c for c in nb["cells"] if ancien in "".join(c["source"])]
        deja = any(nouveau in "".join(c["source"]) for c in nb["cells"])
        if deja:
            continue
        assert len(cellules) == 1, f"{chemin} : texte introuvable -> {ancien}"
        source = "".join(cellules[0]["source"]).replace(ancien, nouveau, 1)
        cellules[0]["source"] = source.splitlines(True)
    json.dump(nb, open(chemin, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print("OK", chemin)

corriger("notebooks/01_Agent_Ingestion_Privacy.ipynb", [
    ('if c not in ["etablissement_id", "id_equipe", "id_candidat", "nombre_equipe"]',
     'if c not in ["etablissement_id", "id_equipe", "id_candidat", "nombre_equipe", "num_equipe", "score_total_equipe", "connexion_de_l_etablissement", "region_etablissement"]'),
    ('vals = serie_id.fillna("").astype(str).str.strip().tolist()\n',
     'vals = serie_id.fillna("").astype(str).str.strip().tolist()\n'
     '            if prefixe == "CND":  # Excel ne garde que 15 chiffres\n'
     '                vals = [str(int(float(f"{float(v):.15g}"))) if re.fullmatch(r"\\d+(\\.\\d+)?([eE]\\+?\\d+)?", v) else v for v in vals]\n'),
])

corriger("notebooks/02_Agent_Quality_Imputation.ipynb", [
    ('        return np.nan, True\n    try:\n',
     '        # note decimale transformee en date : jour + mois/10\n'
     '        iso = re.match(r"^\\d{4}-(\\d{2})-(\\d{2})", s)\n'
     '        jour, mois = (iso.group(2), iso.group(1)) if iso else s.split("/")[:2]\n'
     '        return round(int(jour) + int(mois) / 10.0, 1), True\n    try:\n'),
    ('nettoyer_score(x, 0.0, 200.0)', 'nettoyer_score(x, -10.0, 200.0)'),
])