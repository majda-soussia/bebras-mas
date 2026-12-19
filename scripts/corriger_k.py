import json, re

CHEMIN = "notebooks/06_Agent_Analyst.ipynb"
NOUVEAU = '''def verifier_k_anonymat(sql, profil="national", etab_autorise=None):
    q = sqlglot.parse_one(sql, read="databricks")
    if profil == "directeur":
        assert etab_autorise, "Profil directeur sans établissement rattaché"
        cites = {m.upper() for m in re.findall(r"(?i)ecole_\\w+", sql)}
        assert cites == {etab_autorise.upper()}, "Le directeur ne peut interroger que son propre établissement"
        return
    assert not re.search(r"(?i)ecole_", sql), "Établissement nommé réservé au profil directeur"
    assert list(q.find_all(exp.AggFunc)), "Résultat non agrégé refusé"
    interdits = ("etablissement_id", "id_equipe", "id_candidat")
    for sel in q.find_all(exp.Select):
        for p in sel.expressions:
            for c in p.find_all(exp.Column):
                if c.name in interdits and not c.find_ancestor(exp.AggFunc):
                    raise AssertionError("Identifiant brut dans le résultat refusé")
    for w in q.find_all(exp.Where):
        for c in w.find_all(exp.Column):
            assert c.name not in interdits, "Filtre sur un identifiant refusé"
    besoin_k = bool(list(q.find_all(exp.Group))) or bool(list(q.find_all(exp.Where)))
    if not besoin_k:
        return
    ok = any(re.search(r"count\\(distinct\\s+[\\w.]*etablissement_id\\)\\s*>=\\s*5", h.sql(dialect="databricks"), re.I)
             for h in q.find_all(exp.Having))
    assert ok, "k-anonymat : HAVING COUNT(DISTINCT etablissement_id) >= 5 manquant"

'''

nb = json.load(open(CHEMIN, encoding="utf-8"))
cellules = [c for c in nb["cells"] if "def verifier_k_anonymat" in "".join(c["source"])]
assert len(cellules) == 1, "Fonction verifier_k_anonymat introuvable (ou en double)"
src = "".join(cellules[0]["source"])
if "Filtre sur un identifiant refusé" not in src:
    debut, fin = src.index("def verifier_k_anonymat"), src.index("def journaliser")
    cellules[0]["source"] = (src[:debut] + NOUVEAU + src[fin:]).splitlines(True)
    cellules[0]["outputs"] = []
    json.dump(nb, open(CHEMIN, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
print("OK", CHEMIN)