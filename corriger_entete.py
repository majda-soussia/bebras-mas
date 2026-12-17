import json

CHEMIN = "notebooks/01_Agent_Ingestion_Privacy.ipynb"
NOUVEAU = '''    df_comp_clean = df_src_comp.iloc[2:].reset_index(drop=True)
    noms = [nettoyer_nom_colonne(v) for v in df_src_comp.iloc[1].tolist()[1:]]
    df_comp_clean.columns = ["id_candidat"] + noms
    attendues = {"reformulating_problem", "recursive", "abstraction_and_modeling", "decomposition",
                 "evaluating", "hypothesis_generation", "heuristic_reasoning",
                 "data_management_processing", "data_management_representation"}
    assert set(noms) == attendues, f"Competences inattendues : {noms}"
    df_comp_clean["id_candidat"] = df_comp_clean["id_candidat"].astype(str).str.replace(",", ".", regex=False)
'''

nb = json.load(open(CHEMIN, encoding="utf-8"))
ancien = "    df_comp_clean = promouvoir_entete_competences(df_src_comp)\n"
if not any(NOUVEAU in "".join(c["source"]) for c in nb["cells"]):
    cellules = [c for c in nb["cells"] if ancien in "".join(c["source"])]
    assert len(cellules) == 1, "Ligne a remplacer introuvable"
    cellules[0]["source"] = "".join(cellules[0]["source"]).replace(ancien, NOUVEAU).splitlines(True)
    json.dump(nb, open(CHEMIN, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
print("OK", CHEMIN)