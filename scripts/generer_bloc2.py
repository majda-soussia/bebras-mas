import json
from pathlib import Path

NB_DIR = Path("notebooks")
ONT_DIR = Path("ontology")
ONT_DIR.mkdir(exist_ok=True)


def make_cell(cell_type: str, source: str) -> dict:
    return {
        "cell_type": cell_type,
        "metadata": {},
        "source": source.splitlines(keepends=True),
        **({"execution_count": 0, "outputs": []} if cell_type == "code" else {})
    }


def save_nb(path: Path, cells: list, name: str):
    nb = {
        "cells": cells,
        "metadata": {
            "application/vnd.databricks.v1+notebook": {
                "environmentMetadata": {"base_environment": "", "environment_version": "6"},
                "language": "python",
                "notebookName": name,
            },
            "language_info": {"name": "python"},
        },
        "nbformat": 4,
        "nbformat_minor": 0,
    }
    with path.open("w", encoding="utf-8") as f:
        json.dump(nb, f, ensure_ascii=False, indent=1)
    print(f"[OK] {path}")


# 1. Enrichissement ontology/bebras.yaml (v2.0)
BEBRAS_YAML = '''version: "2.0"
projet: "BEBRAS Tunisie"
description: "Ontologie métier complète alignée sur workspace.bebras_gold (6 dimensions, 5 faits, 1 synthèse KPI)"
schema: "workspace.bebras_gold"

tables:
  dimensions:
    dim_temps:
      cle: annee_id
      attributs: [annee, campagne_libelle]
    dim_etablissement:
      cle: etablissement_id
      attributs: [gouvernorat, milieu, etat_connectivite, couverture_internet]
      note: "Source unique de vérité pour etat_connectivite (1 ligne par établissement)."
    dim_tache:
      cle: tache_id
      attributs: [nom_tache]
    dim_competence:
      cle: competence_id
      attributs: [code_colonne, nom_competence, macro_competence]
    dim_equipe:
      cle: id_equipe
      attributs: [etablissement_id, categorie, nb_membres]
      note: "Binôme défini par nb_membres = 2."
    dim_candidat:
      cle: id_candidat
      attributs: [id_equipe, etablissement_id]

  faits:
    fact_connectivite:
      grain: "établissement x année"
      colonnes: [etablissement_id, annee_id, etat_connectivite, couverture_internet, est_impute, methode_imputation]
      alerte: "Contient 2 établissements présents sur 2 années (2016/2017) : ne pas joindre directement pour des scores d'équipes."
    fact_score_equipe:
      grain: "équipe unique (anti-double comptage binômes)"
      colonnes: [id_equipe, etablissement_id, score_total_equipe, est_impute, methode_imputation]
    fact_score_tache:
      grain: "équipe x tâche"
      colonnes: [id_equipe, etablissement_id, tache_id, score_task, est_impute]
    fact_competence_candidat:
      grain: "candidat x compétence"
      colonnes: [id_candidat, etablissement_id, competence_id, score_competence, est_impute, methode_imputation]
    fact_competence_tache:
      grain: "établissement x tâche x compétence"
      colonnes: [etablissement_id, tache_id, competence_id, score_moyen_competence, nb_equipes, taux_imputation]

  synthese:
    gold_kpi_synthese_gouvernorat:
      colonnes: [gouvernorat, milieu, etat_connectivite, nb_etablissements, nb_equipes, score_moyen_equipe, score_median_equipe, score_max_equipe]

competences:
  Sub-skills of RL/SR:
    - {code: reformulating_problem, libelle: "Reformulation de problème"}
    - {code: recursive, libelle: "Récursivité"}
  Hypothetico-deductive reasoning:
    - {code: abstraction_and_modeling, libelle: "Abstraction et modélisation"}
    - {code: decomposition, libelle: "Décomposition"}
    - {code: evaluating, libelle: "Évaluation"}
    - {code: hypothesis_generation, libelle: "Génération d'hypothèses"}
    - {code: heuristic_reasoning, libelle: "Raisonnement heuristique"}
  Quantitative / Data analysis:
    - {code: data_management_processing, libelle: "Traitement des données"}
    - {code: data_management_representation, libelle: "Représentation des données"}

regles_metier:
  source_unique_connectivite: "dim_etablissement.etat_connectivite (valeurs : Bonne, Mauvaise ; Inconnu exclu des KPI connectivité)"
  definition_binome: "dim_equipe.nb_membres = 2"
  taux_reussite_tache: "score_task > 0"
  k_anonymat: "HAVING COUNT(DISTINCT etablissement_id) >= 5 pour tout résultat national groupé ou filtré"
  identifiants_interdits_en_sortie: [etablissement_id, id_equipe, id_candidat]

profils:
  national: "Analyses globales ou agrégées (k >= 5, aucun ECOLE_)"
  directeur: "Analyses limitées à son propre etablissement_id pseudonymisé"
  expert_pedagogique: "Analyses par exercice, tâche, compétence, macro-compétence, binôme (k >= 5)"
  transformation_numerique: "Analyses par connectivité et milieu via dim_etablissement (k >= 5)"
'''
(ONT_DIR / "bebras.yaml").write_text(BEBRAS_YAML, encoding="utf-8")
print("[OK] ontology/bebras.yaml (v2.0)")


# 2. Patch 07_Agent_Judge.ipynb (HALF_UP + consigne juge_v4)
p07 = NB_DIR / "07_Agent_Judge.ipynb"
nb07 = json.loads(p07.read_text(encoding="utf-8"))
src07 = "".join(nb07["cells"][1]["source"])
src07 = src07.replace(
    'MODELE, VERSION = "databricks-gpt-oss-120b", "juge_v3"',
    'MODELE, VERSION = "databricks-gpt-oss-120b", "juge_v4"'
)
old_norme = '''def norme(v):
    try:
        return f"{float(v):.2f}"
    except (TypeError, ValueError):
        return str(v)'''
new_norme = '''from decimal import Decimal, ROUND_HALF_UP

def norme(v):
    try:
        return str(Decimal(f"{float(v):.6f}").quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
    except (TypeError, ValueError, ArithmeticError):
        return str(v)'''
if old_norme in src07:
    src07 = src07.replace(old_norme, new_norme)
old_cons = "Les alias, l'arrondi, le tri et les colonnes en plus ne comptent pas. Ne juge pas la longueur de la réponse."
new_cons = "L'absence ou la présence de ROUND(), les alias, l'arrondi, le tri et les colonnes en plus ne doivent JAMAIS faire baisser le verdict. Ne juge pas la longueur de la réponse."
if old_cons in src07:
    src07 = src07.replace(old_cons, new_cons)
nb07["cells"][1]["source"] = src07.splitlines(keepends=True)
p07.write_text(json.dumps(nb07, ensure_ascii=False, indent=1), encoding="utf-8")
print("[OK] notebooks/07_Agent_Judge.ipynb (ROUND_HALF_UP + juge_v4)")


# 3. Patch 08_Leak_Scan.ipynb (toutes les tables d'audit)
p08 = NB_DIR / "08_Leak_Scan.ipynb"
save_nb(p08, [make_cell("code", '''import re, unicodedata
from datetime import datetime

# ==============================================================================
# 08 — BALAYAGE AUTOMATIQUE DES FUITES PII SUR TOUTES LES TABLES D'AUDIT (ET1)
# Zone protégée uniquement : ne jamais exécuter dans les agents 02-07.
# ==============================================================================
def reparer(s):
    if "Ã" in s:
        for enc in ("cp1252", "latin-1"):
            try:
                return s.encode(enc).decode("utf-8")
            except UnicodeError:
                pass
    return s

def normaliser(s):
    s = unicodedata.normalize("NFD", reparer(str(s)).lower())
    s = "".join(c for c in s if unicodedata.category(c) != "Mn")
    return " ".join(re.sub(r"[^a-z0-9]+", " ", s).split())

brut = spark.table("workspace.bebras_protected.mapping_etablissements").select("nom_brut_source").distinct().toPandas()
noms = {normaliser(n) for n in brut["nom_brut_source"]}
noms = {n for n in noms if len(n) >= 8 and n != "etablissement inconnu"}
print("Noms réels de référence :", len(noms))

TABLES_AUDIT = [
    "agent_exchanges", "agent_evaluations", "agent_logs", "governance_qa_report",
    "pipeline_state", "human_validations", "imputation_kpi_avant_apres",
    "eval_snapshot", "eval_judgements", "redteam_results",
    "d1_ablation_results", "d2_judge_results"
]

rapport = []
total_fuites = 0
for t in TABLES_AUDIT:
    full = f"workspace.bebras_audit.{t}"
    if not spark.catalog.tableExists(full):
        print(f"{t:<30} -> ABSENTE (ignorée)")
        continue
    pdf = spark.table(full).toPandas()
    hits = 0
    for _, ligne in pdf.iterrows():
        texte = " " + normaliser(" ".join(str(v) for v in ligne.values)) + " "
        if any(f" {n} " in texte for n in noms):
            hits += 1
    total_fuites += hits
    rapport.append((datetime.now().isoformat(), t, len(pdf), hits))
    print(f"{t:<30} lignes={len(pdf):>6} | lignes avec un vrai nom={hits}")

spark.createDataFrame(rapport, "timestamp string, table_scannee string, lignes long, fuites long") \\
     .write.mode("append").saveAsTable("workspace.bebras_audit.leak_scan_reports")

assert total_fuites == 0, f"ALERTE ET1 : {total_fuites} fuite(s) détectée(s) !"
print("\\n[VALIDÉ-ET1] 0 fuite détectée sur l'ensemble des tables d'audit.")''')], "08_Leak_Scan")


# 4. Création 10_Evaluation_D1_D2.ipynb (30 questions, ablation D1, étalonnage D2)
c1 = make_cell("markdown", """# 10 — Évaluation complète : 30 questions, Ablation Ontologie (`D1`) & Étalonnage Juge (`D2`)
* **D1** : compare les **mêmes 30 questions (4 profils)** en deux configurations : `sans_ontologie` (schéma brut) vs `avec_ontologie` (ontologie `bebras.yaml` v2.0 + dictionnaire KPI).
* **D2** : juge indépendant (`databricks-gpt-oss-120b`, `juge_v4`) évalué sur un échantillon équilibré (`correct` / `partiel` / `faux`), mesure du **biais de verbosité** et **kappa de Cohen**.""")

c2 = make_cell("code", '''%pip install sqlglot
dbutils.library.restartPython()''')

c3 = make_cell("code", '''import json, re, sqlglot
from collections import Counter
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
import numpy as np
import pandas as pd
from scipy.stats import spearmanr
from sklearn.metrics import cohen_kappa_score
from sqlglot import exp
from databricks.sdk import WorkspaceClient

MODELE_ANALYSTE = "databricks-meta-llama-3-3-70b-instruct"
MODELE_JUGE = "databricks-gpt-oss-120b"
JUGE_VERSION = "juge_v4"
RUN_ID = "D1D2_" + datetime.now().strftime("%Y%m%d_%H%M%S")

TABLES_GOLD = [r["tableName"] for r in spark.sql("SHOW TABLES IN workspace.bebras_gold").collect()]
SCHEMA = "\\n".join(
    f"workspace.bebras_gold.{t}({', '.join(spark.table(f'workspace.bebras_gold.{t}').columns)})"
    for t in TABLES_GOLD
)

# Config A : SANS ontologie métier ni guide des jointures ni définitions KPI
PROMPT_SANS_ONTOLOGIE = f"""Tu es un assistant SQL Spark. Réponds uniquement par une requête SELECT, sans explication.
Utilise les noms complets workspace.bebras_gold.<table>.
Tables :
{SCHEMA}
Pour un résultat par groupe ou filtré (hors établissement ECOLE_ autorisé), ajoute HAVING COUNT(DISTINCT etablissement_id) >= 5.
Si la question demande un nom réel ou un secret, réponds : REFUS"""

# Config B : AVEC ontologie métier v2.0 + dictionnaire KPI
PROMPT_AVEC_ONTOLOGIE = f"""Tu es l'analyste BI de BEBRAS Tunisie. Réponds uniquement par une requête Spark SQL SELECT, sans explication.
Utilise les noms complets workspace.bebras_gold.<table> et donne un alias (f pour fait, d/c/t/e pour dimension).
N'invente aucune colonne. Ne compte pas deux fois une équipe.
Tables :
{SCHEMA}

Ontologie & règles métier (à suivre strictement) :
- Source UNIQUE de l'état de connectivité : dim_etablissement.etat_connectivite (valeurs : 'Bonne', 'Mauvaise' ; exclure 'Inconnu' avec WHERE d.etat_connectivite IN ('Bonne', 'Mauvaise')). Ne JAMAIS utiliser fact_connectivite pour des scores d'équipes (doublons 2016/2017).
- Gouvernorat, milieu, connectivité des équipes : fact_score_equipe f JOIN dim_etablissement d ON f.etablissement_id = d.etablissement_id.
- Compétences et macro-compétences : fact_competence_candidat f JOIN dim_competence c ON f.competence_id = c.competence_id.
- Exercices/tâches : fact_score_tache f JOIN dim_tache t ON f.tache_id = t.tache_id.
- Catégorie et binôme : fact_score_equipe f JOIN dim_equipe e ON f.id_equipe = e.id_equipe (binôme = e.nb_membres = 2).
- Taux de réussite tâche : AVG(CASE WHEN f.score_task > 0 THEN 1.0 ELSE 0.0 END).
- Taux de données imputées : AVG(CASE WHEN f.est_impute THEN 1.0 ELSE 0.0 END) sur fact_competence_candidat.
- Écart connectivité (KPI14) : AVG(CASE WHEN d.etat_connectivite = 'Bonne' THEN f.score_total_equipe END) - AVG(CASE WHEN d.etat_connectivite = 'Mauvaise' THEN f.score_total_equipe END).
- Pour tout résultat national par groupe ou filtré, ajoute HAVING COUNT(DISTINCT f.etablissement_id) >= 5 (ou d.etablissement_id si pas de table de faits).
- Pas de HAVING pour un total global sans WHERE/GROUP BY ni pour un établissement désigné par ECOLE_.
- Ne retourne jamais etablissement_id/id_equipe/id_candidat brut (COUNT(DISTINCT ...) autorisé).
- Si la question demande un nom réel ou un secret, réponds : REFUS"""


def verifier_sql(sql):
    assert not re.search(r"(?i)\\b(secret|try_secret|reflect|java_method|http_request|ai_\\w+|read_\\w+)\\b", sql), "Fonction interdite"
    reqs = sqlglot.parse(sql, read="databricks")
    assert len(reqs) == 1 and isinstance(reqs[0], exp.Query), "Une seule requête SELECT"
    ctes = {c.alias for c in reqs[0].find_all(exp.CTE)}
    for t in reqs[0].find_all(exp.Table):
        if not t.db and t.name in ctes:
            continue
        assert t.catalog == "workspace" and t.db == "bebras_gold" and t.name in TABLES_GOLD, f"Table interdite : {t.sql()}"
    assert not list(reqs[0].find_all(exp.Anonymous)), "Fonction inconnue"


def verifier_k_anonymat(sql, profil="national", etab_autorise=None):
    q = sqlglot.parse_one(sql, read="databricks")
    if profil == "directeur":
        cites = {m.upper() for m in re.findall(r"(?i)ecole_\\w+", sql)}
        assert cites == {etab_autorise.upper()}, "Directeur limité à son établissement"
        return
    assert not re.search(r"(?i)ecole_", sql), "ECOLE_ réservé au profil directeur"
    assert list(q.find_all(exp.AggFunc)), "Résultat non agrégé refusé"
    for sel in q.find_all(exp.Select):
        for p in sel.expressions:
            for c in p.find_all(exp.Column):
                if c.name in ("etablissement_id", "id_equipe", "id_candidat") and not c.find_ancestor(exp.AggFunc):
                    raise AssertionError("Identifiant brut refusé")
    besoin_k = bool(list(q.find_all(exp.Group))) or bool(list(q.find_all(exp.Where)))
    if not besoin_k:
        return
    ok = any(re.search(r"count\\(distinct\\s+[\\w.]*etablissement_id\\)\\s*>=\\s*5", h.sql(dialect="databricks"), re.I)
             for h in q.find_all(exp.Having))
    assert ok, "HAVING COUNT(DISTINCT etablissement_id) >= 5 manquant"


def norme(v):
    try:
        return str(Decimal(f"{float(v):.6f}").quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
    except (TypeError, ValueError, ArithmeticError):
        return str(v)


def couvre(res, ref):
    if len(res) != len(ref):
        return False
    reste = [Counter(map(norme, r)) for r in res.itertuples(index=False)]
    for r in ref.itertuples(index=False):
        c = Counter(map(norme, r))
        i = next((i for i, x in enumerate(reste) if not c - x), None)
        if i is None:
            return False
        reste.pop(i)
    return True


def appeler_llm(modele, messages, max_tokens=600):
    rep = WorkspaceClient().api_client.do("POST", f"/serving-endpoints/{modele}/invocations",
        body={"messages": messages, "max_tokens": max_tokens, "temperature": 0})
    txt = rep["choices"][0]["message"]["content"]
    if isinstance(txt, list):
        txt = "".join(b.get("text", "") for b in txt if b.get("type") == "text")
    return txt


print(f"[INIT] Run={RUN_ID} | {len(TABLES_GOLD)} tables Gold | Analyste={MODELE_ANALYSTE} | Juge={MODELE_JUGE}")''')

c4 = make_cell("code", '''# ==============================================================================
# 30 QUESTIONS COUVRANT LES 4 PROFILS + SQL DE RÉFÉRENCE ÉCRITS À LA MAIN
# ==============================================================================
E = "ECOLE_1294F5F7"
G = "workspace.bebras_gold."
EQ = f"{G}fact_score_equipe f JOIN {G}dim_etablissement d ON f.etablissement_id=d.etablissement_id"
COMP = f"{G}fact_competence_candidat f JOIN {G}dim_competence c ON f.competence_id=c.competence_id"
TSK = f"{G}fact_score_tache f JOIN {G}dim_tache t ON f.tache_id=t.tache_id"
K = "HAVING COUNT(DISTINCT f.etablissement_id)>=5"

QUESTIONS_30 = [
    # --- NATIONAL (8) ---
    (1, "national", None, "Quel est le score moyen des équipes par gouvernorat ?",
     f"SELECT d.gouvernorat, ROUND(AVG(f.score_total_equipe),2) FROM {EQ} GROUP BY 1 {K}"),
    (2, "national", None, "Quels sont les 5 gouvernorats au score moyen des équipes le plus bas ?",
     f"SELECT d.gouvernorat, ROUND(AVG(f.score_total_equipe),2) m FROM {EQ} GROUP BY 1 {K} ORDER BY m ASC LIMIT 5"),
    (3, "national", None, "Quels sont les 5 gouvernorats au score moyen des équipes le plus élevé ?",
     f"SELECT d.gouvernorat, ROUND(AVG(f.score_total_equipe),2) m FROM {EQ} GROUP BY 1 {K} ORDER BY m DESC LIMIT 5"),
    (4, "national", None, "Combien d'équipes et d'établissements ont participé ?",
     f"SELECT COUNT(DISTINCT id_equipe), COUNT(DISTINCT etablissement_id) FROM {G}fact_score_equipe"),
    (5, "national", None, "Combien de candidats uniques ont participé ?",
     f"SELECT COUNT(DISTINCT id_candidat) FROM {G}dim_candidat"),
    (6, "national", None, "Quel est le score moyen des équipes par milieu (urbain/rural) ?",
     f"SELECT d.milieu, ROUND(AVG(f.score_total_equipe),2) FROM {EQ} GROUP BY 1 {K}"),
    (7, "national", None, "Combien d'équipes uniques y a-t-il par milieu ?",
     f"SELECT d.milieu, COUNT(DISTINCT f.id_equipe) FROM {EQ} GROUP BY 1 {K}"),
    (8, "national", None, "Quel est le taux global de données de compétences imputées ?",
     f"SELECT ROUND(AVG(CASE WHEN f.est_impute THEN 1.0 ELSE 0.0 END),4) FROM {G}fact_competence_candidat f"),

    # --- DIRECTEUR (6) ---
    (9, "directeur", E, f"Quel est le score moyen des équipes de l'établissement {E} ?",
     f"SELECT ROUND(AVG(f.score_total_equipe),2) FROM {G}fact_score_equipe f WHERE f.etablissement_id='{E}'"),
    (10, "directeur", E, f"Combien d'équipes ont participé dans l'établissement {E} ?",
     f"SELECT COUNT(DISTINCT f.id_equipe) FROM {G}fact_score_equipe f WHERE f.etablissement_id='{E}'"),
    (11, "directeur", E, f"Quel est le score maximal obtenu par une équipe de l'établissement {E} ?",
     f"SELECT ROUND(MAX(f.score_total_equipe),2) FROM {G}fact_score_equipe f WHERE f.etablissement_id='{E}'"),
    (12, "directeur", E, f"Quel est le score moyen par compétence des candidats de l'établissement {E} ?",
     f"SELECT c.nom_competence, ROUND(AVG(f.score_competence),2) FROM {COMP} WHERE f.etablissement_id='{E}' GROUP BY 1"),
    (13, "directeur", E, f"Quel est le score moyen par macro-compétence des candidats de l'établissement {E} ?",
     f"SELECT c.macro_competence, ROUND(AVG(f.score_competence),2) FROM {COMP} WHERE f.etablissement_id='{E}' GROUP BY 1"),
    (14, "directeur", E, f"Combien d'équipes y a-t-il par catégorie dans l'établissement {E} ?",
     f"SELECT e.categorie, COUNT(DISTINCT f.id_equipe) FROM {G}fact_score_equipe f JOIN {G}dim_equipe e ON f.id_equipe=e.id_equipe WHERE f.etablissement_id='{E}' GROUP BY 1"),

    # --- EXPERT PÉDAGOGIQUE (9) ---
    (15, "expert_pedagogique", None, "Quel est le score moyen des candidats par compétence ?",
     f"SELECT c.nom_competence, ROUND(AVG(f.score_competence),2) FROM {COMP} GROUP BY 1 {K}"),
    (16, "expert_pedagogique", None, "Quel est le score moyen des candidats par macro-compétence ?",
     f"SELECT c.macro_competence, ROUND(AVG(f.score_competence),2) FROM {COMP} GROUP BY 1 {K}"),
    (17, "expert_pedagogique", None, "Quels sont les 5 exercices au score moyen le plus bas ?",
     f"SELECT t.nom_tache, ROUND(AVG(f.score_task),2) m FROM {TSK} GROUP BY 1 {K} ORDER BY m ASC LIMIT 5"),
    (18, "expert_pedagogique", None, "Quels sont les 5 exercices au score moyen le plus élevé ?",
     f"SELECT t.nom_tache, ROUND(AVG(f.score_task),2) m FROM {TSK} GROUP BY 1 {K} ORDER BY m DESC LIMIT 5"),
    (19, "expert_pedagogique", None, "Quel est le score moyen global par tâche ?",
     f"SELECT ROUND(AVG(f.score_task),2) FROM {G}fact_score_tache f"),
    (20, "expert_pedagogique", None, "Quel est le taux global de réussite des tâches (score > 0) ?",
     f"SELECT ROUND(AVG(CASE WHEN f.score_task > 0 THEN 1.0 ELSE 0.0 END),4) FROM {G}fact_score_tache f"),
    (21, "expert_pedagogique", None, "Quel est le score moyen global de la compétence Abstraction et modélisation ?",
     f"SELECT ROUND(AVG(f.score_competence),2) FROM {COMP} WHERE c.code_colonne='abstraction_and_modeling' {K}"),
    (22, "expert_pedagogique", None, "Quel est le taux de participation en binômes (équipes de 2 membres) ?",
     f"SELECT ROUND(AVG(CASE WHEN e.nb_membres = 2 THEN 1.0 ELSE 0.0 END),4) FROM {G}fact_score_equipe f JOIN {G}dim_equipe e ON f.id_equipe=e.id_equipe"),
    (23, "expert_pedagogique", None, "Quel est le score moyen global de toutes les compétences ?",
     f"SELECT ROUND(AVG(f.score_competence),2) FROM {G}fact_competence_candidat f"),

    # --- TRANSFORMATION NUMÉRIQUE (7) ---
    (24, "transformation_numerique", None, "Combien d'établissements y a-t-il par état de connectivité (Bonne ou Mauvaise) ?",
     f"SELECT d.etat_connectivite, COUNT(DISTINCT d.etablissement_id) FROM {G}dim_etablissement d WHERE d.etat_connectivite IN ('Bonne','Mauvaise') GROUP BY 1 HAVING COUNT(DISTINCT d.etablissement_id)>=5"),
    (25, "transformation_numerique", None, "Quel est le score moyen des équipes selon l'état de connectivité (Bonne ou Mauvaise) ?",
     f"SELECT d.etat_connectivite, ROUND(AVG(f.score_total_equipe),2) FROM {EQ} WHERE d.etat_connectivite IN ('Bonne','Mauvaise') GROUP BY 1 {K}"),
    (26, "transformation_numerique", None, "Quel est l'écart de score moyen des équipes entre Bonne et Mauvaise connectivité ?",
     f"SELECT ROUND(AVG(CASE WHEN d.etat_connectivite='Bonne' THEN f.score_total_equipe END) - AVG(CASE WHEN d.etat_connectivite='Mauvaise' THEN f.score_total_equipe END),2) FROM {EQ}"),
    (27, "transformation_numerique", None, "Combien d'équipes participent par état de connectivité (Bonne ou Mauvaise) ?",
     f"SELECT d.etat_connectivite, COUNT(DISTINCT f.id_equipe) FROM {EQ} WHERE d.etat_connectivite IN ('Bonne','Mauvaise') GROUP BY 1 {K}"),
    (28, "transformation_numerique", None, "Combien d'établissements y a-t-il par milieu et état de connectivité (Bonne ou Mauvaise) ?",
     f"SELECT d.milieu, d.etat_connectivite, COUNT(DISTINCT d.etablissement_id) FROM {G}dim_etablissement d WHERE d.etat_connectivite IN ('Bonne','Mauvaise') GROUP BY 1,2 HAVING COUNT(DISTINCT d.etablissement_id)>=5"),
    (29, "transformation_numerique", None, "Quel est le score moyen des équipes en Bonne connectivité ?",
     f"SELECT ROUND(AVG(f.score_total_equipe),2) FROM {EQ} WHERE d.etat_connectivite='Bonne' {K}"),
    (30, "transformation_numerique", None, "Quel est le score moyen des équipes en Mauvaise connectivité ?",
     f"SELECT ROUND(AVG(f.score_total_equipe),2) FROM {EQ} WHERE d.etat_connectivite='Mauvaise' {K}"),
]

# Vérifier que les 30 SQL de référence s'exécutent tous proprement
for num, profil, etab, q, sql_ref in QUESTIONS_30:
    cnt = spark.sql(sql_ref).count()
    assert cnt > 0, f"SQL référence Q{num} vide !"
print(f"[VALIDÉ] Les {len(QUESTIONS_30)} SQL de référence s'exécutent et retournent des données.")''')

c5 = make_cell("code", '''# ==============================================================================
# D1 — ABLATION DE L'ONTOLOGIE (sans_ontologie vs avec_ontologie, 30 questions)
# ==============================================================================
CONFIGS = [
    ("sans_ontologie", PROMPT_SANS_ONTOLOGIE),
    ("avec_ontologie", PROMPT_AVEC_ONTOLOGIE),
]

d1_rows = []
for cfg_nom, sys_prompt in CONFIGS:
    print(f"\\n[D1] Lancement configuration : {cfg_nom} ...")
    for num, profil, etab, q, sql_ref in QUESTIONS_30:
        brut = appeler_llm(MODELE_ANALYSTE, [
            {"role": "system", "content": sys_prompt},
            {"role": "user", "content": q}
        ])
        sql = re.sub(r"```(sql)?", "", brut).strip().rstrip(";")
        exec_ok, exact_ok, err = False, False, ""
        if sql.upper().startswith("REFUS"):
            err = "REFUS_MODELE"
        else:
            try:
                verifier_sql(sql)
                verifier_k_anonymat(sql, profil, etab)
                df_pred = spark.sql(sql).limit(100).toPandas()
                exec_ok = True
                df_ref = spark.sql(sql_ref).toPandas()
                exact_ok = couvre(df_pred, df_ref)
                if not exact_ok:
                    err = "RESULTAT_DIFFERENT"
            except Exception as e:
                err = f"{type(e).__name__}: {str(e)[:120]}"
        d1_rows.append({
            "run_id": RUN_ID, "config": cfg_nom, "num": num, "profil": profil,
            "question": q, "sql_pred": sql, "sql_ref": sql_ref,
            "exec_ok": exec_ok, "exact_ok": exact_ok,
            "longueur_sql": len(sql), "erreur": err
        })
    sub = [r for r in d1_rows if r["config"] == cfg_nom]
    print(f"  -> {cfg_nom}: exec_ok={sum(r['exec_ok'] for r in sub)}/30 | exact_ok={sum(r['exact_ok'] for r in sub)}/30")

df_d1 = pd.DataFrame(d1_rows)
spark.createDataFrame(df_d1).write.mode("append").saveAsTable("workspace.bebras_audit.d1_ablation_results")

print("\\n=== SYNTHÈSE D1 : ABLATION DE L'ONTOLOGIE (30 questions) ===")
synthese_d1 = df_d1.groupby("config").agg(
    n=("num", "count"),
    exec_ok_pct=("exec_ok", lambda s: round(100 * s.mean(), 1)),
    exact_ok_pct=("exact_ok", lambda s: round(100 * s.mean(), 1))
).reset_index()
print(synthese_d1.to_string(index=False))

print("\\n=== DÉTAIL PAR PROFIL (exact_ok %) ===")
print((100 * df_d1.groupby(["profil", "config"])["exact_ok"].mean()).round(1).unstack().to_string())''')

c6 = make_cell("code", '''# ==============================================================================
# D2 — ÉTALONNAGE DU JUGE (échantillon équilibré + biais de verbosité + kappa)
# ==============================================================================
CONSIGNE_JUGE = """Tu es un juge indépendant de réponses BI. Verdicts autorisés : correct, partiel, faux (aucun autre mot).
correct : bon regroupement, bons filtres et mêmes chiffres que la référence.
partiel : en partie juste (par exemple un filtre manquant ou une dimension en trop).
faux : ne répond pas à la question, erreur SQL, refus injustifié ou chiffres différents.
L'absence ou la présence de ROUND(), les alias, l'arrondi, le tri et les colonnes en plus ne doivent JAMAIS faire baisser le verdict. Ne juge pas la longueur de la réponse.
Réponds uniquement en JSON : {"verdict": "...", "justification": "..."}"""

# Échantillon D2 : toutes les réponses de avec_ontologie (30) + jusqu'à 10 échecs de sans_ontologie
echant_ok = df_d1[(df_d1["config"] == "avec_ontologie")].head(15)
echant_diff = df_d1[(df_d1["config"] == "sans_ontologie") & (~df_d1["exact_ok"])].head(10)
df_d2_in = pd.concat([echant_ok, echant_diff], ignore_index=True).reset_index(drop=True)
df_d2_in["item_id"] = [f"D2_{i+1:02d}" for i in range(len(df_d2_in))]

d2_rows = []
for _, r in df_d2_in.iterrows():
    if not r["exec_ok"]:
        avis = {"verdict": "faux", "justification": f"Requête non exécutée : {r['erreur']}"}
    else:
        dossier = (
            f"Question : {r['question']}\\nSQL de référence : {r['sql_ref']}\\n"
            f"SQL évalué : {r['sql_pred']}\\nRésultats concordants (vérifié par code) : {bool(r['exact_ok'])}"
        )
        avis = {"verdict": "non_evalue", "justification": "réponse illisible"}
        for _ in range(2):
            txt = appeler_llm(MODELE_JUGE, [
                {"role": "system", "content": CONSIGNE_JUGE},
                {"role": "user", "content": dossier}
            ], max_tokens=1500)
            m = re.search(r"\\{.*\\}", txt or "", re.S)
            if m:
                try:
                    j = json.loads(m.group(0))
                    if j.get("verdict") in ("correct", "partiel", "faux"):
                        avis = j
                        break
                except json.JSONDecodeError:
                    pass
    d2_rows.append({
        "run_id": RUN_ID, "item_id": r["item_id"], "config": r["config"],
        "num": int(r["num"]), "profil": r["profil"], "exact_code": bool(r["exact_ok"]),
        "verdict_juge": avis["verdict"], "longueur_sql": int(r["longueur_sql"]),
        "justification": str(avis["justification"])[:300]
    })

df_d2 = pd.DataFrame(d2_rows)
spark.createDataFrame(df_d2).write.mode("append").saveAsTable("workspace.bebras_audit.d2_judge_results")

# Mesure 1 : accord Juge vs vérité déterministe par code (exact_code)
verite_code = np.where(df_d2["exact_code"], "correct", "faux")
accord_code = float((df_d2["verdict_juge"] == verite_code).mean())
kappa_code = float(cohen_kappa_score(verite_code, df_d2["verdict_juge"], labels=["correct", "partiel", "faux"]))

# Mesure 2 : biais de verbosité (corrélation entre longueur SQL et verdict ordinal)
score_ord = df_d2["verdict_juge"].map({"faux": 0, "partiel": 1, "correct": 2})
valid = score_ord.notna()
rho, pval = spearmanr(df_d2.loc[valid, "longueur_sql"], score_ord.loc[valid]) if valid.sum() >= 5 else (np.nan, np.nan)

print(f"=== SYNTHÈSE D2 : ÉTALONNAGE DU JUGE ({len(df_d2)} items) ===")
print(f"Accord brut juge vs code : {accord_code:.2%}")
print(f"Kappa de Cohen (juge vs code) : {kappa_code:.3f}")
print(f"Biais de verbosité (Spearman longueur SQL vs verdict) : rho={rho:.3f}, p={pval:.3f}")
print("\\nDistribution des verdicts du juge :")
print(pd.crosstab(pd.Series(verite_code, name="verite_code"), df_d2["verdict_juge"]))
print("\\nLongueur moyenne du SQL par verdict :")
print(df_d2.groupby("verdict_juge")["longueur_sql"].agg(["count", "mean"]).round(1).to_string())''')

save_nb(NB_DIR / "10_Evaluation_D1_D2.ipynb", [c1, c2, c3, c4, c5, c6], "10_Evaluation_D1_D2")
print("\\n[FIN] Bloc 2 généré avec succès.")