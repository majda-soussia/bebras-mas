# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Agent Modélisateur Gold & KPIs (`Agent_Gold_Modeler`)
# MAGIC
# MAGIC **Projet :** AI-Based BI : Automatisation de la chaîne BI BEBRAS Tunisie par Système Multi-Agents (MAS)  
# MAGIC **Binôme :** Salma REZGUI & Majda SOUSSIA — II3-GL (2026–2027)  
# MAGIC **Exigences couvertes :** `BR4` (Modélisation en étoile sans double comptage des binômes), `BR5` (Calcul des KPIs analytiques BEBRAS), `BR8` (Propagation de la traçabilité d'imputation au niveau cellule), `ET2` (Isolation stricte Couche Silver -> Gold), `ET3` (Traçabilité)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Architecture du Data Warehouse (`workspace.bebras_gold`)
# MAGIC * **6 Tables de Dimensions :** `dim_temps`, `dim_etablissement`, `dim_tache`, `dim_competence`, `dim_equipe`, `dim_candidat`.
# MAGIC * **5 Tables de Faits :**
# MAGIC   1. `fact_connectivite` (grain : établissement × année)
# MAGIC   2. `fact_score_equipe` (grain : équipe unique — élimination garantie du double comptage des binômes)
# MAGIC   3. `fact_score_tache` (grain : équipe × tâche)
# MAGIC   4. `fact_competence_candidat` (grain : candidat × compétence avec drapeau `est_impute` au niveau cellule)
# MAGIC   5. `fact_competence_tache` (grain : établissement × tâche × compétence)
# MAGIC * **Table Analytique Agrégée (`BR5`) :** `gold_kpi_synthese_gouvernorat` pour le pilotage Power BI.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 1 — Initialisation Gold, chargement depuis Silver et harmonisation des clés (`ET2`)
# MAGIC Charge les tables nettoyées de `workspace.bebras_silver` et normalise les colonnes analytiques clés (`score_total_equipe`, `task`, `score_task`, `id_equipe`, `id_candidat`, `etablissement_id`) quelle que soit la variante de nommage issue des fichiers sources.

# COMMAND ----------

import numpy as np
import pandas as pd
from datetime import datetime
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType, BooleanType

# ==============================================================================
# CELLULE 1 : INITIALISATION GOLD & HARMONISATION DES COLONNES SILVER (ET2)
# ==============================================================================
AGENT_NAME = "Agent_Gold_Modeler"
PROMPT_VERSION = "v2.3"

try:
    dbutils.widgets.text("pipeline_run_id", "")
    dbutils.widgets.text("campagne_annee", "2024")
    PIPELINE_RUN_ID = dbutils.widgets.get("pipeline_run_id").strip() or f"RUN_GOLD_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    CAMPAGNE_ANNEE = int(dbutils.widgets.get("campagne_annee") or 2024)
except Exception:
    PIPELINE_RUN_ID = f"RUN_GOLD_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    CAMPAGNE_ANNEE = 2024

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.bebras_gold")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.bebras_audit")

# Lecture stricte depuis workspace.bebras_silver
df_couv = spark.table("workspace.bebras_silver.silver_couverture").toPandas()
df_eq = spark.table("workspace.bebras_silver.silver_equipes").toPandas()
df_comp = spark.table("workspace.bebras_silver.silver_competences").toPandas()

HAS_CELL_IMPUTATION_MAP = spark.catalog.tableExists("workspace.bebras_silver.silver_competences_imputation_map")
if HAS_CELL_IMPUTATION_MAP:
    df_imp_map = spark.table("workspace.bebras_silver.silver_competences_imputation_map").toPandas()
else:
    df_imp_map = pd.DataFrame()


def resoudre_colonne(df: pd.DataFrame, candidats_exacts: list, mots_cles: list = None, exclure_suffixes: tuple = ("_id",)):
    for c in candidats_exacts:
        if c in df.columns:
            return c
    if mots_cles:
        for col in df.columns:
            if any(col.endswith(suf) for suf in exclure_suffixes):
                continue
            if all(mc in col for mc in mots_cles):
                return col
    return None


# --- Sécurisation des colonnes clés sur df_couv ---
if "etablissement_id" not in df_couv.columns:
    df_couv["etablissement_id"] = "ECOLE_INCONNUE"
if "gouvernorat_clean" not in df_couv.columns:
    df_couv["gouvernorat_clean"] = "Non renseigné"
if "qualification_clean" not in df_couv.columns:
    df_couv["qualification_clean"] = "Inconnu"
if "etat_connectivite" not in df_couv.columns:
    df_couv["etat_connectivite"] = "Mauvaise"
if "est_impute" not in df_couv.columns:
    df_couv["est_impute"] = False
if "methode_imputation" not in df_couv.columns:
    df_couv["methode_imputation"] = "DERIVATION_METIER_BR3"

# --- Sécurisation des colonnes clés sur df_eq ---
if "etablissement_id" not in df_eq.columns:
    df_eq["etablissement_id"] = "ECOLE_INCONNUE"
if "id_equipe" not in df_eq.columns:
    df_eq["id_equipe"] = [f"EQP_AUTO_{i:06d}" for i in range(len(df_eq))]
else:
    df_eq["id_equipe"] = df_eq["id_equipe"].fillna("EQP_INCONNUE")
if "est_impute" not in df_eq.columns:
    df_eq["est_impute"] = False
if "methode_imputation" not in df_eq.columns:
    df_eq["methode_imputation"] = "AUCUNE_DONNEE_REELLE"

# Résolution de la colonne tâche ('task')
col_task = resoudre_colonne(df_eq, ["task", "tache", "nom_tache", "task_name", "epreuve", "defi", "exercice"], ["task"])
if col_task is not None and col_task != "task":
    df_eq["task"] = df_eq[col_task].fillna("Tache_Inconnue").astype(str)
elif "task" not in df_eq.columns:
    df_eq["task"] = "Tache_Globale"
else:
    df_eq["task"] = df_eq["task"].fillna("Tache_Inconnue").astype(str)

# Résolution de la colonne score par tâche ('score_task')
col_score_task = resoudre_colonne(
    df_eq,
    ["score_task", "score_tache", "task_score", "points_tache", "score", "points", "note"],
    ["score", "task"]
)
if col_score_task is not None and col_score_task != "score_task":
    df_eq["score_task"] = pd.to_numeric(df_eq[col_score_task], errors="coerce")
elif "score_task" in df_eq.columns:
    df_eq["score_task"] = pd.to_numeric(df_eq["score_task"], errors="coerce")
else:
    df_eq["score_task"] = np.nan

# Résolution ou dérivation sans double comptage de 'score_total_equipe'
col_score_tot = resoudre_colonne(
    df_eq,
    ["score_total_equipe", "score_total", "total_score", "score_equipe", "score_final", "total_points", "points_totaux"],
    ["score", "total"]
)
if col_score_tot is not None:
    df_eq["score_total_equipe"] = pd.to_numeric(df_eq[col_score_tot], errors="coerce")
    src_score_tot = f"colonne '{col_score_tot}'"
elif df_eq["score_task"].notna().any():
    # Dérivation déterministe par somme des tâches distinctes par équipe (sans double comptage binômes)
    totaux_par_eq = (
        df_eq.drop_duplicates(["id_equipe", "task"])
        .groupby("id_equipe", as_index=False)["score_task"]
        .sum(min_count=1)
        .rename(columns={"score_task": "score_total_equipe"})
    )
    df_eq = df_eq.merge(totaux_par_eq, on="id_equipe", how="left")
    src_score_tot = "somme dédupliquée de score_task par id_equipe"
else:
    df_eq["score_total_equipe"] = 0.0
    src_score_tot = "repli 0.0 (aucune colonne score détectée)"

# --- Sécurisation des colonnes clés sur df_comp ---
if "id_candidat" not in df_comp.columns:
    df_comp["id_candidat"] = [f"CND_AUTO_{i:06d}" for i in range(len(df_comp))]
else:
    df_comp["id_candidat"] = df_comp["id_candidat"].fillna("CND_INCONNU")
if "est_impute" not in df_comp.columns:
    df_comp["est_impute"] = False
if "methode_imputation" not in df_comp.columns:
    df_comp["methode_imputation"] = "AUCUNE_DONNEE_REELLE"

print(f"[INIT] Agent={AGENT_NAME} | Run={PIPELINE_RUN_ID} | Version={PROMPT_VERSION}")
print(f"[LOAD] silver_couverture={len(df_couv)} | silver_equipes={len(df_eq)} | silver_competences={len(df_comp)} | cell_map={HAS_CELL_IMPUTATION_MAP}")
print(f"[RESOLVE] score_total_equipe résolu via : {src_score_tot}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 2 — Construction des 6 tables de dimensions (`BR4`)
# MAGIC Construit les référentiels analytiques normalisés : `dim_temps`, `dim_etablissement`, `dim_tache`, `dim_competence`, `dim_equipe`, `dim_candidat`.

# COMMAND ----------

# ==============================================================================
# CELLULE 2 : CONSTRUCTION DES 6 TABLES DE DIMENSIONS (SCHÉMA EN ÉTOILE - BR4)
# ==============================================================================
COMPETENCES_MAP = [
    ("reformulating_problem", "Reformulation de problème", "Sub-skills of RL/SR"),
    ("recursive", "Récursivité", "Sub-skills of RL/SR"),
    ("abstraction_and_modeling", "Abstraction et modélisation", "Hypothetico-deductive reasoning"),
    ("decomposition", "Décomposition", "Hypothetico-deductive reasoning"),
    ("evaluating", "Évaluation", "Hypothetico-deductive reasoning"),
    ("hypothesis_generation", "Génération d'hypothèses", "Hypothetico-deductive reasoning"),
    ("heuristic_reasoning", "Raisonnement heuristique", "Hypothetico-deductive reasoning"),
    ("data_management_processing", "Traitement des données", "Quantitative / Data analysis"),
    ("data_management_representation", "Représentation des données", "Quantitative / Data analysis")
]

# 1. dim_temps
annees_detectees = set()
if "year" in df_couv.columns:
    annees_detectees.update(pd.to_numeric(df_couv["year"], errors="coerce").dropna().astype(int).tolist())
if "year" in df_eq.columns:
    annees_detectees.update(pd.to_numeric(df_eq["year"], errors="coerce").dropna().astype(int).tolist())
annees_detectees.add(int(CAMPAGNE_ANNEE))

dim_temps = pd.DataFrame([
    {
        "annee_id": int(an),
        "annee": int(an),
        "campagne_libelle": f"Campagne BEBRAS Tunisie {int(an)}"
    }
    for an in sorted(annees_detectees)
])

# 2. dim_etablissement (consolidation Silver couverture + équipes)
etab_couv = df_couv[["etablissement_id", "gouvernorat_clean", "qualification_clean", "etat_connectivite"]].copy()
etab_couv["couverture_internet"] = df_couv["couverture_d_internet"].fillna("Inconnue") if "couverture_d_internet" in df_couv.columns else "Inconnue"
etab_couv = etab_couv.drop_duplicates("etablissement_id")

etab_eq = df_eq[["etablissement_id"]].copy()
etab_eq["gouvernorat_clean"] = df_eq["gouvernorat_clean"] if "gouvernorat_clean" in df_eq.columns else "Non renseigné"
etab_eq["qualification_clean"] = "Inconnu"
etab_eq["etat_connectivite"] = "Inconnu"
etab_eq["couverture_internet"] = "Inconnue"
etab_eq = etab_eq.drop_duplicates("etablissement_id")

dim_etablissement = pd.concat([etab_couv, etab_eq], ignore_index=True).drop_duplicates("etablissement_id", keep="first")
dim_etablissement["etablissement_id"] = dim_etablissement["etablissement_id"].fillna("ECOLE_INCONNUE")
if "ECOLE_INCONNUE" not in dim_etablissement["etablissement_id"].values:
    dim_etablissement = pd.concat([
        dim_etablissement,
        pd.DataFrame([{
            "etablissement_id": "ECOLE_INCONNUE",
            "gouvernorat_clean": "Non renseigné",
            "qualification_clean": "Inconnu",
            "etat_connectivite": "Inconnu",
            "couverture_internet": "Inconnue"
        }])
    ], ignore_index=True)

dim_etablissement = dim_etablissement.rename(columns={
    "gouvernorat_clean": "gouvernorat",
    "qualification_clean": "milieu"
})

# 3. dim_tache
taches_uniques = sorted(df_eq["task"].dropna().unique().tolist())
dim_tache = pd.DataFrame([
    {
        "tache_id": f"TSK_{i + 1:03d}",
        "nom_tache": str(t)
    }
    for i, t in enumerate(taches_uniques)
])
map_tache_to_id = dict(zip(dim_tache["nom_tache"], dim_tache["tache_id"]))

# 4. dim_competence
dim_competence = pd.DataFrame([
    {
        "competence_id": f"CMP_{i + 1:02d}",
        "code_colonne": code_c,
        "nom_competence": lib_fr,
        "macro_competence": macro
    }
    for i, (code_c, lib_fr, macro) in enumerate(COMPETENCES_MAP)
])

# 5. dim_equipe
col_cat_eq = resoudre_colonne(df_eq, ["categorie", "category", "niveau", "grade", "classe"])
dim_equipe = df_eq[["id_equipe", "etablissement_id"]].drop_duplicates("id_equipe").copy()
dim_equipe["etablissement_id"] = dim_equipe["etablissement_id"].fillna("ECOLE_INCONNUE")
if col_cat_eq is not None:
    map_cat = df_eq.dropna(subset=[col_cat_eq]).drop_duplicates("id_equipe").set_index("id_equipe")[col_cat_eq]
    dim_equipe["categorie"] = dim_equipe["id_equipe"].map(map_cat).fillna("Non renseignée").astype(str)
else:
    dim_equipe["categorie"] = "Non renseignée"

if "id_candidat" in df_eq.columns:
    nb_membres = df_eq.groupby("id_equipe")["id_candidat"].nunique().rename("nb_membres")
    dim_equipe = dim_equipe.merge(nb_membres, on="id_equipe", how="left")
    dim_equipe["nb_membres"] = dim_equipe["nb_membres"].fillna(1).astype(int)
else:
    dim_equipe["nb_membres"] = 1

# 6. dim_candidat (consolidation df_eq + df_comp)
cand_records = []
if "id_candidat" in df_eq.columns:
    c_eq = df_eq[["id_candidat", "id_equipe", "etablissement_id"]].dropna(subset=["id_candidat"]).drop_duplicates("id_candidat").copy()
    cand_records.append(c_eq)

c_comp = df_comp[["id_candidat"]].dropna(subset=["id_candidat"]).drop_duplicates("id_candidat").copy()
c_comp["id_equipe"] = df_comp["id_equipe"] if "id_equipe" in df_comp.columns else "EQP_INCONNUE"
c_comp["etablissement_id"] = df_comp["etablissement_id"] if "etablissement_id" in df_comp.columns else "ECOLE_INCONNUE"
cand_records.append(c_comp)

dim_candidat = pd.concat(cand_records, ignore_index=True).drop_duplicates("id_candidat", keep="first")
dim_candidat["id_equipe"] = dim_candidat["id_equipe"].fillna("EQP_INCONNUE")
dim_candidat["etablissement_id"] = dim_candidat["etablissement_id"].fillna("ECOLE_INCONNUE")

print("[DIM] Tables de dimensions construites :")
print(f"  - dim_temps         : {len(dim_temps)} lignes")
print(f"  - dim_etablissement : {len(dim_etablissement)} lignes")
print(f"  - dim_tache         : {len(dim_tache)} lignes")
print(f"  - dim_competence    : {len(dim_competence)} lignes")
print(f"  - dim_equipe        : {len(dim_equipe)} lignes")
print(f"  - dim_candidat      : {len(dim_candidat)} lignes")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 3 — Construction des 5 tables de faits sans double comptage (`BR4` & `BR8`)
# MAGIC Garantit un grain analytique strict sur chaque table de faits :
# MAGIC * **`fact_score_equipe` :** Une seule ligne par `id_equipe` (élimination du double comptage des binômes).
# MAGIC * **`fact_competence_candidat` :** Propagation fine de `est_impute_cellule` depuis `silver_competences_imputation_map` (`BR8`).
# MAGIC * **`fact_competence_tache` :** Croise les scores par tâche et les profils de compétences cognitives par établissement.

# COMMAND ----------

# ==============================================================================
# CELLULE 3 : CONSTRUCTION DES 5 TABLES DE FAITS (SANS DOUBLE COMPTAGE - BR4)
# ==============================================================================

# --- FAIT 1 : fact_connectivite (grain : établissement x année) ---
fact_connectivite = df_couv[["etablissement_id", "etat_connectivite", "est_impute", "methode_imputation"]].copy()
fact_connectivite["etablissement_id"] = fact_connectivite["etablissement_id"].fillna("ECOLE_INCONNUE")
fact_connectivite["annee_id"] = (
    pd.to_numeric(df_couv["year"], errors="coerce").fillna(int(CAMPAGNE_ANNEE)).astype(int)
    if "year" in df_couv.columns else int(CAMPAGNE_ANNEE)
)
fact_connectivite["couverture_internet"] = (
    df_couv["couverture_d_internet"].fillna("Inconnue")
    if "couverture_d_internet" in df_couv.columns else "Inconnue"
)
fact_connectivite = fact_connectivite.drop_duplicates(["etablissement_id", "annee_id"])

# --- FAIT 2 : fact_score_equipe (grain : équipe unique -> 0 double comptage binômes) ---
fact_score_equipe = df_eq[["id_equipe", "etablissement_id", "score_total_equipe", "est_impute", "methode_imputation"]].drop_duplicates("id_equipe").copy()
fact_score_equipe["etablissement_id"] = fact_score_equipe["etablissement_id"].fillna("ECOLE_INCONNUE")
fact_score_equipe["score_total_equipe"] = pd.to_numeric(fact_score_equipe["score_total_equipe"], errors="coerce")

# --- FAIT 3 : fact_score_tache (grain : équipe x tâche) ---
fact_score_tache = df_eq[["id_equipe", "etablissement_id", "task", "score_task", "est_impute"]].drop_duplicates(["id_equipe", "task"]).copy()
fact_score_tache["etablissement_id"] = fact_score_tache["etablissement_id"].fillna("ECOLE_INCONNUE")
fact_score_tache["tache_id"] = fact_score_tache["task"].map(map_tache_to_id)
fact_score_tache["score_task"] = pd.to_numeric(fact_score_tache["score_task"], errors="coerce")
fact_score_tache = fact_score_tache.drop(columns=["task"])

# --- FAIT 4 : fact_competence_candidat (grain : candidat x compétence) ---
cols_comp_presentes = [c[0] for c in COMPETENCES_MAP if c[0] in df_comp.columns]
map_code_to_cid = dict(zip(dim_competence["code_colonne"], dim_competence["competence_id"]))

fact_comp_cand = df_comp.melt(
    id_vars=["id_candidat", "est_impute", "methode_imputation"],
    value_vars=cols_comp_presentes,
    var_name="code_colonne",
    value_name="score_competence"
)

# Propagation de la traçabilité fine au niveau cellule si disponible (BR8)
if HAS_CELL_IMPUTATION_MAP and len(df_imp_map) > 0:
    df_imp_clean = (
        df_imp_map[["id_candidat", "code_colonne", "est_impute_cellule", "methode_imputation"]]
        .drop_duplicates(["id_candidat", "code_colonne"])
        .rename(columns={"methode_imputation": "methode_imputation_cellule"})
    )
    fact_comp_cand = fact_comp_cand.merge(
        df_imp_clean,
        on=["id_candidat", "code_colonne"],
        how="left"
    )
    fact_comp_cand["est_impute"] = fact_comp_cand["est_impute_cellule"].fillna(fact_comp_cand["est_impute"]).astype(bool)
    fact_comp_cand["methode_imputation"] = fact_comp_cand["methode_imputation_cellule"].fillna(fact_comp_cand["methode_imputation"])
    fact_comp_cand = fact_comp_cand.drop(columns=["est_impute_cellule", "methode_imputation_cellule"])

fact_comp_cand["competence_id"] = fact_comp_cand["code_colonne"].map(map_code_to_cid)
fact_comp_cand = fact_comp_cand.merge(dim_candidat[["id_candidat", "etablissement_id"]], on="id_candidat", how="left")
fact_comp_cand["etablissement_id"] = fact_comp_cand["etablissement_id"].fillna("ECOLE_INCONNUE")
fact_comp_cand = fact_comp_cand.drop(columns=["code_colonne"])

# --- FAIT 5 : fact_competence_tache (grain : établissement x tâche x compétence) ---
cols_comp_eq = [c[0] for c in COMPETENCES_MAP if c[0] in df_eq.columns]
df_eq_tache_unique = df_eq.drop_duplicates(["id_equipe", "task"]).copy()
df_eq_tache_unique["etablissement_id"] = df_eq_tache_unique["etablissement_id"].fillna("ECOLE_INCONNUE")
df_eq_tache_unique["tache_id"] = df_eq_tache_unique["task"].map(map_tache_to_id)

if cols_comp_eq:
    fact_comp_tache = df_eq_tache_unique.melt(
        id_vars=["id_equipe", "etablissement_id", "tache_id", "est_impute"],
        value_vars=cols_comp_eq,
        var_name="code_colonne",
        value_name="points_competence"
    )
elif "id_candidat" in df_eq_tache_unique.columns and cols_comp_presentes:
    df_eq_comp_join = df_eq_tache_unique[["id_equipe", "id_candidat", "etablissement_id", "tache_id"]].merge(
        df_comp[["id_candidat", "est_impute"] + cols_comp_presentes],
        on="id_candidat",
        how="inner"
    )
    fact_comp_tache = df_eq_comp_join.melt(
        id_vars=["id_equipe", "etablissement_id", "tache_id", "est_impute"],
        value_vars=cols_comp_presentes,
        var_name="code_colonne",
        value_name="points_competence"
    )
else:
    fact_comp_tache = pd.DataFrame(columns=["id_equipe", "etablissement_id", "tache_id", "est_impute", "code_colonne", "points_competence"])

if len(fact_comp_tache) > 0:
    fact_comp_tache["competence_id"] = fact_comp_tache["code_colonne"].map(map_code_to_cid)
    fact_comp_tache["points_competence"] = pd.to_numeric(fact_comp_tache["points_competence"], errors="coerce")
    fact_comp_tache = (
        fact_comp_tache.groupby(["etablissement_id", "tache_id", "competence_id"], as_index=False)
        .agg(
            score_moyen_competence=("points_competence", "mean"),
            nb_equipes=("id_equipe", "nunique"),
            taux_imputation=("est_impute", "mean")
        )
    )
    fact_comp_tache["score_moyen_competence"] = fact_comp_tache["score_moyen_competence"].round(2)
    fact_comp_tache["taux_imputation"] = fact_comp_tache["taux_imputation"].round(4)
else:
    fact_comp_tache = pd.DataFrame(columns=[
        "etablissement_id", "tache_id", "competence_id",
        "score_moyen_competence", "nb_equipes", "taux_imputation"
    ])

print("[FACT] Tables de faits construites :")
print(f"  - fact_connectivite        : {len(fact_connectivite)} lignes")
print(f"  - fact_score_equipe        : {len(fact_score_equipe)} lignes")
print(f"  - fact_score_tache         : {len(fact_score_tache)} lignes")
print(f"  - fact_competence_candidat : {len(fact_comp_cand)} lignes (taux imputé={fact_comp_cand['est_impute'].mean():.2%})")
print(f"  - fact_competence_tache    : {len(fact_comp_tache)} lignes")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 4 — Agrégation des KPIs analytiques par gouvernorat et connectivité (`BR5`)
# MAGIC Construit la vue consolidée `gold_kpi_synthese_gouvernorat` permettant d'analyser directement l'impact de la fracture numérique (`etat_connectivite`, `milieu`) sur les performances régionales BEBRAS.

# COMMAND ----------

# ==============================================================================
# CELLULE 4 : SYNTHÈSE ANALYTIQUE DES KPIS PAR GOUVERNORAT (BR5)
# ==============================================================================
eq_enrichi = fact_score_equipe.merge(
    dim_etablissement[["etablissement_id", "gouvernorat", "milieu", "etat_connectivite"]],
    on="etablissement_id",
    how="left"
)

gold_kpi_synthese_gouvernorat = (
    eq_enrichi.groupby(["gouvernorat", "milieu", "etat_connectivite"], as_index=False)
    .agg(
        nb_etablissements=("etablissement_id", "nunique"),
        nb_equipes=("id_equipe", "nunique"),
        score_moyen_equipe=("score_total_equipe", "mean"),
        score_median_equipe=("score_total_equipe", "median"),
        score_max_equipe=("score_total_equipe", "max")
    )
    .sort_values(["score_moyen_equipe", "nb_equipes"], ascending=[False, False])
    .reset_index(drop=True)
)

for col_arr in ["score_moyen_equipe", "score_median_equipe", "score_max_equipe"]:
    gold_kpi_synthese_gouvernorat[col_arr] = gold_kpi_synthese_gouvernorat[col_arr].round(2)

print(f"[KPI] Synthèse régionale générée : {len(gold_kpi_synthese_gouvernorat)} segments gouvernorat x milieu x connectivité")
print(gold_kpi_synthese_gouvernorat.head(10).to_string(index=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 5 — Persistance en Couche Gold (`workspace.bebras_gold`) et audit (`ET3`)
# MAGIC Écrit l'ensemble des 6 dimensions, 5 tables de faits et la synthèse KPI au format Delta Lake, vérifie leur disponibilité dans Unity Catalog et journalise l'exécution dans `workspace.bebras_audit.agent_logs`.

# COMMAND ----------

# ==============================================================================
# CELLULE 5 : ÉCRITURE EN COUCHE GOLD & JOURNALISATION D'AUDIT (ET3)
# ==============================================================================
SCHEMA_FACT_COMP_TACHE = StructType([
    StructField("etablissement_id", StringType(), True),
    StructField("tache_id", StringType(), True),
    StructField("competence_id", StringType(), True),
    StructField("score_moyen_competence", DoubleType(), True),
    StructField("nb_equipes", LongType(), True),
    StructField("taux_imputation", DoubleType(), True)
])

tables_gold = {
    "dim_temps": (dim_temps, None),
    "dim_etablissement": (dim_etablissement, None),
    "dim_tache": (dim_tache, None),
    "dim_competence": (dim_competence, None),
    "dim_equipe": (dim_equipe, None),
    "dim_candidat": (dim_candidat, None),
    "fact_connectivite": (fact_connectivite, None),
    "fact_score_equipe": (fact_score_equipe, None),
    "fact_score_tache": (fact_score_tache, None),
    "fact_competence_candidat": (fact_comp_cand, None),
    "fact_competence_tache": (fact_comp_tache, SCHEMA_FACT_COMP_TACHE),
    "gold_kpi_synthese_gouvernorat": (gold_kpi_synthese_gouvernorat, None)
}

for nom_table, (df_g, schema_explicit) in tables_gold.items():
    nom_complet = f"workspace.bebras_gold.{nom_table}"
    if len(df_g) == 0 and schema_explicit is not None:
        sdf = spark.createDataFrame([], schema=schema_explicit)
    else:
        sdf = spark.createDataFrame(df_g)
    (
        sdf.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        .saveAsTable(nom_complet)
    )
    assert spark.catalog.tableExists(nom_complet), f"Échec création table Gold {nom_complet}"
    print(f"[WRITE-GOLD] {nom_complet:<48} : {len(df_g):>6} lignes")

log_entry = spark.createDataFrame([{
    "run_id": PIPELINE_RUN_ID,
    "timestamp": datetime.now().isoformat(),
    "agent_name": AGENT_NAME,
    "prompt_version": PROMPT_VERSION,
    "step": "STAR_SCHEMA_MODELING_GOLD",
    "status": "SUCCESS",
    "details": (
        f"Gold genere : 6 dims, 5 faits, 1 synthese KPI. "
        f"equipes_uniques={len(fact_score_equipe)}, candidats_comp={len(dim_candidat)}, "
        f"taux_imputation_cellules={fact_comp_cand['est_impute'].mean():.2%}."
    )
}])
log_entry.write.format("delta").mode("append").saveAsTable("workspace.bebras_audit.agent_logs")

print(f"\n[FIN] {AGENT_NAME} terminé avec succès (Run={PIPELINE_RUN_ID}).")