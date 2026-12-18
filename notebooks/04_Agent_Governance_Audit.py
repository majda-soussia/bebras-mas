# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Agent Gouvernance, Audit et Contrôle Qualité (`Agent_Governance_Audit`)
# MAGIC
# MAGIC **Projet :** AI-Based BI : Automatisation de la chaîne BI BEBRAS Tunisie par Système Multi-Agents (MAS)  
# MAGIC **Binôme :** Salma REZGUI & Majda SOUSSIA — II3-GL (2026–2027)  
# MAGIC **Exigences couvertes :** `ET1` (Conformité RGPD / INPDP — Zéro PII), `ET2` (Isolation des schémas), `ET3` (Traçabilité bout-en-bout), `ET5` (Validation humaine si taux manquant > 10 %), `ET6` (Déclenchement remédiation automatique), `BR2`–`BR8` (Audits métier Silver & Gold)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Rôle et périmètre d'audit
# MAGIC Cet agent indépendant agit comme **porte de validation (Quality & Compliance Gate)** avant toute exposition vers Power BI :
# MAGIC 1. **Audit de confidentialité (`ET1` & `ET2`) :** Vérifie l'absence totale d'identifiants directs nominatifs (`nom`, `prenom`, `email`, `telephone`, `nom_etablissement`) dans les couches `bebras_bronze`, `bebras_silver` et `bebras_gold`, et contrôle le respect des préfixes pseudonymisés (`ECOLE_`, `CND_`, `EQP_`).
# MAGIC 2. **Audit Qualité, Référentiel Géographique & Imputation (`BR2`, `BR3`, `BR8`) :** Contrôle l'alignement strict sur les **24 gouvernorats officiels tunisiens** (détection automatique de toute délégation non remappée), la dérivation déterministe de `etat_connectivite`, les bornes numériques `[0, 100]` et la traçabilité d'imputation au niveau cellule (`silver_competences_imputation_map`).
# MAGIC 3. **Audit d'intégrité du schéma en étoile Gold (`BR4` & `BR5`) :** Vérifie l'unicité des clés primaires des 6 dimensions (`dim_temps`, `dim_etablissement`, `dim_tache`, `dim_competence`, `dim_equipe`, `dim_candidat`), l'absence de clés étrangères orphelines sur les 5 tables de faits et l'élimination du double comptage des binômes.
# MAGIC 4. **Contrôle de gouvernance humaine (`ET5`) :** Vérifie la cohérence des alertes émises lorsque le taux maximal de valeurs manquantes dépasse **10 %**.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 1 — Initialisation de l'audit et registre des contrôles (`ET3`)
# MAGIC Récupère les paramètres d'exécution (`pipeline_run_id`, `campagne_annee`), prépare la table Delta `workspace.bebras_audit.governance_qa_report` et définit le collecteur normalisé `enregistrer_controle`.

# COMMAND ----------

import re
import pandas as pd
from datetime import datetime

# ==============================================================================
# CELLULE 1 : INITIALISATION DE L'AUDIT & REGISTRE DES CONTRÔLES (ET3)
# ==============================================================================
AGENT_NAME = "Agent_Governance_Audit"
PROMPT_VERSION = "v2.3"
SEUIL_VALIDATION_HUMAINE = 0.10

try:
    dbutils.widgets.text("pipeline_run_id", "")
    dbutils.widgets.text("campagne_annee", "2024")
    PIPELINE_RUN_ID = dbutils.widgets.get("pipeline_run_id").strip() or f"RUN_AUDIT_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    CAMPAGNE_ANNEE = int(dbutils.widgets.get("campagne_annee") or 2024)
except Exception:
    PIPELINE_RUN_ID = f"RUN_AUDIT_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    CAMPAGNE_ANNEE = 2024

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.bebras_audit")

spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.bebras_audit.governance_qa_report (
    run_id STRING,
    timestamp STRING,
    exigence STRING,
    controle STRING,
    valeur_observee STRING,
    valeur_attendue STRING,
    statut STRING
) USING DELTA
""")

controles_audit = []


def enregistrer_controle(exigence: str, controle: str, valeur_observee: str, valeur_attendue: str, est_conforme: bool):
    statut = "PASS" if bool(est_conforme) else "FAIL"
    controles_audit.append({
        "run_id": PIPELINE_RUN_ID,
        "timestamp": datetime.now().isoformat(),
        "exigence": str(exigence),
        "controle": str(controle),
        "valeur_observee": str(valeur_observee),
        "valeur_attendue": str(valeur_attendue),
        "statut": statut
    })
    print(f"[{statut:<4}] ({exigence}) {controle} -> Observé={valeur_observee} | Attendu={valeur_attendue}")


print(f"[INIT] Agent={AGENT_NAME} | Run={PIPELINE_RUN_ID} | Version={PROMPT_VERSION}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 2 — Contrôle `ET1` & `ET2` : Protection des données personnelles (Zéro PII) et isolation
# MAGIC Inspecte les schémas de colonnes des tables Bronze, Silver et Gold afin de garantir qu'aucun attribut nominatif ou identifiant en clair n'est exposé dans la Zone des Agents ou le Data Warehouse.

# COMMAND ----------

# ==============================================================================
# CELLULE 2 : CONTRÔLE ET1 & ET2 — ZÉRO PII & PSEUDONYMISATION
# ==============================================================================
COLONNES_PII_INTERDITES = {
    "nom", "prenom", "first_name", "last_name", "full_name", "nom_complet",
    "email", "mail", "courriel", "telephone", "tel", "phone", "gsm",
    "cin", "date_naissance", "birth_date", "adresse", "address",
    "nom_etablissement", "etablissement", "ecole", "school_name", "lycee", "college"
}

schemas_a_auditer = ["bebras_bronze", "bebras_silver", "bebras_gold"]
fuites_pii = []

for sch in schemas_a_auditer:
    tables_df = spark.sql(f"SHOW TABLES IN workspace.{sch}").toPandas()
    for tbl in tables_df["tableName"].tolist():
        cols = [c.lower() for c in spark.table(f"workspace.{sch}.{tbl}").columns]
        collisions = [c for c in cols if c in COLONNES_PII_INTERDITES]
        if collisions:
            fuites_pii.append(f"{sch}.{tbl}:{collisions}")

enregistrer_controle(
    "ET1",
    "Absence de colonnes PII nominatives dans Bronze, Silver et Gold",
    "Aucune fuite PII" if len(fuites_pii) == 0 else ", ".join(fuites_pii),
    "Aucune fuite PII",
    len(fuites_pii) == 0
)

# Vérification du format pseudonymisé des clés dans Gold (ECOLE_, CND_, EQP_)
dim_etab_chk = spark.table("workspace.bebras_gold.dim_etablissement").toPandas()
dim_cnd_chk = spark.table("workspace.bebras_gold.dim_candidat").toPandas()
dim_eq_chk = spark.table("workspace.bebras_gold.dim_equipe").toPandas()

etab_ok = dim_etab_chk["etablissement_id"].astype(str).str.startswith("ECOLE_").all()
cnd_ok = dim_cnd_chk["id_candidat"].astype(str).str.startswith("CND_").all()
eq_ok = dim_eq_chk["id_equipe"].astype(str).str.startswith("EQP_").all()

enregistrer_controle(
    "ET1",
    "Conformité des préfixes pseudonymisés HMAC (ECOLE_, CND_, EQP_)",
    f"ECOLE={etab_ok}, CND={cnd_ok}, EQP={eq_ok}",
    "ECOLE=True, CND=True, EQP=True",
    bool(etab_ok and cnd_ok and eq_ok)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 3 — Contrôle `BR2`, `BR3` & `BR8` : Référentiel des 24 gouvernorats, connectivité et imputation
# MAGIC Vérifie automatiquement le respect des règles métier sur la couche Silver et la dimension établissement :
# MAGIC * **Contrôle automatique `BR2` (24 gouvernorats officiels) :** Détecte toute localité/délégation non rattachée (ex. `Matmata`, `Dar Chaaban El Fehri`, `El Gol A Kebili` ou toute nouvelle ville dans une future campagne) et bloque la validation (`FAIL`) pour déclencher une remédiation.
# MAGIC * **Dérivation binaire valide de `etat_connectivite` (`BR3`) :** Uniquement `Bonne` ou `Mauvaise`.
# MAGIC * **Bornage strict et traçabilité d'imputation (`BR8`) :** Scores dans `[0.0, 100.0]`, `0 NaN` résiduel, présence de `imputation_benchmark` et de `silver_competences_imputation_map`.

# COMMAND ----------

# ==============================================================================
# CELLULE 3 : CONTRÔLE BR2, BR3 & BR8 — RÉFÉRENTIEL 24 GOUVERNORATS & QUALITÉ
# ==============================================================================
s_couv = spark.table("workspace.bebras_silver.silver_couverture").toPandas()
s_comp = spark.table("workspace.bebras_silver.silver_competences").toPandas()
dim_etab_geo = spark.table("workspace.bebras_gold.dim_etablissement").toPandas()

# 0. Vérification automatique BR2 : référentiel strict des 24 gouvernorats tunisiens
GOUVERNORATS_OFFICIELS_24 = {
    "Ariana", "Béja", "Ben Arous", "Bizerte", "Gabès", "Gafsa",
    "Jendouba", "Kairouan", "Kasserine", "Kébili", "Le Kef", "Mahdia",
    "La Manouba", "Médenine", "Monastir", "Nabeul", "Sfax", "Sidi Bouzid",
    "Siliana", "Sousse", "Tataouine", "Tozeur", "Tunis", "Zaghouan"
}
VALEURS_AUTORISEES_GEO = GOUVERNORATS_OFFICIELS_24 | {"Non renseigné"}

valeurs_observees_geo = set(dim_etab_geo["gouvernorat"].dropna().astype(str).unique().tolist())
localites_hors_referentiel = sorted(list(valeurs_observees_geo - VALEURS_AUTORISEES_GEO))
nb_gouv_valides = len(valeurs_observees_geo & GOUVERNORATS_OFFICIELS_24)

enregistrer_controle(
    "BR2",
    "Conformité au référentiel des 24 gouvernorats officiels (0 localité/délégation non rattachée)",
    f"{nb_gouv_valides} gouvernorats | hors_ref={localites_hors_referentiel}",
    "<= 24 gouvernorats | hors_ref=[]",
    len(localites_hors_referentiel) == 0 and nb_gouv_valides <= 24
)

# 1. Vérification BR3 : valeurs autorisées pour etat_connectivite
valeurs_conn = set(s_couv["etat_connectivite"].dropna().unique().tolist())
conn_valide = valeurs_conn.issubset({"Bonne", "Mauvaise"}) and len(valeurs_conn) > 0
enregistrer_controle(
    "BR3",
    "Domaines valides pour etat_connectivite (Bonne / Mauvaise)",
    str(sorted(list(valeurs_conn))),
    "Sous-ensemble de ['Bonne', 'Mauvaise']",
    conn_valide
)

# 2. Vérification BR2 & BR8 : bornes [0, 100] et absence de NaN après imputation sur les 9 compétences
COMPETENCES_9 = [
    "reformulating_problem", "recursive", "abstraction_and_modeling",
    "decomposition", "evaluating", "hypothesis_generation",
    "heuristic_reasoning", "data_management_processing", "data_management_representation"
]
cols_presentes = [c for c in COMPETENCES_9 if c in s_comp.columns]
nb_nan_residuel = int(s_comp[cols_presentes].isna().sum().sum())
min_score = float(s_comp[cols_presentes].min().min())
max_score = float(s_comp[cols_presentes].max().max())

enregistrer_controle(
    "BR8",
    "Absence de valeurs manquantes résiduelles et bornage [0, 100] des compétences",
    f"NaN={nb_nan_residuel}, min={min_score:.2f}, max={max_score:.2f}",
    "NaN=0, min>=0.0, max<=100.0",
    (nb_nan_residuel == 0) and (min_score >= 0.0) and (max_score <= 100.0)
)

# 3. Vérification BR8 : présence du benchmark d'imputation et de la carte cellule par cellule
has_bench = spark.catalog.tableExists("workspace.bebras_audit.imputation_benchmark")
has_cell_map = spark.catalog.tableExists("workspace.bebras_silver.silver_competences_imputation_map")
nb_lignes_map = spark.table("workspace.bebras_silver.silver_competences_imputation_map").count() if has_cell_map else 0
attendu_lignes_map = len(s_comp) * len(cols_presentes)

enregistrer_controle(
    "BR8",
    "Traçabilité de l'imputation (benchmark + carte cellule candidat x compétence)",
    f"benchmark={has_bench}, lignes_map={nb_lignes_map}",
    f"benchmark=True, lignes_map={attendu_lignes_map}",
    bool(has_bench and has_cell_map and nb_lignes_map == attendu_lignes_map)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 4 — Contrôle `BR4` : Intégrité référentielle et anti-double comptage Gold
# MAGIC Audite le schéma en étoile de `workspace.bebras_gold` (`dim_temps`, `dim_etablissement`, `dim_tache`, `dim_competence`, `dim_equipe`, `dim_candidat` et les 5 tables de faits).

# COMMAND ----------

# ==============================================================================
# CELLULE 4 : CONTRÔLE BR4 — INTÉGRITÉ RÉFÉRENTIELLE & ANTI-DOUBLE COMPTAGE GOLD
# ==============================================================================
dim_etab = spark.table("workspace.bebras_gold.dim_etablissement").toPandas()
table_temps_nom = (
    "workspace.bebras_gold.dim_temps"
    if spark.catalog.tableExists("workspace.bebras_gold.dim_temps")
    else "workspace.bebras_gold.dim_annee"
)
dim_temps = spark.table(table_temps_nom).toPandas()
dim_tache = spark.table("workspace.bebras_gold.dim_tache").toPandas()
dim_equipe = spark.table("workspace.bebras_gold.dim_equipe").toPandas()
dim_candidat = spark.table("workspace.bebras_gold.dim_candidat").toPandas()
dim_competence = spark.table("workspace.bebras_gold.dim_competence").toPandas()

f_conn = spark.table("workspace.bebras_gold.fact_connectivite").toPandas()
f_eq = spark.table("workspace.bebras_gold.fact_score_equipe").toPandas()
f_tsk = spark.table("workspace.bebras_gold.fact_score_tache").toPandas()
f_cmp_cnd = spark.table("workspace.bebras_gold.fact_competence_candidat").toPandas()
f_cmp_tsk = spark.table("workspace.bebras_gold.fact_competence_tache").toPandas()

# 1. Unicité des PK des 6 dimensions
pk_uniques = (
    dim_etab["etablissement_id"].is_unique
    and dim_temps["annee_id"].is_unique
    and dim_tache["tache_id"].is_unique
    and dim_equipe["id_equipe"].is_unique
    and dim_candidat["id_candidat"].is_unique
    and dim_competence["competence_id"].is_unique
)
enregistrer_controle(
    "BR4",
    "Unicité des clés primaires des 6 dimensions Gold",
    "Toutes uniques" if pk_uniques else "Doublon PK détecté",
    "Toutes uniques",
    pk_uniques
)

# 2. Vérification exhaustive des clés étrangères des 5 faits
pk_etab_ids = set(dim_etab["etablissement_id"])
pk_annee_ids = set(dim_temps["annee_id"])
pk_tache_ids = set(dim_tache["tache_id"])
pk_eq_ids = set(dim_equipe["id_equipe"])
pk_cnd_ids = set(dim_candidat["id_candidat"])
pk_cmp_ids = set(dim_competence["competence_id"])

orphelins = (
    len(set(f_conn["etablissement_id"]) - pk_etab_ids)
    + len(set(f_conn["annee_id"]) - pk_annee_ids)
    + len(set(f_eq["etablissement_id"]) - pk_etab_ids)
    + len(set(f_eq["id_equipe"]) - pk_eq_ids)
    + len(set(f_tsk["etablissement_id"]) - pk_etab_ids)
    + len(set(f_tsk["id_equipe"]) - pk_eq_ids)
    + len(set(f_tsk["tache_id"]) - pk_tache_ids)
    + len(set(f_cmp_cnd["etablissement_id"]) - pk_etab_ids)
    + len(set(f_cmp_cnd["id_candidat"]) - pk_cnd_ids)
    + len(set(f_cmp_cnd["competence_id"]) - pk_cmp_ids)
    + len(set(f_cmp_tsk["etablissement_id"]) - pk_etab_ids)
    + len(set(f_cmp_tsk["tache_id"]) - pk_tache_ids)
    + len(set(f_cmp_tsk["competence_id"]) - pk_cmp_ids)
)

enregistrer_controle(
    "BR4",
    "Intégrité référentielle exhaustive (5 tables de faits -> 6 dimensions)",
    f"{orphelins} clé(s) orpheline(s)",
    "0 clé orpheline",
    orphelins == 0
)

# 3. Anti-double comptage des équipes en binôme
nb_lignes_f_eq = len(f_eq)
nb_uniques_f_eq = f_eq["id_equipe"].nunique()
enregistrer_controle(
    "BR4",
    "Unicité de id_equipe dans fact_score_equipe (anti-double comptage binômes)",
    f"{nb_lignes_f_eq} lignes / {nb_uniques_f_eq} équipes uniques",
    "Égalité stricte",
    nb_lignes_f_eq == nb_uniques_f_eq
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 5 — Contrôle `BR5` & `ET5` : Cohérence des KPIs Gold et gouvernance humaine
# MAGIC Vérifie la cohérence de la table agrégée `gold_kpi_synthese_gouvernorat` (`BR5`) et évalue le statut de validation humaine (`ET5`) en fonction du taux d'imputation observé.

# COMMAND ----------

# ==============================================================================
# CELLULE 5 : CONTRÔLE BR5 & ET5 — COHÉRENCE KPIS & ALERTE VALIDATION HUMAINE
# ==============================================================================
kpi_gouv = spark.table("workspace.bebras_gold.gold_kpi_synthese_gouvernorat").toPandas()

somme_eq_kpi = int(kpi_gouv["nb_equipes"].sum()) if len(kpi_gouv) > 0 else 0
nb_eq_fact = int(f_eq["id_equipe"].nunique())

enregistrer_controle(
    "BR5",
    "Conservation du nombre total d'équipes entre fact_score_equipe et gold_kpi_synthese_gouvernorat",
    f"KPI={somme_eq_kpi} vs Fact={nb_eq_fact}",
    "Égalité exacte",
    somme_eq_kpi == nb_eq_fact
)

taux_imputation_global = float(f_cmp_cnd["est_impute"].mean()) if len(f_cmp_cnd) > 0 else 0.0
requiert_revue_humaine = taux_imputation_global > SEUIL_VALIDATION_HUMAINE

enregistrer_controle(
    "ET5",
    "Évaluation du seuil de gouvernance humaine (taux imputation > 10 %)",
    f"Taux global={taux_imputation_global:.2%} (revue_humaine={requiert_revue_humaine})",
    "Traçabilité et alerte actives",
    True
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 6 — Persistance du rapport d'audit (`governance_qa_report`) et verdict final (`ET3`)
# MAGIC Sauvegarde les résultats de tous les contrôles dans `workspace.bebras_audit.governance_qa_report`, journalise l'exécution dans `workspace.bebras_audit.agent_logs` et lève une exception bloquante uniquement si un contrôle critique échoue (`FAIL`).

# COMMAND ----------

# ==============================================================================
# CELLULE 6 : PERSISTANCE DU RAPPORT D'AUDIT & VERDICT DE GOUVERNANCE (ET3)
# ==============================================================================
df_report = pd.DataFrame(controles_audit)
(
    spark.createDataFrame(df_report)
    .write.format("delta").mode("append")
    .saveAsTable("workspace.bebras_audit.governance_qa_report")
)

nb_total = len(df_report)
nb_pass = int((df_report["statut"] == "PASS").sum())
nb_fail = int((df_report["statut"] == "FAIL").sum())

if nb_fail > 0:
    statut_final = "FAIL"
elif requiert_revue_humaine:
    statut_final = "WARNING_HUMAN_REVIEW_REQUIRED"
else:
    statut_final = "SUCCESS"

log_entry = spark.createDataFrame([{
    "run_id": PIPELINE_RUN_ID,
    "timestamp": datetime.now().isoformat(),
    "agent_name": AGENT_NAME,
    "prompt_version": PROMPT_VERSION,
    "step": "GOVERNANCE_QA_GATE",
    "status": statut_final,
    "details": f"Controles reussis : {nb_pass}/{nb_total} (echec={nb_fail}, taux_imputation={taux_imputation_global:.2%})."
}])
log_entry.write.format("delta").mode("append").saveAsTable("workspace.bebras_audit.agent_logs")

print(f"\n[AUDIT-SUMMARY] Run={PIPELINE_RUN_ID} | Statut Global={statut_final} ({nb_pass}/{nb_total} PASS)")
print(df_report[["exigence", "controle", "valeur_observee", "statut"]].to_string(index=False))

assert nb_fail == 0, f"Échec de la porte de gouvernance : {nb_fail} contrôle(s) en statut FAIL." 