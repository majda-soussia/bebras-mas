# Databricks notebook source
# MAGIC %md
# MAGIC # 05 — Agent Orchestrateur Multi-Agents (`Agent_Orchestrator`)
# MAGIC
# MAGIC **Projet :** AI-Based BI : Automatisation de la chaîne BI BEBRAS Tunisie par Système Multi-Agents (MAS)  
# MAGIC **Binôme :** Salma REZGUI & Majda SOUSSIA — II3-GL (2026–2027)  
# MAGIC **Exigences couvertes :** `ET2` (Isolation stricte Zone Ingestion vs Zone Agents), `ET3` (Traçabilité complète du pipeline), `ET5` (Gouvernance et validation humaine > 10 %), `ET6` (Boucle Générateur-Critique avec remédiation automatique)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Architecture d'orchestration séquentielle et contrôlée
# MAGIC 1. **Étape 1 — Ingestion & Pseudonymisation (`01_Agent_Ingestion_Privacy`) :** Charge les sources Excel brutes, applique le hachage HMAC-SHA256 salé (`ECOLE_`, `CND_`, `EQP_`) et alimente `workspace.bebras_bronze`.
# MAGIC 2. **Étape 2 — Qualité & Imputation (`02_Agent_Quality_Imputation`) :** Harmonise les 24 gouvernorats, dérive `etat_connectivite`, exécute le benchmark d'imputation (`BR8`) et écrit dans `workspace.bebras_silver`.
# MAGIC 3. **Étape 3 — Boucle Générateur-Critique (`ET6`) :**
# MAGIC    * **Générateur (`03_Agent_Gold_Modeler`) :** Construit le schéma en étoile (`6` dimensions, `5` faits sans double comptage, `1` synthèse KPI) dans `workspace.bebras_gold`.
# MAGIC    * **Critique (`04_Agent_Governance_Audit`) :** Audite la conformité `ET1`, `BR2`–`BR8` et `ET5` et consigne le verdict dans `workspace.bebras_audit.governance_qa_report`.
# MAGIC    * **Remédiation automatique :** En cas de verdict `FAIL`, relance automatiquement la chaîne `Silver -> Gold -> Audit` jusqu'à `MAX_RETRIES_AUDIT` fois.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 1 — Initialisation de l'orchestrateur et routage des agents (`ET2` & `ET3`)
# MAGIC Initialise l'identifiant unique d'exécution (`PIPELINE_RUN_ID`), configure les paramètres de campagne et associe chaque rôle d'agent à son notebook cible dans le Workspace.

# COMMAND ----------

import time
import pandas as pd
from datetime import datetime

# ==============================================================================
# CELLULE 1 : INITIALISATION DE L'ORCHESTRATEUR & ROUTAGE DES AGENTS (ET2 & ET3)
# ==============================================================================
AGENT_NAME = "Agent_Orchestrator"
PROMPT_VERSION = "v2.3"

try:
    dbutils.widgets.text("campagne_annee", "2024")
    dbutils.widgets.text("max_retries_audit", "1")
    CAMPAGNE_ANNEE = int(dbutils.widgets.get("campagne_annee") or 2024)
    MAX_RETRIES_AUDIT = int(dbutils.widgets.get("max_retries_audit") or 1)
except Exception:
    CAMPAGNE_ANNEE = 2024
    MAX_RETRIES_AUDIT = 1

PIPELINE_RUN_ID = f"RUN_MAS_{datetime.now().strftime('%Y%m%d_%H%M%S')}"

NOTEBOOKS_AGENTS = {
    "ingestion": "./01_Agent_Ingestion_Privacy",
    "silver": "./02_Agent_Quality_Imputation",
    "gold": "./03_Agent_Gold_Modeler",
    "auditor": "./04_Agent_Governance_Audit"
}

# Cloisonnement des contextes d'exécution (ET2 : Zone Ingestion vs Zone des Agents)
params_ingestion_zone = {
    "pipeline_run_id": PIPELINE_RUN_ID,
    "campagne_annee": str(CAMPAGNE_ANNEE)
}

params_agents_zone = {
    "pipeline_run_id": PIPELINE_RUN_ID,
    "campagne_annee": str(CAMPAGNE_ANNEE)
}

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.bebras_audit")
spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.bebras_audit.agent_logs (
    run_id STRING,
    timestamp STRING,
    agent_name STRING,
    prompt_version STRING,
    step STRING,
    status STRING,
    details STRING
) USING DELTA
""")

print(f"[INIT] Orchestrateur={AGENT_NAME} | Run={PIPELINE_RUN_ID} | Campagne={CAMPAGNE_ANNEE} | MaxRetries={MAX_RETRIES_AUDIT}")
for role, path in NOTEBOOKS_AGENTS.items():
    print(f"  - Rôle {role:<10} -> {path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 2 — Primitives de journalisation et d'exécution des notebooks agents (`ET3`)
# MAGIC Définit `journaliser_orchestrateur` et `executer_agent` afin de tracer la durée d'exécution, le statut et les exceptions éventuelles de chaque agent dans `workspace.bebras_audit.agent_logs`.

# COMMAND ----------

# ==============================================================================
# CELLULE 2 : PRIMITIVES D'EXÉCUTION & JOURNALISATION CENTRALISÉE (ET3)
# ==============================================================================
historique_executions = []


def journaliser_orchestrateur(step: str, status: str, details: str):
    entry = spark.createDataFrame([{
        "run_id": PIPELINE_RUN_ID,
        "timestamp": datetime.now().isoformat(),
        "agent_name": AGENT_NAME,
        "prompt_version": PROMPT_VERSION,
        "step": str(step),
        "status": str(status),
        "details": str(details)
    }])
    entry.write.format("delta").mode("append").saveAsTable("workspace.bebras_audit.agent_logs")


def executer_agent(agent_label: str, notebook_path: str, params: dict, timeout_sec: int = 900) -> str:
    print(f"\n[DISPATCH] Lancement de {agent_label} ({notebook_path}) ...")
    t0 = time.time()
    try:
        resultat = dbutils.notebook.run(notebook_path, timeout_seconds=timeout_sec, arguments=params)
        duree = round(time.time() - t0, 2)
        historique_executions.append({
            "agent": agent_label,
            "notebook": notebook_path,
            "duree_sec": duree,
            "statut": "SUCCESS"
        })
        print(f"[OK] {agent_label} terminé en {duree:.2f}s.")
        return str(resultat)
    except Exception as exc:
        duree = round(time.time() - t0, 2)
        historique_executions.append({
            "agent": agent_label,
            "notebook": notebook_path,
            "duree_sec": duree,
            "statut": "FAILED"
        })
        msg_err = f"{agent_label} -> FAILED ({duree:.2f}s) : {exc}"
        print(f"[ERREUR] {msg_err}")
        journaliser_orchestrateur(f"DISPATCH_{agent_label.upper()}", "FAILED", msg_err)
        raise


journaliser_orchestrateur("PIPELINE_START", "STARTED", f"Demarrage orchestration campagne {CAMPAGNE_ANNEE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 3 — Exécution séquentielle Ingestion (`Bronze`) et Qualité/Imputation (`Silver`)
# MAGIC Exécute `01_Agent_Ingestion_Privacy` en zone protégée puis `02_Agent_Quality_Imputation` en zone analytique, et vérifie si une alerte de validation humaine (`ET5`, taux manquant > 10 %) a été émise.

# COMMAND ----------

# ==============================================================================
# CELLULE 3 : PHASE 1 (INGESTION BRONZE) & PHASE 2 (QUALITÉ / IMPUTATION SILVER)
# ==============================================================================
executer_agent("Agent_Ingestion_Privacy", NOTEBOOKS_AGENTS["ingestion"], params_ingestion_zone)
executer_agent("Agent_Quality_Imputation", NOTEBOOKS_AGENTS["silver"], params_agents_zone)

# Vérification des alertes ET5 émises par Silver
logs_silver = (
    spark.table("workspace.bebras_audit.agent_logs")
    .filter(f"run_id = '{PIPELINE_RUN_ID}' AND agent_name = 'Agent_Quality_Imputation'")
    .toPandas()
)
alerte_et5_silver = bool((logs_silver["status"] == "WARNING_HUMAN_REVIEW_REQUIRED").any()) if len(logs_silver) > 0 else False
if alerte_et5_silver:
    print("[ALERTE-ET5] Taux de valeurs manquantes > 10 % détecté en Silver : validation humaine requise avant diffusion externe.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 4 — Modélisation Gold et Boucle Générateur-Critique (`ET5` & `ET6`)
# MAGIC Orchestre le couple **Générateur (`03_Agent_Gold_Modeler`)** et **Critique (`04_Agent_Governance_Audit`)** en évaluant les résultats enregistrés dans `workspace.bebras_audit.governance_qa_report`. En cas d'échec d'un contrôle d'audit, déclenche une boucle de remédiation `Silver -> Gold -> Audit`.

# COMMAND ----------

# ==============================================================================
# CELLULE 4 : MODÉLISATION GOLD & BOUCLE GÉNÉRATEUR-CRITIQUE (ET5 & ET6)
# ==============================================================================
def evaluer_verdict_audit(run_id: str) -> tuple:
    if not spark.catalog.tableExists("workspace.bebras_audit.governance_qa_report"):
        return "FAIL", ["Table workspace.bebras_audit.governance_qa_report introuvable"]

    df_rep = (
        spark.table("workspace.bebras_audit.governance_qa_report")
        .filter(f"run_id = '{run_id}'")
        .toPandas()
    )
    if len(df_rep) == 0:
        return "FAIL", ["Aucun contrôle d'audit enregistré pour ce run_id"]

    # Garder le dernier résultat par (exigence, controle) en cas de nouvelle tentative
    df_rep = df_rep.sort_values("timestamp").drop_duplicates(["exigence", "controle"], keep="last")
    echecs = df_rep[df_rep["statut"] != "PASS"]
    if len(echecs) == 0:
        return "PASS", []

    motifs = [
        f"{r['exigence']}:{r['controle']} (observé={r['valeur_observee']} | attendu={r['valeur_attendue']})"
        for _, r in echecs.iterrows()
    ]
    return "FAIL", motifs


nb_tentatives = 0
verdict_audit = "PENDING"
echecs_audit = []

while nb_tentatives <= MAX_RETRIES_AUDIT:
    nb_tentatives += 1
    print(f"\n[CYCLE-ET6] Exécution Gold + Audit (Tentative {nb_tentatives}/{MAX_RETRIES_AUDIT + 1})")

    if nb_tentatives > 1:
        journaliser_orchestrateur(
            "REMEDIATION_ET6",
            "RETRY",
            f"Relance Silver->Gold suite a echec audit : {'; '.join(echecs_audit)}"
        )
        executer_agent("Agent_Quality_Imputation_Retry", NOTEBOOKS_AGENTS["silver"], params_agents_zone)

    executer_agent("Agent_Gold_Modeler", NOTEBOOKS_AGENTS["gold"], params_agents_zone)
    executer_agent("Agent_Governance_Audit", NOTEBOOKS_AGENTS["auditor"], params_agents_zone)

    verdict_audit, echecs_audit = evaluer_verdict_audit(PIPELINE_RUN_ID)
    print(f"[VERDICT-ET6] Tentative {nb_tentatives} -> Verdict Audit = {verdict_audit}")

    if verdict_audit == "PASS":
        break

if verdict_audit != "PASS":
    statut_final_pipeline = "FAILED_AUDIT_GATE"
    print(f"[ALERTE-ET6] Échec persistant après {nb_tentatives} tentative(s) : {echecs_audit}")
elif alerte_et5_silver:
    statut_final_pipeline = "SUCCESS_WITH_HUMAN_REVIEW_WARNING"
    print("[VALIDÉ-ET5] Audit PASS — Couche Gold certifiée avec alerte de revue humaine (imputation > 10 %).")
else:
    statut_final_pipeline = "SUCCESS_READY_FOR_BI"
    print("[VALIDÉ] Tous les contrôles d'audit sont PASS : couche Gold certifiée pour Power BI.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 5 — Rapport exécutif de synthèse et certification Power BI (`ET3`)
# MAGIC Consolide la trace complète d'exécution (`agent_logs`), le bilan des contrôles de gouvernance (`governance_qa_report`) et le volume des tables disponibles dans `workspace.bebras_gold`.

# COMMAND ----------

# ==============================================================================
# CELLULE 5 : RAPPORT EXÉCUTIF DE SYNTHÈSE & CERTIFICATION POWER BI (ET3)
# ==============================================================================
journaliser_orchestrateur(
    "PIPELINE_END",
    statut_final_pipeline,
    f"Fin orchestration (tentatives_audit={nb_tentatives}, verdict_audit={verdict_audit}, alerte_et5={alerte_et5_silver})"
)

print("=" * 80)
print(f"RAPPORT EXÉCUTIF PIPELINE MULTI-AGENTS BEBRAS TUNISIE | RUN = {PIPELINE_RUN_ID}")
print(f"STATUT FINAL : {statut_final_pipeline}")
print("=" * 80)

df_exec = pd.DataFrame(historique_executions)
print("\n1. CHRONOLOGIE D'EXÉCUTION DES AGENTS :")
print(df_exec.to_string(index=False))

df_qa_final = (
    spark.table("workspace.bebras_audit.governance_qa_report")
    .filter(f"run_id = '{PIPELINE_RUN_ID}'")
    .toPandas()
    .sort_values("timestamp")
    .drop_duplicates(["exigence", "controle"], keep="last")
)
print(f"\n2. CONTRÔLES DE GOUVERNANCE & CONFORMITÉ ({len(df_qa_final)} contrôles) :")
print(df_qa_final[["exigence", "controle", "valeur_observee", "statut"]].to_string(index=False))

tables_gold_list = spark.sql("SHOW TABLES IN workspace.bebras_gold").toPandas()["tableName"].tolist()
gold_stats = []
for tbl in sorted(tables_gold_list):
    cnt = spark.table(f"workspace.bebras_gold.{tbl}").count()
    gold_stats.append({"table_gold": f"workspace.bebras_gold.{tbl}", "nb_lignes": cnt})

print("\n3. INVENTAIRE DES TABLES CERTIFIÉES EN COUCHE GOLD (POWER BI) :")
print(pd.DataFrame(gold_stats).to_string(index=False))

assert verdict_audit == "PASS", f"Pipeline arrêté : verdict audit = {verdict_audit} ({echecs_audit})" 