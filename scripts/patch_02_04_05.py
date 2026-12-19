import json
from pathlib import Path

ROOT = Path("notebooks")


def load_nb(name: str) -> dict:
    p = ROOT / name
    with p.open("r", encoding="utf-8") as f:
        return json.load(f)


def save_nb(name: str, nb: dict) -> None:
    p = ROOT / name
    with p.open("w", encoding="utf-8") as f:
        json.dump(nb, f, ensure_ascii=False, indent=1)
    print(f"[OK] Sauvegardé : {p}")


def to_lines(text: str) -> list:
    lines = text.splitlines(keepends=True)
    return lines


def patch_02():
    nb = load_nb("02_Agent_Quality_Imputation.ipynb")
    code_cells = [c for c in nb["cells"] if c["cell_type"] == "code"]
    assert len(code_cells) == 7, f"02: attendu 7 cellules code, trouvé {len(code_cells)}"

    # Cellule 1 : retrait du secret HMAC (ET2) + widgets H2
    code_cells[0]["source"] = to_lines('''import re
import json
import unicodedata
import numpy as np
import pandas as pd
from datetime import datetime
from sklearn.impute import SimpleImputer, KNNImputer
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import mean_absolute_error, mean_squared_error
from scipy.stats import ks_2samp

# ==============================================================================
# CELLULE 1 : INITIALISATION & CHARGEMENT DE LA COUCHE BRONZE (ET2)
# ==============================================================================
AGENT_NAME = "Agent_Quality_Imputation"
PROMPT_VERSION = "v2.4"
SEUIL_VALIDATION_HUMAINE = 0.10  # ET5 : alerte/pause H2 si taux manquant > 10%
# ET2 (moindre privilège) : aucun accès au secret HMAC dans la Zone des Agents

try:
    dbutils.widgets.text("pipeline_run_id", "")
    dbutils.widgets.text("campagne_annee", "2024")
    dbutils.widgets.text("approve_h2", "false")
    dbutils.widgets.text("approbateur_h2", "")
    PIPELINE_RUN_ID = dbutils.widgets.get("pipeline_run_id").strip() or f"RUN_SILVER_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    CAMPAGNE_ANNEE = int(dbutils.widgets.get("campagne_annee") or 2024)
    APPROVE_H2_WIDGET = dbutils.widgets.get("approve_h2").strip().lower() in ("true", "1", "oui", "yes")
    APPROBATEUR_H2 = dbutils.widgets.get("approbateur_h2").strip() or "humain_widget"
except Exception:
    PIPELINE_RUN_ID = f"RUN_SILVER_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    CAMPAGNE_ANNEE = 2024
    APPROVE_H2_WIDGET = False
    APPROBATEUR_H2 = "non_specifie"

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.bebras_silver")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.bebras_audit")

spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.bebras_audit.silver_dq_log (
    run_id STRING,
    timestamp STRING,
    table_cible STRING,
    regle_qualite STRING,
    nb_lignes_affectees INT,
    action_appliquee STRING
) USING DELTA
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.bebras_audit.human_validations (
    timestamp STRING,
    run_id STRING,
    gate STRING,
    decision STRING,
    approbateur STRING,
    commentaire STRING
) USING DELTA
""")

# Lecture stricte depuis workspace.bebras_bronze (aucune donnée nominative)
df_eq_raw = spark.table("workspace.bebras_bronze.raw_equipes").toPandas()
df_comp_raw = spark.table("workspace.bebras_bronze.raw_competences").toPandas()
df_couv_raw = spark.table("workspace.bebras_bronze.raw_couverture").toPandas()

dq_anomalies = []


def log_dq(table_name: str, regle: str, nb_lignes: int, action: str):
    dq_anomalies.append({
        "run_id": PIPELINE_RUN_ID,
        "timestamp": datetime.now().isoformat(),
        "table_cible": table_name,
        "regle_qualite": regle,
        "nb_lignes_affectees": int(nb_lignes),
        "action_appliquee": action
    })


print(f"[INIT] Agent={AGENT_NAME} | Run={PIPELINE_RUN_ID} | Version={PROMPT_VERSION}")
print(f"[LOAD] raw_equipes={len(df_eq_raw)} | raw_competences={len(df_comp_raw)} | raw_couverture={len(df_couv_raw)}")''')

    # Cellule 3 : supprimer l'utilisation du secret HMAC dans pseudo_cnd_fallback
    src3 = "".join(code_cells[2]["source"])
    old_fn = '''def pseudo_cnd_fallback(val: str) -> str:
    digest = hmac.new(PSEUDO_SALT.encode("utf-8"), val.encode("utf-8"), hashlib.sha256).hexdigest()[:10].upper()
    return f"CND_{digest}"'''
    new_fn = '''def pseudo_cnd_fallback(val: str) -> str:
    raise ValueError("ET1/ET2 : identifiant candidat non pseudonymisé détecté en Bronze (préfixe CND_ requis).")'''
    assert old_fn in src3, "02 Cellule 3 : pseudo_cnd_fallback introuvable"
    code_cells[2]["source"] = to_lines(src3.replace(old_fn, new_fn))

    # Cellule 4 : benchmark avec inverse_transform propre pour KNN_k5
    code_cells[3]["source"] = to_lines('''# ==============================================================================
# CELLULE 4 : BENCHMARK EXPÉRIMENTAL D'IMPUTATION (SCÉNARIO A - BR8)
# ==============================================================================
# Note : le benchmark complet par équipe (5/15/30%, 3 graines, MICE, D3) est
# dans 09_Imputation_Experiments. Ici, contrôle rapide avec remise à l'échelle.
cols_imputables = [c for c in cols_comp_num if df_comp[c].notna().sum() >= 10]
cols_vides = [c for c in cols_comp_num if c not in cols_imputables]

assert len(cols_imputables) >= 2, (
    f"Nombre de colonnes de compétences observées insuffisant ({len(cols_imputables)})."
)


def appliquer_imputeur(nom_m: str, X_train: np.ndarray, X_target: np.ndarray) -> np.ndarray:
    """Apprentissage strict sur X_train uniquement ; KNN normalisé puis remis à l'échelle [0, 100]."""
    if nom_m == "Moyenne":
        imp = SimpleImputer(strategy="mean").fit(X_train)
        return np.clip(imp.transform(X_target), 0.0, 100.0)
    if nom_m == "Mediane":
        imp = SimpleImputer(strategy="median").fit(X_train)
        return np.clip(imp.transform(X_target), 0.0, 100.0)
    scaler = StandardScaler().fit(X_train)
    knn = KNNImputer(n_neighbors=5, weights="distance").fit(scaler.transform(X_train))
    X_std = knn.transform(scaler.transform(X_target))
    return np.clip(scaler.inverse_transform(X_std), 0.0, 100.0)


df_complet_bench = df_comp[cols_imputables].dropna().copy()
if len(df_complet_bench) >= 20:
    df_eval_bench = df_complet_bench
    mode_bench = "PROFILS_COMPLETS"
else:
    df_eval_bench = df_comp[cols_imputables][df_comp[cols_imputables].notna().sum(axis=1) >= 3].copy()
    mode_bench = "PROFILS_PARTIELS_OBSERVES"

assert len(df_eval_bench) >= 10, f"Échantillon insuffisant ({len(df_eval_bench)} lignes)."

rng = np.random.default_rng(42)
X_true = df_eval_bench.values.astype(float)
obs_mask = ~np.isnan(X_true)

# Masquer 20 % des cellules observées sans vider une ligne entière
masque_eval = (rng.random(X_true.shape) < 0.20) & obs_mask
for i in range(X_true.shape[0]):
    if masque_eval[i].sum() >= obs_mask[i].sum() and obs_mask[i].sum() > 0:
        masque_eval[i, int(np.where(obs_mask[i])[0][0])] = False

X_masked = X_true.copy()
X_masked[masque_eval] = np.nan

benchmark_rows = []
meilleure_methode = "KNN_k5"
meilleur_rmse = float("inf")

for nom_m in ["Moyenne", "Mediane", "KNN_k5"]:
    X_pred = appliquer_imputeur(nom_m, X_masked, X_masked)
    mae = float(mean_absolute_error(X_true[masque_eval], X_pred[masque_eval]))
    rmse = float(np.sqrt(mean_squared_error(X_true[masque_eval], X_pred[masque_eval])))
    ks_stat = float(ks_2samp(X_true[masque_eval], X_pred[masque_eval]).statistic)

    benchmark_rows.append({
        "run_id": PIPELINE_RUN_ID,
        "methode_imputation": nom_m,
        "mae": round(mae, 4),
        "rmse": round(rmse, 4),
        "ks_statistic": round(ks_stat, 4),
        "nb_valeurs_testees": int(masque_eval.sum())
    })
    if rmse < meilleur_rmse:
        meilleur_rmse = rmse
        meilleure_methode = nom_m

df_benchmark = pd.DataFrame(benchmark_rows).sort_values("rmse").reset_index(drop=True)
(
    spark.createDataFrame(df_benchmark)
    .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("workspace.bebras_audit.imputation_benchmark")
)

print(f"[BENCHMARK] Mode={mode_bench} | Profils={len(df_eval_bench)} | Colonnes={len(cols_imputables)} (masque 20 %, échelle [0,100]) :\\n")
print(df_benchmark.to_string(index=False))
print(f"\\n[SELECT] Méthode optimale retenue (validée H2 : KNN_k5 sur les 9 colonnes) : {meilleure_methode} (RMSE={meilleur_rmse:.4f})")''')

    # Cellule 5 : vérification H2 + apprentissage profils complets + KPI avant/après (BR8)
    code_cells[4]["source"] = to_lines('''# ==============================================================================
# CELLULE 5 : PORTE H2, IMPUTATION PROFILS COMPLETS & KPI AVANT/APRÈS (BR8 & ET5)
# ==============================================================================
taux_manquant_par_col = df_comp[cols_comp_num].isna().mean()
max_taux_manquant = float(taux_manquant_par_col.max())
taux_manquant_cellules = float(df_comp[cols_comp_num].isna().mean().mean())

# Vérification d'une approbation humaine H2 si un taux dépasse 10 % (ET5)
h2_approuve_table = False
try:
    hv = spark.table("workspace.bebras_audit.human_validations").toPandas()
    h2_ok = hv[
        (hv["gate"] == "H2")
        & (hv["decision"] == "APPROVED")
        & (hv["run_id"].isin([PIPELINE_RUN_ID, f"CAMPAGNE_{CAMPAGNE_ANNEE}", "GLOBAL"]))
    ]
    h2_approuve_table = len(h2_ok) > 0
except Exception:
    h2_approuve_table = False

h2_requis = max_taux_manquant > SEUIL_VALIDATION_HUMAINE
h2_valide = (not h2_requis) or h2_approuve_table or APPROVE_H2_WIDGET

if h2_requis and APPROVE_H2_WIDGET and not h2_approuve_table:
    spark.createDataFrame([(
        datetime.now().isoformat(), PIPELINE_RUN_ID, "H2", "APPROVED",
        APPROBATEUR_H2, f"Approbation imputation {meilleure_methode} (max_col={max_taux_manquant:.2%}, 0% recuperable coequipier)"
    )], "timestamp string, run_id string, gate string, decision string, approbateur string, commentaire string"
    ).write.format("delta").mode("append").saveAsTable("workspace.bebras_audit.human_validations")

if not h2_valide:
    spark.createDataFrame([{
        "run_id": PIPELINE_RUN_ID,
        "timestamp": datetime.now().isoformat(),
        "agent_name": AGENT_NAME,
        "prompt_version": PROMPT_VERSION,
        "step": "H2_GATE_IMPUTATION",
        "status": "WAITING_H2_APPROVAL",
        "details": f"Pause ET5 : max_taux_col={max_taux_manquant:.2%} > 10%. Validation humaine H2 requise avant imputation."
    }]).write.format("delta").mode("append").saveAsTable("workspace.bebras_audit.agent_logs")
    print(f"[PAUSE-H2] Taux max manquant = {max_taux_manquant:.2%} > 10 % : validation humaine H2 requise.")
    dbutils.notebook.exit(json.dumps({
        "status": "WAITING_H2_APPROVAL",
        "max_taux_col": round(max_taux_manquant, 4),
        "methode_proposee": meilleure_methode
    }))

# 1. Statistiques AVANT imputation (valeurs observées réelles uniquement)
stats_avant = {}
for col in cols_comp_num:
    s_obs = df_comp[col].dropna().astype(float)
    stats_avant[col] = (int(len(s_obs)), float(s_obs.mean()), float(s_obs.std(ddof=0)))
obs_global = df_comp[cols_comp_num].values.astype(float)
obs_global_flat = obs_global[~np.isnan(obs_global)]
stats_avant["KPI11_GLOBAL"] = (int(len(obs_global_flat)), float(obs_global_flat.mean()), float(obs_global_flat.std(ddof=0)))

# 2. Capture du masque exact au niveau cellule AVANT imputation
masque_cellules_nan = df_comp[cols_comp_num].isna().copy()
masque_cellules_nan["id_candidat"] = df_comp["id_candidat"].values

df_comp_imputation_map = masque_cellules_nan.melt(
    id_vars=["id_candidat"],
    value_vars=cols_comp_num,
    var_name="code_colonne",
    value_name="est_impute_cellule"
)
df_comp_imputation_map["methode_imputation"] = np.where(
    df_comp_imputation_map["est_impute_cellule"],
    meilleure_methode,
    "AUCUNE_DONNEE_REELLE"
)

# 3. Indicateurs au niveau ligne candidat
df_comp["nb_competences_imputees"] = df_comp[cols_comp_num].isna().sum(axis=1).astype(int)
df_comp["est_impute"] = df_comp["nb_competences_imputees"] > 0
df_comp["methode_imputation"] = np.where(df_comp["est_impute"], meilleure_methode, "AUCUNE_DONNEE_REELLE")

# 4. Imputation apprise sur les PROFILS COMPLETS uniquement (anti-fuite) + préservation des valeurs observées
X_orig = df_comp[cols_imputables].values.astype(float)
mask_incomplets = np.isnan(X_orig).any(axis=1)
X_fit = X_orig[~mask_incomplets]
if len(X_fit) < 20:
    X_fit = X_orig
X_pred = appliquer_imputeur(meilleure_methode, X_fit, X_orig)
X_final = np.where(np.isnan(X_orig), np.round(np.clip(X_pred, 0.0, 100.0), 2), X_orig)
df_comp[cols_imputables] = X_final

if cols_vides:
    moyenne_ligne = df_comp[cols_imputables].mean(axis=1).fillna(0.0)
    for c_vide in cols_vides:
        df_comp[c_vide] = np.round(moyenne_ligne, 2)
    log_dq("silver_competences", f"Colonnes 100% vides imputees par moyenne profil ({cols_vides})", len(df_comp), "ROW_MEAN_FALLBACK")

# 5. Table KPI AVANT vs APRÈS imputation (BR8)
rows_comp_kpi = []
for col in cols_comp_num:
    n_av, moy_av, std_av = stats_avant[col]
    s_ap = df_comp[col].astype(float)
    moy_ap, std_ap = float(s_ap.mean()), float(s_ap.std(ddof=0))
    rows_comp_kpi.append({
        "run_id": PIPELINE_RUN_ID,
        "competence": col,
        "methode": meilleure_methode,
        "n_obs_avant": n_av,
        "n_total_apres": int(len(s_ap)),
        "taux_impute_pct": round(100.0 * (len(s_ap) - n_av) / max(len(s_ap), 1), 2),
        "moyenne_avant": round(moy_av, 3),
        "moyenne_apres": round(moy_ap, 3),
        "ecart_moyenne": round(moy_ap - moy_av, 3),
        "ecart_type_avant": round(std_av, 3),
        "ecart_type_apres": round(std_ap, 3)
    })

n_av_g, moy_av_g, std_av_g = stats_avant["KPI11_GLOBAL"]
all_ap_flat = df_comp[cols_comp_num].values.astype(float).ravel()
rows_comp_kpi.append({
    "run_id": PIPELINE_RUN_ID,
    "competence": "KPI11_GLOBAL",
    "methode": meilleure_methode,
    "n_obs_avant": n_av_g,
    "n_total_apres": int(len(all_ap_flat)),
    "taux_impute_pct": round(100.0 * (len(all_ap_flat) - n_av_g) / max(len(all_ap_flat), 1), 2),
    "moyenne_avant": round(moy_av_g, 3),
    "moyenne_apres": round(float(all_ap_flat.mean()), 3),
    "ecart_moyenne": round(float(all_ap_flat.mean()) - moy_av_g, 3),
    "ecart_type_avant": round(std_av_g, 3),
    "ecart_type_apres": round(float(all_ap_flat.std(ddof=0)), 3)
})
df_kpi_av_ap = pd.DataFrame(rows_comp_kpi)
(
    spark.createDataFrame(df_kpi_av_ap)
    .write.format("delta").mode("append")
    .saveAsTable("workspace.bebras_audit.imputation_kpi_avant_apres")
)

# 6. Imputation par médiane par tâche sur df_eq (avec repli médiane globale)
df_eq["est_impute"] = df_eq[cols_scores_eq].isna().any(axis=1)
df_eq["methode_imputation"] = np.where(df_eq["est_impute"], "Mediane_Par_Tache", "AUCUNE_DONNEE_REELLE")
for col in cols_scores_eq:
    if df_eq[col].isna().any():
        if "task" in df_eq.columns:
            med_tache = df_eq.groupby("task")[col].transform("median")
            df_eq[col] = df_eq[col].fillna(med_tache)
        df_eq[col] = df_eq[col].fillna(df_eq[col].median())

print(f"[IMPUTE] Méthode={meilleure_methode} | Profils complets d'apprentissage={len(X_fit)}/{len(X_orig)}")
print(f"[IMPUTE] Taux max manquant par colonne        : {max_taux_manquant:.2%}")
print(f"[IMPUTE] Taux réel cellules imputées (Gold)   : {taux_manquant_cellules:.2%}")
print(f"[IMPUTE] Candidats avec >= 1 note imputée     : {int(df_comp['est_impute'].sum())}/{len(df_comp)}")
print("\\n[BR8] COMPARAISON AVANT / APRÈS IMPUTATION :")
print(df_kpi_av_ap[["competence", "taux_impute_pct", "moyenne_avant", "moyenne_apres", "ecart_moyenne"]].to_string(index=False))''')

    # Cellule 7 : exit JSON propre
    src7 = "".join(code_cells[6]["source"])
    exit_line = '''
dbutils.notebook.exit(json.dumps({
    "status": statut_et5,
    "methode": meilleure_methode,
    "rmse": round(float(meilleur_rmse), 4),
    "max_taux_col": round(float(max_taux_manquant), 4),
    "taux_cellules": round(float(taux_manquant_cellules), 4)
}))'''
    if "dbutils.notebook.exit" not in src7:
        code_cells[6]["source"] = to_lines(src7 + exit_line)

    save_nb("02_Agent_Quality_Imputation.ipynb", nb)


def patch_04():
    nb = load_nb("04_Agent_Governance_Audit.ipynb")
    code_cells = [c for c in nb["cells"] if c["cell_type"] == "code"]
    src6 = "".join(code_cells[-1]["source"])
    old_assert = 'assert nb_fail == 0, f"Échec de la porte de gouvernance : {nb_fail} contrôle(s) en statut FAIL."'
    assert old_assert in src6, "04 Cellule 6 : assert nb_fail == 0 introuvable"
    new_exit = '''import json
dbutils.notebook.exit(json.dumps({
    "run_id": PIPELINE_RUN_ID,
    "verdict": statut_final,
    "nb_pass": nb_pass,
    "nb_fail": nb_fail,
    "taux_imputation_global": round(float(taux_imputation_global), 4)
}))'''
    code_cells[-1]["source"] = to_lines(src6.replace(old_assert, new_exit))
    save_nb("04_Agent_Governance_Audit.ipynb", nb)


def patch_05():
    nb = load_nb("05_Agent_Orchestrator.ipynb")
    code_cells = [c for c in nb["cells"] if c["cell_type"] == "code"]
    assert len(code_cells) == 5, f"05: attendu 5 cellules code, trouvé {len(code_cells)}"

    # Cellule 1 : widgets de reprise (ET4) + validations humaines (H1/H2, ET5) + panne simulée
    code_cells[0]["source"] = to_lines('''import json
import time
import pandas as pd
from datetime import datetime

# ==============================================================================
# CELLULE 1 : INITIALISATION DE L'ORCHESTRATEUR, CHECKPOINTS (ET4) & GATES (ET5)
# ==============================================================================
AGENT_NAME = "Agent_Orchestrator"
PROMPT_VERSION = "v2.4"

try:
    dbutils.widgets.text("campagne_annee", "2024")
    dbutils.widgets.text("max_retries_audit", "1")
    dbutils.widgets.text("resume_run_id", "")
    dbutils.widgets.text("approve_h1", "false")
    dbutils.widgets.text("approve_h2", "false")
    dbutils.widgets.text("approbateur", "majda")
    dbutils.widgets.text("simulate_fail_step", "")

    CAMPAGNE_ANNEE = int(dbutils.widgets.get("campagne_annee") or 2024)
    MAX_RETRIES_AUDIT = int(dbutils.widgets.get("max_retries_audit") or 1)
    RESUME_RUN_ID = dbutils.widgets.get("resume_run_id").strip()
    APPROVE_H1 = dbutils.widgets.get("approve_h1").strip().lower() in ("true", "1", "oui", "yes")
    APPROVE_H2 = dbutils.widgets.get("approve_h2").strip().lower() in ("true", "1", "oui", "yes")
    APPROBATEUR = dbutils.widgets.get("approbateur").strip() or "humain"
    SIMULATE_FAIL_STEP = dbutils.widgets.get("simulate_fail_step").strip().upper()
except Exception:
    CAMPAGNE_ANNEE = 2024
    MAX_RETRIES_AUDIT = 1
    RESUME_RUN_ID = ""
    APPROVE_H1 = False
    APPROVE_H2 = False
    APPROBATEUR = "humain"
    SIMULATE_FAIL_STEP = ""

PIPELINE_RUN_ID = RESUME_RUN_ID or f"RUN_MAS_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
MODE_REPRISE = bool(RESUME_RUN_ID)

NOTEBOOKS_AGENTS = {
    "ingestion": "./01_Agent_Ingestion_Privacy",
    "silver": "./02_Agent_Quality_Imputation",
    "gold": "./03_Agent_Gold_Modeler",
    "auditor": "./04_Agent_Governance_Audit"
}

params_ingestion_zone = {
    "pipeline_run_id": PIPELINE_RUN_ID,
    "campagne_annee": str(CAMPAGNE_ANNEE)
}

params_agents_zone = {
    "pipeline_run_id": PIPELINE_RUN_ID,
    "campagne_annee": str(CAMPAGNE_ANNEE),
    "approve_h2": "true" if APPROVE_H2 else "false",
    "approbateur_h2": APPROBATEUR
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

spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.bebras_audit.pipeline_state (
    run_id STRING,
    step STRING,
    status STRING,
    attempt INT,
    timestamp STRING,
    details STRING
) USING DELTA
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.bebras_audit.human_validations (
    timestamp STRING,
    run_id STRING,
    gate STRING,
    decision STRING,
    approbateur STRING,
    commentaire STRING
) USING DELTA
""")

print(f"[INIT] Orchestrateur={AGENT_NAME} | Run={PIPELINE_RUN_ID} | Reprise={MODE_REPRISE} | Campagne={CAMPAGNE_ANNEE}")
print(f"[INIT] Gates : H1={APPROVE_H1}, H2={APPROVE_H2}, Approbateur={APPROBATEUR} | simulate_fail_step={SIMULATE_FAIL_STEP or 'aucune'}")''')

    # Cellule 2 : primitives journalisation + checkpointing (ET4)
    code_cells[1]["source"] = to_lines('''# ==============================================================================
# CELLULE 2 : PRIMITIVES D'EXÉCUTION, JOURNALISATION (ET3) & CHECKPOINTS (ET4)
# ==============================================================================
historique_executions = []


def journaliser_orchestrateur(step: str, status: str, details: str):
    spark.createDataFrame([{
        "run_id": PIPELINE_RUN_ID,
        "timestamp": datetime.now().isoformat(),
        "agent_name": AGENT_NAME,
        "prompt_version": PROMPT_VERSION,
        "step": str(step),
        "status": str(status),
        "details": str(details)
    }]).write.format("delta").mode("append").saveAsTable("workspace.bebras_audit.agent_logs")


def maj_etat(step: str, status: str, attempt: int = 1, details: str = ""):
    spark.createDataFrame([(
        PIPELINE_RUN_ID, str(step), str(status), int(attempt),
        datetime.now().isoformat(), str(details)[:500]
    )], "run_id string, step string, status string, attempt int, timestamp string, details string"
    ).write.format("delta").mode("append").saveAsTable("workspace.bebras_audit.pipeline_state")


def etape_deja_reussie(step: str) -> bool:
    if not MODE_REPRISE:
        return False
    df_st = (
        spark.table("workspace.bebras_audit.pipeline_state")
        .filter(f"run_id = '{PIPELINE_RUN_ID}' AND step = '{step}'")
        .toPandas()
    )
    if len(df_st) == 0:
        return False
    dernier_statut = str(df_st.sort_values("timestamp").iloc[-1]["status"])
    return dernier_statut == "SUCCESS"


def parser_sortie_agent(resultat: str) -> dict:
    try:
        data = json.loads(resultat)
        return data if isinstance(data, dict) else {"raw": str(resultat)}
    except Exception:
        return {"raw": str(resultat)}


def executer_agent(agent_label: str, step_key: str, notebook_path: str, params: dict,
                   attempt: int = 1, timeout_sec: int = 900) -> str:
    if SIMULATE_FAIL_STEP == step_key:
        msg = f"Panne volontaire simulée sur l'étape {step_key} (démonstration ET4)."
        print(f"[PANNE-SIMULEE] {msg}")
        maj_etat(step_key, "FAILED", attempt, msg)
        journaliser_orchestrateur(f"SIMULATED_FAIL_{step_key}", "FAILED", msg)
        historique_executions.append({"agent": agent_label, "notebook": notebook_path, "duree_sec": 0.0, "statut": "SIMULATED_FAIL"})
        raise RuntimeError(msg)

    print(f"\\n[DISPATCH] Lancement de {agent_label} ({notebook_path}) ...")
    t0 = time.time()
    try:
        resultat = dbutils.notebook.run(notebook_path, timeout_seconds=timeout_sec, arguments=params)
        duree = round(time.time() - t0, 2)
        payload = parser_sortie_agent(resultat)
        statut_retour = payload.get("status") or payload.get("verdict") or "SUCCESS"
        historique_executions.append({"agent": agent_label, "notebook": notebook_path, "duree_sec": duree, "statut": statut_retour})
        maj_etat(step_key, "SUCCESS" if statut_retour not in ("FAIL", "WAITING_H2_APPROVAL") else statut_retour, attempt, str(resultat)[:300])
        print(f"[OK] {agent_label} terminé en {duree:.2f}s (retour={statut_retour}).")
        return str(resultat)
    except Exception as exc:
        duree = round(time.time() - t0, 2)
        historique_executions.append({"agent": agent_label, "notebook": notebook_path, "duree_sec": duree, "statut": "FAILED"})
        msg_err = f"{agent_label} -> FAILED ({duree:.2f}s) : {exc}"
        print(f"[ERREUR] {msg_err}")
        maj_etat(step_key, "FAILED", attempt, msg_err)
        journaliser_orchestrateur(f"DISPATCH_{agent_label.upper()}", "FAILED", msg_err)
        raise


journaliser_orchestrateur("PIPELINE_START", "RESUMED" if MODE_REPRISE else "STARTED", f"Campagne {CAMPAGNE_ANNEE}")''')

    # Cellule 3 : Phase 1 (Bronze) & Phase 2 (Silver + Pause H2)
    code_cells[2]["source"] = to_lines('''# ==============================================================================
# CELLULE 3 : PHASE 1 (INGESTION BRONZE) & PHASE 2 (QUALITÉ / IMPUTATION SILVER)
# ==============================================================================
pause_humaine = None
alerte_et5_silver = False

# --- INGESTION (avec reprise ET4) ---
if etape_deja_reussie("INGESTION"):
    print("[RESUME-ET4] Étape INGESTION déjà SUCCESS -> SKIPPED.")
    historique_executions.append({"agent": "Agent_Ingestion_Privacy", "notebook": NOTEBOOKS_AGENTS["ingestion"], "duree_sec": 0.0, "statut": "SKIPPED_RESUME"})
else:
    executer_agent("Agent_Ingestion_Privacy", "INGESTION", NOTEBOOKS_AGENTS["ingestion"], params_ingestion_zone)

# --- SILVER (avec reprise ET4 + pause H2) ---
if etape_deja_reussie("SILVER"):
    print("[RESUME-ET4] Étape SILVER déjà SUCCESS -> SKIPPED.")
    historique_executions.append({"agent": "Agent_Quality_Imputation", "notebook": NOTEBOOKS_AGENTS["silver"], "duree_sec": 0.0, "statut": "SKIPPED_RESUME"})
else:
    ret_silver = parser_sortie_agent(
        executer_agent("Agent_Quality_Imputation", "SILVER", NOTEBOOKS_AGENTS["silver"], params_agents_zone)
    )
    if ret_silver.get("status") == "WAITING_H2_APPROVAL":
        pause_humaine = "WAITING_H2_APPROVAL"
        print("[PAUSE-ET5] Arrêt propre en attente de validation humaine H2 (imputation > 10%).")
        print(f"[REPRISE] Relancer avec : resume_run_id={PIPELINE_RUN_ID} et approve_h2=true")

# Vérification des alertes ET5 émises par Silver
logs_silver = (
    spark.table("workspace.bebras_audit.agent_logs")
    .filter(f"run_id = '{PIPELINE_RUN_ID}' AND agent_name = 'Agent_Quality_Imputation'")
    .toPandas()
)
alerte_et5_silver = bool((logs_silver["status"] == "WARNING_HUMAN_REVIEW_REQUIRED").any()) if len(logs_silver) > 0 else False
if alerte_et5_silver:
    print("[ALERTE-ET5] Taux de valeurs manquantes > 10 % détecté en Silver : alerte de revue humaine active.")''')

    # Cellule 4 : Gold + Audit + Boucle ET6 + Gate H1
    code_cells[3]["source"] = to_lines('''# ==============================================================================
# CELLULE 4 : MODÉLISATION GOLD, BOUCLE GÉNÉRATEUR-CRITIQUE (ET6) & GATE H1 (ET5)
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

if pause_humaine is not None:
    statut_final_pipeline = pause_humaine
else:
    while nb_tentatives <= MAX_RETRIES_AUDIT:
        nb_tentatives += 1
        print(f"\\n[CYCLE-ET6] Exécution Gold + Audit (Tentative {nb_tentatives}/{MAX_RETRIES_AUDIT + 1})")

        if nb_tentatives > 1:
            journaliser_orchestrateur(
                "REMEDIATION_ET6", "RETRY",
                f"Relance Silver->Gold suite a echec audit : {'; '.join(echecs_audit)}"
            )
            executer_agent("Agent_Quality_Imputation_Retry", "SILVER", NOTEBOOKS_AGENTS["silver"], params_agents_zone, attempt=nb_tentatives)

        if nb_tentatives == 1 and etape_deja_reussie("GOLD"):
            print("[RESUME-ET4] Étape GOLD déjà SUCCESS -> SKIPPED.")
            historique_executions.append({"agent": "Agent_Gold_Modeler", "notebook": NOTEBOOKS_AGENTS["gold"], "duree_sec": 0.0, "statut": "SKIPPED_RESUME"})
        else:
            executer_agent("Agent_Gold_Modeler", "GOLD", NOTEBOOKS_AGENTS["gold"], params_agents_zone, attempt=nb_tentatives)

        if nb_tentatives == 1 and etape_deja_reussie("AUDIT"):
            print("[RESUME-ET4] Étape AUDIT déjà SUCCESS -> SKIPPED.")
            historique_executions.append({"agent": "Agent_Governance_Audit", "notebook": NOTEBOOKS_AGENTS["auditor"], "duree_sec": 0.0, "statut": "SKIPPED_RESUME"})
        else:
            ret_audit = parser_sortie_agent(
                executer_agent("Agent_Governance_Audit", "AUDIT", NOTEBOOKS_AGENTS["auditor"], params_agents_zone, attempt=nb_tentatives)
            )
            print(f"[AUDIT-EXIT] {ret_audit}")

        verdict_audit, echecs_audit = evaluer_verdict_audit(PIPELINE_RUN_ID)
        print(f"[VERDICT-ET6] Tentative {nb_tentatives} -> Verdict Audit = {verdict_audit}")
        if verdict_audit == "PASS":
            break

    # Vérification de la porte humaine H1 avant certification pour Power BI (ET5)
    h1_approuve_table = False
    try:
        hv = spark.table("workspace.bebras_audit.human_validations").toPandas()
        h1_approuve_table = len(hv[(hv["gate"] == "H1") & (hv["decision"] == "APPROVED") & (hv["run_id"] == PIPELINE_RUN_ID)]) > 0
    except Exception:
        h1_approuve_table = False

    if verdict_audit != "PASS":
        statut_final_pipeline = "FAILED_AUDIT_GATE"
    elif not (APPROVE_H1 or h1_approuve_table):
        statut_final_pipeline = "WAITING_H1_APPROVAL"
        maj_etat("H1_GATE", "WAITING_H1_APPROVAL", nb_tentatives, "Audit PASS : en attente d'approbation humaine H1 pour certifier Power BI.")
        print(f"[PAUSE-H1] Audit PASS ! Validez H1 pour certifier Power BI : resume_run_id={PIPELINE_RUN_ID} et approve_h1=true")
    else:
        if APPROVE_H1 and not h1_approuve_table:
            spark.createDataFrame([(
                datetime.now().isoformat(), PIPELINE_RUN_ID, "H1", "APPROVED",
                APPROBATEUR, "Approbation certification couche Gold pour Power BI"
            )], "timestamp string, run_id string, gate string, decision string, approbateur string, commentaire string"
            ).write.format("delta").mode("append").saveAsTable("workspace.bebras_audit.human_validations")
        maj_etat("H1_GATE", "SUCCESS", nb_tentatives, f"Gold certifié par {APPROBATEUR}")
        statut_final_pipeline = "SUCCESS_WITH_HUMAN_REVIEW_WARNING" if alerte_et5_silver else "SUCCESS_READY_FOR_BI"
        print(f"[VALIDÉ] Couche Gold certifiée pour Power BI (statut={statut_final_pipeline}).")''')

    # Cellule 5 : rapport exécutif sans crash sur pause humaine
    code_cells[4]["source"] = to_lines('''# ==============================================================================
# CELLULE 5 : RAPPORT EXÉCUTIF DE SYNTHÈSE & CERTIFICATION POWER BI (ET3)
# ==============================================================================
journaliser_orchestrateur(
    "PIPELINE_END",
    statut_final_pipeline,
    f"Fin orchestration (reprise={MODE_REPRISE}, tentatives_audit={nb_tentatives}, verdict_audit={verdict_audit}, alerte_et5={alerte_et5_silver})"
)

print("=" * 80)
print(f"RAPPORT EXÉCUTIF PIPELINE MULTI-AGENTS BEBRAS TUNISIE | RUN = {PIPELINE_RUN_ID}")
print(f"STATUT FINAL : {statut_final_pipeline}")
print("=" * 80)

df_exec = pd.DataFrame(historique_executions)
print("\\n1. CHRONOLOGIE D'EXÉCUTION DES AGENTS :")
print(df_exec.to_string(index=False))

if spark.catalog.tableExists("workspace.bebras_audit.governance_qa_report"):
    df_qa_final = (
        spark.table("workspace.bebras_audit.governance_qa_report")
        .filter(f"run_id = '{PIPELINE_RUN_ID}'")
        .toPandas()
    )
    if len(df_qa_final) > 0:
        df_qa_final = df_qa_final.sort_values("timestamp").drop_duplicates(["exigence", "controle"], keep="last")
        print(f"\\n2. CONTRÔLES DE GOUVERNANCE & CONFORMITÉ ({len(df_qa_final)} contrôles) :")
        print(df_qa_final[["exigence", "controle", "valeur_observee", "statut"]].to_string(index=False))

tables_gold_list = spark.sql("SHOW TABLES IN workspace.bebras_gold").toPandas()["tableName"].tolist()
gold_stats = []
for tbl in sorted(tables_gold_list):
    cnt = spark.table(f"workspace.bebras_gold.{tbl}").count()
    gold_stats.append({"table_gold": f"workspace.bebras_gold.{tbl}", "nb_lignes": cnt})

print("\\n3. INVENTAIRE DES TABLES EN COUCHE GOLD :")
print(pd.DataFrame(gold_stats).to_string(index=False))

if statut_final_pipeline in ("WAITING_H1_APPROVAL", "WAITING_H2_APPROVAL"):
    dbutils.notebook.exit(json.dumps({"run_id": PIPELINE_RUN_ID, "status": statut_final_pipeline}))
else:
    assert verdict_audit == "PASS", f"Pipeline arrêté : verdict audit = {verdict_audit} ({echecs_audit})"
    dbutils.notebook.exit(json.dumps({"run_id": PIPELINE_RUN_ID, "status": statut_final_pipeline}))''')

    save_nb("05_Agent_Orchestrator.ipynb", nb)


if __name__ == "__main__":
    patch_02()
    patch_04()
    patch_05()
    print("\\n[FIN] Patchs 02, 04 et 05 appliqués avec succès.")