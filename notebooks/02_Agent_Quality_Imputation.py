# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Agent Qualité et Imputation (`Agent_Quality_Imputation`)
# MAGIC
# MAGIC **Projet :** AI-Based BI : Automatisation de la chaîne BI BEBRAS Tunisie par Système Multi-Agents (MAS)  
# MAGIC **Binôme :** Salma REZGUI & Majda SOUSSIA — II3-GL (2026–2027)  
# MAGIC **Exigences couvertes :** `BR2` (Qualité et nettoyage tracés), `BR3` (Dérivation métier de la connectivité), `BR8` (Benchmark et traçabilité de l'imputation), `ET2` (Moindre privilège), `ET3` (Traçabilité), `ET5` (Alerte seuil > 10 %)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Rôle et principes techniques
# MAGIC 1. **Lecture stricte en Zone des Agents (`ET2`) :** L'agent lit uniquement les tables pseudonymisées de `workspace.bebras_bronze` (`ECOLE_XXXXXXXX`, `CND_...`, `EQP_...`) et n'a aucun accès aux schémas `bebras_raw` ou `bebras_protected`.
# MAGIC 2. **Nettoyage déterministe (`BR2` & `BR3`) :**
# MAGIC    * Harmonisation des localités et délégations saisies vers les **24 gouvernorats tunisiens**.
# MAGIC    * Dérivation explicite de `etat_connectivite` (`Bonne` vs `Mauvaise`) selon la disponibilité d'accès et le type de réseau.
# MAGIC    * Détection et neutralisation des notes converties par erreur en dates Excel ou hors plage (`[0, 200]` pour les équipes, `[0, 100]` pour les compétences).
# MAGIC 3. **Imputation explicable et traçable au niveau cellule (`BR8`) :** Benchmark reproductible (`Moyenne`, `Mediane`, `KNN_k5`) sur masque de validation 20 %, bornage mathématique dans `[0, 100]` et export d'une carte de traçabilité au niveau cellule `(id_candidat, competence)`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 1 — Initialisation des schémas Silver/Audit et chargement depuis Bronze (`ET2`)
# MAGIC Crée les schémas `workspace.bebras_silver` et `workspace.bebras_audit` si nécessaire, récupère les paramètres d'orchestration (`pipeline_run_id`, `campagne_annee`) et charge les trois tables Bronze pseudonymisées.

# COMMAND ----------

import re
import hmac
import hashlib
import unicodedata
import numpy as np
import pandas as pd
from datetime import datetime
from sklearn.impute import SimpleImputer, KNNImputer
from sklearn.preprocessing import StandardScaler
from sklearn.pipeline import Pipeline
from sklearn.metrics import mean_absolute_error, mean_squared_error
from scipy.stats import ks_2samp

# ==============================================================================
# CELLULE 1 : INITIALISATION & CHARGEMENT DE LA COUCHE BRONZE (ET2)
# ==============================================================================
AGENT_NAME = "Agent_Quality_Imputation"
PROMPT_VERSION = "v2.3"
SEUIL_VALIDATION_HUMAINE = 0.10  # ET5 : alerte/blocage si taux manquant > 10%
PSEUDO_SALT = dbutils.secrets.get("bebras-mas", "pseudo-key")

try:
    dbutils.widgets.text("pipeline_run_id", "")
    dbutils.widgets.text("campagne_annee", "2024")
    PIPELINE_RUN_ID = dbutils.widgets.get("pipeline_run_id").strip() or f"RUN_SILVER_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    CAMPAGNE_ANNEE = int(dbutils.widgets.get("campagne_annee") or 2024)
except Exception:
    PIPELINE_RUN_ID = f"RUN_SILVER_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    CAMPAGNE_ANNEE = 2024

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
print(f"[LOAD] raw_equipes={len(df_eq_raw)} | raw_competences={len(df_comp_raw)} | raw_couverture={len(df_couv_raw)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 2 — Harmonisation des 24 gouvernorats (`BR2`) et dérivation de la connectivité (`BR3`)
# MAGIC 1. **`normaliser_gouvernorat` :** Nettoie les accents et rattache les délégations ou localités saisies par erreur à la place du gouvernorat afin de garantir un découpage exact sur les **24 gouvernorats tunisiens**.
# MAGIC 2. **`deriver_connectivite` :** Applique la règle métier déterministe (`Bonne` vs `Mauvaise`).

# COMMAND ----------

# ==============================================================================
# CELLULE 2 : HARMONISATION GÉOGRAPHIQUE (BR2) & CONNECTIVITÉ (BR3)
# ==============================================================================
import difflib

GOUVERNORATS_24 = {
    "tunis": "Tunis", "ariana": "Ariana", "ben arous": "Ben Arous", "benarous": "Ben Arous",
    "manouba": "La Manouba", "la manouba": "La Manouba", "el manouba": "La Manouba",
    "nabeul": "Nabeul", "nabel": "Nabeul", "zaghouan": "Zaghouan", "zaghouen": "Zaghouan",
    "bizerte": "Bizerte", "bizert": "Bizerte", "beja": "Béja", "jendouba": "Jendouba",
    "jandouba": "Jendouba", "kef": "Le Kef", "le kef": "Le Kef", "el kef": "Le Kef",
    "siliana": "Siliana", "selyana": "Siliana", "sousse": "Sousse", "soussa": "Sousse",
    "monastir": "Monastir", "mnastir": "Monastir", "mahdia": "Mahdia", "mahdiya": "Mahdia",
    "sfax": "Sfax", "kairouan": "Kairouan", "kairaouan": "Kairouan",
    "kasserine": "Kasserine", "kasserin": "Kasserine",
    "sidi bouzid": "Sidi Bouzid", "sidibouzid": "Sidi Bouzid",
    "gabes": "Gabès", "gaba s": "Gabès", "medenine": "Médenine", "mednine": "Médenine",
    "tataouine": "Tataouine", "tatawin": "Tataouine", "gafsa": "Gafsa",
    "tozeur": "Tozeur", "kebili": "Kébili"
}

DELEGATIONS_TO_GOUVERNORAT = {
    "matmata": "Gabès", "matmata nouvelle": "Gabès", "mareth": "Gabès", "ghenouch": "Gabès",
    "dar chaaban el fehri": "Nabeul", "dar chaabane el fehri": "Nabeul", "dar chaaban": "Nabeul",
    "hammamet": "Nabeul", "kelibia": "Nabeul", "korba": "Nabeul", "menzel temime": "Nabeul",
    "soliman": "Nabeul", "grombalia": "Nabeul",
    "el gol a kebili": "Kébili", "el golaa kebili": "Kébili", "el golaa": "Kébili",
    "douz": "Kébili", "souk lahad": "Kébili",
    "zarzis": "Médenine", "djerba": "Médenine", "houmt souk": "Médenine", "midoun": "Médenine",
    "ben guerdane": "Médenine",
    "la marsa": "Tunis", "carthage": "Tunis", "le bardo": "Tunis", "el menzah": "Tunis",
    "la goulette": "Tunis", "ettadhamen": "Ariana", "raoued": "Ariana", "la soukra": "Ariana",
    "rades": "Ben Arous", "hammam lif": "Ben Arous", "ezzahra": "Ben Arous",
    "oued ellil": "La Manouba", "tebourba": "La Manouba", "douar hicher": "La Manouba",
    "mateur": "Bizerte", "menzel bourguiba": "Bizerte", "ras jebel": "Bizerte",
    "el fahs": "Zaghouan", "nadhour": "Zaghouan",
    "medjez el bab": "Béja", "testour": "Béja", "teboursouk": "Béja",
    "tabarka": "Jendouba", "ain draham": "Jendouba",
    "dahmani": "Le Kef", "tajerouine": "Le Kef", "makthar": "Siliana",
    "msaken": "Sousse", "kalaa kebira": "Sousse", "hammam sousse": "Sousse",
    "moknine": "Monastir", "ksar hellal": "Monastir", "jemmal": "Monastir", "teboulba": "Monastir",
    "el jem": "Mahdia", "chebba": "Mahdia",
    "sakiet ezzit": "Sfax", "sakiet eddaier": "Sfax", "mahres": "Sfax", "kerkennah": "Sfax",
    "haffouz": "Kairouan", "sbikha": "Kairouan", "ouslatia": "Kairouan",
    "feriana": "Kasserine", "sbeitla": "Kasserine", "thala": "Kasserine",
    "regueb": "Sidi Bouzid", "meknassy": "Sidi Bouzid",
    "metlaoui": "Gafsa", "redeyef": "Gafsa", "moulares": "Gafsa",
    "nefta": "Tozeur", "degache": "Tozeur",
    "remada": "Tataouine", "ghomrassen": "Tataouine"
}


def normaliser_gouvernorat(val) -> str:
    if pd.isna(val) or str(val).strip().lower() in ["", "nan", "none", "null", "non renseigne", "non renseigné"]:
        return "Non renseigné"
    s = str(val).lower().strip()
    s = "".join(c for c in unicodedata.normalize("NFD", s) if unicodedata.category(c) != "Mn")
    s = re.sub(r"[^a-z\s]", " ", s)
    s = re.sub(r"\s+", " ", s).strip()

    if s in GOUVERNORATS_24:
        return GOUVERNORATS_24[s]
    if s in DELEGATIONS_TO_GOUVERNORAT:
        return DELEGATIONS_TO_GOUVERNORAT[s]
    for cle_gouv, nom_officiel in GOUVERNORATS_24.items():
        if len(cle_gouv) >= 4 and re.search(rf"\b{re.escape(cle_gouv)}\b", s):
            return nom_officiel

    # Rattrapage automatique des fautes de frappe mineures (1 à 2 lettres)
    tous_candidats = list(GOUVERNORATS_24.keys()) + list(DELEGATIONS_TO_GOUVERNORAT.keys())
    proches = difflib.get_close_matches(s, tous_candidats, n=1, cutoff=0.80)
    if proches:
        match = proches[0]
        return GOUVERNORATS_24.get(match) or DELEGATIONS_TO_GOUVERNORAT[match]

    # Conserve la valeur brute pour déclencher le contrôle bloquant dans l'Agent 04
    return str(val).strip().title()


def trouver_colonne_geo(df: pd.DataFrame):
    for candidat in ["gouvernorat", "region_etablissement", "r_gion_etablissement", "region", "r_gion", "delegation", "ville", "localite", "municipalite"]:
        if candidat in df.columns:
            return candidat
    for col in df.columns:
        if any(k in col for k in ["gouvernorat", "region", "r_gion", "delegation", "ville"]):
            return col
    return None


# --- Nettoyage de raw_couverture -> silver_couverture ---
df_couv = df_couv_raw.drop(columns=[c for c in df_couv_raw.columns if c.startswith("_")]).copy()
avant_dedup_couv = len(df_couv)
df_couv = df_couv.drop_duplicates()
log_dq("silver_couverture", "Suppression doublons exacts", avant_dedup_couv - len(df_couv), "DROP_DUPLICATES")

col_gouv_couv = trouver_colonne_geo(df_couv)
if col_gouv_couv is not None:
    df_couv["gouvernorat_clean"] = df_couv[col_gouv_couv].apply(normaliser_gouvernorat)
else:
    df_couv["gouvernorat_clean"] = "Non renseigné"

if "qualification" in df_couv.columns:
    df_couv["qualification_clean"] = (
        df_couv["qualification"].astype(str).str.strip().str.lower()
        .replace({
            "urbaine": "Urbain", "urbain": "Urbain",
            "rurale": "Rural", "rural": "Rural",
            "nan": "Inconnu", "none": "Inconnu", "": "Inconnu"
        })
    )
    df_couv.loc[~df_couv["qualification_clean"].isin(["Urbain", "Rural"]), "qualification_clean"] = "Inconnu"
else:
    df_couv["qualification_clean"] = "Inconnu"


def deriver_connectivite(row) -> str:
    conn_statut = str(row.get("connexion_de_l_etablissement", "")).lower().strip()
    couv_net = str(row.get("couverture_d_internet", "")).lower().strip()
    conn_num = str(row.get("connectivit", row.get("connectivite", ""))).lower().strip()

    bon_debit = any(k in couv_net for k in ["4g", "3g", "adsl", "fibre", "wifi", "haut"])
    est_connecte = (
        ("connect" in conn_statut and "non" not in conn_statut and "pas" not in conn_statut)
        or conn_num in ["1", "1.0", "true"]
    )
    if est_connecte and (bon_debit or conn_num in ["1", "1.0"]):
        return "Bonne"
    return "Mauvaise"


df_couv["etat_connectivite"] = df_couv.apply(deriver_connectivite, axis=1)
df_couv["est_impute"] = False
df_couv["methode_imputation"] = "DERIVATION_METIER_BR3"
log_dq("silver_couverture", "Derivation etat_connectivite (BR3)", len(df_couv), "REGLE_DETERMINISTE")

print(f"[SILVER_COUV] Lignes propres : {len(df_couv)} | Colonne géo={col_gouv_couv} | Gouvernorats distincts : {df_couv['gouvernorat_clean'].nunique()}")
print("[SILVER_COUV] Répartition connectivité :")
print(df_couv["etat_connectivite"].value_counts().to_string())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 3 — Nettoyage des scores et réparation des anomalies Excel (`BR2`)
# MAGIC Applique `nettoyer_score` sur `raw_equipes` et `raw_competences` :
# MAGIC * Résout l'en-tête multi-niveau de `raw_competences` et garantit la présence de `id_candidat` et des **9 colonnes de compétences cognitives**.
# MAGIC * Intercepte les notes transformées par erreur en dates par Excel (`YYYY-MM-DD` ou `DD/MM/YYYY`), nettoie les éventuels suffixes `%`, et rejette les valeurs négatives ou hors plage (`[0, 200]` pour les équipes, `[0, 100]` pour les compétences).

# COMMAND ----------

# ==============================================================================
# CELLULE 3 : NETTOYAGE DES SCORES & RÉPARATION DES ANOMALIES EXCEL (BR2)
# ==============================================================================
COMPETENCES_9_COLS = [
    "reformulating_problem",
    "recursive",
    "abstraction_and_modeling",
    "decomposition",
    "evaluating",
    "hypothesis_generation",
    "heuristic_reasoning",
    "data_management_processing",
    "data_management_representation"
]


def nettoyer_nom_col(col: str) -> str:
    s = str(col).strip().lower()
    s = "".join(c for c in unicodedata.normalize("NFD", s) if unicodedata.category(c) != "Mn")
    s = re.sub(r"[^a-z0-9]+", "_", s)
    return s.strip("_")


def pseudo_cnd_fallback(val: str) -> str:
    digest = hmac.new(PSEUDO_SALT.encode("utf-8"), val.encode("utf-8"), hashlib.sha256).hexdigest()[:10].upper()
    return f"CND_{digest}"


def nettoyer_score(val, min_val: float = 0.0, max_val: float = 200.0) -> tuple:
    if pd.isna(val):
        return np.nan, False
    s = str(val).strip()
    if s.lower() in ["", "nan", "none", "null", "na", "n/a", "-", "--"]:
        return np.nan, False
    # Détection d'une note convertie en date par Excel (ex: 2024-05-12 ou 12/05/2024)
    if re.match(r"^\d{4}-\d{2}-\d{2}", s) or re.match(r"^\d{1,2}/\d{1,2}/\d{2,4}", s):
        # note decimale transformee en date : jour + mois/10
        iso = re.match(r"^\d{4}-(\d{2})-(\d{2})", s)
        jour, mois = (iso.group(2), iso.group(1)) if iso else s.split("/")[:2]
        return round(int(jour) + int(mois) / 10.0, 1), True
    try:
        s_num = s.replace("%", "").replace(",", ".").strip()
        num = float(s_num)
        if num < min_val or num > max_val:
            return np.nan, True
        return num, False
    except ValueError:
        return np.nan, True


# --- 1. Nettoyage de raw_equipes ---
df_eq = df_eq_raw.drop(columns=[c for c in df_eq_raw.columns if c.startswith("_")]).copy()
avant_dedup_eq = len(df_eq)
df_eq = df_eq.drop_duplicates()
log_dq("silver_equipes", "Suppression doublons exacts", avant_dedup_eq - len(df_eq), "DROP_DUPLICATES")

col_gouv_eq = trouver_colonne_geo(df_eq)
if col_gouv_eq is not None:
    df_eq["gouvernorat_clean"] = df_eq[col_gouv_eq].apply(normaliser_gouvernorat)
else:
    df_eq["gouvernorat_clean"] = "Non renseigné"

cols_scores_eq = [c for c in df_eq.columns if (
    c in COMPETENCES_9_COLS or any(k in c for k in ["score_total", "score_task", "score"])
) and not c.endswith("_id")]

anomalies_scores_eq = 0
for col in cols_scores_eq:
    res = df_eq[col].apply(lambda x: nettoyer_score(x, -10.0, 200.0))
    df_eq[col] = [r[0] for r in res]
    anomalies_scores_eq += sum(1 for r in res if r[1])

log_dq("silver_equipes", "Dates Excel / valeurs hors plage converties en NaN", anomalies_scores_eq, "CAST_TO_NAN")

# --- 2. Nettoyage de raw_competences (résolution en-tête multi-niveau inclus) ---
df_comp = df_comp_raw.drop(columns=[c for c in df_comp_raw.columns if c.startswith("_")]).copy()

# Promotion de la ligne 0 si raw_competences contient les super-en-têtes Excel
if len(df_comp) > 1:
    row0_vals = [str(v).lower().strip() if pd.notna(v) else "" for v in df_comp.iloc[0].tolist()]
    mots_sous_comp = [
        "reformulating", "recursive", "abstraction", "decomposition",
        "evaluating", "hypothesis", "heuristic", "data_management", "data management"
    ]
    if any(any(m in cell for m in mots_sous_comp) for cell in row0_vals):
        nouveaux_noms = []
        for idx, val in enumerate(df_comp.iloc[0].tolist()):
            if idx == 0:
                nouveaux_noms.append("id_candidat")
            else:
                nom_c = nettoyer_nom_col(val) if pd.notna(val) and str(val).strip() != "" else df_comp.columns[idx]
                nouveaux_noms.append(nom_c)
        df_comp.columns = nouveaux_noms
        df_comp = df_comp.iloc[1:].reset_index(drop=True)
        log_dq("silver_competences", "Promotion ligne sous-entetes Excel (BR2)", 1, "HEADER_PROMOTION")

# Détection robuste de la colonne identifiant candidat
if "id_candidat" not in df_comp.columns:
    cands_id = [c for c in df_comp.columns if "candidat" in c or c in ["id", "sub_skills_of_rl_sr"]]
    if cands_id:
        df_comp = df_comp.rename(columns={cands_id[0]: "id_candidat"})
    else:
        df_comp = df_comp.rename(columns={df_comp.columns[0]: "id_candidat"})

df_comp["id_candidat"] = [
    str(v).strip() if pd.notna(v) and str(v).strip().startswith("CND_")
    else pseudo_cnd_fallback(str(v).strip() if pd.notna(v) and str(v).strip() not in ["", "nan", "none", "null"] else f"COMP_ROW_{i}")
    for i, v in enumerate(df_comp["id_candidat"])
]

avant_dedup_comp = len(df_comp)
df_comp = df_comp.drop_duplicates(subset=["id_candidat"], keep="first")
log_dq("silver_competences", "Deduplication par id_candidat", avant_dedup_comp - len(df_comp), "DROP_DUPLICATES")

# Sélection stricte des 9 colonnes de compétences numériques
cols_comp_num = [c for c in COMPETENCES_9_COLS if c in df_comp.columns]
if len(cols_comp_num) < 9:
    autres_cols = [
        c for c in df_comp.columns
        if c not in ["id_candidat", "id_equipe", "etablissement_id"] and not c.endswith("_id")
    ]
    if len(autres_cols) == 9:
        rename_map = dict(zip(autres_cols, COMPETENCES_9_COLS))
        df_comp = df_comp.rename(columns=rename_map)
        cols_comp_num = COMPETENCES_9_COLS.copy()
    else:
        cols_comp_num = autres_cols

anomalies_comp = 0
couverture_cols = {}
for col in cols_comp_num:
    res = df_comp[col].apply(lambda x: nettoyer_score(x, 0.0, 100.0))
    df_comp[col] = [r[0] for r in res]
    anomalies_comp += sum(1 for r in res if r[1])
    couverture_cols[col] = int(df_comp[col].notna().sum())

log_dq("silver_competences", "Valeurs aberrantes/dates converties en NaN", anomalies_comp, "CAST_TO_NAN")

print(f"[CLEAN] silver_equipes     : {len(df_eq)} lignes | Colonnes scores={len(cols_scores_eq)} | Anomalies réparées={anomalies_scores_eq}")
print(f"[CLEAN] silver_competences : {len(df_comp)} candidats | Anomalies réparées={anomalies_comp}")
print("[CLEAN] Valeurs observées (non-NaN) par compétence :")
for k, v in couverture_cols.items():
    print(f"   - {k:<32} : {v:>5}/{len(df_comp)} ({v / max(len(df_comp), 1):.1%})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 4 — Benchmark expérimental d'imputation (`BR8`)
# MAGIC Évalue objectivement trois stratégies déterministes d'imputation (`Moyenne`, `Mediane`, `KNN_k5`) en masquant aléatoirement **20 %** des observations connues (`seed = 42`), et sélectionne la méthode minimisant le **RMSE**.

# COMMAND ----------

# ==============================================================================
# CELLULE 4 : BENCHMARK EXPÉRIMENTAL D'IMPUTATION (SCÉNARIO A - BR8)
# ==============================================================================
# Identifier les colonnes disposant d'observations réelles (>= 10 valeurs non nulles)
cols_imputables = [c for c in cols_comp_num if df_comp[c].notna().sum() >= 10]
cols_vides = [c for c in cols_comp_num if c not in cols_imputables]

assert len(cols_imputables) >= 2, (
    f"Nombre de colonnes de compétences observées insuffisant ({len(cols_imputables)}). "
    f"Vérifiez raw_competences."
)

# Privilégier les profils complets sur cols_imputables ; sinon utiliser les profils partiels (>= 3 notes observées)
df_complet_bench = df_comp[cols_imputables].dropna().copy()
if len(df_complet_bench) >= 20:
    df_eval_bench = df_complet_bench
    mode_bench = "PROFILS_COMPLETS"
else:
    df_eval_bench = df_comp[cols_imputables][df_comp[cols_imputables].notna().sum(axis=1) >= 3].copy()
    mode_bench = "PROFILS_PARTIELS_OBSERVES"

assert len(df_eval_bench) >= 10, (
    f"Échantillon insuffisant pour le benchmark ({len(df_eval_bench)} lignes) sur cols_imputables={cols_imputables}."
)

rng = np.random.default_rng(42)
X_true = df_eval_bench.values.astype(float)
obs_mask = ~np.isnan(X_true)

# Masquer 20 % des cellules réellement observées sans vider intégralement une ligne
masque_eval = (rng.random(X_true.shape) < 0.20) & obs_mask
for i in range(X_true.shape[0]):
    if masque_eval[i].sum() >= obs_mask[i].sum() and obs_mask[i].sum() > 0:
        premier_obs = int(np.where(obs_mask[i])[0][0])
        masque_eval[i, premier_obs] = False

X_masked = X_true.copy()
X_masked[masque_eval] = np.nan

methodes_imputation = {
    "Moyenne": SimpleImputer(strategy="mean"),
    "Mediane": SimpleImputer(strategy="median"),
    "KNN_k5": Pipeline([
        ("scaler", StandardScaler()),
        ("knn", KNNImputer(n_neighbors=5, weights="distance"))
    ])
}

benchmark_rows = []
meilleure_methode = "KNN_k5"
meilleur_rmse = float("inf")

for nom_m, imputer in methodes_imputation.items():
    X_pred = np.clip(imputer.fit_transform(X_masked), 0.0, 100.0)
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

print(f"[BENCHMARK] Mode={mode_bench} | Profils={len(df_eval_bench)} | Colonnes={len(cols_imputables)} (masque 20 %, BR8) :\n")
print(df_benchmark.to_string(index=False))
print(f"\n[SELECT] Méthode optimale retenue : {meilleure_methode} (RMSE={meilleur_rmse:.4f})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 5 — Application de l'imputation et traçabilité au niveau cellule (`BR8` & `ET5`)
# MAGIC * **Double granularité de traçabilité (`BR8`) :** Capture `df_comp_imputation_map` au niveau `(id_candidat, code_colonne)` avant imputation, puis applique l'imputation gagnante avec bornage strict `[0.0, 100.0]`.

# COMMAND ----------

# ==============================================================================
# CELLULE 5 : APPLICATION DE L'IMPUTATION & TRAÇABILITÉ CELLULE PAR CELLULE (BR8)
# ==============================================================================
taux_manquant_par_col = df_comp[cols_comp_num].isna().mean()
max_taux_manquant = float(taux_manquant_par_col.max())
taux_manquant_cellules = float(df_comp[cols_comp_num].isna().mean().mean())

# 1. Capture du masque exact au niveau cellule AVANT imputation (id_candidat x competence)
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

# 2. Indicateurs au niveau ligne candidat
df_comp["nb_competences_imputees"] = df_comp[cols_comp_num].isna().sum(axis=1).astype(int)
df_comp["est_impute"] = df_comp["nb_competences_imputees"] > 0
df_comp["methode_imputation"] = np.where(df_comp["est_impute"], meilleure_methode, "AUCUNE_DONNEE_REELLE")

# 3. Exécution de l'imputation gagnante avec bornage strict [0, 100]
imputer_final = methodes_imputation[meilleure_methode]
df_comp[cols_imputables] = np.round(np.clip(imputer_final.fit_transform(df_comp[cols_imputables]), 0.0, 100.0), 2)

# Repli déterministe si une colonne entière était vide dans la source
if cols_vides:
    moyenne_ligne = df_comp[cols_imputables].mean(axis=1).fillna(0.0)
    for c_vide in cols_vides:
        df_comp[c_vide] = np.round(moyenne_ligne, 2)
    log_dq("silver_competences", f"Colonnes 100% vides imputees par moyenne profil ({cols_vides})", len(df_comp), "ROW_MEAN_FALLBACK")

# 4. Imputation par médiane par tâche sur df_eq (avec repli médiane globale)
df_eq["est_impute"] = df_eq[cols_scores_eq].isna().any(axis=1)
df_eq["methode_imputation"] = np.where(df_eq["est_impute"], "Mediane_Par_Tache", "AUCUNE_DONNEE_REELLE")
for col in cols_scores_eq:
    if df_eq[col].isna().any():
        if "task" in df_eq.columns:
            med_tache = df_eq.groupby("task")[col].transform("median")
            df_eq[col] = df_eq[col].fillna(med_tache)
        df_eq[col] = df_eq[col].fillna(df_eq[col].median())

print(f"[IMPUTE] Taux max manquant par colonne        : {max_taux_manquant:.2%}")
print(f"[IMPUTE] Taux réel cellules imputées (Gold)   : {taux_manquant_cellules:.2%}")
print(f"[IMPUTE] Candidats avec >= 1 note imputée     : {int(df_comp['est_impute'].sum())}/{len(df_comp)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 6 — Écriture des tables nettoyées en Couche Silver (`workspace.bebras_silver`)
# MAGIC Persiste les quatre tables Silver au format Delta Lake : `silver_couverture`, `silver_equipes`, `silver_competences`, `silver_competences_imputation_map`.

# COMMAND ----------

# ==============================================================================
# CELLULE 6 : ÉCRITURE EN COUCHE SILVER (WORKSPACE.BEBRAS_SILVER)
# ==============================================================================
tables_silver = {
    "silver_couverture": df_couv,
    "silver_equipes": df_eq,
    "silver_competences": df_comp,
    "silver_competences_imputation_map": df_comp_imputation_map
}

for nom_table, df_s in tables_silver.items():
    (
        spark.createDataFrame(df_s)
        .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        .saveAsTable(f"workspace.bebras_silver.{nom_table}")
    )
    print(f"[WRITE] workspace.bebras_silver.{nom_table:<35} : {len(df_s):>6} lignes")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 7 — Journalisation de gouvernance (`silver_dq_log`, `agent_logs`) et contrôle seuil `ET5`
# MAGIC Enregistre le journal détaillé des règles de qualité exécutées et émet le statut `WARNING_HUMAN_REVIEW_REQUIRED` si le taux maximal de valeurs manquantes dépasse **10 %** (`ET5`).

# COMMAND ----------

# ==============================================================================
# CELLULE 7 : JOURNALISATION D'AUDIT & ALERTE GOUVERNANCE ET5 (ET3 & ET5)
# ==============================================================================
spark.createDataFrame(pd.DataFrame(dq_anomalies)).write.format("delta").mode("append").saveAsTable("workspace.bebras_audit.silver_dq_log")

statut_et5 = "WARNING_HUMAN_REVIEW_REQUIRED" if max_taux_manquant > SEUIL_VALIDATION_HUMAINE else "SUCCESS"

log_entry = spark.createDataFrame([{
    "run_id": PIPELINE_RUN_ID,
    "timestamp": datetime.now().isoformat(),
    "agent_name": AGENT_NAME,
    "prompt_version": PROMPT_VERSION,
    "step": "CLEANING_IMPUTATION_SILVER",
    "status": statut_et5,
    "details": (
        f"Methode={meilleure_methode} (RMSE={meilleur_rmse:.2f}), "
        f"max_taux_col={max_taux_manquant:.2%}, taux_cellules={taux_manquant_cellules:.2%}, "
        f"candidats_imputes={int(df_comp['est_impute'].sum())}/{len(df_comp)}."
    )
}])
log_entry.write.format("delta").mode("append").saveAsTable("workspace.bebras_audit.agent_logs")

print(f"[AUDIT] Couche Silver terminée ({PIPELINE_RUN_ID}) -> Statut : {statut_et5}\n")
print(pd.DataFrame(dq_anomalies)[["table_cible", "regle_qualite", "nb_lignes_affectees", "action_appliquee"]].to_string(index=False))