# Databricks notebook source
# %pip install openpyxl

# COMMAND ----------

# ==============================================================================
# la connexion aux dossiers et la sauvegarde Delta
# ==============================================================================
import re, unicodedata, difflib, datetime as dt
import numpy as np, pandas as pd
from pyspark.sql import functions as F, Window as W

BASE_PATH = "/Volumes/workspace/default/bebras"
SCHEMA = "bebras_dw"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")

def sanitize_col(name: str) -> str:
    """Rend les noms de colonnes compatibles avec Delta Lake (pas d'espaces ni caractères spéciaux)."""
    return re.sub(r"[^0-9a-zA-Z]+", "_", str(name)).strip("_")

def save_delta(df, table_name: str, is_pandas: bool = True):
    sdf = spark.createDataFrame(df.astype(object).where(df.notna(), None)) if is_pandas else df
    sdf.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SCHEMA}.{table_name}")

print("Environnement prêt. Passons au chargement brut - Bronze.")

# COMMAND ----------

# ==============================================================================
# COUCHE BRONZE (Ingestion brute sans aucune transformation)
# ==============================================================================

# 1. Lecture brute de fichier_merged.xlsx
raw_merged = pd.read_excel(f"{BASE_PATH}/fichier_merged.xlsx", dtype=str)

# 2. Lecture brute de Score_par_competenceFinal.xlsx (3 lignes d'en-têtes + données)
raw_headers = pd.read_excel(f"{BASE_PATH}/Score_par_competenceFinal.xlsx", dtype=str, header=None, nrows=3)
raw_scores = pd.read_excel(f"{BASE_PATH}/Score_par_competenceFinal.xlsx", dtype=str, header=None, skiprows=3)

# On récupère les noms de compétences de la 3ème ligne d'en-tête pour nommer les colonnes brutes
COMP_COLS = [str(c).strip() for c in raw_headers.iloc[2, 1:].tolist()]
raw_scores.columns = ["id_candidat"] + COMP_COLS

# 3. Lecture brute de df_couverture.xlsx
raw_cov = pd.read_excel(f"{BASE_PATH}/df_couverture.xlsx", dtype=str)

# Sauvegarde en tables Delta Bronze (seuls les caractères interdits dans les noms de colonnes Delta sont nettoyés)
b_merged = raw_merged.rename(columns={c: sanitize_col(c) for c in raw_merged.columns})
b_scores = raw_scores.rename(columns={c: sanitize_col(c) for c in raw_scores.columns})
b_cov = raw_cov.rename(columns={c: sanitize_col(c) for c in raw_cov.columns})

save_delta(b_merged, "bronze_merged")
save_delta(b_scores, "bronze_scores_competence")
save_delta(b_cov, "bronze_couverture")

print("COUCHE BRONZE CRÉÉE AVEC SUCCÈS ")
print(f"1. bronze_merged            : {len(b_merged)} lignes x {len(b_merged.columns)} colonnes")
print(f"2. bronze_scores_competence : {len(b_scores)} lignes x {len(b_scores.columns)} colonnes")
print(f"3. bronze_couverture        : {len(b_cov)} lignes x {len(b_cov.columns)} colonnes")

# COMMAND ----------

# ==============================================================================
# AUDIT CIBLÉ (les colonnes textuelles + Pièges numériques)
# ==============================================================================

print("==============================================================================")
print("PARTIE A : TOUTES LES VALEURS DES COLONNES TEXTUELLES / CATÉGORIELLES")
print("==============================================================================")

colonnes_texte = [
    ("df_couverture", raw_cov, "Pays"),
    ("df_couverture", raw_cov, "Year"),
    ("df_couverture", raw_cov, "Connexion de l'etablissement"),
    ("df_couverture", raw_cov, "couverture d'internet"),
    ("df_couverture", raw_cov, "Qualification"),
    ("df_couverture", raw_cov, "Connectivité"),
    ("df_couverture", raw_cov, "Gouvernorat"),
    ("df_couverture", raw_cov, "Region_etablissement"),
    ("fichier_merged", raw_merged, "Pays"),
    ("fichier_merged", raw_merged, "Unnamed: 9"),
    ("fichier_merged", raw_merged, "Nombre_equipe"),
    ("fichier_merged", raw_merged, "Task"),
    ("fichier_merged", raw_merged, "Region_etablissement"),
]

for fichier, df, col in colonnes_texte:
    vc = df[col].value_counts(dropna=False)
    print(f"\n[{fichier}] -> {col} (Total distincts : {len(vc)} | Nulls : {df[col].isna().sum()})")
    # Affiche TOUTES les valeurs et leur nombre d'occurrences
    for val, cnt in vc.items():
        print(f"   • {repr(val)} : {cnt}")

print("\n==============================================================================")
print("PARTIE B : AUDIT DES EN-TÊTES DE COMPÉTENCES (Score_par_competenceFinal)")
print("==============================================================================")
for i in range(3):
    print(f"Ligne {i} : {raw_headers.iloc[i].tolist()}")

print("\n==============================================================================")
print("PARTIE C : DÉTECTION DES PIÈGES DANS LES COLONNES NUMÉRIQUES & IDENTIFIANTS")
print("==============================================================================")
# 1. Vérification des notes transformées en dates par Excel
dates_merged = sum(raw_merged[c].astype(str).str.contains("-", na=False).sum() for c in COMP_COLS)
dates_scores = sum(raw_scores[c].astype(str).str.contains("-", na=False).sum() for c in COMP_COLS)
print(f"• Cellules compétences contenant une date ('-') dans fichier_merged : {dates_merged}")
print(f"• Cellules compétences contenant une date ('-') dans Score_par_competence : {dates_scores}")

# 2. Vérification Min / Max des scores numériques
for col in ["Score_Total_equipe", "Score_task"]:
    s_num = pd.to_numeric(raw_merged[col], errors="coerce")
    print(f"• {col} -> Min: {s_num.min()} | Max: {s_num.max()} | Nulls: {s_num.isna().sum()}")

# 3. Vérification des établissements (encodage et correspondance)
etab_cov_broken = raw_cov[raw_cov["Etablissement"].str.contains("Ã", na=False)]["Etablissement"].tolist()
etab_mer_broken = raw_merged[raw_merged["Etablissement"].str.contains("Ã|\ufffd", regex=True, na=False)]["Etablissement"].unique().tolist()
print(f"• Établissements avec encodage cassé dans df_couverture : {len(etab_cov_broken)} (ex: {etab_cov_broken[:3]})")
print(f"• Établissements avec encodage cassé dans fichier_merged : {len(etab_mer_broken)} (ex: {etab_mer_broken[:3]})")

# COMMAND ----------

# ==============================================================================
# COUCHE SILVER - FICHIER 1 (df_couverture -> silver_connectivite)
# ==============================================================================

# 1. Boîte à outils de normalisation texte et référentiel des 24 gouvernorats
GOUVERNORATS_TN = [
    "Ariana", "Béja", "Ben Arous", "Bizerte", "Gabès", "Gafsa", "Jendouba",
    "Kairouan", "Kasserine", "Kébili", "Le Kef", "Mahdia", "Manouba", "Médenine",
    "Monastir", "Nabeul", "Sfax", "Sidi Bouzid", "Siliana", "Sousse",
    "Tataouine", "Tozeur", "Tunis", "Zaghouan"
]

def norm_key(s) -> str:
    # gère les valeurs manquantes. Si la valeur est None, ou si c'est une valeur nulle de Pandas (comme NaN), 
    # elle renvoie une chaîne vide "" pour éviter que le code ne plante.
    if s is None or (not isinstance(s, str) and pd.isna(s)): return ""

    # Suppression des accents :
    # normalize("NFKD", ...) sépare les lettres de leurs accents (ex: "é" devient "e" + "´").
    # .encode("ascii", "ignore") supprime tout ce qui n'est pas du code ASCII standard (les accents détachés disparaissent donc).
    # .decode() retransforme les octets en texte.
    # .lower() met tout le texte en minuscules.
    # Exemple : "Béja" devient "beja"
    s = unicodedata.normalize("NFKD", str(s)).encode("ascii", "ignore").decode().lower()

    # Nettoyage des caractères spéciaux
    return re.sub(r"[^a-z0-9]+", " ", s).strip()

GOUV_MAP = {norm_key(g): g for g in GOUVERNORATS_TN}
GOUV_MAP.update({
    "kef": "Le Kef", "mednine": "Médenine", "medenine": "Médenine",
    "mnastir": "Monastir", "matmata": "Gabès"
})

# Journal d'audit qualité
dq_logs = []
def log_dq(source: str, regle: str, nb_lignes: int, action: str):
    dq_logs.append({"source": source, "regle_qualite": regle, "lignes_impactees": int(nb_lignes), "action": action})

# 2. Nettoyage de df_couverture
cov = raw_cov.copy()
for col in ["Etablissement", "Region_etablissement", "Gouvernorat", "Connexion de l'etablissement", "couverture d'internet", "Qualification"]:
    cov[col] = cov[col].str.strip()

log_dq("df_couverture", "Pays non standard ('Tunis', 'Tunise')", (cov["Pays"] != "Tunisie").sum(), "Uniformisé en 'Tunisie'")
cov["Pays"] = "Tunisie"
cov["Year"] = pd.to_numeric(cov["Year"], errors="coerce").astype("Int64")
cov["cle_etab"] = cov["Etablissement"].map(norm_key)

# Normalisation gouvernorat
gouv_avant = cov["Gouvernorat"].copy()
cov["gouvernorat"] = cov["Gouvernorat"].map(lambda g: GOUV_MAP.get(norm_key(g), str(g).title()))
log_dq("df_couverture", "Gouvernorats avec fautes/variantes (26 -> 24)", (gouv_avant.str.lower() != cov["gouvernorat"].str.lower()).sum(), "Normalisé sur les 24 gouvernorats")

# Normalisation connexion (0/1) et zone (Urbaine/Rurale)
cov["est_connecte"] = cov["Connexion de l'etablissement"].map(
    lambda v: np.nan if pd.isna(v) else (0 if "non" in norm_key(v) else 1)
)
cov["qualification_zone"] = cov["Qualification"].map(
    lambda v: "Non renseignée" if pd.isna(v) else ("Rurale" if norm_key(v).startswith("rural") else "Urbaine")
)

# Application de la règle métier de connectivité (connecté OU 4G -> Bonne ; sinon -> Mauvaise)
def calc_etat_connectivite(row):
    if row["est_connecte"] == 1:
        return "Bonne"
    couv_str = str(row["couverture d'internet"]) if pd.notna(row["couverture d'internet"]) else ""
    if "4G" in couv_str:
        return "Bonne"
    if pd.isna(row["est_connecte"]) and pd.isna(row["couverture d'internet"]):
        return "Non renseignée"
    return "Mauvaise"

cov["etat_connectivite"] = cov.apply(calc_etat_connectivite, axis=1)
log_dq("df_couverture", "Colonne source 'Connectivité' incomplète/aberrante (149 nulls)", 196, "Recalculé via règle métier (Bonne / Mauvaise / Non renseignée)")

# Dédoublonnage (établissement, année)
nb_dups = cov.duplicated(["cle_etab", "Year"]).sum()
log_dq("df_couverture", "Doublons (établissement, année)", nb_dups, "Première occurrence conservée")
cov = cov.drop_duplicates(["cle_etab", "Year"]).copy()

s_cov = cov[["cle_etab", "Etablissement", "Region_etablissement", "gouvernorat", "Pays", "Year",
             "est_connecte", "couverture d'internet", "qualification_zone", "etat_connectivite"]].rename(
    columns={"Year": "annee", "couverture d'internet": "couverture_internet", "Region_etablissement": "region"}
)

save_delta(s_cov, "silver_connectivite")

print("=== SILVER CONNECTIVITÉ CRÉÉ ===")
print("Répartition finale de etat_connectivite :")
print(s_cov["etat_connectivite"].value_counts())
print("\nAperçu de silver_connectivite :")
print(s_cov.head(5).to_string(index=False))

# COMMAND ----------

for nom, df in [("df_couverture", raw_cov), ("fichier_merged", raw_merged), ("Score_par_competence", raw_scores)]:
    cols_dates = [c for c in df.columns if df[c].astype(str).str.match(r"^\d{4}-\d{2}-\d{2}", na=False).any()]
    print(f"{nom:22s} -> Colonnes contenant des dates Excel : {cols_dates}")

# COMMAND ----------

# ==============================================================================
# COUCHE SILVER - FICHIER 2 (fichier_merged -> silver_candidats_taches)
# ==============================================================================

FUZZY_CUTOFF = 0.92

# 1. Fonctions de nettoyage spécifiques découvertes lors de l'audit
def key15(x):
    """Aligne les identifiants à 18 chiffres sur les 15 chiffres significatifs d'Excel."""
    if x is None or (not isinstance(x, str) and pd.isna(x)): return None
    return int(float(f"{float(x):.15g}"))

_DATE_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})")
def parse_excel_score(v):
    """Reconstruit les décimaux transformés en dates par Excel (jour + mois/10)."""
    if v is None or (not isinstance(v, str) and pd.isna(v)): return np.nan
    if isinstance(v, (dt.datetime, pd.Timestamp)): return round(v.day + v.month / 10.0, 1)
    s = str(v).strip()
    m = _DATE_RE.match(s)
    if m: return round(int(m.group(3)) + int(m.group(2)) / 10.0, 1)
    try: return float(s.replace(",", "."))
    except ValueError: return np.nan

def fix_broken_utf8(s):
    """Répare le caractère de remplacement '\ufffd' observé dans l'audit."""
    if not isinstance(s, str): return s
    s = s.strip()
    # Cas spécifiques observés dans l'audit
    s = s.replace("El-Gol\ufffd\ufffd\ufffd\ufffda", "El-Golâa").replace("El Gol\ufffd\ufffd\ufffd\ufffda", "El Golâa")
    s = re.sub(r"\ufffd+", "é", s)
    return s

# 2. Nettoyage de fichier_merged
COMP_SNAKE = {c: sanitize_col(c).lower() for c in COMP_COLS}

log_dq("fichier_merged", "Colonne parasite 'Unnamed: 9' ('foreign'/'paris')", len(raw_merged), "Colonne supprimée")
m = raw_merged.drop(columns=["Unnamed: 9"], errors="ignore").rename(columns={"code_zipe": "code_postal"}).copy()

log_dq("fichier_merged", "Pays non standard ('Tunis', 'Kelibia', 'Tunise')", (m["Pays"] != "Tunisie").sum(), "Uniformisé en 'Tunisie'")
m["Pays"] = "Tunisie"

for num_col in ["num_equipe", "Nombre_equipe", "Score_Total_equipe", "Score_task"]:
    m[num_col] = pd.to_numeric(m[num_col], errors="coerce")

# Reconstruction des dates Excel sur les 9 colonnes de compétences
nb_dates_m = sum(m[c].astype(str).str.match(r"^\d{4}-\d{2}-\d{2}").sum() for c in COMP_COLS)
for c in COMP_COLS:
    m[c] = m[c].map(parse_excel_score)
log_dq("fichier_merged", "Notes décimales converties en dates par Excel", nb_dates_m, "Reconstruites via jour + mois/10")
log_dq("fichier_merged", "Lignes sans exercice (Task vide)", m["Task"].isna().sum(), "Exclues des faits tâches, candidat conservé")
log_dq("fichier_merged", "Scores de tâche négatifs (-2.0)", (m["Score_task"] < 0).sum(), "Conservés et signalés")

# Réparation encodage établissements et régions
nb_etab_broken = m["Etablissement"].str.contains("\ufffd", na=False).sum()
m["Etablissement"] = m["Etablissement"].map(fix_broken_utf8)
log_dq("fichier_merged", "Établissements avec caractère corrompu '\\ufffd'", nb_etab_broken, "Caractères réparés (é / â)")

REGION_FIX = {"Ben Qrous": "Ben Arous", "Kasseren": "Kasserine", "route haffouz3100": "Kairouan"}
nb_reg_broken = m["Region_etablissement"].str.contains("\ufffd|Qrous|Kasseren|3100", regex=True, na=False).sum()
m["Region_etablissement"] = m["Region_etablissement"].map(fix_broken_utf8).replace(REGION_FIX)
log_dq("fichier_merged", "Régions corrompues ou fautes de frappe", nb_reg_broken, "Réparées et normalisées")

m["cle_etab_src"] = m["Etablissement"].map(norm_key)
m["cle_candidat"] = m["id_candidat"].map(key15)
m["Task"] = m["Task"].str.strip()

# 3. Rapprochement des établissements avec silver_connectivite (Fuzzy Matching)
cov_keys = list(s_cov["cle_etab"].unique())
etab_mapping, rapprochement_rows = {}, []

for k in sorted(m["cle_etab_src"].unique()):
    if k in cov_keys:
        etab_mapping[k], score = k, 1.0
    else:
        matches = difflib.get_close_matches(k, cov_keys, n=1, cutoff=FUZZY_CUTOFF)
        etab_mapping[k] = matches[0] if matches else k
        score = round(difflib.SequenceMatcher(None, k, matches[0]).ratio(), 3) if matches else 0.0
    rapprochement_rows.append({"cle_src": k, "cle_cible": etab_mapping[k], "score_similarite": score})

df_rapprochement = pd.DataFrame(rapprochement_rows)
log_dq("fichier_merged", "Établissements sans correspondance dans connectivité", (df_rapprochement["score_similarite"] == 0).sum(), "Conservés sans historique connectivité")
log_dq("fichier_merged", "Établissements rapprochés par fuzzy matching (< 1.0)", ((df_rapprochement["score_similarite"] > 0) & (df_rapprochement["score_similarite"] < 1)).sum(), "Auditables dans silver_rapprochement_etab")

m["cle_etab"] = m["cle_etab_src"].map(etab_mapping)

s_perf = m.rename(columns=COMP_SNAKE).rename(columns={
    "Score_Total_equipe": "score_total_equipe",
    "Nombre_equipe": "nombre_equipe",
    "Task": "task",
    "Score_task": "score_task"
})[["id_candidat", "cle_candidat", "id_equipe", "num_equipe", "nombre_equipe",
    "score_total_equipe", "task", "score_task", "cle_etab", "Etablissement",
    "Region_etablissement", "code_postal"] + list(COMP_SNAKE.values())]

save_delta(s_perf, "silver_candidats_taches")
save_delta(df_rapprochement, "silver_rapprochement_etab")

print("=== SILVER CANDIDATS & TÂCHES CRÉÉ ===")
print("Rapprochements flous (0 < score < 1) à contrôler :")
print(df_rapprochement[(df_rapprochement["score_similarite"] > 0) & (df_rapprochement["score_similarite"] < 1)].to_string(index=False))
print("\nÉtablissements sans correspondance connectivité (score == 0) :")
print(df_rapprochement[df_rapprochement["score_similarite"] == 0].to_string(index=False))

# COMMAND ----------

# ==============================================================================
# COUCHE SILVER - FICHIER 3, RÉFÉRENTIEL ÉTABLISSEMENTS & AUDIT DQ
# ==============================================================================

# 1. Référentiel hiérarchique des compétences (en-têtes lignes 0, 1, 2 de Score_par_competenceFinal)
hdr_clean = raw_headers.copy()
hdr_clean.iloc[0, 1:] = hdr_clean.iloc[0, 1:].ffill()  # Propagation des cellules fusionnées ("Experimental Design")

df_mapping_sr = pd.DataFrame([
    (
        str(hdr_clean.iloc[2, idx]).strip(),
        str(hdr_clean.iloc[0, idx]).strip(),
        str(hdr_clean.iloc[1, idx]).strip()
    )
    for idx in range(1, len(COMP_COLS) + 1)
], columns=["competence_ct", "categorie_sr", "sous_competence_sr"])

log_dq("Score_par_competenceFinal", "Cellules fusionnées en-tête Raisonnement Scientifique", 2, "Propagées via forward-fill (.ffill)")

# 2. Nettoyage des scores par compétence au niveau candidat
sc = raw_scores.copy()
sc["cle_candidat"] = sc["id_candidat"].map(key15)
log_dq("Score_par_competenceFinal", "Identifiants candidats tronqués à 15 chiffres par Excel", len(sc), "Alignés via clé 15 chiffres significatifs (key15)")

# Comptage exact des dates Excel (format YYYY-MM-DD uniquement, sans compter les scores négatifs)
nb_dates_sc = sum(sc[c].astype(str).str.match(r"^\d{4}-\d{2}-\d{2}", na=False).sum() for c in COMP_COLS)
log_dq("Score_par_competenceFinal", "Notes décimales converties en dates par Excel", nb_dates_sc, "Reconstruites via jour + mois/10")

# Dé-pivotage (9 colonnes -> format long candidat x compétence)
sc_long = sc.melt(id_vars=["cle_candidat"], value_vars=COMP_COLS, var_name="competence_ct", value_name="score_competence")
sc_long["score_competence"] = sc_long["score_competence"].map(parse_excel_score)

# 3. Référentiel unifié des établissements (Union fichier_merged + df_couverture)
last_cov_pd = s_cov.sort_values("annee").groupby("cle_etab").tail(1).set_index("cle_etab")
src_etab_pd = s_perf.drop_duplicates("cle_etab").set_index("cle_etab")

etab_rows = []
for k in sorted(set(src_etab_pd.index) | set(last_cov_pd.index)):
    in_s, in_c = k in src_etab_pd.index, k in last_cov_pd.index
    nom = src_etab_pd.at[k, "Etablissement"] if in_s else last_cov_pd.at[k, "Etablissement"]
    region = last_cov_pd.at[k, "region"] if in_c else src_etab_pd.at[k, "Region_etablissement"]
    gouv = last_cov_pd.at[k, "gouvernorat"] if in_c else GOUV_MAP.get(norm_key(region), "Non renseigné")
    cp = src_etab_pd.at[k, "code_postal"] if (in_s and pd.notna(src_etab_pd.at[k, "code_postal"])) else None
    etab_rows.append({
        "cle_etab": k,
        "nom_etablissement": nom,
        "region": region,
        "gouvernorat": gouv,
        "pays": "Tunisie",
        "code_postal": str(cp) if cp else None,
        "a_des_scores": in_s,
        "a_connectivite": in_c
    })

s_etab = pd.DataFrame(etab_rows)
s_dq = pd.DataFrame(dq_logs)

# Sauvegarde des tables Silver restantes
save_delta(df_mapping_sr, "silver_mapping_competences")
save_delta(sc_long, "silver_competences_candidat")
save_delta(s_etab, "silver_etablissements")
save_delta(s_dq, "silver_dq_log")

print("=== COUCHE SILVER 100 % TERMINÉE ===")
print(f"• silver_mapping_competences  : {len(df_mapping_sr)} lignes")
print(f"• silver_competences_candidat : {len(sc_long)} lignes")
print(f"• silver_etablissements       : {len(s_etab)} établissements unifiés")
print("\n=== JOURNAL D'AUDIT QUALITÉ (silver_dq_log) ===")
display(spark.table(f"{SCHEMA}.silver_dq_log"))

# COMMAND ----------

# ==============================================================================
# COUCHE GOLD - PARTIE 1 (Création des 6 Tables de Dimensions)
# ==============================================================================

def tbl(name: str):
    return spark.table(f"{SCHEMA}.{name}")

def add_sk(df, key_name: str, order_cols: list):
    """Génère une clé de substitution entière déterministe (1, 2, 3...)."""
    return df.withColumn(key_name, F.row_number().over(W.orderBy(*order_cols)))

perf = tbl("silver_candidats_taches")
etab = tbl("silver_etablissements")
cov_s = tbl("silver_connectivite")
mapping = tbl("silver_mapping_competences")

# 1. dim_temps : uniquement les années réellement présentes dans les données (2016 et 2017)
dim_temps = (
    cov_s.select(F.col("annee").alias("annee_key")).distinct()
    .filter("annee_key is not null")
    .withColumn("libelle_annee", F.concat(F.lit("Année "), F.col("annee_key")))
    .orderBy("annee_key")
)

# 2. dim_etablissement (incluant la localisation et le dernier état de connectivité connu)
last_cov = (
    cov_s.withColumn("rn", F.row_number().over(W.partitionBy("cle_etab").orderBy(F.col("annee").desc())))
    .filter("rn = 1")
    .select(
        "cle_etab",
        F.col("annee").alias("annee_derniere_connectivite"),
        F.col("est_connecte").alias("connecte_recent"),
        F.col("couverture_internet").alias("couverture_recente"),
        F.col("qualification_zone"),
        F.col("etat_connectivite").alias("etat_connectivite_recent")
    )
)
dim_etablissement = add_sk(etab.join(last_cov, "cle_etab", "left"), "etablissement_key", ["cle_etab"])

# 3. dim_tache (avec le score maximal observé par exercice pour normaliser le taux de réussite)
dim_tache = add_sk(
    perf.filter("task is not null")
        .groupBy(F.col("task").alias("nom_tache"))
        .agg(F.max("score_task").alias("score_max_exercice")),
    "tache_key",
    ["nom_tache"]
)

# 4. dim_competence (hiérarchie Raisonnement Scientifique -> Pensée Informatique)
dim_competence = add_sk(mapping, "competence_key", ["competence_ct"])

# 5. dim_equipe
dim_equipe = add_sk(
    perf.select("id_equipe", "num_equipe", "nombre_equipe").distinct(),
    "equipe_key",
    ["id_equipe"]
)

# 6. dim_candidat
dim_candidat = add_sk(
    perf.select("id_candidat", "cle_candidat").distinct(),
    "candidat_key",
    ["id_candidat"]
)

# Sauvegarde des 6 dimensions en tables Delta Gold
dims = {
    "dim_temps": dim_temps,
    "dim_etablissement": dim_etablissement,
    "dim_tache": dim_tache,
    "dim_competence": dim_competence,
    "dim_equipe": dim_equipe,
    "dim_candidat": dim_candidat
}

print("=== DIMENSIONS GOLD CRÉÉES (100 % basées sur les données réelles) ===")
for name, df in dims.items():
    save_delta(df, name, is_pandas=False)
    print(f"• {name:20s} : {spark.table(f'{SCHEMA}.{name}').count()} lignes")

# COMMAND ----------

# ==============================================================================
# COUCHE GOLD - PARTIE 2 (Les 5 Tables de Faits & Contrôle Intégrité)
# ==============================================================================

dim_etab_g = tbl("dim_etablissement")
dim_tache_g = tbl("dim_tache")
dim_comp_g = tbl("dim_competence")
dim_eq_g = tbl("dim_equipe")
dim_cand_g = tbl("dim_candidat")
sc_cand_s = tbl("silver_competences_candidat")

# 1. fact_connectivite (Grain : Etablissement x Annee)
fact_connectivite = (
    cov_s.join(dim_etab_g.select("cle_etab", "etablissement_key"), "cle_etab", "inner")
         .select(
             "etablissement_key",
             F.col("annee").alias("annee_key"),
             "est_connecte",
             "couverture_internet",
             "qualification_zone",
             "etat_connectivite"
         )
)

# 2. fact_score_equipe (Grain : Equipe - sans double comptage pour les binômes)
fact_score_equipe = (
    perf.select("id_equipe", "cle_etab", "nombre_equipe", "score_total_equipe").distinct()
        .join(dim_eq_g.select("id_equipe", "equipe_key"), "id_equipe", "inner")
        .join(dim_etab_g.select("cle_etab", "etablissement_key"), "cle_etab", "inner")
        .select("equipe_key", "etablissement_key", "nombre_equipe", "score_total_equipe")
)

# 3. fact_score_tache (Grain : Equipe x Tache)
fact_score_tache = (
    perf.filter("task is not null")
        .select("id_equipe", "cle_etab", "task", "score_task").distinct()
        .join(dim_eq_g.select("id_equipe", "equipe_key"), "id_equipe", "inner")
        .join(dim_etab_g.select("cle_etab", "etablissement_key"), "cle_etab", "inner")
        .join(dim_tache_g.select(F.col("nom_tache").alias("task"), "tache_key", "score_max_exercice"), "task", "inner")
        .withColumn("taux_reussite", F.round(F.col("score_task") / F.col("score_max_exercice"), 4))
        .select("equipe_key", "etablissement_key", "tache_key", F.col("score_task").alias("score_tache"), "taux_reussite")
)

# 4. fact_competence_tache (Grain : Equipe x Tache x Competence CT)
perf_tache_uniq = perf.filter("task is not null").dropDuplicates(["id_equipe", "task"])
stack_expr = "stack(9, " + ", ".join([f"'{c}', {sanitize_col(c).lower()}" for c in COMP_COLS]) + ") as (competence_ct, score_competence)"

fact_competence_tache = (
    perf_tache_uniq.selectExpr("id_equipe", "cle_etab", "task", stack_expr)
                   .join(dim_eq_g.select("id_equipe", "equipe_key"), "id_equipe", "inner")
                   .join(dim_etab_g.select("cle_etab", "etablissement_key"), "cle_etab", "inner")
                   .join(dim_tache_g.select(F.col("nom_tache").alias("task"), "tache_key"), "task", "inner")
                   .join(dim_comp_g.select("competence_ct", "competence_key"), "competence_ct", "inner")
                   .select("equipe_key", "etablissement_key", "tache_key", "competence_key", "score_competence")
)

# 5. fact_competence_candidat (Grain : Candidat x Competence CT)
cand_etab_bridge = perf.select("cle_candidat", "cle_etab").distinct()

fact_competence_candidat = (
    sc_cand_s.join(dim_cand_g.select("cle_candidat", "candidat_key"), "cle_candidat", "inner")
             .join(cand_etab_bridge, "cle_candidat", "left")
             .join(dim_etab_g.select("cle_etab", "etablissement_key"), "cle_etab", "left")
             .join(dim_comp_g.select("competence_ct", "competence_key"), "competence_ct", "inner")
             .select("candidat_key", "etablissement_key", "competence_key", "score_competence")
)

# Sauvegarde des 5 tables de faits en Delta Gold
facts = {
    "fact_connectivite": fact_connectivite,
    "fact_score_equipe": fact_score_equipe,
    "fact_score_tache": fact_score_tache,
    "fact_competence_tache": fact_competence_tache,
    "fact_competence_candidat": fact_competence_candidat
}

print("=== TABLES DE FAITS GOLD CRÉÉES ===")
for name, df in facts.items():
    save_delta(df, name, is_pandas=False)
    print(f"• {name:26s} : {spark.table(f'{SCHEMA}.{name}').count()} lignes")

# Contrôles d'intégrité référentielle (0 clé orpheline autorisée)
print("\n=== CONTRÔLES D'INTÉGRITÉ RÉFÉRENTIELLE ===")
orphans_cand = spark.table(f"{SCHEMA}.fact_competence_candidat").filter("candidat_key is null or competence_key is null").count()
orphans_eq = spark.table(f"{SCHEMA}.fact_score_tache").filter("equipe_key is null or tache_key is null or etablissement_key is null").count()
print(f"• Clés orphelines dans fact_competence_candidat : {orphans_cand}")
print(f"• Clés orphelines dans fact_score_tache         : {orphans_eq}")