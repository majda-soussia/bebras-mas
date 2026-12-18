# Databricks notebook source
print(len(dbutils.secrets.get("bebras-mas", "pseudo-key")))

# COMMAND ----------

print(spark.sql("SELECT current_user(), current_catalog()").collect())
display(spark.sql("SHOW SCHEMAS IN workspace"))

# COMMAND ----------

for s in ["bebras_bronze", "bebras_silver", "bebras_gold", "bebras_audit", "bebras_protected"]:
    try:
        print(s, "->", [t.tableName for t in spark.sql(f"SHOW TABLES IN workspace.{s}").collect()])
    except Exception as e:
        print(s, "-> ABSENT")

# COMMAND ----------

display(spark.sql("SELECT run_id, timestamp, agent_name, step, status, details FROM workspace.bebras_audit.agent_logs ORDER BY timestamp DESC LIMIT 20"))
display(spark.sql("LIST '/Volumes/workspace/bebras_raw/landing_zone/'"))

# COMMAND ----------

display(spark.table("workspace.bebras_gold.gold_kpi_synthese_gouvernorat"))
display(spark.table("workspace.bebras_audit.imputation_benchmark"))

# COMMAND ----------

display(spark.sql("""
SELECT source_origine, COUNT(DISTINCT etablissement_id) AS nb_pseudonymes
FROM workspace.bebras_protected.mapping_etablissements
GROUP BY source_origine
"""))
display(spark.sql("""
SELECT COUNT(*) AS nb_dans_une_seule_source FROM (
  SELECT etablissement_id FROM workspace.bebras_protected.mapping_etablissements
  GROUP BY etablissement_id HAVING COUNT(DISTINCT source_origine) = 1)
"""))

# COMMAND ----------

import difflib
m = spark.table("workspace.bebras_protected.mapping_etablissements") \
         .select("etablissement_id", "nom_canonique_protege").distinct().toPandas()
rows = m.values.tolist()
paires = []
for i in range(len(rows)):
    for j in range(i + 1, len(rows)):
        s = difflib.SequenceMatcher(None, rows[i][1], rows[j][1]).ratio()
        if s >= 0.88 and rows[i][0] != rows[j][0]:
            paires.append((round(s, 2), rows[i][0], rows[j][0]))
print(len(paires), "paires suspectes")
if paires:
    display(spark.createDataFrame(sorted(paires, reverse=True)[:20], ["similarite", "id_1", "id_2"]))

# COMMAND ----------

import re
from pyspark.sql import functions as F

noms = [r[0] for r in spark.table("workspace.bebras_protected.mapping_etablissements")
        .select("nom_brut_source").distinct().collect() if r[0] and len(r[0].strip()) >= 6]
pattern = "|".join(re.escape(n.lower().strip()) for n in noms)

fuites = []
for schema in ["bebras_bronze", "bebras_silver", "bebras_gold", "bebras_audit"]:
    for t in spark.sql(f"SHOW TABLES IN workspace.{schema}").collect():
        full = f"workspace.{schema}.{t.tableName}"
        df = spark.table(full)
        for c, typ in df.dtypes:
            if typ == "string" and df.filter(F.lower(F.col(c)).rlike(pattern)).limit(1).count():
                fuites.append((full, c))
print("FUITES DÉTECTÉES :", fuites if fuites else "aucune")

# COMMAND ----------

eq = spark.table("workspace.bebras_bronze.raw_equipes").select("id_candidat").distinct()
comp = spark.table("workspace.bebras_bronze.raw_competences").select("id_candidat").distinct()
print(eq.count(), comp.count(), eq.intersect(comp).count())

# COMMAND ----------

spark.sql("DROP TABLE IF EXISTS workspace.bebras_bronze.raw_competences")

# COMMAND ----------

eq = spark.table("workspace.bebras_bronze.raw_equipes").select("id_candidat").distinct()
comp = spark.table("workspace.bebras_bronze.raw_competences").select("id_candidat").distinct()
print(eq.count(), comp.count(), eq.intersect(comp).count())

# COMMAND ----------

display(spark.sql("""
SELECT code_colonne,
       ROUND(100 * AVG(CAST(est_impute_cellule AS INT)), 2) AS pct_impute
FROM workspace.bebras_silver.silver_competences_imputation_map
GROUP BY code_colonne
ORDER BY pct_impute DESC
"""))

display(spark.sql("""
SELECT run_id, status, details
FROM workspace.bebras_audit.agent_logs
WHERE agent_name = 'Agent_Quality_Imputation'
ORDER BY timestamp DESC
LIMIT 1
"""))

# COMMAND ----------

display(spark.sql("""
SELECT exigence, controle, valeur_observee, statut
FROM workspace.bebras_audit.governance_qa_report
WHERE run_id = (SELECT run_id FROM workspace.bebras_audit.governance_qa_report
                ORDER BY timestamp DESC LIMIT 1)
"""))

# COMMAND ----------

import pandas as pd, re

base = "/Volumes/workspace/bebras_raw/landing_zone/"
eq = pd.read_csv(base + "fichier_merged.csv", sep=";", dtype=str, encoding="utf-8-sig")
comp = pd.read_csv(base + "Score_par_competenceFinal.csv", sep=";", dtype=str, encoding="utf-8-sig").iloc[2:]

a = eq["id_candidat"].dropna().str.strip()
b = comp.iloc[:, 0].dropna().str.strip()

for nom, s in [("equipes", a), ("competences", b)]:
    print(nom, s.map(lambda v: re.sub(r"\d", "9", v)).value_counts().head().to_dict())

def cle(v):
    try:
        return f"{float(v.replace(',', '.')):.15g}"
    except ValueError:
        return v

A, B = set(a.map(cle)), set(b.map(cle))
print("seulement equipes :", len(A - B), "| seulement competences :", len(B - A))

# COMMAND ----------

dernier = spark.sql("""
SELECT run_id FROM workspace.bebras_audit.governance_qa_report
ORDER BY timestamp DESC LIMIT 1
""").first()["run_id"]
print(dernier)

for r in spark.table("workspace.bebras_audit.governance_qa_report") \
              .filter(f"run_id = '{dernier}' AND statut = 'FAIL'").collect():
    print(r["exigence"], "|", r["controle"])
    print("   observé :", r["valeur_observee"])
    print("   attendu :", r["valeur_attendue"])

# COMMAND ----------

eq = spark.table("workspace.bebras_bronze.raw_equipes").select("id_candidat").distinct()
comp = spark.table("workspace.bebras_bronze.raw_competences").select("id_candidat").distinct()
print(eq.count(), comp.count(), eq.intersect(comp).count())

# COMMAND ----------

import pandas as pd, re, unicodedata
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.metrics.pairwise import cosine_similarity

m = spark.table("workspace.bebras_protected.mapping_etablissements").toPandas()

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
    s = " ".join(re.sub(r"[^a-z0-9]+", " ", s).split())
    for court, long in [("lyc", "lycee"), ("coll", "college"), ("prep", "preparatoire"), ("inst", "institut")]:
        s = re.sub(rf"\b{court}\b", long, s)
    return s

m["propre"] = m["nom_brut_source"].map(normaliser)
g = m.groupby("etablissement_id", as_index=False).agg(
    nom=("propre", "first"),
    sources=("source_origine", lambda s: "+".join(sorted({x.replace("raw_", "") for x in s}))))
g = g[g["nom"] != "etablissement inconnu"].reset_index(drop=True)

X = TfidfVectorizer(analyzer="char_wb", ngram_range=(2, 4)).fit_transform(g["nom"])
S = cosine_similarity(X)
paires = []
for i in range(len(g)):
    for j in range(i + 1, len(g)):
        if S[i, j] >= 0.80:
            paires.append({
                "id_a": g.etablissement_id[i], "id_b": g.etablissement_id[j],
                "score": round(float(S[i, j]), 3),
                "identiques_apres_reparation": g.nom[i] == g.nom[j],
                "numeros_differents": re.findall(r"\d+", g.nom[i]) != re.findall(r"\d+", g.nom[j]),
                "sources_a": g.sources[i], "sources_b": g.sources[j]})

print("pseudonymes :", len(g))
print("noms bruts avec encodage casse :", int(m["nom_brut_source"].str.contains("Ã|\ufffd").sum()))
print(g["sources"].value_counts().to_dict())
print("paires a examiner :", len(paires))
if paires:
    print(pd.DataFrame(paires).sort_values("score", ascending=False).to_string(index=False))

# COMMAND ----------

from databricks.sdk import WorkspaceClient
w = WorkspaceClient()

candidats = [
    "databricks-meta-llama-3-3-70b-instruct",
    "databricks-gpt-oss-120b",
    "databricks-gpt-oss-20b",
    "databricks-gemma-3-12b",
]

for nom in candidats:
    try:
        w.api_client.do("POST", f"/serving-endpoints/{nom}/invocations", body={
            "messages": [{"role": "user", "content": "Réponds seulement : OK"}],
            "max_tokens": 50})
        print("DISPONIBLE :", nom)
    except Exception as e:
        print("REFUSE    :", nom, "|", str(e)[:150])