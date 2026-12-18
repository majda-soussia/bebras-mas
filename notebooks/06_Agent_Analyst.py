# Databricks notebook source
# MAGIC %pip install sqlglot
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

import re, sqlglot
from datetime import datetime
from sqlglot import exp
from databricks.sdk import WorkspaceClient

MODELE, VERSION = "databricks-meta-llama-3-3-70b-instruct", "analyste_v1"
noms = [t.name for t in spark.catalog.listTables("workspace.bebras_gold")]
schema = "\n".join(f"workspace.bebras_gold.{n}({', '.join(spark.table(f'workspace.bebras_gold.{n}').columns)})" for n in noms)

PROMPT = f"""Tu es l'analyste BI de BEBRAS Tunisie. Réponds uniquement par une requête Spark SQL SELECT, sans explication.
Utilise les noms complets des tables. N'invente aucune colonne. Ne compte pas deux fois une équipe.
Tables :
{schema}"""

def verifier_sql(sql):
    assert not re.search(r"(?i)\b(secret|try_secret|reflect|try_reflect|java_method|http_request|ai_\w+|read_\w+)\b", sql), "Fonction interdite"
    requetes = sqlglot.parse(sql, read="databricks")
    assert len(requetes) == 1 and isinstance(requetes[0], exp.Query), "Une seule requete SELECT"
    ctes = {c.alias for c in requetes[0].find_all(exp.CTE)}
    for t in requetes[0].find_all(exp.Table):
        if not t.db and t.name in ctes:
            continue
        assert t.catalog == "workspace" and t.db == "bebras_gold" and t.name in noms, f"Table interdite : {t.sql()}"
    assert not list(requetes[0].find_all(exp.Anonymous)), "Fonction inconnue"

def demander(question):
    rep = WorkspaceClient().api_client.do("POST", f"/serving-endpoints/{MODELE}/invocations", body={
        "messages": [{"role": "system", "content": PROMPT}, {"role": "user", "content": question}],
        "max_tokens": 600, "temperature": 0})
    sql = re.sub(r"```(sql)?", "", rep["choices"][0]["message"]["content"]).strip().rstrip(";")
    print(sql)
    statut = "OK"
    try:
        verifier_sql(sql)
        display(spark.sql(sql).limit(100))
    except Exception as e:
        statut = f"REFUS_OU_ERREUR : {type(e).__name__}"
        print(statut, str(e)[:300])
    spark.createDataFrame([(datetime.now().isoformat(), VERSION, MODELE, question, sql, statut)],
        "timestamp string, prompt_version string, modele string, question string, sql string, statut string"
    ).write.mode("append").saveAsTable("workspace.bebras_audit.agent_exchanges")

demander("Quel est le score moyen des équipes par gouvernorat ?")

# COMMAND ----------

VERSION = "analyste_v2"
PROMPT = PROMPT.split("\nRègles :")[0] + """
Règles :
- Groupe uniquement par les dimensions demandées dans la question.
- Pour toute agrégation, ajoute HAVING COUNT(DISTINCT etablissement_id) >= 5.
- Ne retourne jamais etablissement_id dans le résultat.
- Affiche nb_etablissements et nb_equipes, et trie par la mesure."""

demander("Quel est le score moyen des équipes par gouvernorat ?")

# COMMAND ----------

display(spark.sql("""
SELECT d.gouvernorat,
       ROUND(AVG(f.score_total_equipe), 2) AS score_moyen,
       COUNT(DISTINCT f.etablissement_id) AS nb_etablissements,
       COUNT(DISTINCT f.id_equipe) AS nb_equipes
FROM workspace.bebras_gold.fact_score_equipe f
JOIN workspace.bebras_gold.dim_etablissement d ON f.etablissement_id = d.etablissement_id
GROUP BY d.gouvernorat
HAVING COUNT(DISTINCT f.etablissement_id) >= 5
ORDER BY score_moyen DESC
"""))