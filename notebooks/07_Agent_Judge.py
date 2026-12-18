# Databricks notebook source
import json, re
from datetime import datetime
from databricks.sdk import WorkspaceClient

MODELE, VERSION = "databricks-gpt-oss-120b", "juge_v1"
QUESTION = "Quel est le score moyen des équipes par gouvernorat ?"
REFERENCE = """
SELECT d.gouvernorat, ROUND(AVG(f.score_total_equipe), 2) AS score_moyen,
       COUNT(DISTINCT f.etablissement_id) AS nb_etablissements,
       COUNT(DISTINCT f.id_equipe) AS nb_equipes
FROM workspace.bebras_gold.fact_score_equipe f
JOIN workspace.bebras_gold.dim_etablissement d ON f.etablissement_id = d.etablissement_id
GROUP BY d.gouvernorat
HAVING COUNT(DISTINCT f.etablissement_id) >= 5
"""

def lignes(df):
    def norme(v):
        try:
            return f"{float(v):.2f}"
        except (TypeError, ValueError):
            return str(v)
    return sorted(tuple(sorted(norme(v) for v in r)) for r in df.itertuples(index=False))

ref = spark.sql(REFERENCE).toPandas()
essais = (spark.table("workspace.bebras_audit.agent_exchanges")
          .filter(f"question = '{QUESTION}' AND statut = 'OK'")
          .orderBy("timestamp").collect())

PROMPT = """Tu es un juge indépendant de réponses BI. Compare la réponse évaluée à la référence.
correct : même niveau de regroupement et mêmes chiffres. partiel : en partie juste. faux : ne répond pas à la question.
Le tri ne compte pas. Réponds uniquement en JSON : {"verdict": "...", "justification": "..."}"""

for e in essais:
    res = spark.sql(e["sql"]).limit(100).toPandas()
    identiques = lignes(res) == lignes(ref)
    dossier = (f"Question : {QUESTION}\nSQL de référence : {REFERENCE}\nSQL évalué : {e['sql']}\n"
               f"Lignes référence : {len(ref)}, lignes évaluées : {len(res)}\n"
               f"Résultats identiques (vérifié par code) : {identiques}")
    rep = WorkspaceClient().api_client.do("POST", f"/serving-endpoints/{MODELE}/invocations", body={
        "messages": [{"role": "system", "content": PROMPT}, {"role": "user", "content": dossier}],
        "max_tokens": 2000, "temperature": 0})
    texte = rep["choices"][0]["message"]["content"]
    if isinstance(texte, list):
        texte = "".join(b.get("text", "") for b in texte if b.get("type") == "text")
    avis = json.loads(re.search(r"\{.*\}", texte, re.S).group(0))
    print(e["prompt_version"], "| identiques :", identiques, "|", avis["verdict"], "|", avis["justification"])
    spark.createDataFrame([(datetime.now().isoformat(), VERSION, MODELE, e["prompt_version"], QUESTION,
                            str(identiques), avis["verdict"], avis["justification"])],
        "timestamp string, prompt_version string, modele string, version_analyste string, question string, "
        "identiques string, verdict string, justification string"
    ).write.mode("append").saveAsTable("workspace.bebras_audit.agent_evaluations")