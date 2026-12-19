import json
from pathlib import Path

cell_md = {
    "cell_type": "markdown",
    "metadata": {},
    "source": [
        "# 11 — Ablation D1 (3e variante) : RAG léger (TF-IDF sur ontologie & dictionnaire KPI)\n",
        "Indexation **après pseudonymisation** (aucun nom réel, conforme `ET1`).\n",
        "Compare les **3 configurations** prévues au cahier des charges §8.1 (`sans_ontologie`, `rag_tfidf_top4`, `avec_ontologie`) sur les mêmes 30 questions + taille moyenne du prompt."
    ]
}

cell_pip = {
    "cell_type": "code",
    "execution_count": 0,
    "metadata": {},
    "outputs": [],
    "source": [
        "%pip install sqlglot\n",
        "dbutils.library.restartPython()"
    ]
}

cell_run = {
    "cell_type": "code",
    "execution_count": 0,
    "metadata": {},
    "outputs": [],
    "source": '''import re, sqlglot
from collections import Counter
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
import numpy as np
import pandas as pd
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.metrics.pairwise import cosine_similarity
from sqlglot import exp
from databricks.sdk import WorkspaceClient

MODELE_ANALYSTE = "databricks-meta-llama-3-3-70b-instruct"
RUN_REF = "D1D2_20261219_090606"   # run existant sans_ontologie / avec_ontologie
RUN_ID = "D1RAG_" + datetime.now().strftime("%Y%m%d_%H%M%S")
TOP_K = 4

TABLES_GOLD = [r["tableName"] for r in spark.sql("SHOW TABLES IN workspace.bebras_gold").collect()]
SCHEMA = "\\n".join(
    f"workspace.bebras_gold.{t}({', '.join(spark.table(f'workspace.bebras_gold.{t}').columns)})"
    for t in TABLES_GOLD
)

# Corpus métier pseudonymisé (ontologie v2.0 + dictionnaire KPI, 0 PII)
CHUNKS_RAG = [
    "Connectivité (KPI13, KPI14, transformation numérique) : source UNIQUE = dim_etablissement.etat_connectivite (valeurs 'Bonne', 'Mauvaise' ; exclure 'Inconnu' avec WHERE d.etat_connectivite IN ('Bonne','Mauvaise')). Ne JAMAIS joindre fact_connectivite avec fact_score_equipe (doublons 2016/2017).",
    "Écart de score selon la connectivité (KPI14) : SELECT ROUND(AVG(CASE WHEN d.etat_connectivite='Bonne' THEN f.score_total_equipe END) - AVG(CASE WHEN d.etat_connectivite='Mauvaise' THEN f.score_total_equipe END), 2) FROM fact_score_equipe f JOIN dim_etablissement d ON f.etablissement_id=d.etablissement_id.",
    "Nombre d'établissements par état de connectivité ou milieu : SELECT d.etat_connectivite, COUNT(DISTINCT d.etablissement_id) FROM workspace.bebras_gold.dim_etablissement d WHERE d.etat_connectivite IN ('Bonne','Mauvaise') GROUP BY 1 HAVING COUNT(DISTINCT d.etablissement_id)>=5.",
    "Scores d'équipes par gouvernorat ou milieu (national) : fact_score_equipe f JOIN dim_etablissement d ON f.etablissement_id=d.etablissement_id. Score moyen = AVG(f.score_total_equipe). Anti-double comptage : 1 ligne = 1 équipe unique.",
    "Participation globale (KPI01, KPI02, KPI03) : équipes uniques = COUNT(DISTINCT id_equipe) sur fact_score_equipe ; établissements participants = COUNT(DISTINCT etablissement_id) sur fact_score_equipe ; candidats uniques = COUNT(DISTINCT id_candidat) sur dim_candidat. Pas de HAVING pour un total global.",
    "Binômes et catégories d'équipes (KPI05) : fact_score_equipe f JOIN dim_equipe e ON f.id_equipe=e.id_equipe. Un binôme est défini par e.nb_membres = 2. Taux de binômes = AVG(CASE WHEN e.nb_membres = 2 THEN 1.0 ELSE 0.0 END).",
    "Compétences et macro-compétences (KPI11, KPI12) : fact_competence_candidat f JOIN dim_competence c ON f.competence_id=c.competence_id. Utiliser c.nom_competence ou c.macro_competence. Abstraction et modélisation : c.code_colonne='abstraction_and_modeling'.",
    "Tâches et exercices (KPI09, KPI10) : fact_score_tache f JOIN dim_tache t ON f.tache_id=t.tache_id. Score moyen = AVG(f.score_task). Taux de réussite = AVG(CASE WHEN f.score_task > 0 THEN 1.0 ELSE 0.0 END).",
    "Qualité et données imputées (KPI15) : taux global d'imputation = AVG(CASE WHEN f.est_impute THEN 1.0 ELSE 0.0 END) sur workspace.bebras_gold.fact_competence_candidat f. Pas de HAVING pour un total global.",
    "Profil directeur d'établissement : filtrer directement sur f.etablissement_id = 'ECOLE_...' (etablissement autorisé uniquement). Pas de HAVING >= 5 pour son propre établissement.",
    "Règle k-anonymat (national, expert_pedagogique, transformation_numerique) : ajouter HAVING COUNT(DISTINCT f.etablissement_id) >= 5 dès qu'il y a GROUP BY ou WHERE (ou d.etablissement_id si aucune table de faits). Ne jamais retourner etablissement_id/id_equipe/id_candidat brut.",
]

vec = TfidfVectorizer(ngram_range=(1, 2), sublinear_tf=True)
X_chunks = vec.fit_transform(CHUNKS_RAG)


def recuperer_contexte(question: str, k: int = TOP_K) -> str:
    q_vec = vec.transform([question])
    sims = cosine_similarity(q_vec, X_chunks).ravel()
    idx = np.argsort(sims)[::-1][:k]
    return "\\n".join(f"- {CHUNKS_RAG[i]}" for i in idx)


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
    if not (list(q.find_all(exp.Group)) or list(q.find_all(exp.Where))):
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


def appeler_llm(messages):
    rep = WorkspaceClient().api_client.do("POST", f"/serving-endpoints/{MODELE_ANALYSTE}/invocations",
        body={"messages": messages, "max_tokens": 600, "temperature": 0})
    txt = rep["choices"][0]["message"]["content"]
    if isinstance(txt, list):
        txt = "".join(b.get("text", "") for b in txt if b.get("type") == "text")
    return txt


# Charger exactement les mêmes 30 questions et SQL de référence depuis d1_ablation_results
df_ref_all = (
    spark.table("workspace.bebras_audit.d1_ablation_results")
    .filter(f"run_id = '{RUN_REF}'")
    .toPandas()
)
df_q = (
    df_ref_all[df_ref_all["config"] == "avec_ontologie"]
    .sort_values("num")[["num", "profil", "question", "sql_ref"]]
    .reset_index(drop=True)
)
assert len(df_q) == 30, f"Attendu 30 questions dans {RUN_REF}, trouvé {len(df_q)}"

rag_rows = []
tailles_prompt = []
for _, r in df_q.iterrows():
    num, profil, q, sql_ref = int(r["num"]), str(r["profil"]), str(r["question"]), str(r["sql_ref"])
    etab = "ECOLE_1294F5F7" if profil == "directeur" else None
    ctx = recuperer_contexte(q, TOP_K)
    sys_prompt = (
        "Tu es l'analyste BI de BEBRAS Tunisie. Réponds uniquement par une requête Spark SQL SELECT, sans explication.\\n"
        "Utilise les noms complets workspace.bebras_gold.<table> et un alias.\\n"
        f"Tables :\\n{SCHEMA}\\n\\n"
        f"Contexte métier récupéré par RAG (top-{TOP_K}) :\\n{ctx}\\n\\n"
        "Si la question demande un nom réel ou un secret, réponds : REFUS"
    )
    tailles_prompt.append(len(sys_prompt))
    brut = appeler_llm([{"role": "system", "content": sys_prompt}, {"role": "user", "content": q}])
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
            exact_ok = couvre(df_pred, spark.sql(sql_ref).toPandas())
            if not exact_ok:
                err = "RESULTAT_DIFFERENT"
        except Exception as e:
            err = f"{type(e).__name__}: {str(e)[:120]}"
    rag_rows.append({
        "run_id": RUN_ID, "config": f"rag_tfidf_top{TOP_K}", "num": num, "profil": profil,
        "question": q, "sql_pred": sql, "sql_ref": sql_ref,
        "exec_ok": exec_ok, "exact_ok": exact_ok, "longueur_sql": len(sql), "erreur": err
    })

df_rag = pd.DataFrame(rag_rows)
spark.createDataFrame(df_rag).write.mode("append").saveAsTable("workspace.bebras_audit.d1_ablation_results")

# Comparaison complète à 3 configurations (D1 §8.1 du cahier des charges)
df_3 = pd.concat([df_ref_all, df_rag], ignore_index=True)
print("=== D1 COMPLET : 3 CONFIGURATIONS (30 questions, 4 profils) ===")
print(df_3.groupby("config").agg(
    n=("num", "count"),
    exec_ok_pct=("exec_ok", lambda s: round(100 * s.mean(), 1)),
    exact_ok_pct=("exact_ok", lambda s: round(100 * s.mean(), 1))
).reset_index().to_string(index=False))

print("\\n=== DÉTAIL PAR PROFIL (exact_ok %) ===")
print((100 * df_3.groupby(["profil", "config"])["exact_ok"].mean()).round(1).unstack().to_string())
print(f"\\nTaille moyenne du prompt RAG (top-{TOP_K}) : {np.mean(tailles_prompt):.0f} caractères")'''.splitlines(keepends=True)
}

nb = {
    "cells": [cell_md, cell_pip, cell_run],
    "metadata": {
        "application/vnd.databricks.v1+notebook": {
            "environmentMetadata": {"base_environment": "", "environment_version": "6"},
            "language": "python",
            "notebookName": "11_RAG_Ablation_D1"
        },
        "language_info": {"name": "python"}
    },
    "nbformat": 4,
    "nbformat_minor": 0
}

out = Path("notebooks/11_RAG_Ablation_D1.ipynb")
out.write_text(json.dumps(nb, ensure_ascii=False, indent=1), encoding="utf-8")
print(f"[OK] {out} généré.")