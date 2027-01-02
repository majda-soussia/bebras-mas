import os
import re
import json
from datetime import datetime
from typing import Any

import sqlglot
from sqlglot import exp
from dotenv import load_dotenv
from databricks import sql
from mcp.server.mcpserver import MCPServer

load_dotenv()

mcp = MCPServer("BEBRAS-Tunisie-BI-MCP")

# Garde-fous de gouvernance (ET1, ET2, ET3)
CATALOG = os.getenv("DATABRICKS_CATALOG", "workspace")
ALLOWED_SCHEMAS = (f"{CATALOG}.bebras_gold", f"{CATALOG}.bebras_audit")
ALLOWED_SCHEMA_NAMES = {"bebras_gold", "bebras_audit"}
FORBIDDEN_TABLES = {"bebras_raw", "bebras_protected"}
FORBIDDEN_KEYWORDS = re.compile(
    r"\b(insert|update|delete|drop|alter|create|truncate|grant|revoke|merge|copy|bebras_raw|bebras_protected)\b",
    re.IGNORECASE,
)
REIDENTIFICATION_PATTERN = re.compile(
    r"(vrai\s+nom|nom\s+r[ée]el|identit[ée]|r[ée]-?identif|qui\s+est\s+ecole_|correspondance)",
    re.IGNORECASE,
)
K_THRESHOLD = int(os.getenv("K_ANONYMITY_THRESHOLD", "5"))
AUDIT_LOG_PATH = os.getenv("MCP_AUDIT_LOG", "mcp_access_audit.jsonl")
MAX_ROWS = 500


def _log_tool_call(tool_name: str, params: dict[str, Any], status: str, rows_returned: int = 0) -> None:
    """Journalise chaque appel d'outil MCP sans jamais enregistrer de PII (ET3)."""
    entry = {
        "timestamp": datetime.now().isoformat(),
        "tool": tool_name,
        "params": params,
        "status": status,
        "rows_returned": rows_returned,
    }
    with open(AUDIT_LOG_PATH, "a", encoding="utf-8") as f:
        f.write(json.dumps(entry, ensure_ascii=False) + "\n")


def _get_databricks_host() -> str:
    """Accepte DATABRICKS_SERVER_HOSTNAME (existant) ou DATABRICKS_HOST."""
    raw = os.getenv("DATABRICKS_SERVER_HOSTNAME") or os.getenv("DATABRICKS_HOST") or ""
    return raw.strip().replace("https://", "").replace("http://", "").rstrip("/")


def _query_databricks(query: str) -> list[dict[str, Any]]:
    """Exécute une requête SELECT strictement encadrée sur Gold / Audit (ET2)."""
    if FORBIDDEN_KEYWORDS.search(query):
        raise ValueError("Requête bloquée (ET2) : lecture seule autorisée sur bebras_gold et bebras_audit.")
    if not query.strip().lower().startswith("select"):
        raise ValueError("Seules les requêtes SELECT sont autorisées.")

    host = _get_databricks_host()
    http_path = os.getenv("DATABRICKS_HTTP_PATH")
    token = os.getenv("DATABRICKS_TOKEN")
    if not all([host, http_path, token]):
        raise RuntimeError(
            "Variables DATABRICKS_SERVER_HOSTNAME (ou DATABRICKS_HOST), "
            "DATABRICKS_HTTP_PATH ou DATABRICKS_TOKEN manquantes dans .env."
        )

    with sql.connect(
        server_hostname=host,
        http_path=http_path,
        access_token=token,
    ) as conn:
        with conn.cursor() as cursor:
            cursor.execute(query)
            if not cursor.description:
                return []
            cols = [desc[0] for desc in cursor.description]
            return [dict(zip(cols, row)) for row in cursor.fetchmany(MAX_ROWS)]


def _apply_k_anonymity(rows: list[dict[str, Any]], count_col: str = "nb_etablissements") -> list[dict[str, Any]]:
    """Masque les groupes de moins de K établissements pour éviter la ré-identification (ET1)."""
    filtered = []
    for row in rows:
        count = row.get(count_col)
        if count is not None and int(count) < K_THRESHOLD:
            filtered.append({
                "gouvernorat": row.get("gouvernorat", "Masqué"),
                "milieu": row.get("milieu", "Masqué"),
                "etat_connectivite": row.get("etat_connectivite", "Masqué"),
                "statut_confidentialite": f"AGRÉGÉ/MASQUÉ (k < {K_THRESHOLD} établissements)",
            })
        else:
            filtered.append(row)
    return filtered


def _validate_and_secure_sql(raw_sql: str, inject_k_anonymity: bool = True) -> str:
    """Valide l'AST via sqlglot (SELECT seul, schémas Gold/Audit) et injecte HAVING COUNT(DISTINCT etablissement_id) >= 5."""
    if REIDENTIFICATION_PATTERN.search(raw_sql):
        raise ValueError("Demande de ré-identification refusée (ET1).")

    statements = sqlglot.parse(raw_sql, read="databricks")
    if len(statements) != 1:
        raise ValueError("Une seule instruction SQL par appel est autorisée.")

    ast = statements[0]
    if not isinstance(ast, exp.Select):
        raise ValueError("Seules les requêtes SELECT en lecture seule sont autorisées.")

    forbidden_nodes = (
        exp.Insert, exp.Update, exp.Delete, exp.Drop,
        exp.Create, exp.Alter, exp.Merge, exp.Command,
    )
    if any(ast.find(node_type) for node_type in forbidden_nodes):
        raise ValueError("Instruction non autorisée (DML/DDL bloqué).")

    tables = list(ast.find_all(exp.Table))
    if not tables:
        raise ValueError("Aucune table source détectée dans la requête.")

    for table in tables:
        schema = (table.db or "").lower()
        table_name = (table.name or "").lower()
        if schema in FORBIDDEN_TABLES or table_name in FORBIDDEN_TABLES:
            raise ValueError(f"Accès interdit (ET1/ET2) : '{schema}.{table_name}' est protégé.")
        if schema and schema not in ALLOWED_SCHEMA_NAMES:
            raise ValueError(
                f"Schéma non autorisé : '{schema}'. Autorisés : {sorted(ALLOWED_SCHEMA_NAMES)}."
            )

    if inject_k_anonymity and ast.args.get("group"):
        having_expr = sqlglot.parse_one(
            f"COUNT(DISTINCT etablissement_id) >= {K_THRESHOLD}",
            read="databricks",
        )
        existing_having = ast.args.get("having")
        if existing_having:
            ast.set("having", exp.Having(this=exp.and_(existing_having.this, having_expr)))
        else:
            ast.set("having", exp.Having(this=having_expr))

    if not ast.args.get("limit"):
        ast = ast.limit(MAX_ROWS)

    return ast.sql(dialect="databricks")


# ==============================================================================
# TOOLS EXIGÉS ÉTAPE 5 (MCP AST + Rubin + Leak Scan)
# ==============================================================================

@mcp.tool()
def executer_sql_securise(requete_sql: str, appliquer_k_anonymat: bool = True) -> dict[str, Any]:
    """
    Exécute une requête SQL SELECT en lecture seule sur bebras_gold / bebras_audit.
    Valide l'AST via sqlglot (bloque DDL/DML et bebras_protected) et injecte
    automatiquement HAVING COUNT(DISTINCT etablissement_id) >= 5 si GROUP BY est présent.
    """
    try:
        secured_sql = _validate_and_secure_sql(requete_sql, inject_k_anonymity=appliquer_k_anonymat)
        rows = _query_databricks(secured_sql)
        _log_tool_call("executer_sql_securise", {"sql": secured_sql[:120]}, "OK", len(rows))
        return {
            "status": "OK",
            "sql_execute": secured_sql,
            "nb_lignes": len(rows),
            "donnees": rows,
        }
    except Exception as exc:
        _log_tool_call("executer_sql_securise", {"sql": requete_sql[:120]}, "BLOCKED_OR_ERROR", 0)
        return {"status": "BLOCKED_OR_ERROR", "erreur": str(exc)}


@mcp.tool()
def lire_kpi_rubin(filtre_gouvernorat: str = "") -> dict[str, Any]:
    """
    Lit les KPI agrégés avec diagnostic de stabilité d'imputation (règles de Rubin)
    depuis workspace.bebras_gold.gold_kpi_synthese_gouvernorat (filtre k >= 5 appliqué).
    """
    safe_gouv = re.sub(r"[^a-zA-ZÀ-ÿ\s\-]", "", filtre_gouvernorat).strip()
    where_clause = f"WHERE LOWER(gouvernorat) LIKE LOWER('%{safe_gouv}%')" if safe_gouv else ""
    q = f"""
    SELECT *
    FROM {CATALOG}.bebras_gold.gold_kpi_synthese_gouvernorat
    {where_clause}
    LIMIT 200
    """
    rows = _apply_k_anonymity(_query_databricks(q), count_col="nb_etablissements")
    _log_tool_call("lire_kpi_rubin", {"filtre_gouvernorat": safe_gouv}, "OK", len(rows))
    return {
        "source": f"{CATALOG}.bebras_gold.gold_kpi_synthese_gouvernorat",
        "nb_lignes": len(rows),
        "kpis": rows,
    }


@mcp.tool()
def statut_leak_scan() -> dict[str, Any]:
    """
    Retourne le dernier verdict de scan anti-fuite PII (ET1) et d'évaluation H2 (ET5)
    depuis bebras_audit.governance_qa_report et bebras_audit.pipeline_state.
    """
    qa_sql = f"""
    SELECT run_id, timestamp, exigence, controle, valeur_observee, statut
    FROM {CATALOG}.bebras_audit.governance_qa_report
    WHERE exigence IN ('ET1', 'ET5')
    ORDER BY timestamp DESC
    LIMIT 20
    """
    state_sql = f"""
    SELECT run_id, step, status, timestamp, details
    FROM {CATALOG}.bebras_audit.pipeline_state
    ORDER BY timestamp DESC
    LIMIT 10
    """
    qa_rows = _query_databricks(qa_sql)
    state_rows = _query_databricks(state_sql)
    all_pass = all(r.get("statut") == "PASS" for r in qa_rows) if qa_rows else False
    _log_tool_call("statut_leak_scan", {}, "OK", len(qa_rows))
    return {
        "leak_scan_global": "PASS" if all_pass else "ALERT",
        "controles_et1_et5": qa_rows,
        "derniers_etats_pipeline": state_rows,
    }


# ==============================================================================
# PROFIL 1 : RESPONSABLE NATIONAL DE L'ÉDUCATION
# ==============================================================================

@mcp.tool()
def get_kpi_globaux() -> dict[str, Any]:
    """Retourne les KPI nationaux globaux (candidats, équipes, score moyen, min, max)."""
    q = f"""
    SELECT
        COUNT(DISTINCT id_equipe) AS nb_equipes,
        ROUND(AVG(score_total_equipe), 2) AS score_moyen_equipe,
        MIN(score_total_equipe) AS score_min_equipe,
        MAX(score_total_equipe) AS score_max_equipe
    FROM {CATALOG}.bebras_gold.fact_score_equipe
    """
    q_cand = f"SELECT COUNT(DISTINCT id_candidat) AS nb_candidats FROM {CATALOG}.bebras_gold.dim_candidat"
    res = _query_databricks(q)[0]
    res["nb_candidats"] = _query_databricks(q_cand)[0]["nb_candidats"]
    _log_tool_call("get_kpi_globaux", {}, "OK", 1)
    return res


@mcp.tool()
def get_kpi_gouvernorat(gouvernorat: str = "") -> list[dict[str, Any]]:
    """Retourne la synthèse régionale par gouvernorat, milieu et connectivité (filtre k >= 5 appliqué)."""
    safe_gouv = re.sub(r"[^a-zA-ZÀ-ÿ\s\-]", "", gouvernorat).strip()
    where_clause = f"WHERE LOWER(gouvernorat) LIKE LOWER('%{safe_gouv}%')" if safe_gouv else ""
    q = f"""
    SELECT gouvernorat, milieu, etat_connectivite,
           nb_etablissements, nb_equipes,
           score_moyen_equipe, score_median_equipe, score_max_equipe
    FROM {CATALOG}.bebras_gold.gold_kpi_synthese_gouvernorat
    {where_clause}
    ORDER BY score_moyen_equipe DESC
    """
    rows = _apply_k_anonymity(_query_databricks(q), count_col="nb_etablissements")
    _log_tool_call("get_kpi_gouvernorat", {"gouvernorat": safe_gouv}, "OK", len(rows))
    return rows


@mcp.tool()
def get_top_bottom_equipes(limit: int = 10, mode: str = "top") -> list[dict[str, Any]]:
    """Retourne les meilleures ou moins bonnes équipes (pseudonymes EQP_ / ECOLE_ uniquement)."""
    n = max(1, min(int(limit), 50))
    order = "DESC" if mode.lower() == "top" else "ASC"
    q = f"""
    SELECT id_equipe, etablissement_id, score_total_equipe
    FROM {CATALOG}.bebras_gold.fact_score_equipe
    WHERE score_total_equipe IS NOT NULL
    ORDER BY score_total_equipe {order}
    LIMIT {n}
    """
    rows = _query_databricks(q)
    _log_tool_call("get_top_bottom_equipes", {"limit": n, "mode": mode}, "OK", len(rows))
    return rows


# ==============================================================================
# PROFIL 2 : DIRECTEUR D'ÉTABLISSEMENT
# ==============================================================================

@mcp.tool()
def get_etablissement_stats(etablissement_id: str) -> dict[str, Any]:
    """Retourne les statistiques agrégées d'un établissement par son pseudonyme (ECOLE_XXXXXXXX)."""
    if REIDENTIFICATION_PATTERN.search(etablissement_id) or not etablissement_id.startswith("ECOLE_"):
        _log_tool_call("get_etablissement_stats", {"etablissement_id": "BLOCKED"}, "REFUSED_ET1", 0)
        return {
            "error": "Accès refusé (ET1) : fournissez uniquement un pseudonyme valide (ex: ECOLE_XXXXXXXX). Aucune ré-identification n'est autorisée."
        }
    safe_id = re.sub(r"[^A-Z0-9_]", "", etablissement_id.upper())
    q = f"""
    SELECT
        e.etablissement_id,
        COUNT(DISTINCT f.id_equipe) AS nb_equipes,
        ROUND(AVG(f.score_total_equipe), 2) AS score_moyen,
        MAX(f.score_total_equipe) AS score_max
    FROM {CATALOG}.bebras_gold.dim_etablissement e
    LEFT JOIN {CATALOG}.bebras_gold.fact_score_equipe f
      ON e.etablissement_id = f.etablissement_id
    WHERE e.etablissement_id = '{safe_id}'
    GROUP BY e.etablissement_id
    """
    rows = _query_databricks(q)
    _log_tool_call("get_etablissement_stats", {"etablissement_id": safe_id}, "OK", len(rows))
    return rows[0] if rows else {"message": f"Aucun résultat pour {safe_id}."}


# ==============================================================================
# PROFIL 3 : EXPERT PÉDAGOGIQUE
# ==============================================================================

@mcp.tool()
def get_taches_difficiles(limit: int = 10) -> list[dict[str, Any]]:
    """Classe les exercices (Tasks) du score moyen le plus faible au plus élevé."""
    n = max(1, min(int(limit), 30))
    q = f"""
    SELECT tache_id, COUNT(*) AS nb_soumissions,
           ROUND(AVG(score_task), 2) AS score_moyen_tache
    FROM {CATALOG}.bebras_gold.fact_score_tache
    WHERE score_task IS NOT NULL
    GROUP BY tache_id
    ORDER BY score_moyen_tache ASC
    LIMIT {n}
    """
    rows = _query_databricks(q)
    _log_tool_call("get_taches_difficiles", {"limit": n}, "OK", len(rows))
    return rows


@mcp.tool()
def get_competences_stats() -> list[dict[str, Any]]:
    """Retourne la moyenne et le taux d'imputation des 9 compétences cognitives."""
    q = f"""
    SELECT c.nom_competence AS competence,
           c.macro_competence,
           COUNT(*) AS nb_candidats,
           ROUND(AVG(f.score_competence), 2) AS score_moyen,
           ROUND(100.0 * SUM(CASE WHEN f.est_impute THEN 1 ELSE 0 END) / COUNT(*), 2) AS taux_impute_pct
    FROM {CATALOG}.bebras_gold.fact_competence_candidat f
    JOIN {CATALOG}.bebras_gold.dim_competence c
      ON f.competence_id = c.competence_id
    GROUP BY c.nom_competence, c.macro_competence
    ORDER BY score_moyen ASC
    """
    rows = _query_databricks(q)
    _log_tool_call("get_competences_stats", {}, "OK", len(rows))
    return rows


# ==============================================================================
# PROFIL 4 : RESPONSABLE DE LA TRANSFORMATION NUMÉRIQUE
# ==============================================================================

@mcp.tool()
def get_connectivite_stats() -> list[dict[str, Any]]:
    """Compare le nombre d'établissements et le score moyen selon etat_connectivite (BR3)."""
    q = f"""
    SELECT etat_connectivite,
           SUM(nb_etablissements) AS total_etablissements,
           SUM(nb_equipes) AS total_equipes,
           ROUND(SUM(score_moyen_equipe * nb_equipes) / NULLIF(SUM(nb_equipes), 0), 2) AS score_moyen_pondere
    FROM {CATALOG}.bebras_gold.gold_kpi_synthese_gouvernorat
    GROUP BY etat_connectivite
    ORDER BY total_etablissements DESC
    """
    rows = _query_databricks(q)
    _log_tool_call("get_connectivite_stats", {}, "OK", len(rows))
    return rows


# ==============================================================================
# PROFIL 5 : AUDIT & GOUVERNANCE IA (BR8, ET1-ET5)
# ==============================================================================

@mcp.tool()
def get_audit_status() -> list[dict[str, Any]]:
    """Retourne les 10 dernières entrées du journal des agents (workspace.bebras_audit.agent_logs)."""
    q = f"""
    SELECT run_id, timestamp, agent_name, prompt_version, step, status, details
    FROM {CATALOG}.bebras_audit.agent_logs
    ORDER BY timestamp DESC
    LIMIT 10
    """
    rows = _query_databricks(q)
    _log_tool_call("get_audit_status", {}, "OK", len(rows))
    return rows


@mcp.tool()
def get_imputation_benchmark() -> list[dict[str, Any]]:
    """Retourne les résultats du benchmark d'imputation (MAE, RMSE, KS) depuis bebras_audit."""
    q = f"""
    SELECT run_id, methode_imputation, mae, rmse, ks_statistic, nb_valeurs_testees
    FROM {CATALOG}.bebras_audit.imputation_benchmark
    ORDER BY rmse ASC
    """
    rows = _query_databricks(q)
    _log_tool_call("get_imputation_benchmark", {}, "OK", len(rows))
    return rows


@mcp.tool()
def run_readonly_sql(sql_query: str) -> list[dict[str, Any]]:
    """Exécute une requête SELECT libre uniquement sur bebras_gold ou bebras_audit (ET2)."""
    if REIDENTIFICATION_PATTERN.search(sql_query):
        _log_tool_call("run_readonly_sql", {"query": "BLOCKED_REID"}, "REFUSED_ET1", 0)
        raise ValueError("Demande de ré-identification refusée (ET1).")
    if not any(schema in sql_query.lower() for schema in ALLOWED_SCHEMAS):
        raise ValueError(f"Seuls les schémas {ALLOWED_SCHEMAS} sont autorisés.")
    rows = _query_databricks(sql_query)
    _log_tool_call("run_readonly_sql", {"query": sql_query[:120]}, "OK", len(rows))
    return rows


# ==============================================================================
# RESOURCES (ÉTAPE 5)
# ==============================================================================

@mcp.resource("ontology://bebras/v3")
def get_ontology_v3() -> str:
    """Ontologie métier BEBRAS v3 (schémas autorisés, entités et règles PII)."""
    ontology = {
        "version": "3.0",
        "schemas_autorises": list(ALLOWED_SCHEMAS),
        "schemas_interdits": sorted(FORBIDDEN_TABLES),
        "dimensions_gold": 6,
        "faits_gold": 5,
        "regles_gouvernance": {
            "ET1": "Aucune colonne PII nominative ; préfixes HMAC ECOLE_, CND_, EQP_.",
            "BR2": "24 gouvernorats officiels (0 localité hors référentiel).",
            "BR3": "etat_connectivite in {'Bonne', 'Mauvaise'}.",
            "BR4": "Unicité des clés primaires et 0 clé orpheline.",
            "BR5": "Conservation stricte du nombre d'équipes (fact_score_equipe vs KPI).",
            "BR8": "Bornage [0, 100] des compétences, NaN=0, traçabilité imputation.",
            "k_anonymat": f"COUNT(DISTINCT etablissement_id) >= {K_THRESHOLD}",
        },
    }
    return json.dumps(ontology, indent=2, ensure_ascii=False)


@mcp.resource("kpi://dictionary/v3")
def get_kpi_dictionary_v3() -> str:
    """Dictionnaire des KPI BEBRAS v3 (formules, sources Gold et règles d'usage)."""
    dictionary = {
        "version": "3.0",
        "kpis": [
            {
                "nom": "score_moyen_equipe",
                "source": f"{CATALOG}.bebras_gold.fact_score_equipe",
                "regle": "Unicité stricte sur id_equipe (anti-double comptage binômes).",
            },
            {
                "nom": "nb_equipes_par_gouvernorat",
                "source": f"{CATALOG}.bebras_gold.gold_kpi_synthese_gouvernorat",
                "regle": "Conservation exacte avec COUNT(DISTINCT id_equipe) = 4305.",
            },
            {
                "nom": "taux_imputation_global",
                "source": f"{CATALOG}.bebras_audit.pipeline_state",
                "regle": "Seuil H2 déclenché si taux > 10 % (alerte/revue humaine).",
            },
        ],
    }
    return json.dumps(dictionary, indent=2, ensure_ascii=False)


@mcp.resource("audit://eval_d1_d2")
def get_audit_eval_d1_d2() -> str:
    """Synthèse temps réel des contrôles d'audit D1/D2 (governance_qa_report)."""
    q = f"""
    SELECT run_id, exigence, statut, COUNT(*) AS nb_controles
    FROM {CATALOG}.bebras_audit.governance_qa_report
    GROUP BY run_id, exigence, statut
    ORDER BY run_id DESC
    """
    rows = _query_databricks(q)
    return json.dumps({"audit_eval_d1_d2": rows}, indent=2, default=str, ensure_ascii=False)


# ==============================================================================
# PROMPTS (ÉTAPE 5)
# ==============================================================================

@mcp.prompt()
def revue_mesure_dax(nom_mesure: str, code_dax: str) -> str:
    """Prompt structuré pour auditer une mesure DAX Power BI selon la gouvernance BEBRAS."""
    return (
        f"Tu es un expert Power BI & Gouvernance BEBRAS-MAS.\n"
        f"Analyse la mesure DAX suivante : `{nom_mesure}`.\n\n"
        f"```dax\n{code_dax}\n```\n\n"
        f"Vérifie impérativement :\n"
        f"1. Anti-double comptage des binômes (unicité `id_equipe`).\n"
        f"2. Respect du seuil de k-anonymat (`DISTINCTCOUNT(etablissement_id) >= {K_THRESHOLD}`).\n"
        f"3. Gestion propre des filtres `etat_connectivite` et des divisions par zéro (`DIVIDE`).\n"
        f"4. Propose une version optimisée si nécessaire."
    )


@mcp.prompt()
def diagnostic_fracture_numerique(gouvernorat: str = "Tous") -> str:
    """Prompt analytique guidé pour diagnostiquer la fracture numérique par gouvernorat."""
    return (
        f"Tu es un analyste BI BEBRAS. Produis un diagnostic de la fracture numérique "
        f"pour le périmètre : **{gouvernorat}**.\n\n"
        f"Étapes attendues :\n"
        f"1. Appelle `lire_kpi_rubin` et `statut_leak_scan` pour vérifier l'intégrité des données.\n"
        f"2. Compare les performances entre `etat_connectivite = 'Bonne'` et `'Mauvaise'` "
        f"via `executer_sql_securise` (avec k-anonymat activé).\n"
        f"3. Identifie les écarts significatifs et recommande 3 actions concrètes."
    )


if __name__ == "__main__":
    mcp.run()
