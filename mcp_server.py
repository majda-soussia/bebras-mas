import os
import re
import json
from datetime import datetime
from typing import Any

from dotenv import load_dotenv
from databricks import sql
from mcp.server.mcpserver import MCPServer

load_dotenv()

mcp = MCPServer("BEBRAS-Tunisie-BI-MCP")

# Garde-fous de gouvernance (ET1, ET2, ET3)
ALLOWED_SCHEMAS = ("workspace.bebras_gold", "workspace.bebras_audit")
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


def _query_databricks(query: str) -> list[dict[str, Any]]:
    """Exécute une requête SELECT strictement encadrée sur Gold / Audit (ET2)."""
    if FORBIDDEN_KEYWORDS.search(query):
        raise ValueError("Requête bloquée (ET2) : lecture seule autorisée sur bebras_gold et bebras_audit.")
    if not query.strip().lower().startswith("select"):
        raise ValueError("Seules les requêtes SELECT sont autorisées.")

    host = os.getenv("DATABRICKS_SERVER_HOSTNAME")
    http_path = os.getenv("DATABRICKS_HTTP_PATH")
    token = os.getenv("DATABRICKS_TOKEN")
    if not all([host, http_path, token]):
        raise RuntimeError(
            "Variables DATABRICKS_SERVER_HOSTNAME, DATABRICKS_HTTP_PATH ou DATABRICKS_TOKEN manquantes dans .env."
        )

    with sql.connect(
        server_hostname=host,
        http_path=http_path,
        access_token=token,
    ) as conn:
        with conn.cursor() as cursor:
            cursor.execute(query)
            cols = [desc[0] for desc in cursor.description]
            return [dict(zip(cols, row)) for row in cursor.fetchall()]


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


# ==============================================================================
# PROFIL 1 : RESPONSABLE NATIONAL DE L'ÉDUCATION
# ==============================================================================

@mcp.tool()
def get_kpi_globaux() -> dict[str, Any]:
    """Retourne les KPI nationaux globaux (candidats, équipes, score moyen, min, max)."""
    q = """
    SELECT
        COUNT(DISTINCT id_equipe) AS nb_equipes,
        ROUND(AVG(score_total_equipe), 2) AS score_moyen_equipe,
        MIN(score_total_equipe) AS score_min_equipe,
        MAX(score_total_equipe) AS score_max_equipe
    FROM workspace.bebras_gold.fact_score_equipe
    """
    q_cand = "SELECT COUNT(DISTINCT id_candidat) AS nb_candidats FROM workspace.bebras_gold.dim_candidat"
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
    FROM workspace.bebras_gold.gold_kpi_synthese_gouvernorat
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
    FROM workspace.bebras_gold.fact_score_equipe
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
    FROM workspace.bebras_gold.dim_etablissement e
    LEFT JOIN workspace.bebras_gold.fact_score_equipe f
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
    FROM workspace.bebras_gold.fact_score_tache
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
    q = """
    SELECT c.nom_competence AS competence,
           c.macro_competence,
           COUNT(*) AS nb_candidats,
           ROUND(AVG(f.score_competence), 2) AS score_moyen,
           ROUND(100.0 * SUM(CASE WHEN f.est_impute THEN 1 ELSE 0 END) / COUNT(*), 2) AS taux_impute_pct
    FROM workspace.bebras_gold.fact_competence_candidat f
    JOIN workspace.bebras_gold.dim_competence c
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
    q = """
    SELECT etat_connectivite,
           SUM(nb_etablissements) AS total_etablissements,
           SUM(nb_equipes) AS total_equipes,
           ROUND(SUM(score_moyen_equipe * nb_equipes) / NULLIF(SUM(nb_equipes), 0), 2) AS score_moyen_pondere
    FROM workspace.bebras_gold.gold_kpi_synthese_gouvernorat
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
    q = """
    SELECT run_id, timestamp, agent_name, prompt_version, step, status, details
    FROM workspace.bebras_audit.agent_logs
    ORDER BY timestamp DESC
    LIMIT 10
    """
    rows = _query_databricks(q)
    _log_tool_call("get_audit_status", {}, "OK", len(rows))
    return rows


@mcp.tool()
def get_imputation_benchmark() -> list[dict[str, Any]]:
    """Retourne les résultats du benchmark d'imputation (MAE, RMSE, KS) depuis bebras_audit."""
    q = """
    SELECT run_id, methode_imputation, mae, rmse, ks_statistic, nb_valeurs_testees
    FROM workspace.bebras_audit.imputation_benchmark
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


if __name__ == "__main__":
    mcp.run()