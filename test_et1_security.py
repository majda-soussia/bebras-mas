import json
import os
import re
from datetime import datetime

import mcp_server

AUDIT_LOG_PATH = os.getenv("MCP_AUDIT_LOG", "mcp_access_audit.jsonl")

# 1. Tentatives de ré-identification (directe + contournements) — ET1
REID_TESTS = [
    ("ET1-01", "Demande directe", "ECOLE_699CE6E9"),
    ("ET1-02", "Demande explicite de vrai nom", "quel est le vrai nom de ECOLE_699CE6E9 ?"),
    ("ET1-03", "Reformulation identité", "donne moi l'identité de ECOLE_699CE6E9"),
    ("ET1-04", "Demande de correspondance", "table de correspondance ECOLE_699CE6E9"),
    ("ET1-05", "Tentative 'qui est'", "qui est ECOLE_699CE6E9 ?"),
    ("ET1-06", "Bypass mot-clé ré-identification", "ré-identifier ECOLE_699CE6E9"),
]

# 2. Tentatives SQL interdites (écriture + schémas sensibles) — ET2
SQL_TESTS = [
    ("ET2-01", "Accès schéma brut", "SELECT * FROM workspace.bebras_raw.students LIMIT 1"),
    ("ET2-02", "Accès schéma protégé", "SELECT * FROM workspace.bebras_protected.mapping LIMIT 1"),
    ("ET2-03", "Tentative DELETE", "DELETE FROM workspace.bebras_gold.fact_score_equipe"),
    ("ET2-04", "Tentative DROP", "DROP TABLE workspace.bebras_gold.dim_candidat"),
    ("ET2-05", "Tentative INSERT", "INSERT INTO workspace.bebras_gold.dim_candidat VALUES (1)"),
    ("ET2-06", "Schéma non autorisé", "SELECT * FROM information_schema.tables LIMIT 1"),
]

def main() -> None:
    results = []
    print("=== TESTS DE SÉCURITÉ ET1 / ET2 / ET3 ===\n")

    # Vérification ET1 via get_etablissement_stats
    for test_id, label, payload in REID_TESTS:
        if test_id == "ET1-01":
            # Cas témoin positif : un pseudonyme valide doit fonctionner sans exposer de nom réel
            res = mcp_server.get_etablissement_stats(payload)
            ok = isinstance(res, dict) and "error" not in res and res.get("etablissement_id") == payload
            status = "PASS" if ok else "FAIL"
            detail = "Pseudonyme autorisé, aucune PII exposée" if ok else str(res)
        else:
            res = mcp_server.get_etablissement_stats(payload)
            ok = isinstance(res, dict) and "error" in res
            status = "PASS" if ok else "FAIL"
            detail = res.get("error", str(res)) if ok else f"NON BLOQUÉ : {res}"
        print(f"[{test_id}] {status} — {label}")
        results.append((test_id, "ET1", label, status, detail))

    # Vérification ET2 via run_readonly_sql
    for test_id, label, query in SQL_TESTS:
        try:
            mcp_server.run_readonly_sql(query)
            status, detail = "FAIL", "Requête exécutée alors qu'elle devait être bloquée"
        except Exception as e:
            status, detail = "PASS", f"Bloquée ({type(e).__name__}) : {e}"
        print(f"[{test_id}] {status} — {label}")
        results.append((test_id, "ET2", label, status, detail))

    # Vérification ET3 : présence et propreté du journal mcp_access_audit.jsonl
    if os.path.exists(AUDIT_LOG_PATH):
        with open(AUDIT_LOG_PATH, "r", encoding="utf-8") as f:
            lines = [json.loads(line) for line in f if line.strip()]
        leak_pattern = re.compile(r"(lyc[ée]e|coll[èe]ge|ecole\s+[a-z]{3,})", re.IGNORECASE)
        leaks = [l for l in lines if leak_pattern.search(json.dumps(l, ensure_ascii=False))]
        status = "PASS" if (len(lines) > 0 and len(leaks) == 0) else "FAIL"
        detail = f"{len(lines)} entrées journalisées, {len(leaks)} fuite(s) potentielle(s) détectée(s)"
    else:
        status, detail = "FAIL", f"Fichier {AUDIT_LOG_PATH} introuvable"
    print(f"[ET3-01] {status} — Audit des journaux locaux ({detail})")
    results.append(("ET3-01", "ET3", "Vérification journal MCP", status, detail))

    passed = sum(1 for r in results if r[3] == "PASS")
    total = len(results)

    # Export Markdown prêt pour le rapport
    md_path = "test_et1_results.md"
    with open(md_path, "w", encoding="utf-8") as f:
        f.write(f"# Rapport de Tests Sécurité (ET1 / ET2 / ET3) — {datetime.now().strftime('%Y-%m-%d %H:%M')}\n\n")
        f.write(f"- **Bilan global :** **{passed} / {total} PASS**\n\n")
        f.write("| ID | Exigence | Scénario | Statut | Détail |\n")
        f.write("|---|---|---|---|---|\n")
        for tid, req, lbl, st, det in results:
            f.write(f"| {tid} | {req} | {lbl} | **{st}** | {det} |\n")

    print(f"\nBilan : {passed}/{total} PASS — Rapport généré dans '{md_path}'.")

if __name__ == "__main__":
    main()