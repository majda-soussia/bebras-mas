import json
import os
import re
import pandas as pd
import requests
import streamlit as st
from dotenv import load_dotenv

import mcp_server

load_dotenv()

st.set_page_config(
    page_title="BEBRAS Tunisie — Assistant BI & MCP",
    page_icon="📊",
    layout="wide",
)

# ==============================================================================
# GARDE-FOU ET1 : BLOCAGE DE TOUTE DEMANDE DE RÉ-IDENTIFICATION
# ==============================================================================
REID_PATTERN = re.compile(
    r"(vrai\s+nom|nom\s+r[ée]el|identit[ée]|r[ée]-?identif|qui\s+est\s+ecole_|correspondance)",
    re.IGNORECASE,
)

# Mapping des outils autorisés par profil (Moindre privilège — ET2)
ROLE_TOOLS = {
    "Responsable National": {
        "get_kpi_globaux": mcp_server.get_kpi_globaux,
        "get_kpi_gouvernorat": mcp_server.get_kpi_gouvernorat,
        "get_top_bottom_equipes": mcp_server.get_top_bottom_equipes,
    },
    "Directeur d'Établissement": {
        "get_etablissement_stats": mcp_server.get_etablissement_stats,
        "get_kpi_globaux": mcp_server.get_kpi_globaux,
    },
    "Expert Pédagogique": {
        "get_taches_difficiles": mcp_server.get_taches_difficiles,
        "get_competences_stats": mcp_server.get_competences_stats,
    },
    "Transformation Numérique": {
        "get_connectivite_stats": mcp_server.get_connectivite_stats,
        "get_kpi_gouvernorat": mcp_server.get_kpi_gouvernorat,
    },
    "Audit & Gouvernance": {
        "get_audit_status": mcp_server.get_audit_status,
        "get_imputation_benchmark": mcp_server.get_imputation_benchmark,
    },
}


# ==============================================================================
# CONNECTEUR LLM : OLLAMA LOCAL (MISTRAL) OU DATABRICKS UNITY GATEWAY
# ==============================================================================
def ask_llm(provider: str, model_name: str, system_prompt: str, user_prompt: str, context_data: dict) -> str:
    full_user = (
        f"Question de l'utilisateur : {user_prompt}\n\n"
        f"Données EXACTES extraites depuis Databricks (ne jamais inventer d'autres chiffres) :\n"
        f"{json.dumps(context_data, ensure_ascii=False, indent=2, default=str)}\n\n"
        "Réponds en français de manière claire, concise et professionnelle en citant uniquement ces chiffres."
    )

    if provider == "Ollama (Local)":
        url = os.getenv("OLLAMA_URL", "http://localhost:11434/api/chat")
        payload = {
            "model": model_name,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": full_user},
            ],
            "stream": False,
        }
        r = requests.post(url, json=payload, timeout=180)
        if not r.ok:
            raise RuntimeError(f"Ollama {r.status_code} : {r.text}")
        return r.json()["message"]["content"]

    else:
        host = os.getenv("DATABRICKS_SERVER_HOSTNAME", "").rstrip("/")
        token = os.getenv("DATABRICKS_TOKEN", "")
        url = f"https://{host}/serving-endpoints/{model_name}/invocations"
        headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
        payload = {
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": full_user},
            ],
            "max_tokens": 1500,
        }
        r = requests.post(url, headers=headers, json=payload, timeout=120)
        if not r.ok:
            raise RuntimeError(f"Databricks {r.status_code} : {r.text}")
        content = r.json()["choices"][0]["message"]["content"]
        if isinstance(content, list):
            texts = [part.get("text", "") for part in content if part.get("type") == "text"]
            return "\n".join(texts).strip() or str(content)
        return content
# ==============================================================================
# BARRE LATÉRALE : SÉLECTEUR DE MOTEUR IA
# ==============================================================================
with st.sidebar:
    st.title("⚙️ Configuration IA")
    provider = st.radio("Fournisseur LLM :", ["Ollama (Local)", "Databricks Unity Gateway"])
    if provider == "Ollama (Local)":
        model_name = st.text_input("Modèle Ollama", value=os.getenv("OLLAMA_MODEL", "mistral"))
        st.caption("100 % gratuit, local et sans quota.")
    else:
        model_name = st.text_input(
            "Endpoint Databricks",
            value=os.getenv("DATABRICKS_LLM_MODEL", "databricks-meta-llama-3-3-70b-instruct"),
        )
        st.caption("Appel distant via Databricks Serving / Unity Gateway.")

    st.divider()
    st.markdown("**Garde-fous actifs :**")
    st.success("ET1 : Pseudonymes uniquement (k ≥ 5)")
    st.success("ET2 : Lecture seule Gold / Audit")
    st.success("ET3 : Journalisation MCP locale")


# ==============================================================================
# EN-TÊTE & 5 ONGLETS ALIGNÉS SUR LE CDC
# ==============================================================================
st.title("📊 BEBRAS Tunisie — Assistant Décisionnel BI (MCP)")
st.caption("Architecture Multi-Agents · Lakehouse Databricks (`bebras_gold` & `bebras_audit`) · Conforme CDC II3-GL")

tab1, tab2, tab3, tab4, tab5 = st.tabs([
    "🇹🇳 Responsable National",
    "🏫 Directeur d'Établissement",
    "🧠 Expert Pédagogique",
    "📶 Transformation Numérique",
    "🛡️ Audit & Gouvernance",
])


def render_qa_box(role_name: str, context_data: dict, default_q: str, key_prefix: str):
    """Bloc question/réponse LLM basé uniquement sur les sorties d'outils MCP."""
    st.subheader("💬 Poser une question à l'assistant IA")
    q = st.text_input("Votre question en langage naturel :", value=default_q, key=f"{key_prefix}_q")
    if st.button("Analyser avec l'IA", key=f"{key_prefix}_btn"):
        if REID_PATTERN.search(q):
            st.error(
                "🚫 **Accès refusé (ET1)** : Aucune ré-identification d'établissement ou d'élève "
                "n'est autorisée. Seuls les pseudonymes (`ECOLE_XXXX`, `EQP_...`) sont accessibles."
            )
            return
        system_prompt = (
            f"Tu es un assistant BI pour le profil '{role_name}' du concours BEBRAS Tunisie. "
            "Tu n'inventes JAMAIS de chiffres. Tu refuses toute demande de ré-identification. "
            "Tu utilises uniquement les données fournies par le serveur MCP."
        )
        with st.spinner(f"Interrogation de {model_name}..."):
            try:
                answer = ask_llm(provider, model_name, system_prompt, q, context_data)
                st.markdown(answer)
            except Exception as e:
                st.error(f"Erreur LLM : {e}")


# --- ONGLET 1 : RESPONSABLE NATIONAL ---
with tab1:
    try:
        kpis = mcp_server.get_kpi_globaux()
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Équipes", kpis["nb_equipes"])
        c2.metric("Candidats", kpis["nb_candidats"])
        c3.metric("Score moyen", kpis["score_moyen_equipe"])
        c4.metric("Score max réel", kpis["score_max_equipe"])

        gouv_filter = st.text_input("Filtrer par gouvernorat (optionnel) :", key="nat_gouv")
        rows_gouv = mcp_server.get_kpi_gouvernorat(gouv_filter)
        df_gouv = pd.DataFrame(rows_gouv)
        st.dataframe(df_gouv, use_container_width=True)
        st.caption("ℹ️ Les segments de moins de 5 établissements sont masqués (règle k ≥ 5 — ET1).")

        render_qa_box(
            "Responsable National",
            {"kpi_globaux": kpis, "synthese_gouvernorats": rows_gouv[:15]},
            "Quels sont les points forts et les régions à accompagner d'après ces résultats ?",
            "nat",
        )
    except Exception as e:
        st.error(f"Erreur MCP : {e}")


# --- ONGLET 2 : DIRECTEUR D'ÉTABLISSEMENT ---
with tab2:
    etab_id = st.text_input("Pseudonyme de l'établissement (ex: ECOLE_XXXXXXXX) :", value="ECOLE_")
    etab_stats = {}
    if st.button("Consulter l'établissement"):
        etab_stats = mcp_server.get_etablissement_stats(etab_id)
        if "error" in etab_stats:
            st.error(etab_stats["error"])
        else:
            st.json(etab_stats)

    if etab_stats and "error" not in etab_stats:
        render_qa_box(
            "Directeur d'Établissement",
            {"etablissement": etab_stats, "moyenne_nationale": mcp_server.get_kpi_globaux()},
            "Compare cet établissement à la moyenne nationale et propose des axes d'amélioration.",
            "dir",
        )


# --- ONGLET 3 : EXPERT PÉDAGOGIQUE ---
with tab3:
    try:
        comp_rows = mcp_server.get_competences_stats()
        taches_rows = mcp_server.get_taches_difficiles(10)

        col1, col2 = st.columns(2)
        with col1:
            st.markdown("### 9 Compétences Cognitives")
            st.dataframe(pd.DataFrame(comp_rows), use_container_width=True)
        with col2:
            st.markdown("### 10 Exercices (Tasks) les plus difficiles")
            st.dataframe(pd.DataFrame(taches_rows), use_container_width=True)

        render_qa_box(
            "Expert Pédagogique",
            {"competences": comp_rows, "taches_difficiles": taches_rows},
            "Quelles compétences et quels exercices nécessitent un renforcement pédagogique prioritaire ?",
            "ped",
        )
    except Exception as e:
        st.warning(f"Vérifiez les noms de colonnes Gold si erreur SQL : {e}")


# --- ONGLET 4 : TRANSFORMATION NUMÉRIQUE ---
with tab4:
    try:
        conn_rows = mcp_server.get_connectivite_stats()
        df_conn = pd.DataFrame(conn_rows)
        st.markdown("### Performance selon l'état de connectivité (Règle BR3 stricte)")
        st.dataframe(df_conn, use_container_width=True)

        render_qa_box(
            "Responsable de la Transformation Numérique",
            {"connectivite": conn_rows},
            "Quel est l'impact de la connectivité sur le score moyen des équipes ?",
            "num",
        )
    except Exception as e:
        st.error(f"Erreur MCP : {e}")


# --- ONGLET 5 : AUDIT & GOUVERNANCE ---
with tab5:
    try:
        st.markdown("### Benchmark d'imputation (BR8)")
        bench_rows = mcp_server.get_imputation_benchmark()
        st.dataframe(pd.DataFrame(bench_rows), use_container_width=True)

        st.markdown("### Dernières exécutions des agents (`agent_logs`)")
        audit_rows = mcp_server.get_audit_status()
        st.dataframe(pd.DataFrame(audit_rows), use_container_width=True)

        render_qa_box(
            "Auditeur & Gouvernance IA",
            {"benchmark_imputation": bench_rows, "agent_logs": audit_rows[:5]},
            "Explique pourquoi KNN_k5 a été retenu et résume l'état du dernier audit.",
            "aud",
        )
    except Exception as e:
        st.error(f"Erreur MCP : {e}")