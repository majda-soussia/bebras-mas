# BEBRAS Tunisie — AI-Based BI (Multi-Agent System)

> **Automatisation sécurisée, orchestrée et évaluée de la chaîne décisionnelle BEBRAS Tunisie**  
> Projet de synthèse BI — ENSI II3-GL (2026–2027) · **Salma REZGUI & Majda SOUSSIA**

![Databricks](https://img.shields.io/badge/Databricks-Serverless-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Bronze%20%7C%20Silver%20%7C%20Gold-00ADD8)
![n8n](https://img.shields.io/badge/n8n-Human--in--the--Loop-EA4B71?logo=n8n&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-RLS%20%26%20KPI-F2C811?logo=powerbi&logoColor=black)
![Privacy](https://img.shields.io/badge/Leak%20Scan-0%20Fuite%20%2F%20685%20lignes-1E7E34)

---

##  Objectif & Principes directeurs

Automatiser l'intégralité du pipeline BI BEBRAS Tunisie (**4 305 équipes**, **6 902 candidats**, **194 établissements pseudonymisés**, **24 gouvernorats**) tout en gardant **l'humain dans la boucle** :

1. **Zéro donnée nominative dans les agents (`ET1`)** : pseudonymisation `HMAC-SHA256` salée *avant* la Zone des Agents, aucune PII dans les prompts, journaux ou sorties.
2. **Calculs déterministes uniquement** : toute valeur nettoyée, imputée ou agrégée est produite par du code exécutable et vérifiable (PySpark, scikit-learn, SQL) — jamais inventée par un LLM.
3. **Validation humaine obligatoire (`ET5`)** : pause automatique **H2** (imputation $> 10\%$) et **H1** (certification Gold pour Power BI), tracées dans `human_validations` et routées par **n8n**.

---

##  Architecture

```text
  [ Webhook / Manuel ]
           │
           ▼
   n8n (Docker :5678) ──► Job Databricks 118287322560196 (polling + routage H1/H2/Succès)
           │
           ▼
   05_Agent_Orchestrator (pipeline_state ET4, human_validations ET5, agent_logs ET3)
           │
   ┌───────┴─────────────── Zone Protégée (secret HMAC) ───────────────┐
   │  01_Agent_Ingestion_Privacy  ──► bebras_protected + bebras_bronze │
   └───────────────────────────────┬───────────────────────────────────┘
                   ════════════════╪══ frontière de confidentialité ═══
   ┌───────────────────────────────▼────────── Zone des Agents ────────┐
   │  02_Agent_Quality_Imputation ──[H2]──► bebras_silver (KNN_k5)     │
   │  03_Agent_Gold_Modeler       ──[H1]──► bebras_gold (6 dims/5 faits)│
   │  04_Agent_Governance_Audit   ──► 11/11 PASS (JSON, boucle ET6)    │
   │  06_Agent_Analyst (Llama 3.3) ◄──► 07_Agent_Judge (gpt-oss-120b)  │
   │  08_Leak_Scan (zone protégée) · 09_Imputation · 10/11_D1_D2_RAG   │
   └───────────────────────────────────────────────────────────────────┘
                                   │
                                   ▼
                     Power BI (RLS dynamique, badge % imputé)
