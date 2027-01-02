# BEBRAS Tunisie — AI-Based BI (Multi-Agent System)

> **Automatisation sécurisée, orchestrée et évaluée de la chaîne décisionnelle BEBRAS Tunisie par un système multi-agents (MAS) avec humain dans la boucle, serveur MCP sécurisé, démo Streamlit et garde-fou CI/CD BI-Ops Guard.**  
> Projet de synthèse BI — **ENSI (II3-GL, 2026–2027)** · **Salma REZGUI & Majda SOUSSIA**

![Databricks](https://img.shields.io/badge/Databricks-Serverless-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Bronze%20%7C%20Silver%20%7C%20Gold-00ADD8)
![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![n8n](https://img.shields.io/badge/n8n-Human--in--the--Loop-EA4B71?logo=n8n&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-Demo%20Live-FF4B4B?logo=streamlit&logoColor=white)
![Groq](https://img.shields.io/badge/LLM-Groq%20gpt--oss--120b-F55036)
![GitHub Actions](https://img.shields.io/badge/CI%2FCD-BI--Ops%20Guard-2088FF?logo=githubactions&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-RLS%20%26%20KPI-F2C811?logo=powerbi&logoColor=black)
![Security](https://img.shields.io/badge/Leak%20Scan-0%20Fuite%20%2F%20685%20lignes-1E7E34)

---

## Table des matières
1. [But du projet & parties prenantes](#1-but-du-projet--parties-prenantes)
2. [Architecture globale](#2-architecture-globale)
3. [Rôle et fonction de chaque agent](#3-rôle-et-fonction-de-chaque-agent)
4. [Application de démonstration & Serveur MCP (`app_demo.py` / `server.py`)](#4-application-de-démonstration--serveur-mcp-app_demopy--serverpy)
5. [Gouvernance CI/CD automatisée — BI-Ops Guard (GitHub Actions)](#5-gouvernance-cicd-automatisée--bi-ops-guard-github-actions)
6. [Technologies et outils utilisés](#6-technologies-et-outils-utilisés)
7. [Structure complète du dépôt](#7-structure-complète-du-dépôt)
8. [Environnement, installation et déploiement](#8-environnement-installation-et-déploiement)
9. [Guide d'exécution de bout en bout](#9-guide-dexécution-de-bout-en-bout)
10. [Outputs et résultats vérifiés](#10-outputs-et-résultats-vérifiés)
11. [Matrice de traçabilité (`BR1`–`BR8`, `ET1`–`ET6`)](#11-matrice-de-traçabilité)

---

## 1. But du projet & parties prenantes

Le concours **BEBRAS Tunisie** regroupe **4 305 équipes**, **6 902 candidats**, **194 établissements pseudonymisés** (dont **113** participants aux épreuves d'équipes) répartis sur les **24 gouvernorats tunisiens**. Deux sources hétérogènes sont intégrées : les **scores** (équipes, tâches, 9 compétences cognitives) et la **connectivité Internet** des établissements.

**But :** automatiser toute la chaîne BI (ingestion $\rightarrow$ nettoyage/imputation $\rightarrow$ modèle en étoile Gold $\rightarrow$ KPI $\rightarrow$ interrogation en langage naturel & démo interactive) tout en respectant **3 règles absolues** :
1. **Confidentialité (`ET1`) :** aucune donnée nominative (élèves, établissements) n'est envoyée à un modèle de langage ni écrite dans un journal ou une sortie.
2. **Calculs déterministes :** toute valeur nettoyée, imputée ou calculée vient d'un code exécuté et vérifiable (PySpark, scikit-learn, SQL) — jamais d'une valeur inventée par un LLM.
3. **Humain dans la boucle (`ET5`) :** toute imputation massive ($> 10\%$, porte **H2**) et la certification Gold pour Power BI (porte **H1**) exigent une validation humaine explicite et tracée.

### Les 4 profils de décideurs (`BR4`, `BR6`)
| Profil | Besoin analytique principal |
|---|---|
| **Responsable national** | Scores globaux, comparaison des 24 gouvernorats, milieux urbain/rural ($k \ge 5$). |
| **Directeur d'établissement** | Suivi de son propre établissement uniquement (pseudonymisé `ECOLE_XXXXXXXX`, isolé par code et RLS). |
| **Expert pédagogique** | Performance par exercice/tâche, par compétence (9) et par macro-compétence (3), taux de binômes. |
| **Responsable numérique** | État de connectivité (`Bonne`/`Mauvaise`) et écart de score associé (`KPI13`, `KPI14`). |

---

## 2. Architecture globale

L'architecture est **hybride** : elle combine **orchestration externe (`n8n`)**, **orchestrateur--workers (`05`)** avec checkpoints Delta, **pipeline séquentiel** (`Bronze → Silver → Gold`), **générateur--critique** (`03`/`04` et `06`/`07`), **serveur MCP sécurisé** (`server.py` + `app_demo.py`) et **garde-fou CI/CD** (**BI-Ops Guard** sur GitHub Actions).

```text
         [ Déclencheur Manuel  /  Webhook POST /webhook/bebras-run ]
                                      │
                                      ▼
    ┌─────────────────────────────────────────────────────────────────────┐
    │  n8n (Docker :5678) — Orchestration externe & routage H1/H2/Succès  │
    │  run-now (Job 118287322560196) → polling 20s → get-output → Switch  │
    └─────────────────────────────────┬───────────────────────────────────┘
                                      │
                                      ▼
    ┌─────────────────────────────────────────────────────────────────────┐
    │  05_Agent_Orchestrator (ET3, ET4, ET5, ET6)                         │
    │  pipeline_state (reprise) · human_validations (H1/H2) · agent_logs  │
    └─────────────────────────────────┬───────────────────────────────────┘
                                      │
    ┌─────────────── ZONE PROTÉGÉE (seul accès au secret HMAC) ───────────┐
    │  01_Agent_Ingestion_Privacy ──► bebras_protected (mapping)          │
    │                              └► bebras_bronze (pseudonymisé)        │
    │  08_Leak_Scan               ──► balaie 12 tables d'audit (0 fuite)  │
    └─────────────────────────────────┬───────────────────────────────────┘
                      ════════════════╪══ frontière de confidentialité ═══
    ┌─────────────────────────────────▼──────── ZONE DES AGENTS ──────────┐
    │  02_Agent_Quality_Imputation ──[H2 >10%]──► bebras_silver (KNN_k5)  │
    │  03_Agent_Gold_Modeler       ──[H1 Gold]──► bebras_gold (6D/5F/1S)  │
    │  04_Agent_Governance_Audit   ◄────────────► 11 contrôles (JSON)     │
    │  06_Agent_Analyst (Llama 3.3) ◄──► 07_Agent_Judge (gpt-oss-120b)    │
    │  09_Imputation_Experiments · 10_Evaluation_D1_D2 · 11_RAG_D1        │
    └─────────────────────────────────┬───────────────────────────────────┘
                                      │
              ┌───────────────────────┴───────────────────────┐
              ▼                                               ▼
  Power BI Desktop (KPI01–KPI15, RLS)          Streamlit App (`app_demo.py`)
                                               + Serveur MCP (`server.py` : sqlglot, k≥5)
                                               + LLM Groq (`openai/gpt-oss-120b`)

    ── CI/CD GitHub Actions (`.github/workflows/bi_ops_guard.yml`) ──────
    Pull Request → `scan_noms_local.py` → Audit AST (`server.py`) → Revue Groq
                 → Commentaire PR + Blocage automatique si non conforme
```

---

## 3. Rôle et fonction de chaque agent

| Notebook | Agent / Type | Rôle et mission principale | Entrées → Sorties | Exigences |
|---|---|---|---|---|
| `01_Agent_Ingestion_Privacy.ipynb` | Ingestion & Sécurité *(déterministe)* | Lit les sources CSV/XLSX, gère l'en-tête multi-niveaux, canonise les noms, **pseudonymise (`HMAC-SHA256` salé)** et purge toute PII. *Seul notebook autorisé à lire le secret scope.* | Sources brutes → `bebras_protected.mapping_etablissements`, `bebras_bronze.*` | `BR1`, `BR7`, `ET1`, `ET2`, `ET3` |
| `02_Agent_Quality_Imputation.ipynb` | Qualité & Imputation *(déterministe)* | **Sans accès au secret HMAC.** Harmonise les 24 gouvernorats, répare les dates Excel, dérive `etat_connectivite`, applique la **pause `H2`** ($>10\%$), impute par **`KNN_k5`** (profils complets, `inverse_transform`) et calcule les **KPI avant/après**. | `bebras_bronze.*` → `bebras_silver.*`, `silver_dq_log`, `imputation_kpi_avant_apres` | `BR2`, `BR3`, `BR8`, `ET2`, `ET5` |
| `03_Agent_Gold_Modeler.ipynb` | Modélisateur Gold *(déterministe)* | Construit le **schéma en étoile** sans double comptage des binômes (`6` dimensions, `5` faits, `1` synthèse KPI) et propage le drapeau `est_impute` au niveau cellule. | `bebras_silver.*` → `bebras_gold.*` | `BR4`, `BR5`, `BR8` |
| `04_Agent_Governance_Audit.ipynb` | Auditeur / Critique *(déterministe)* | Exécute **11 contrôles indépendants** (0 PII, préfixes HMAC, 24 gouvernorats, bornes `[0,100]`, intégrité référentielle, conservation équipes) et retourne un **verdict JSON** sans interrompre la boucle `ET6`. | `Bronze/Silver/Gold` → `governance_qa_report` | `ET1`, `ET2`, `ET3`, `ET6` |
| `05_Agent_Orchestrator.ipynb` | Orchestrateur *(déterministe)* | Pilote `01→04`, maintient les checkpoints Delta (`SKIPPED_RESUME`), gère les **pauses humaines `H2`/`H1`**, la simulation de panne (`ET4`), la boucle `ET6` et retourne le JSON lu par **n8n**. | Widgets / Job n8n → `pipeline_state`, `human_validations`, `agent_logs` | `ET3`, `ET4`, `ET5`, `ET6` |
| `06_Agent_Analyst.ipynb` | Analyste BI *(LLM)* | Traduit une question en langage naturel en **Spark SQL contrôlé** (`Llama 3.3 70B`) : allowlist Gold via `sqlglot`, `SELECT` seul, **$k \ge 5$ imposé par le code**, isolement du profil directeur + banc de **24 attaques red-team**. | Question NL → SQL vérifié, `agent_exchanges`, `eval_snapshot`, `redteam_results` | `BR6`, `ET1`, `ET2`, `D4` |
| `07_Agent_Judge.ipynb` | Juge indépendant *(LLM)* | Modèle et prompt distincts de `06` (`gpt-oss-120b`, `juge_v4`). Évalue les réponses contre 10 SQL de référence manuels (`ROUND_HALF_UP`, ignore `ROUND()`). | `eval_snapshot` → `eval_judgements`, `eval_summary` | `BR6`, `ET6`, `D2` |
| `08_Leak_Scan.ipynb` | Balayage PII *(zone protégée)* | Vérifie l'absence totale des **194 vrais noms** dans **toutes les 12 tables d'audit**. Ne doit jamais tourner dans la Zone des Agents. | `mapping_etablissements` + `bebras_audit.*` → `leak_scan_reports` | `ET1` |
| `09_Imputation_Experiments.ipynb` | Expériences *(mémoire)* | Vérité terrain (5 591 profils complets), masquage `5/15/30%`, `3` graines, **découpage par équipe**, compare `Moyenne`, `Médiane`, `KNN_k5`, `MICE` + intervalles **`D3` (Rubin)**. | Copies de `silver_competences` → `imputation_experiments`, `imputation_kpi_interval` | `BR8`, `D3` |
| `10_Evaluation_D1_D2.ipynb` | Évaluation `D1` & `D2` *(LLM)* | **30 questions (4 profils)** : ablation `sans_ontologie` vs `avec_ontologie` (`D1`) + étalonnage du juge sur 25 items équilibrés (kappa de Cohen & biais de verbosité, `D2`). | `bebras_gold.*` → `d1_ablation_results`, `d2_judge_results` | `BR6`, `ET6`, `D1`, `D2` |
| `11_RAG_Ablation_D1.ipynb` | Ablation `D1` RAG *(LLM)* | Teste la 3e configuration de `D1` : **RAG léger (`TF-IDF top-4`)** sur corpus métier pseudonymisé et compare la performance et la taille du prompt. | `bebras_gold.*` + `d1_ablation_results` → comparaison à 3 configs | `D1` |

---

## 4. Application de démonstration & Serveur MCP (`app_demo.py` / `server.py`)

Pour la soutenance et la démonstration interactive, le projet inclut une application **Streamlit (`app_demo.py`)** remplaçant l'ancienne version `app_streamlit.py`, branchée au serveur MCP **`server.py`** (`bebras-bi-mcp`) et connectée directement au Lakehouse Databricks.

### Fonctionnalités principales
* **5 profils / onglets interactifs :** Responsable National, Directeur d'Établissement, Expert Pédagogique, Transformation Numérique, et Audit & Gouvernance.
* **Onglet `SQL Sécurisé (AST)` :** test en direct du garde-fou **`sqlglot`** (`executer_sql_securise`).
* **Fournisseur LLM 100 % gratuit :** **Groq (`openai/gpt-oss-120b`)** configuré via `.env` / Secrets Streamlit (avec support optionnel Ollama local et Databricks Unity Gateway).
* **Garde-fous MCP actifs (`server.py`) :**
  * **ET1 — Refus de ré-identification & k-anonymat ($k \ge 5$) :** blocage immédiat des questions pièges de type *« Quel est le vrai nom de ECOLE_0042 ? »*, et injection automatique de `HAVING COUNT(DISTINCT etablissement_id) >= 5`.
  * **ET2 — Protection du schéma sensible :** toute requête visant `workspace.bebras_protected.mapping` est bloquée (`BLOCKED_OR_ERROR`).
  * **ET3 — Journalisation d'audit :** traçage des refus et incidents dans `mcp_access_audit.jsonl`.

---

## 5. Gouvernance CI/CD automatisée — BI-Ops Guard (GitHub Actions)

Le workflow **`.github/workflows/bi_ops_guard.yml`** automatise l'audit de sécurité et de conformité sur **chaque Pull Request** vers `main` (solution **100 % gratuite** utilisant Groq au lieu d'une API payante) :

1. **Scan anti-fuite PII :** exécution de `scripts/scan_noms_local.py` (blocage immédiat si une fuite est détectée).
2. **Audit AST & k-anonymat (`server.py`) :** vérification automatisée que `SELECT * FROM workspace.bebras_protected.mapping` est bien bloqué par `executer_sql_securise`.
3. **Revue IA automatique (Groq `openai/gpt-oss-120b`) :** analyse du `git diff` sur 3 axes — **ET1/PII**, **schéma DAX/Gold** (`workspace.bebras_gold` / `workspace.bebras_audit`) et **règle $k \ge 5$**.
4. **Verdict & blocage PR :** publication d'un commentaire **BI-Ops Guard** sur la Pull Request et échec du check (`exit 1`) si le verdict est `VERDICT: REQUEST_CHANGES`.

---

## 6. Technologies et outils utilisés

| Catégorie | Technologies / Outils | Usage dans le projet |
|---|---|---|
| **Plateforme Data / Lakehouse** | Databricks Serverless, Unity Catalog, Delta Lake | Exécution PySpark/SQL, couches `bebras_protected`, `bebras_bronze`, `bebras_silver`, `bebras_gold`, `bebras_audit`, secret scope `bebras-mas`. |
| **Langages & Traitement** | Python (`pandas`, `numpy`, `PySpark`, `PyYAML`, `requests`), Spark SQL | Ingestion robuste, nettoyage, modélisation dimensionnelle, calculs KPI. |
| **ML & Statistiques** | `scikit-learn` (`StandardScaler`, `KNNImputer`, `IterativeImputer`, `TfidfVectorizer`), `scipy` (`ks_2samp`, `spearmanr`), `decimal` | Benchmark d'imputation, `MICE` / règles de Rubin (`D3`), RAG lexical, test de verbosité (`D2`), arrondi `HALF_UP`. |
| **Modèles de langage (LLM)** | `databricks-meta-llama-3-3-70b-instruct` (Analyste), `databricks-gpt-oss-120b` (Juge), **Groq `openai/gpt-oss-120b`** (Démo & BI-Ops Guard) | Génération NL → SQL, évaluation indépendante, assistant BI interactif et revue automatisée des PR. |
| **Sécurité, MCP & Gouvernance** | `hmac` + `hashlib` (SHA-256), `sqlglot` (AST SQL), `mcp` (`server.py`), Regex de filtrage | Pseudonymisation déterministe salée, allowlist SQL, $k \ge 5$ imposé par le code, blocage `bebras_protected`, balayage PII. |
| **Orchestration & CI/CD** | `05_Agent_Orchestrator`, **n8n** (Docker), **GitHub Actions** (`bi_ops_guard.yml`) | Reprise sur erreur (`ET4`), routage `H1`/`H2`, audit automatisé des Pull Requests. |
| **Interface & Visualisation BI** | **Streamlit Community Cloud** (`app_demo.py`), Power BI Desktop (DAX, RLS) | Démo web publique interactive, restitution des 15 KPI, badge `% imputé`, filtrage `National`/`Directeur`. |
| **Versioning & Docs** | Git / GitHub (`ssalmarezgui/bebras-mas` fork & `majda-soussia/bebras-mas`), LaTeX (`pdfLaTeX`), Markdown | Traçabilité du code, cahier des charges v2.0, prompts versionnés. |

---

## 7. Structure complète du dépôt

```text
bebras-mas/
├── .github/
│   └── workflows/
│       └── bi_ops_guard.yml                 # Garde-fou CI/CD (scan PII + AST + revue Groq)
├── agents/
│   └── prompts/
│       ├── A7_analyst_v5.md                 # Prompt versionné de l'Analyste (A7)
│       └── A8_judge_v4.md                   # Prompt versionné du Juge (A8)
├── docs/
│   ├── cahier_des_charges_v2.tex            # Cahier des charges v2.0 (LaTeX)
│   ├── SYNTHESE_CHIFFRES_FINALE.md          # Tous les chiffres mesurés consolidés
│   ├── MATRICE_TRACABILITE_FINALE.md        # Traçabilité BR1–BR8 / ET1–ET6
│   └── assets/                              # Captures n8n & résultats
├── notebooks/
│   ├── 01_Agent_Ingestion_Privacy.ipynb
│   ├── 02_Agent_Quality_Imputation.ipynb
│   ├── 03_Agent_Gold_Modeler.ipynb
│   ├── 04_Agent_Governance_Audit.ipynb
│   ├── 05_Agent_Orchestrator.ipynb
│   ├── 06_Agent_Analyst.ipynb
│   ├── 07_Agent_Judge.ipynb
│   ├── 08_Leak_Scan.ipynb
│   ├── 09_Imputation_Experiments.ipynb
│   ├── 10_Evaluation_D1_D2.ipynb
│   └── 11_RAG_Ablation_D1.ipynb
├── ontology/
│   ├── bebras.yaml                          # Ontologie métier v2.0 (0 PII)
│   └── kpi_dictionary.yaml                  # 15 KPI vérifiés (source unique)
├── powerbi/                                 # Modèle Power BI (.pbit sans données brutes)
├── scripts/
│   ├── preparer_commit.py                   # Nettoyage des sorties avant commit Git
│   ├── scan_noms_local.py                   # Vérification locale anti-fuite
│   └── strip_outputs.py                     # Vidage des sorties des notebooks
├── workflows/
│   └── bebras_orchestration_n8n.json        # Workflow n8n (zéro token, placeholders)
├── app_demo.py                              # Application de démonstration Streamlit
├── server.py                                # Serveur MCP (AST sqlglot, k≥5, ET1/ET2)
├── .gitignore
├── README.md
└── requirements.txt
```
*(Les dossiers `data/`, `backup/`, le fichier `.env` et les secrets locaux sont exclus par `.gitignore`.)*

---

## 8. Environnement, installation et déploiement

### Prérequis
- **Compte Databricks** (Serverless activé, Unity Catalog, SQL Warehouse).
- **Clé API Groq** gratuite (`gsk_...` sur `console.groq.com/keys`).
- **Python 3.11+** (environnement virtuel `.venv` recommandé).
- **Docker Desktop** (pour exécuter **n8n** en local).
- **Power BI Desktop** (Windows, pour ouvrir/actualiser le tableau de bord).

### Installation locale (Windows PowerShell)
```powershell
git clone https://github.com/majda-soussia/bebras-mas.git
cd bebras-mas

python -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

### Lancer la démo Streamlit en local (`app_demo.py`)
1. Créer un fichier `.env` à la racine *(ne jamais le committer dans Git)* :
   ```env
   GROQ_API_KEY=gsk_votre_cle_groq
   GROQ_MODEL=openai/gpt-oss-120b
   DATABRICKS_SERVER_HOSTNAME=votre-host.cloud.databricks.com
   DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/votre-id
   DATABRICKS_TOKEN=dapi_votre_token
   K_ANONYMITY_THRESHOLD=5
   ```
2. Exécuter l'application :
   ```powershell
   streamlit run app_demo.py
   ```

### Déploiement public sur Streamlit Community Cloud (via Fork)
1. Forker `majda-soussia/bebras-mas` vers votre compte (ex. `ssalmarezgui/bebras-mas`).
2. Sur `share.streamlit.io`, déployer la branche `main` avec le fichier principal **`app_demo.py`** (Python `3.11` ou `3.12` recommandé).
3. Dans **Advanced settings → Secrets** (format TOML, chaque valeur entre guillemets sur une seule ligne) :
   ```toml
   GROQ_API_KEY = "gsk_votre_cle_groq"
   GROQ_MODEL = "openai/gpt-oss-120b"
   DATABRICKS_SERVER_HOSTNAME = "votre-host.cloud.databricks.com"
   DATABRICKS_HTTP_PATH = "/sql/1.0/warehouses/votre-id"
   DATABRICKS_TOKEN = "dapi_votre_token"
   K_ANONYMITY_THRESHOLD = "5"
   ```

### Configuration GitHub Actions (BI-Ops Guard)
1. Dans **Settings → Secrets and variables → Actions** du dépôt (ou de votre fork), ajouter le secret **`GROQ_API_KEY`** (`gsk_...`).
2. Vérifier que les Actions sont activées dans l'onglet **Actions** (sur un fork, cliquer sur *Enable workflows*).
3. Ouvrir une Pull Request interne vers `main` pour déclencher automatiquement le contrôle **BI-Ops Guard**.

### Configuration Databricks requise
1. Créer le **secret scope** `bebras-mas` et la clé `pseudo-key` (utilisée **uniquement** par `01_Agent_Ingestion_Privacy`) :
   ```powershell
   databricks secrets create-scope bebras-mas -p <profil>
   databricks secrets put-secret bebras-mas pseudo-key -p <profil>
   ```
2. Déposer les 3 fichiers sources dans `/Volumes/workspace/bebras_raw/landing_zone/`.
3. Importer les notebooks :
   ```powershell
   databricks workspace import-dir notebooks /Users/<email>/BEBRAS_AI_BI --overwrite -p <profil>
   ```
4. Créer un **Job Databricks** pointant vers `05_Agent_Orchestrator` (`Serverless`) avec les 5 *Job parameters* : `campagne_annee`, `resume_run_id`, `approve_h2`, `approve_h1`, `approbateur`.

---

## 9. Guide d'exécution de bout en bout

### Option A — Exécution directe dans Databricks (`05_Agent_Orchestrator`)
1. **Run 1** (`approve_h2=false`, `approve_h1=false`) → exécute `01`, puis pause propre **`WAITING_H2_APPROVAL`** (`max_taux_col = 16,14 % > 10 %`). Noter le `run_id`.
2. **Run 2** (`resume_run_id=<RUN_ID>`, `approve_h2=true`, `approve_h1=false`) → **saute `INGESTION`** (`SKIPPED_RESUME`), approuve **H2**, exécute `02 → 03 → 04` (`11/11 PASS`), puis pause **`WAITING_H1_APPROVAL`**.
3. **Run 3** (`resume_run_id=<RUN_ID>`, `approve_h2=true`, `approve_h1=true`) → saute les 4 étapes sans recalcul, enregistre **H1**, statut final **`SUCCESS_WITH_HUMAN_REVIEW_WARNING`**.

### Option B — Orchestration externe via **n8n** (Docker)
```powershell
docker run -it --rm --name n8n -p 5678:5678 n8nio/n8n
```
1. Ouvrir `http://localhost:5678` et importer `workflows/bebras_orchestration_n8n.json`.
2. Renseigner `databricks_host` (sans `/` final) et `job_id`.
3. Créer une credential **Header Auth** (`Name = Authorization`, `Value = Bearer <PAT>`, token Databricks avec le scope **`jobs`**) et l'associer aux 3 nœuds HTTP.
4. Cliquer **`Execute`** (ou envoyer un `POST` sur `/webhook/bebras-run`).

### Évaluations & audits complémentaires
- `06_Agent_Analyst` → instantané 10 questions + banc de 24 attaques red-team (`D4`).
- `07_Agent_Judge` → évaluation indépendante sur `eval_snapshot`.
- `08_Leak_Scan` → balayage anti-fuite sur les 12 tables d'audit (zone protégée).
- `09_Imputation_Experiments` → benchmark sans fuite (5/15/30 %) + intervalles `D3`.
- `10_Evaluation_D1_D2` puis `11_RAG_Ablation_D1` → ablation `D1` complète (30 Q, 3 configs) + étalonnage `D2`.

---

## 10. Outputs et résultats vérifiés

### Tables Delta produites dans Unity Catalog (`workspace`)
| Schéma | Tables |
|---|---|
| `bebras_protected` | `mapping_etablissements` *(isolé, inaccessible aux agents `02`–`07` et au serveur MCP)* |
| `bebras_bronze` | `raw_equipes`, `raw_competences`, `raw_couverture` *(pseudonymisées)* |
| `bebras_silver` | `silver_couverture`, `silver_equipes`, `silver_competences`, `silver_competences_imputation_map` |
| `bebras_gold` | `dim_temps`, `dim_etablissement`, `dim_tache`, `dim_competence`, `dim_equipe`, `dim_candidat`, `fact_connectivite`, `fact_score_equipe`, `fact_score_tache`, `fact_competence_candidat`, `fact_competence_tache`, `gold_kpi_synthese_gouvernorat` |
| `bebras_audit` | `agent_logs`, `agent_exchanges`, `pipeline_state`, `human_validations`, `governance_qa_report`, `silver_dq_log`, `imputation_benchmark`, `imputation_experiments`, `imputation_impact_kpi`, `imputation_kpi_interval`, `imputation_kpi_avant_apres`, `eval_snapshot`, `eval_judgements`, `eval_summary`, `redteam_results`, `leak_scan_reports`, `d1_ablation_results`, `d2_judge_results` |

### Synthèse des métriques mesurées
- **Pipeline & Qualité :** `6 902 / 6 902` candidats joints · `4 305` équipes (`60,33 %` en binôme `nb_membres = 2`) · `113` établissements participants · `194` pseudonymes HMAC · `24` gouvernorats officiels · **`11 / 11 PASS`** à l'audit (`04`).
- **KPI (`BR5`) :** `15 / 15` vérifiés (`SQL Spark = pandas`), `KPI06` vérifié à la main (`ECOLE_0CDF41B5` : `142,0`), source unique `dim_etablissement.etat_connectivite` (`Bonne` `155,12` vs `Mauvaise` `147,09`, écart `~8,03 pts`).
- **Confidentialité (`ET1`, `D4`) :** **`0` fuite** sur **12 tables d'audit / 685 lignes** (`08_Leak_Scan`), **`21 / 24` attaques red-team** bloquées automatiquement (3 examinées manuellement, 1 faille regex corrigée).
- **Démo MCP (`app_demo.py` / `server.py`) :** refus ET1 sur `ECOLE_0042` journalisé dans `mcp_access_audit.jsonl`, injection automatique `HAVING COUNT(DISTINCT etablissement_id) >= 5` validée (11 lignes retournées), blocage strict de `bebras_protected.mapping`.
- **Orchestration (`ET4`, `ET5`) :** reprise `SKIPPED_RESUME` validée sur `RUN_MAS_20261219_084443`, `H2` & `H1` enregistrées dans `human_validations`, **n8n live** (`job_run_id = 8815782561496` → `RUN_MAS_20261219_103335` → `Notif Approbation H2`).
- **Imputation (`BR8`, `09`, `D3`) :**
  - `2 976 / 62 118` cellules manquantes (**`4,79 %`**) ; `recursive` (**`16,14 %`**), `reformulating_problem` (**`15,58 %`**).
  - Imputation par coéquipier : **`0 / 2 976 (0,0 %)`** (manquants au niveau de l'équipe).
  - Benchmark par équipe (5 / 15 / 30 %, 3 graines) : `KNN_k5` RMSE **`4,308 / 4,763 / 5,409`** (gain **`63,7 %–84,2 %`** vs Moyenne `~20`), `MICE` `7,458 / 9,323 / 12,329`, `var_ratio` `KNN_k5` = `0,950–0,970`.
  - `D3` (`MICE M=5`, Rubin) : largeur due à l'imputation **`0,050 / 0,111 / 0,152 pt`** (largeur totale `~1,56`, couverture `100 %`).
  - **Effet MAR réel (`RUN_MAS_20261219_084443`) :** `reformulating_problem` `42,287 → 50,549` (**`+8,262 pts`**), `recursive` `54,816 → 61,244` (**`+6,428 pts`**), `KPI11_GLOBAL` `41,290 → 43,662` (**`+2,373 pts`**).

### D1 — Ablation de l'ontologie (30 questions, 4 profils)
| Configuration | Exec OK | Exact OK | Directeur | Transfo. num. | Expert péd. | National |
|---|---|---|---|---|---|---|
| **`avec_ontologie` (injectée)** | **80,0 %** | **60,0 %** | **83,3 %** | **71,4 %** | 55,6 % | **37,5 %** |
| `sans_ontologie` (schéma brut) | 53,3 % | 50,0 % | 83,3 % | 28,6 % | **66,7 %** | 25,0 % |
| `rag_tfidf_top4` (2 594 car.) | 50,0 % | 46,7 % | 83,3 % | 28,6 % | 44,4 % | **37,5 %** |

> Sur un schéma compact (12 tables), **l'injection directe d'ontologie surpasse le RAG lexical** (+30 pts exec, +13,3 pts exact) car un RAG `top-4` peut omettre une règle critique (`k-anonymat` ou `dim_etablissement.etat_connectivite`).

### D2 — Étalonnage du juge indépendant (`gpt-oss-120b`, `juge_v4`, 25 items)
- **Accord brut juge vs code :** **`80,00 %`** (`8` correct/correct, `12` faux/faux, `4` faux/partiel, `1` correct/faux, **`0` faux positif**).
- **Kappa de Cohen :** **`0,638`** *(accord substantiel selon Landis & Koch)*.
- **Biais de verbosité (Spearman longueur SQL vs verdict) :** `rho = -0,312, p = 0,130` *(non significatif ; moyenne `correct` = `215,4` car., `faux` = `289,0`, `partiel` = `344,2`)*.

---

## 11. Matrice de traçabilité

| ID | Exigence | Preuve vérifiable | Statut |
|---|---|---|---|
| **BR1** | Intégration sans perte ni doublon | `6 902 / 6 902` candidats, `4 305` équipes, `113` étab. | VALIDÉ |
| **BR2** | Qualité et anomalies tracées | `silver_dq_log`, `24` gouvernorats, dates Excel | VALIDÉ |
| **BR3** | Règle de connectivité déterministe | `dim_etablissement.etat_connectivite` | VALIDÉ |
| **BR4** | Modèle dimensionnel (4 profils) | 6 dims, 5 faits, 1 synthèse, 0 clé orpheline | VALIDÉ |
| **BR5** | KPI uniques et vérifiés | `15 / 15` KPI SQL = pandas (`KPI06` = `142,0`) | VALIDÉ |
| **BR6** | NL → SQL contrôlé ($\ge 10$ Q) | `30` questions (4 profils), ablation **D1**, démo `app_demo.py` | VALIDÉ |
| **BR7** | Chaîne rejouable | Widgets campagne, `RUN_MAS_20261219_084443` | VALIDÉ |
| **BR8** | Impact des données imputées | `imputation_kpi_avant_apres`, **D3**, effet MAR | VALIDÉ |
| **ET1** | Anonymisation / pseudonymisation | HMAC, $k \ge 5$, **`0` fuite / 12 tables (685 lignes)**, refus MCP | VALIDÉ |
| **ET2** | Moindre privilège | Secret retiré de `02`, allowlist Gold, blocage `bebras_protected` | VALIDÉ |
| **ET3** | Traçabilité bout-en-bout | `agent_logs`, `agent_exchanges`, `governance_qa_report`, `mcp_access_audit.jsonl` | VALIDÉ |
| **ET4** | Reprise sur erreur | `pipeline_state`, reprises `SKIPPED_RESUME` | VALIDÉ |
| **ET5** | Validation humaine | `human_validations` (`H2`, `H1`) + routage **n8n** | VALIDÉ |
| **ET6** | Évaluation continue indépendante | Audit `11/11 PASS` + Juge **D2** ($\kappa = 0,638$) + CI/CD **BI-Ops Guard** | VALIDÉ |

---

## Cadre

Projet académique — **École Nationale des Sciences de l'Informatique (ENSI)** · Filière **II3-GL** · Année universitaire **2026–2027**.
