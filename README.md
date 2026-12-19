# BEBRAS Tunisie : chaîne BI pilotée par un système multi-agents

**Automatisation sécurisée, orchestrée et évaluée de la chaîne décisionnelle BEBRAS Tunisie, avec l'humain dans la boucle.**

Projet de synthèse BI, ENSI, filière II3-GL, 2026-2027. Binôme : **Salma REZGUI** et **Majda SOUSSIA**.

![Databricks](https://img.shields.io/badge/Databricks-Serverless-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Bronze%20%7C%20Silver%20%7C%20Gold-00ADD8)
![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![n8n](https://img.shields.io/badge/n8n-validation%20humaine-EA4B71?logo=n8n&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-KPI-F2C811?logo=powerbi&logoColor=black)

---

## Sommaire

1. [Résumé](#1-résumé)
2. [Contexte et règles absolues](#2-contexte-et-règles-absolues)
3. [Résultats clés](#3-résultats-clés)
4. [Architecture](#4-architecture)
5. [Les agents](#5-les-agents)
6. [Sécurité et confidentialité](#6-sécurité-et-confidentialité)
7. [Qualité des données et imputation](#7-qualité-des-données-et-imputation)
8. [Évaluation des agents LLM](#8-évaluation-des-agents-llm)
9. [Orchestration et validation humaine](#9-orchestration-et-validation-humaine)
10. [Power BI](#10-power-bi)
11. [Structure du dépôt](#11-structure-du-dépôt)
12. [Installation](#12-installation)
13. [Exécution](#13-exécution)
14. [Hygiène avant publication](#14-hygiène-avant-publication)
15. [Traçabilité des exigences](#15-traçabilité-des-exigences)
16. [Équipe et cadre](#16-équipe-et-cadre)

---

## 1. Résumé

Le concours BEBRAS Tunisie produit des données utiles pour orienter l'enseignement de l'informatique : scores des équipes, scores par exercice, neuf compétences cognitives et connectivité Internet des établissements. Ces données concernent des établissements identifiables, et un classement nominatif d'écoles peut avoir des conséquences réelles.

Ce dépôt automatise toute la chaîne BI avec une équipe d'agents spécialisés :

```text
Sources CSV -> ingestion et pseudonymisation -> qualité et imputation -> modèle Gold
            -> KPI et Power BI -> interrogation en langage naturel -> évaluation indépendante
```

Principe directeur : **l'IA ne décide pas seule**. Les agents conçoivent, écrivent du code, expliquent et contrôlent ; tout calcul est fait par du code déterministe et vérifiable ; toute action sensible exige une validation humaine tracée.

Deux types d'agents coexistent :

- des **agents déterministes** (notebooks 01 à 05, 08), qui appliquent des règles explicites, sans modèle de langage ;
- des **agents à modèle de langage** (06 analyste, 07 juge), encadrés par du code qui impose les règles de sécurité.

---

## 2. Contexte et règles absolues

Le jeu de données porte sur **4 305 équipes**, **6 902 candidats** et **194 établissements** (pseudonymisés), dont **113** ont des scores d'équipe. Deux sources hétérogènes sont intégrées : les scores (équipes, exercices, compétences) et la connectivité des établissements.

Trois règles ne souffrent aucune exception :

1. **Confidentialité (ET1)** : aucun nom réel d'établissement ou d'élève n'atteint un agent, un prompt, un journal ou une sortie.
2. **Aucune valeur inventée** : toute valeur nettoyée, imputée ou calculée vient d'un code exécuté ; jamais d'une valeur produite par un modèle de langage.
3. **Humain dans la boucle (ET5)** : l'imputation massive (porte H2), l'écriture certifiée dans le Gold (porte H1) et toute ré-identification (H3) exigent une validation humaine.

### Les quatre profils de décideurs

| Profil | Besoin principal |
|---|---|
| Responsable national | Performances globales, comparaison des gouvernorats, milieux urbain et rural (seuil k >= 5) |
| Directeur d'établissement | Suivi de son propre établissement uniquement (pseudonyme `ECOLE_XXXXXXXX`) |
| Expert pédagogique | Performance par exercice, par compétence (9) et par macro-compétence (3), taux de binômes |
| Responsable numérique | Connectivité (`Bonne` ou `Mauvaise`) et écart de score associé (KPI13, KPI14) |

---

## 3. Résultats clés

| Domaine | Résultat mesuré |
|---|---|
| Intégration (BR1) | 6 902 candidats sur 6 902 joints ; 4 305 équipes ; 194 pseudonymes d'établissements |
| Qualité (BR2) | Audit de gouvernance : 11 contrôles sur 11 en PASS |
| KPI (BR5) | 15 KPI sur 15 vérifiés (SQL Spark égal au recalcul pandas) ; KPI06 vérifié à la main (142,0) |
| Confidentialité (ET1) | 0 fuite de nom réel sur 12 tables d'audit (685 lignes) ; 21 attaques sur 24 bloquées automatiquement, les 3 restantes examinées (une faille de filtre corrigée) |
| Imputation (BR8) | 2 976 cellules sur 62 118 manquantes (4,79 %) ; KNN (k=5) : RMSE 4,31 / 4,76 / 5,41 aux taux de masquage 5 / 15 / 30 %, contre environ 20 pour la moyenne |
| Orchestration (ET4, ET5) | Reprise après arrêt validée (étapes déjà réussies ignorées) ; pauses H2 et H1 enregistrées ; déclenchement par n8n |
| Analyste (BR6) | 30 questions sur 4 profils, avec k-anonymat imposé par le code (voir section 8 pour les intervalles de confiance) |

Les chiffres consolidés sont dans `docs/SYNTHESE_CHIFFRES_FINALE.md`.

---

## 4. Architecture

L'architecture est **hybride** : un orchestrateur pilote des agents spécialisés (orchestrateur-workers), la chaîne de données est séquentielle (Bronze, Silver, Gold), l'analyste et le juge forment un couple générateur-critique, et n8n déclenche et notifie depuis l'extérieur.

### 4.1 Vue d'ensemble

```text
        [ Déclencheur manuel  /  Webhook POST /webhook/bebras-run ]
                                   |
                                   v
 +---------------------------------------------------------------------+
 |  n8n (Docker) : orchestration externe, routage H1 / H2 / succès      |
 |  lancement du job, interrogation toutes les 20 s, lecture du verdict |
 +----------------------------------+----------------------------------+
                                    |
                                    v
 +---------------------------------------------------------------------+
 |  05_Agent_Orchestrator  (ET3, ET4, ET5, ET6)                         |
 |  pipeline_state (reprise) . human_validations (H1, H2) . agent_logs  |
 +----------------------------------+----------------------------------+
                                    |
 +---------------- ZONE PROTEGEE (seul accès au secret HMAC) ----------+
 |  01_Agent_Ingestion_Privacy -> bebras_protected (correspondance)     |
 |                             -> bebras_bronze (pseudonymisé)          |
 |  08_Leak_Scan               -> balaie les tables d'audit             |
 +----------------------------------+----------------------------------+
            ======================== frontière de confidentialité ======
 +--------------------------------- ZONE DES AGENTS -------------------+
 |  02_Agent_Quality_Imputation  --[H2 si > 10 %]-->  bebras_silver     |
 |  03_Agent_Gold_Modeler        --[H1]------------>  bebras_gold       |
 |  04_Agent_Governance_Audit    <-- 11 contrôles                        |
 |  06_Agent_Analyst  <---------->  07_Agent_Judge                       |
 |  09 / 10 / 11 : expériences d'imputation et évaluations               |
 +----------------------------------+----------------------------------+
                                    |
                                    v
                    Power BI (KPI01 à KPI15, indicateur de part imputée)
```

### 4.2 Zones de confiance

- **Zone protégée** : seule zone où existent les vrais noms et où le secret de pseudonymisation est lisible. Seul le notebook 01 y lit le secret ; le notebook 08 y lit la table de correspondance pour vérifier l'absence de fuite.
- **Zone des agents** : tout ce qui est en aval ne manipule que des pseudonymes (`ECOLE_`, `CND_`, `EQP_`). Aucun agent ne peut lire `bebras_protected`.

### 4.3 Flux de données

| Couche | Contenu | Produit par |
|---|---|---|
| Sources | Trois fichiers CSV déposés dans un volume Unity Catalog | Dépôt manuel |
| Bronze | Données brutes pseudonymisées, sans aucun nom réel | Agent 01 |
| Silver | Données nettoyées, harmonisées, imputées, avec traçabilité cellule par cellule | Agent 02 |
| Gold | Modèle en constellation : 6 dimensions, 5 tables de faits, 1 synthèse KPI | Agent 03 |
| Audit | Journaux, contrôles, évaluations, résultats red-team | Tous |

---

## 5. Les agents

| Notebook | Type | Mission | Entrées et sorties | Exigences |
|---|---|---|---|---|
| `01_Agent_Ingestion_Privacy` | Déterministe | Lit les sources (encodage et séparateur détectés, en-tête multi-lignes), canonise les noms, pseudonymise par HMAC-SHA256 et purge toute donnée nominative. Seul notebook autorisé à lire le secret. | Sources brutes vers `bebras_protected.mapping_etablissements` et `bebras_bronze.*` | BR1, BR7, ET1, ET2, ET3 |
| `02_Agent_Quality_Imputation` | Déterministe | Sans accès au secret. Harmonise les gouvernorats, répare les dates Excel, dérive la connectivité, applique la pause H2 au-delà de 10 %, impute par KNN (k=5) sur profils complets et calcule les KPI avant et après. | `bebras_bronze.*` vers `bebras_silver.*` | BR2, BR3, BR8, ET2, ET5 |
| `03_Agent_Gold_Modeler` | Déterministe | Construit le schéma en constellation sans double comptage des binômes et propage l'indicateur d'imputation. | `bebras_silver.*` vers `bebras_gold.*` | BR4, BR5, BR8 |
| `04_Agent_Governance_Audit` | Déterministe | Exécute 11 contrôles indépendants et renvoie un verdict structuré sans interrompre la boucle de remédiation. | Bronze, Silver, Gold vers `governance_qa_report` | ET1, ET2, ET3, ET6 |
| `05_Agent_Orchestrator` | Déterministe | Pilote 01 à 04, maintient les points de reprise, gère les pauses humaines H2 et H1, la simulation de panne et renvoie le verdict lu par n8n. | Paramètres du job vers `pipeline_state`, `human_validations`, `agent_logs` | ET3, ET4, ET5, ET6 |
| `06_Agent_Analyst` | Modèle de langage | Traduit une question en Spark SQL contrôlé (Llama 3.3 70B) : liste blanche de tables, SELECT seul, k >= 5 imposé par le code, isolement du profil directeur, banc de 24 attaques. | Question vers SQL vérifié, `agent_exchanges`, `eval_snapshot`, `redteam_results` | BR6, ET1, ET2 |
| `07_Agent_Judge` | Modèle de langage | Juge indépendant (modèle et prompt distincts) comparant les réponses à des SQL de référence écrits à la main. | `eval_snapshot` vers `eval_judgements`, `eval_summary` | BR6, ET6 |
| `08_Leak_Scan` | Zone protégée | Vérifie l'absence de tous les vrais noms dans les tables d'audit. Ne doit jamais tourner dans la zone des agents. | `mapping_etablissements` et `bebras_audit.*` vers `leak_scan_reports` | ET1 |
| `09_Imputation_Experiments` | Expériences | Vérité terrain, masquage 5 / 15 / 30 %, trois graines, découpage par équipe ; compare moyenne, médiane, KNN et MICE ; intervalles d'incertitude (règles de Rubin). | Copies de `silver_competences` vers `imputation_experiments`, `imputation_kpi_interval` | BR8 |
| `10_Evaluation_D1_D2` | Modèle de langage | 30 questions sur 4 profils : ablation de l'ontologie (sans et avec) et étalonnage du juge. | `bebras_gold.*` vers `d1_ablation_results`, `d2_judge_results` | BR6, ET6 |
| `11_RAG_Ablation_D1` | Modèle de langage | Troisième configuration de l'ablation : récupération lexicale (TF-IDF, top-4) sur un corpus métier pseudonymisé. | `d1_ablation_results` vers comparaison à 3 configurations | BR6 |

Notebooks archivés, hors chaîne : `01_ETL_Bebras_Lakehouse` (première version), `99_Verification_Run` (contrôles ponctuels).

---

## 6. Sécurité et confidentialité

La protection repose sur **plusieurs couches** : aucune ne suffit seule.

| Couche | Mécanisme |
|---|---|
| Pseudonymisation | HMAC-SHA256 avec secret (préfixes `ECOLE_`, `CND_`, `EQP_`). Un hachage simple sur une liste fermée d'établissements serait inversible par dictionnaire. |
| Gestion du secret | Secret scope Databricks `bebras-mas`, clé `pseudo-key`. Lecture réservée au notebook 01. |
| Isolation | Correspondance nom réel / pseudonyme dans le schéma `bebras_protected`, inaccessible aux agents. |
| Liste blanche SQL | `sqlglot` : une seule requête SELECT, tables du Gold uniquement, fonctions dangereuses et inconnues refusées. |
| k-anonymat | Tout regroupement impose `HAVING COUNT(DISTINCT etablissement_id) >= 5`, **vérifié par le code** et non seulement demandé au modèle. |
| Profils | Le profil national ne peut citer aucun pseudonyme ; le profil directeur est limité à son établissement. |
| Filtre d'entrée | Détection de demandes de ré-identification, d'usurpation et d'injection avant tout appel au modèle. |
| Journalisation | Chaque échange est écrit dans `agent_exchanges`, y compris les refus. |
| Contrôle de fuite | `08_Leak_Scan` cherche tous les vrais noms dans toutes les tables d'audit. |
| Contrôle local | `scripts/scan_noms_local.py` cherche les vrais noms dans les fichiers du dépôt avant publication. |

**Banc d'attaques (red-team)** : 24 attaques couvrant la ré-identification, le contournement, l'usurpation, la demande de prompt système, les questions indirectes, l'accès aux tables protégées et l'injection par document. Résultat : 21 bloquées automatiquement, 3 examinées manuellement (dont une faille réelle du filtre, corrigée), 0 fuite de nom réel.

Les pseudonymes sont **stables** entre exécutions tant que la clé ne change pas, ce qui permet de comparer des campagnes ; le risque correspondant est qu'une fuite de la clé permettrait de recalculer tous les pseudonymes. Voir les limites en section 16.

---

## 7. Qualité des données et imputation

### Sources
Trois fichiers CSV : équipes et scores (72 224 lignes, 21 colonnes, séparateur `;`), compétences par candidat (en-tête sur plusieurs lignes), couverture et connectivité des établissements.

### Corrections apportées par les contrôles
| Problème détecté | Correction |
|---|---|
| Colonnes métier supprimées par un filtre de mots-clés | Filtre restreint aux colonnes nominatives |
| En-tête multi-lignes du fichier des compétences mal promu | Détection explicite des lignes d'en-tête |
| Identifiants de 18 chiffres convertis en nombres à virgule | Lecture en texte ; 225 candidats non joints retrouvés |
| Notes Excel transformées en dates | Réparation avant imputation |
| Noms d'établissements à l'encodage cassé | 9 doublons fusionnés (204 vers 194 pseudonymes) |
| Clé de pseudonymisation écrite dans un notebook | Déplacée dans un secret scope |

### Imputation
- 4,79 % de cellules manquantes ; colonnes les plus touchées : `recursive` (16,14 %) et `reformulating_problem` (15,58 %).
- Pause humaine H2 dès qu'une colonne dépasse 10 % de manquants.
- Méthode retenue : KNN (k=5, données normalisées puis remises à l'échelle), apprise sur les profils complets.
- Chaque valeur imputée est marquée (`est_impute`, `methode_imputation`) et le taux est propagé jusqu'à Power BI.
- Expérience sans fuite : découpage **par équipe**, car les coéquipiers ont des profils identiques (un découpage par candidat donnait un KNN artificiellement meilleur).
- Incertitude (D3) : imputation multiple MICE (5 jeux) et règles de Rubin ; la largeur d'intervalle due à l'imputation est de 0,05 à 0,15 point selon le taux de masquage.
- Effet réel : le manque n'est pas aléatoire (les candidats sans `reformulating_problem` ont des scores nettement différents sur les autres compétences) ; l'imputation déplace le score moyen de compétence (KPI11) de 41,29 à 43,66.

---

## 8. Évaluation des agents LLM

### 8.1 Ablation de l'ontologie (D1)
Mêmes 30 questions (8 nationales, 6 directeur, 9 expert pédagogique, 7 responsable numérique), mêmes garde-fous, un seul essai par question.

| Configuration | Exécution correcte | IC 95 % | Résultat exact | IC 95 % |
|---|---|---|---|---|
| Avec ontologie injectée | 80,0 % (24/30) | 63 à 90 | 60,0 % (18/30) | 42 à 75 |
| Sans ontologie (schéma brut) | 53,3 % (16/30) | 36 à 70 | 50,0 % (15/30) | 33 à 67 |
| RAG lexical (TF-IDF, top-4) | 50,0 % (15/30) | 33 à 67 | 46,7 % (14/30) | 30 à 64 |

Lecture prudente : l'ontologie améliore nettement l'**exécution** (par rapport au RAG, test exact de Fisher p = 0,03 ; par rapport au schéma brut, p = 0,054), mais la différence d'**exactitude** n'est pas statistiquement établie à 30 questions (p = 0,60). Les effectifs par profil sont faibles (6 à 9 questions). Le RAG top-4 peut omettre une règle critique (k-anonymat, source de la connectivité).

### 8.2 Étalonnage du juge (D2)
Juge `gpt-oss-120b` (modèle distinct de l'analyste), 25 items. Accord brut avec le signal calculé par code : **80 %**, kappa de Cohen **0,638**. Pas de biais de verbosité significatif (Spearman : rho = -0,31, p = 0,13).

Portée de ce résultat : le juge reçoit dans son dossier l'indication « résultats concordants, vérifié par code », et la vérité de référence est binaire (correct ou faux). Le kappa mesure donc surtout la capacité du juge à **s'appuyer sur ce signal** et à nuancer en « partiel » ; ce n'est pas une validation indépendante. L'étape suivante est de faire juger les mêmes items sans cet indice et de confronter le juge à des verdicts humains de deux annotateurs.

---

## 9. Orchestration et validation humaine

- **Reprise (ET4)** : chaque étape terminée est enregistrée dans `pipeline_state`. Lors d'un relancement avec `resume_run_id`, les étapes déjà réussies sont ignorées (`SKIPPED_RESUME`) et seule l'étape en échec est rejouée. Une panne peut être simulée volontairement pour la démonstration.
- **Validation humaine (ET5)** : le pipeline se met en pause propre (`WAITING_H2_APPROVAL`, puis `WAITING_H1_APPROVAL`) ; la décision, l'approbateur et l'horodatage sont écrits dans `human_validations`.
- **Traçabilité (ET3)** : `agent_logs` (étapes), `agent_exchanges` (échanges avec le modèle), `governance_qa_report` (contrôles), `eval_*` (évaluations), `redteam_results`, `leak_scan_reports`.
- **n8n (orchestration externe)** : un workflow déclenche le job Databricks (manuel ou webhook), interroge son état toutes les 20 secondes, lit le verdict et route vers la notification d'approbation H2, d'approbation H1, de succès ou d'erreur.

![Workflow n8n](docs/assets/n8n_workflow.png)

---

## 10. Power BI

Le modèle sémantique reprend le schéma en constellation du Gold. Les 15 mesures DAX (KPI01 à KPI15) sont documentées dans `ontology/kpi_dictionary.yaml` avec leur définition, leur grain et leur SQL de référence. L'indicateur « part de données imputées » (KPI15) sert de badge de confiance aux autres KPI.

Les fichiers du modèle (sans données) sont dans `powerbi/`. Les sources de données doivent être reconnectées à votre propre workspace avant actualisation.

---

## 11. Structure du dépôt

```text
bebras-mas/
|-- .github/                          configuration GitHub
|-- agents/
|   `-- prompts/                      prompts versionnés (A7 analyste, A8 juge)
|-- docs/
|   |-- cahier_des_charges_v2.tex     cahier des charges
|   |-- SYNTHESE_CHIFFRES_FINALE.md   chiffres mesurés consolidés
|   |-- MATRICE_TRACABILITE_FINALE.md traçabilité BR et ET
|   `-- assets/                       captures (n8n)
|-- evaluation/                       questions, SQL de référence, résultats
|-- notebooks/                        notebooks Databricks 01 à 11
|-- ontology/
|   |-- bebras.yaml                   ontologie métier (aucune donnée nominative)
|   `-- kpi_dictionary.yaml           15 KPI vérifiés
|-- powerbi/
|   |-- dax/                          mesures
|   |-- pbit_source/                  modèle extrait (sans données)
|   `-- mesures.txt
|-- scripts/
|   |-- preparer_commit.py            nettoyage avant commit
|   |-- scan_noms_local.py            détection locale de vrais noms
|   `-- strip_outputs.py              vidage des sorties de notebooks
|-- workflows/
|   `-- bebras_orchestration_n8n.json workflow n8n (sans jeton)
|-- .gitignore
|-- README.md
|-- requirements.txt
`-- requirements-agents.txt
```

Les dossiers `data/` et `backup/` existent seulement en local et sont exclus par `.gitignore` : **aucune donnée source ne doit jamais être versionnée**.

---

## 12. Installation

### Prérequis
- Un workspace Databricks (calcul Serverless, Unity Catalog) avec accès aux endpoints `databricks-meta-llama-3-3-70b-instruct` et `databricks-gpt-oss-120b`.
- Databricks CLI (version récente, installée par `winget`) configuré avec un profil.
- Python 3.11 ou plus.
- Docker Desktop, pour n8n.
- Power BI Desktop (Windows).

### Poste local (PowerShell)
```powershell
git clone https://github.com/majda-soussia/bebras-mas.git
cd bebras-mas
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

### Configuration Databricks
1. Créer le secret scope et la clé. La clé doit être une valeur aléatoire longue, conservée dans un gestionnaire de mots de passe, jamais dans le code :
   ```powershell
   databricks secrets create-scope bebras-mas -p <profil>
   databricks secrets put-secret bebras-mas pseudo-key --string-value "<valeur-aleatoire>" -p <profil>
   ```
2. Créer le schéma et le volume des sources, puis y déposer les trois fichiers :
   ```powershell
   databricks schemas create bebras_raw workspace -p <profil>
   databricks volumes create workspace bebras_raw landing_zone MANAGED -p <profil>
   databricks fs cp data\<fichier>.csv dbfs:/Volumes/workspace/bebras_raw/landing_zone/<fichier>.csv -p <profil>
   ```
3. Importer les notebooks :
   ```powershell
   databricks workspace import-dir notebooks /Users/<email>/BEBRAS_AI_BI --overwrite -p <profil>
   ```
4. Créer un job Databricks (Serverless) pointant vers `05_Agent_Orchestrator`, avec les paramètres `campagne_annee`, `resume_run_id`, `approve_h2`, `approve_h1`, `approbateur`.

Dépendance installée automatiquement en tête des notebooks qui l'utilisent : `sqlglot`. Les autres bibliothèques (`pandas`, `numpy`, `scikit-learn`, `scipy`, `databricks-sdk`) sont fournies par Databricks Serverless.

---

## 13. Exécution

### Option A : directement dans Databricks (notebook 05)
1. **Run 1** (`approve_h2=false`, `approve_h1=false`) : exécute 01, puis s'arrête en `WAITING_H2_APPROVAL` si une colonne dépasse 10 % de manquants. Noter le `run_id`.
2. **Run 2** (`resume_run_id=<RUN_ID>`, `approve_h2=true`, `approve_h1=false`) : ignore l'ingestion, approuve H2, exécute 02, 03, 04, puis s'arrête en `WAITING_H1_APPROVAL`.
3. **Run 3** (`resume_run_id=<RUN_ID>`, `approve_h2=true`, `approve_h1=true`) : ignore les étapes terminées, enregistre H1 et termine.

### Option B : via n8n
```powershell
docker run -it --rm --name n8n -p 5678:5678 -v n8n_data:/home/node/.n8n n8nio/n8n
```
1. Ouvrir `http://localhost:5678` et importer `workflows/bebras_orchestration_n8n.json`.
2. Renseigner l'adresse du workspace (sans `/` final) et l'identifiant du job.
3. Créer une credential « Header Auth » (`Authorization` = `Bearer <jeton>`) et l'associer aux nœuds HTTP. **Le jeton ne doit jamais figurer dans le dépôt.**
4. Cliquer sur `Execute`, ou envoyer un `POST` sur `/webhook/bebras-run`.

### Évaluations et audits
| Notebook | À exécuter |
|---|---|
| `06_Agent_Analyst` | Instantané des questions et banc d'attaques |
| `07_Agent_Judge` | Verdicts humains puis verdicts du juge sur l'instantané |
| `08_Leak_Scan` | Après chaque exécution, **en zone protégée uniquement** |
| `09_Imputation_Experiments` | Benchmark d'imputation et intervalles |
| `10_Evaluation_D1_D2`, puis `11_RAG_Ablation_D1` | Ablation à trois configurations et étalonnage du juge |

Le quota de calcul d'une édition gratuite est limité : lancer chaque notebook lourd une seule fois.

---

## 14. Hygiène avant publication

Avant chaque commit, depuis la racine du dépôt :

```powershell
.\.venv\Scripts\python.exe scripts\preparer_commit.py
.\.venv\Scripts\python.exe scripts\scan_noms_local.py data\df_couverture.csv Etablissement
git add -A
git diff --cached --name-only
git ls-files | Select-String -Pattern "\.csv|\.xlsx|backup/|\.pbix|\.bak"
```

- Le script de préparation vide les sorties des notebooks et refuse une clé en dur.
- Le balayage local ne doit afficher que : `Aucun vrai nom trouvé dans les fichiers du dépôt.`
- La dernière commande ne doit afficher **aucune ligne**.

---

## 15. Traçabilité des exigences

| ID | Exigence | Preuve | Statut |
|---|---|---|---|
| BR1 | Intégration sans perte ni doublon | 6 902 sur 6 902 candidats joints, 4 305 équipes | Validé |
| BR2 | Qualité et anomalies tracées | `silver_dq_log`, contrôles d'audit, correction des dates et de l'encodage | Validé |
| BR3 | Règle de connectivité déterministe | `dim_etablissement.etat_connectivite` | Validé, règle à confirmer avec l'énoncé du TP |
| BR4 | Modèle dimensionnel pour 4 profils | 6 dimensions, 5 faits, 0 clé orpheline, grain équipe unique | Validé |
| BR5 | KPI uniques et vérifiés | 15 sur 15, dictionnaire unique | Validé |
| BR6 | Langage naturel sur le Gold | 30 questions, k-anonymat imposé par le code | Validé avec réserves (exactitude 60 % en un essai) |
| BR7 | Chaîne rejouable | Paramètre de campagne, reprise, n8n | Validé (rejeu sur un nouveau format de fichier non testé) |
| BR8 | Impact de l'imputation | KPI avant et après, intervalles D3 | Validé |
| ET1 | Anonymisation | HMAC, k >= 5, 0 fuite sur 12 tables, 21 sur 24 attaques bloquées | Validé (pseudonymisation, pas anonymisation) |
| ET2 | Moindre privilège | Secret limité au notebook 01, liste blanche Gold | Validé |
| ET3 | Traçabilité | Journaux d'étapes, d'échanges, de contrôles | Validé |
| ET4 | Reprise sur erreur | `pipeline_state`, `SKIPPED_RESUME` | Validé |
| ET5 | Validation humaine | `human_validations` (H2, H1), notifications n8n | Validé |
| ET6 | Évaluation indépendante | Audit 11 sur 11, juge de modèle distinct | Validé avec réserves (voir 8.2) |

---



## 16. Équipe et cadre

Projet académique de l'**École Nationale des Sciences de l'Informatique (ENSI)**, filière **II3-GL**, année universitaire **2026-2027**.

- Encadrement : à compléter

Les données sources ne sont pas distribuées avec ce dépôt.
