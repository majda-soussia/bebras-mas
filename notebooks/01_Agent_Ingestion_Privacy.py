# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Agent d'Ingestion et de Pseudonymisation (`Agent_Ingestion_Privacy`)
# MAGIC
# MAGIC **Projet :** AI-Based BI : Automatisation de la chaîne BI BEBRAS Tunisie par Système Multi-Agents (MAS)  
# MAGIC **Binôme :** Salma REZGUI & Majda SOUSSIA — II3-GL (2026–2027)  
# MAGIC **Exigences couvertes :** `BR1` (Ingestion intégrale et réconciliation source/cible), `BR7` (Paramétrage multi-campagnes), `ET1` (Protection des données personnelles et pseudonymisation avant la Zone des Agents), `ET2` (Isolation stricte `bebras_protected` vs `bebras_bronze`), `ET3` (Traçabilité)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Rôle et principes de sécurité (`ET1` & `ET2`)
# MAGIC 1. **Frontière de confidentialité (`ET1`) :** Cet agent est le seul composant autorisé à lire les fichiers Excel bruts contenant les noms réels des établissements, équipes et candidats.
# MAGIC 2. **Pseudonymisation déterministe (`HMAC-SHA256`) :**
# MAGIC    * Chaque établissement est canonisé puis converti en identifiant opaque `ECOLE_XXXXXXXX`.
# MAGIC    * La table de correspondance est isolée dans `workspace.bebras_protected.mapping_etablissements` (inaccessible aux agents `02`, `03` et `04`).
# MAGIC    * Aucun nom d'établissement, d'élève ou d'enseignant n'est écrit dans `workspace.bebras_bronze` ni dans `workspace.bebras_audit.agent_logs`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 1 — Initialisation des schémas, widgets et journalisation d'audit (`BR7` & `ET3`)
# MAGIC Crée les schémas Unity Catalog (`bebras_protected`, `bebras_bronze`, `bebras_audit`), initialise la table `agent_logs` et récupère les paramètres transmis par l'orchestrateur.

# COMMAND ----------

import os
import re
import sys
import hmac
import hashlib
import zipfile
import subprocess
import unicodedata
import xml.etree.ElementTree as ET
import pandas as pd
from datetime import datetime

# ==============================================================================
# CELLULE 1 : INITIALISATION DES SCHÉMAS & PARAMÈTRES D'INGESTION (BR7 & ET3)
# ==============================================================================
AGENT_NAME = "Agent_Ingestion_Privacy"
PROMPT_VERSION = "v2.4"
try:
    PSEUDO_SALT = dbutils.secrets.get("bebras-mas", "pseudo-key")
except Exception:
    dbutils.widgets.text("pseudo_key", "")
    PSEUDO_SALT = dbutils.widgets.get("pseudo_key")
assert PSEUDO_SALT, "Cle de pseudonymisation absente : arret (echec ferme)"

try:
    dbutils.widgets.text("pipeline_run_id", "")
    dbutils.widgets.text("campagne_annee", "2024")
    dbutils.widgets.text("volume_base_path", "/Volumes/workspace/bebras_raw/landing_zone")

    PIPELINE_RUN_ID = dbutils.widgets.get("pipeline_run_id").strip() or f"RUN_ING_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    CAMPAGNE_ANNEE = int(dbutils.widgets.get("campagne_annee") or 2024)
    VOLUME_BASE_PATH = dbutils.widgets.get("volume_base_path").strip() or "/Volumes/workspace/bebras_raw/landing_zone"
except Exception:
    PIPELINE_RUN_ID = f"RUN_ING_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    CAMPAGNE_ANNEE = 2024
    VOLUME_BASE_PATH = "/Volumes/workspace/bebras_raw/landing_zone"

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.bebras_protected")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.bebras_bronze")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.bebras_audit")

spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.bebras_audit.agent_logs (
    run_id STRING,
    timestamp STRING,
    agent_name STRING,
    prompt_version STRING,
    step STRING,
    status STRING,
    details STRING
) USING DELTA
""")


def log_agent_event(step: str, status: str, details: str):
    entry = spark.createDataFrame([{
        "run_id": PIPELINE_RUN_ID,
        "timestamp": datetime.now().isoformat(),
        "agent_name": AGENT_NAME,
        "prompt_version": PROMPT_VERSION,
        "step": step,
        "status": status,
        "details": str(details)[:1000]
    }])
    entry.write.format("delta").mode("append").saveAsTable("workspace.bebras_audit.agent_logs")


print(f"[INIT] Agent={AGENT_NAME} | Run={PIPELINE_RUN_ID} | Campagne={CAMPAGNE_ANNEE} | Version={PROMPT_VERSION}")
print(f"[INIT] Chemin volume configuré : {VOLUME_BASE_PATH}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 2 — Résolution automatique du Volume source et lecture Excel robuste (`BR1`)
# MAGIC Localise les trois fichiers sources (`fichier_merged.xlsx`, `Score_par_competenceFinal.xlsx`, `df_couverture.xlsx`) et garantit leur lecture sur Databricks Serverless grâce à un double moteur (`openpyxl` + lecteur XML natif en repli).

# COMMAND ----------

# ==============================================================================
# CELLULE 2 : DÉCOUVERTE & CHARGEMENT ROBUSTE DES FICHIERS EXCEL (BR1)
# ==============================================================================
def assurer_openpyxl() -> bool:
    try:
        import openpyxl  # noqa: F401
        return True
    except ImportError:
        try:
            subprocess.check_call(
                [sys.executable, "-m", "pip", "install", "-q", "openpyxl"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL
            )
            import openpyxl  # noqa: F401
            return True
        except Exception:
            return False


def _col_letter_to_idx(cell_ref: str) -> int:
    letters = "".join(ch for ch in cell_ref if ch.isalpha()).upper()
    idx = 0
    for ch in letters:
        idx = idx * 26 + (ord(ch) - ord("A") + 1)
    return max(idx - 1, 0)


def lire_xlsx_natif_stdlib(chemin: str) -> pd.DataFrame:
    ns = {"main": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
    with zipfile.ZipFile(chemin, "r") as zf:
        shared_strings = []
        if "xl/sharedStrings.xml" in zf.namelist():
            root_ss = ET.fromstring(zf.read("xl/sharedStrings.xml"))
            for si in root_ss.findall("main:si", ns):
                textes = [t.text or "" for t in si.findall(".//main:t", ns)]
                shared_strings.append("".join(textes))

        sheet_files = sorted([
            n for n in zf.namelist()
            if n.startswith("xl/worksheets/sheet") and n.endswith(".xml")
        ])
        if not sheet_files:
            raise ValueError(f"Aucune feuille XML trouvée dans {chemin}")

        root_ws = ET.fromstring(zf.read(sheet_files[0]))
        rows_data = []
        max_cols = 0

        for row_el in root_ws.findall(".//main:sheetData/main:row", ns):
            row_dict = {}
            for c_el in row_el.findall("main:c", ns):
                ref = c_el.attrib.get("r", "")
                col_idx = _col_letter_to_idx(ref) if ref else len(row_dict)
                c_type = c_el.attrib.get("t", "")
                val_el = c_el.find("main:v", ns)
                is_el = c_el.find("main:is", ns)

                val = None
                if c_type == "s" and val_el is not None and val_el.text is not None:
                    ss_i = int(val_el.text)
                    val = shared_strings[ss_i] if 0 <= ss_i < len(shared_strings) else None
                elif c_type == "inlineStr" and is_el is not None:
                    val = "".join(t.text or "" for t in is_el.findall(".//main:t", ns))
                elif val_el is not None:
                    val = val_el.text

                row_dict[col_idx] = val
                if col_idx + 1 > max_cols:
                    max_cols = col_idx + 1

            if row_dict:
                rows_data.append(row_dict)

        if not rows_data:
            return pd.DataFrame()

        header_map = rows_data[0]
        headers = [
            str(header_map.get(i)).strip() if header_map.get(i) not in [None, ""] else f"col_{i}"
            for i in range(max_cols)
        ]
        records = []
        for r_dict in rows_data[1:]:
            records.append([r_dict.get(i, None) for i in range(max_cols)])
        return pd.DataFrame(records, columns=headers)


def localiser_fichiers_sources(chemin_prioritaire: str) -> dict:
    chemins_candidats = [
        chemin_prioritaire,
        "/Volumes/workspace/bebras_raw/landing_zone",
        "/Volumes/workspace/default/bebras_raw",
        "/Volumes/workspace/bebras_raw/raw",
        "/Volumes/workspace/default/landing_zone"
    ]
    if os.path.exists("/Volumes/workspace"):
        for racine, _, files in os.walk("/Volumes/workspace"):
            if any(f.lower().endswith((".xlsx", ".xls", ".csv")) for f in files):
                if racine not in chemins_candidats:
                    chemins_candidats.append(racine)

    motifs_cibles = {
        "equipes": ["fichier_merged", "merged", "equipe"],
        "competences": ["score_par_competence", "competence"],
        "couverture": ["df_couverture", "couverture"]
    }

    for dossier in chemins_candidats:
        if not dossier or not os.path.exists(dossier):
            continue
        fichiers = [
            f for f in os.listdir(dossier)
            if f.lower().endswith((".xlsx", ".xls", ".csv")) and not f.startswith("~$")
        ]
        trouves = {}
        for cle_table, mots_cles in motifs_cibles.items():
            for f in fichiers:
                f_low = f.lower()
                if any(mc in f_low for mc in mots_cles):
                    trouves[cle_table] = os.path.join(dossier, f)
                    break
        if len(trouves) == 3:
            return trouves

    inventaire = []
    if os.path.exists("/Volumes/workspace"):
        for racine, _, files in os.walk("/Volumes/workspace"):
            inventaire.append(f"{racine} -> {files}")
    raise FileNotFoundError(
        f"Les 3 fichiers sources BEBRAS sont introuvables dans '{chemin_prioritaire}'. "
        f"Contenu détecté sous /Volumes/workspace : {inventaire}"
    )


import csv
from collections import Counter


def _detecter_encodage(chemin):
    for enc in ("utf-8-sig", "cp1252", "latin-1"):
        try:
            with open(chemin, "r", encoding=enc) as f:
                f.read()
            return enc
        except UnicodeDecodeError:
            continue
    raise ValueError(f"Encodage illisible : {chemin}")


def _detecter_separateur(chemin, enc):
    with open(chemin, "r", encoding=enc, newline="") as f:
        echantillon = "".join(next(f, "") for _ in range(50))
    try:
        return csv.Sniffer().sniff(echantillon, delimiters=",;\t|").delimiter
    except csv.Error:
        return max(",;\t|", key=lambda d: echantillon.count(d))


def _convertir_types(df, virgule_decimale):
    for c in df.columns:
        if str(c).strip().lower().startswith("id"):
            continue  # un identifiant reste du texte, jamais un float
        s = df[c].astype(object)
        if virgule_decimale:
            s = s.map(lambda x: x.replace(",", ".") if isinstance(x, str) else x)
        conv = pd.to_numeric(s, errors="coerce")
        if conv.notna().sum() == df[c].notna().sum():
            df[c] = conv
    return df


def lire_csv_robuste(chemin):
    """Lecture CSV tolérante : encodage et séparateur détectés, lignes irrégulières
    complétées (aucune ligne n'est supprimée, BR1). Aucun contenu n'est affiché."""
    enc = _detecter_encodage(chemin)
    sep = _detecter_separateur(chemin, enc)
    with open(chemin, "r", encoding=enc, newline="") as f:
        lignes = list(csv.reader(f, delimiter=sep, quotechar='"'))
    lignes = [l for l in lignes if any(str(x).strip() for x in l)]
    largeurs = Counter(len(l) for l in lignes)
    largeur = max(largeurs)
    lignes = [l + [None] * (largeur - len(l)) for l in lignes]
    entete = [(c.strip() if c and c.strip() else f"Unnamed: {i}") for i, c in enumerate(lignes[0])]
    vus, uniques = {}, []
    for e in entete:
        if e in vus:
            vus[e] += 1
            uniques.append(f"{e}.{vus[e]}")
        else:
            vus[e] = 0
            uniques.append(e)
    df = pd.DataFrame(lignes[1:], columns=uniques)
    df = df.replace(r"^\s*$", float("nan"), regex=True)
    df = _convertir_types(df, virgule_decimale=(sep == ";"))
    print(f"[CSV] {os.path.basename(chemin)} | encodage={enc} | separateur={sep!r} | "
          f"lignes={len(df)} | colonnes={largeur} | largeurs_de_ligne={dict(largeurs.most_common(3))}")
    return df


def lire_fichier_tabulaire(chemin: str, has_openpyxl: bool) -> pd.DataFrame:
    if chemin.lower().endswith(".csv"):
        return lire_csv_robuste(chemin)
    if has_openpyxl:
        return pd.read_excel(chemin, engine="openpyxl")
    return lire_xlsx_natif_stdlib(chemin)


try:
    HAS_OPENPYXL = assurer_openpyxl()
    print(f"[ENGINE] Moteur lecture Excel : {'openpyxl' if HAS_OPENPYXL else 'stdlib_xml_fallback'}")

    fichiers_sources = localiser_fichiers_sources(VOLUME_BASE_PATH)
    for role, path_f in fichiers_sources.items():
        print(f"[SOURCE] {role:<12} -> {path_f}")

    df_src_eq = lire_fichier_tabulaire(fichiers_sources["equipes"], HAS_OPENPYXL)
    df_src_comp = lire_fichier_tabulaire(fichiers_sources["competences"], HAS_OPENPYXL)
    df_src_couv = lire_fichier_tabulaire(fichiers_sources["couverture"], HAS_OPENPYXL)

    print(f"[READ] Lignes lues : equipes={len(df_src_eq)} | competences={len(df_src_comp)} | couverture={len(df_src_couv)}")
except Exception as err:
    log_agent_event("LECTURE_SOURCES", "FAILED", f"{type(err).__name__}: {err}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 3 — Normalisation des en-têtes (déduplication & multi-niveaux) et pseudonymisation HMAC-SHA256 (`ET1`)
# MAGIC 1. Convertit tous les noms de colonnes en `snake_case` ASCII propre et **déduplique systématiquement les noms de colonnes** (`dedupliquer_colonnes`) afin d'éviter toute collision lorsqu'un fichier Excel fusionné contient deux colonnes de même libellé.
# MAGIC 2. Résout l'en-tête à deux niveaux de `Score_par_competenceFinal.xlsx` (super-en-têtes de macro-compétences en ligne 0, sous-compétences réelles en ligne 1).
# MAGIC 3. Canonise les libellés d'établissements (`ECOLE_XXXXXXXX`), pseudonymise les identifiants d'équipes (`EQP_...`) et de candidats (`CND_...`), alimente `workspace.bebras_protected.mapping_etablissements`, supprime **toutes** les colonnes nominatives et normalise les types avant la création des tables Delta Bronze.

# COMMAND ----------

# ==============================================================================
# CELLULE 3 : NORMALISATION & PSEUDONYMISATION DÉTERMINISTE (ET1)
# ==============================================================================
def nettoyer_nom_colonne(col: str) -> str:
    s = str(col).strip().lower()
    s = "".join(c for c in unicodedata.normalize("NFD", s) if unicodedata.category(c) != "Mn")
    s = re.sub(r"[^a-z0-9]+", "_", s)
    return s.strip("_")


def dedupliquer_colonnes(cols: list) -> list:
    vus = {}
    resultat = []
    for c in cols:
        base = c if c else "col"
        if base not in vus:
            vus[base] = 0
            resultat.append(base)
        else:
            vus[base] += 1
            resultat.append(f"{base}_{vus[base]}")
    return resultat


def canoniser_etablissement(nom) -> str:
    if isinstance(nom, (pd.Series, pd.DataFrame)):
        nom = nom.iloc[0] if len(nom) > 0 else None
    if nom is None or pd.isna(nom) or str(nom).strip().lower() in ["", "nan", "none", "null"]:
        return "ETABLISSEMENT_INCONNU"
    s = str(nom)
    if "\u00c3" in s:  # UTF-8 lu comme du latin-1
        for enc in ("cp1252", "latin-1"):
            try:
                s = s.encode(enc).decode("utf-8")
                break
            except UnicodeError:
                pass
    s = s.lower().strip()
    s = "".join(c for c in unicodedata.normalize("NFD", s) if unicodedata.category(c) != "Mn")
    s = re.sub(r"[^a-z0-9\s]", " ", s)
    remplacements = {
        r"\blycee\b": "lycee",
        r"\blyc\b": "lycee",
        r"\bcollege\b": "college",
        r"\bcoll\b": "college",
        r"\bprep\b": "preparatoire",
        r"\becole\b": "ecole",
        r"\binst\b": "institut"
    }
    for pattern, repl in remplacements.items():
        s = re.sub(pattern, repl, s)
    s = re.sub(r"\s+", " ", s).strip()
    return s or "ETABLISSEMENT_INCONNU"


def generer_pseudo_id(prefixe: str, valeur_canonique: str, longueur: int = 8) -> str:
    digest = hmac.new(
        PSEUDO_SALT.encode("utf-8"),
        valeur_canonique.encode("utf-8"),
        hashlib.sha256
    ).hexdigest()[:longueur].upper()
    return f"{prefixe}_{digest}"


def trouver_col_etablissement(df: pd.DataFrame):
    priorites = [
        "nom_etablissement", "etablissement", "ecole", "nom_de_l_etablissement",
        "etablissement_scolaire", "school", "institution", "etab", "centre"
    ]
    for p in priorites:
        if p in df.columns:
            return p
    for c in df.columns:
        if any(k in c for k in ["etablissement", "ecole", "school", "etab"]) and not c.endswith("_id"):
            return c
    return None


def promouvoir_entete_competences(df: pd.DataFrame) -> pd.DataFrame:
    df_out = df.copy()
    df_out.columns = dedupliquer_colonnes([nettoyer_nom_colonne(c) for c in df_out.columns])

    # Détection de l'en-tête multi-niveau Excel (ligne 0 = macro-compétences, ligne 1 = sous-compétences)
    if len(df_out) > 1:
        premiere_ligne = [str(v).lower().strip() if pd.notna(v) else "" for v in df_out.iloc[0].tolist()]
        mots_sous_comp = [
            "reformulating", "recursive", "abstraction", "decomposition",
            "evaluating", "hypothesis", "heuristic", "data_management", "data management"
        ]
        if any(any(m in cell for m in mots_sous_comp) for cell in premiere_ligne):
            nouveaux_noms = []
            for idx, val in enumerate(df_out.iloc[0].tolist()):
                if idx == 0:
                    nom_c = nettoyer_nom_colonne(val) if pd.notna(val) and str(val).strip() != "" else "id_candidat"
                    if nom_c in ["", "nan", "none", "sub_skills_of_rl_sr"]:
                        nom_c = "id_candidat"
                    nouveaux_noms.append(nom_c)
                else:
                    nom_c = nettoyer_nom_colonne(val) if pd.notna(val) and str(val).strip() != "" else df_out.columns[idx]
                    nouveaux_noms.append(nom_c)
            df_out.columns = dedupliquer_colonnes(nouveaux_noms)
            df_out = df_out.iloc[1:].reset_index(drop=True)

    # S'assurer que la première colonne identifiant est nommée id_candidat
    if "id_candidat" not in df_out.columns and "sub_skills_of_rl_sr" in df_out.columns:
        df_out = df_out.rename(columns={"sub_skills_of_rl_sr": "id_candidat"})
    df_out.columns = dedupliquer_colonnes(list(df_out.columns))
    return df_out


try:
    df_eq_clean = df_src_eq.copy()
    df_eq_clean.columns = dedupliquer_colonnes([nettoyer_nom_colonne(c) for c in df_eq_clean.columns])

    df_comp_clean = df_src_comp.iloc[2:].reset_index(drop=True)
    noms = [nettoyer_nom_colonne(v) for v in df_src_comp.iloc[1].tolist()[1:]]
    df_comp_clean.columns = ["id_candidat"] + noms
    attendues = {"reformulating_problem", "recursive", "abstraction_and_modeling", "decomposition",
                 "evaluating", "hypothesis_generation", "heuristic_reasoning",
                 "data_management_processing", "data_management_representation"}
    assert set(noms) == attendues, f"Competences inattendues : {noms}"
    df_comp_clean["id_candidat"] = df_comp_clean["id_candidat"].astype(str).str.replace(",", ".", regex=False)

    df_couv_clean = df_src_couv.copy()
    df_couv_clean.columns = dedupliquer_colonnes([nettoyer_nom_colonne(c) for c in df_couv_clean.columns])

    mapping_records = {}

    def appliquer_pseudo_etablissement(df: pd.DataFrame, nom_source: str, obligatoire: bool = True) -> pd.DataFrame:
        col_etab = trouver_col_etablissement(df)
        if col_etab is None:
            if obligatoire:
                raise KeyError(f"Aucune colonne établissement trouvée dans {nom_source}. Colonnes={list(df.columns)}")
            print(f"[INFO] Pas de colonne établissement directe dans {nom_source} (jointure via id_candidat en Gold).")
            return df.copy()

        serie_etab = df[col_etab]
        if isinstance(serie_etab, pd.DataFrame):
            serie_etab = serie_etab.iloc[:, 0]

        bruts = serie_etab.fillna("ETABLISSEMENT_INCONNU").astype(str).str.strip().tolist()
        canoniques = [canoniser_etablissement(b) for b in bruts]
        pseudo_ids = [generer_pseudo_id("ECOLE", c, 8) for c in canoniques]

        for brut, canon, pid in zip(bruts, canoniques, pseudo_ids):
            if (pid, brut) not in mapping_records:
                mapping_records[(pid, brut)] = {
                    "etablissement_id": pid,
                    "nom_canonique_protege": canon,
                    "nom_brut_source": brut,
                    "source_origine": nom_source,
                    "campagne_annee": int(CAMPAGNE_ANNEE),
                    "date_enregistrement": datetime.now().isoformat()
                }

        df_out = df.copy()
        df_out["etablissement_id"] = pseudo_ids
        return df_out

    df_eq_pseudo = appliquer_pseudo_etablissement(df_eq_clean, "raw_equipes", obligatoire=True)
    df_comp_pseudo = appliquer_pseudo_etablissement(df_comp_clean, "raw_competences", obligatoire=False)
    df_couv_pseudo = appliquer_pseudo_etablissement(df_couv_clean, "raw_couverture", obligatoire=True)

    def pseudonymiser_colonne_id(df: pd.DataFrame, candidats_cols: list, nom_cible: str, prefixe: str) -> pd.DataFrame:
        df_out = df.copy()
        col_trouvee = None
        for cand in candidats_cols:
            if cand in df_out.columns:
                col_trouvee = cand
                break
        if col_trouvee is None:
            for c in df_out.columns:
                if any(cand in c for cand in candidats_cols):
                    col_trouvee = c
                    break
        if col_trouvee is not None:
            serie_id = df_out[col_trouvee]
            if isinstance(serie_id, pd.DataFrame):
                serie_id = serie_id.iloc[:, 0]
            vals = serie_id.fillna("").astype(str).str.strip().tolist()
            if prefixe == "CND":  # Excel ne garde que 15 chiffres
                vals = [v.replace(",", ".") for v in vals]
                vals = [str(int(float(f"{float(v):.15g}"))) if re.fullmatch(r"\d+(\.\d+)?([eE]\+?\d+)?", v) else v for v in vals]
            df_out[nom_cible] = [
                v if v.startswith(f"{prefixe}_")
                else generer_pseudo_id(prefixe, v if v not in ["", "nan", "none", "null"] else f"ROW_{i}", 10)
                for i, v in enumerate(vals)
            ]
            if col_trouvee != nom_cible:
                df_out = df_out.drop(columns=[col_trouvee])
        return df_out

    df_eq_pseudo = pseudonymiser_colonne_id(df_eq_pseudo, ["id_equipe", "equipe_id", "equipe", "team_id", "team"], "id_equipe", "EQP")
    df_eq_pseudo = pseudonymiser_colonne_id(df_eq_pseudo, ["id_candidat", "candidat_id", "candidat", "student_id", "eleve"], "id_candidat", "CND")
    df_comp_pseudo = pseudonymiser_colonne_id(df_comp_pseudo, ["id_candidat", "candidat_id", "candidat", "student_id", "eleve", "id"], "id_candidat", "CND")
    df_comp_pseudo = pseudonymiser_colonne_id(df_comp_pseudo, ["id_equipe", "equipe_id", "equipe", "team_id"], "id_equipe", "EQP")

    MOTS_CLES_PII = [
        "etablissement", "ecole", "school", "nom", "prenom", "candidat", "eleve",
        "equipe", "team", "enseignant", "professeur", "coordinateur", "email", "mail", "tel", "phone"
    ]

    def purger_colonnes_nominatives(df: pd.DataFrame) -> pd.DataFrame:
        cols_a_supprimer = [
            c for c in df.columns
            if c not in ["etablissement_id", "id_equipe", "id_candidat", "nombre_equipe", "num_equipe", "score_total_equipe", "connexion_de_l_etablissement", "region_etablissement"]
            and any(pii in c for pii in MOTS_CLES_PII)
        ]
        return df.drop(columns=cols_a_supprimer, errors="ignore")

    def normaliser_types_bronze(df: pd.DataFrame) -> pd.DataFrame:
        df_clean = df.copy()
        df_clean.columns = dedupliquer_colonnes(list(df_clean.columns))
        for col in df_clean.columns:
            if col == "_campagne_annee":
                continue
            vals = df_clean[col].tolist()
            df_clean[col] = [
                None if (v is None or pd.isna(v) or str(v).strip().lower() in ["", "nan", "none", "null"])
                else str(v).strip()
                for v in vals
            ]
        return df_clean

    df_eq_bronze = normaliser_types_bronze(purger_colonnes_nominatives(df_eq_pseudo))
    df_comp_bronze = normaliser_types_bronze(purger_colonnes_nominatives(df_comp_pseudo))
    df_couv_bronze = normaliser_types_bronze(purger_colonnes_nominatives(df_couv_pseudo))

    ts_ing = datetime.now().isoformat()
    for df_b, src_name in [
        (df_eq_bronze, os.path.basename(fichiers_sources["equipes"])),
        (df_comp_bronze, os.path.basename(fichiers_sources["competences"])),
        (df_couv_bronze, os.path.basename(fichiers_sources["couverture"]))
    ]:
        df_b["_run_id"] = PIPELINE_RUN_ID
        df_b["_campagne_annee"] = int(CAMPAGNE_ANNEE)
        df_b["_ingestion_timestamp"] = ts_ing
        df_b["_source_file"] = src_name

    print(f"[PRIVACY] Établissements uniques pseudonymisés : {len({k[0] for k in mapping_records})}")
    print(f"[BRONZE-PREP] Colonnes raw_equipes     : {list(df_eq_bronze.columns)}")
    print(f"[BRONZE-PREP] Colonnes raw_competences : {list(df_comp_bronze.columns)}")
    print(f"[BRONZE-PREP] Colonnes raw_couverture  : {list(df_couv_bronze.columns)}")
except Exception as err:
    log_agent_event("PSEUDONYMISATION_PREP", "FAILED", f"{type(err).__name__}: {err}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cellule 4 — Écriture isolée (`bebras_protected` et `bebras_bronze`) et vérification bloquante (`ET2` & `BR1`)
# MAGIC Persiste la table de correspondance dans `workspace.bebras_protected.mapping_etablissements`, écrit les trois tables anonymisées dans `workspace.bebras_bronze`, vérifie explicitement que les 3 tables existent et sont non vides avant de rendre la main à l'orchestrateur.

# COMMAND ----------

# ==============================================================================
# CELLULE 4 : ÉCRITURE EN ZONE PROTÉGÉE & COUCHE BRONZE + VÉRIFICATION (ET2 & BR1)
# ==============================================================================
try:
    df_mapping_prot = pd.DataFrame(list(mapping_records.values()))
    (
        spark.createDataFrame(df_mapping_prot)
        .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        .saveAsTable("workspace.bebras_protected.mapping_etablissements")
    )
    print(f"[WRITE-PROTECTED] workspace.bebras_protected.mapping_etablissements : {len(df_mapping_prot)} lignes")

    tables_bronze = {
        "raw_equipes": df_eq_bronze,
        "raw_competences": df_comp_bronze,
        "raw_couverture": df_couv_bronze
    }

    for nom_table, df_b in tables_bronze.items():
        nom_complet = f"workspace.bebras_bronze.{nom_table}"
        (
            spark.createDataFrame(df_b)
            .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
            .saveAsTable(nom_complet)
        )
        assert spark.catalog.tableExists(nom_complet), f"Échec création table {nom_complet}"
        nb_lignes = spark.table(nom_complet).count()
        assert nb_lignes > 0, f"Table {nom_complet} vide après écriture"
        print(f"[WRITE-BRONZE] {nom_complet:<42} : {nb_lignes:>6} lignes")

    log_agent_event(
        "INGESTION_PSEUDONYMISATION_BRONZE",
        "SUCCESS",
        (
            f"Ingestion reussie : raw_equipes={len(df_eq_bronze)}, "
            f"raw_competences={len(df_comp_bronze)}, raw_couverture={len(df_couv_bronze)}, "
            f"etablissements_uniques={len({k[0] for k in mapping_records})}."
        )
    )
    print(f"\n[FIN] {AGENT_NAME} terminé avec succès (Run={PIPELINE_RUN_ID}).")
except Exception as err:
    log_agent_event("ECRITURE_BRONZE", "FAILED", f"{type(err).__name__}: {err}")
    raise