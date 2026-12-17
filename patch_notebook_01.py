"""Corrige le notebook 01 : lecture CSV robuste + clé de pseudonymisation via secret scope.

Usage (racine du dépôt) :  python patch_notebook_01.py
Re-exécutable : repart toujours de l'original sauvegardé dans backup/.
"""
import ast
import json
import re
import shutil
import sys
from pathlib import Path

NB = Path("notebooks/01_Agent_Ingestion_Privacy.ipynb")
ORIG = Path("backup/01_Agent_Ingestion_Privacy.orig.ipynb")
ANCIEN_BAK = NB.with_suffix(".ipynb.bak")

HELPERS = '''import csv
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
        return csv.Sniffer().sniff(echantillon, delimiters=",;\\t|").delimiter
    except csv.Error:
        return max(",;\\t|", key=lambda d: echantillon.count(d))


def _convertir_types(df, virgule_decimale):
    for c in df.columns:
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
    df = df.replace(r"^\\s*$", float("nan"), regex=True)
    df = _convertir_types(df, virgule_decimale=(sep == ";"))
    print(f"[CSV] {os.path.basename(chemin)} | encodage={enc} | separateur={sep!r} | "
          f"lignes={len(df)} | colonnes={largeur} | largeurs_de_ligne={dict(largeurs.most_common(3))}")
    return df


'''

ANCIEN = "return pd.read_csv(chemin)"
NOUVEAU = "return lire_csv_robuste(chemin)"

SEL_SECURISE = """try:
    PSEUDO_SALT = dbutils.secrets.get("bebras-mas", "pseudo-key")
except Exception:
    dbutils.widgets.text("pseudo_key", "")
    PSEUDO_SALT = dbutils.widgets.get("pseudo_key")
assert PSEUDO_SALT, "Cle de pseudonymisation absente : arret (echec ferme)"
"""


def charger_original():
    Path("backup").mkdir(exist_ok=True)
    if not ORIG.exists():
        source = ANCIEN_BAK if ANCIEN_BAK.exists() else NB
        shutil.copy(source, ORIG)
    if ANCIEN_BAK.exists():
        ANCIEN_BAK.unlink()          # ne doit plus rester dans notebooks/ (import-dir l'enverrait)
    texte = ORIG.read_text(encoding="utf-8")
    if "def lire_csv_robuste" in texte:
        sys.exit("backup/ contient déjà une version corrigée : remets l'original d'abord.")
    return json.loads(texte)


def main():
    if not NB.exists():
        sys.exit(f"Introuvable : {NB} (lance le script depuis la racine du dépôt)")
    nb = charger_original()

    lecture_ok = sel_ok = False
    for cell in nb["cells"]:
        if cell.get("cell_type") != "code":
            continue
        src = "".join(cell["source"])
        modifie = False
        if "def lire_fichier_tabulaire" in src and ANCIEN in src:
            src = src.replace("def lire_fichier_tabulaire", HELPERS + "def lire_fichier_tabulaire", 1)
            src = src.replace(ANCIEN, NOUVEAU, 1)
            lecture_ok = modifie = True
        nouveau, n = re.subn(r'(?m)^PSEUDO_SALT\s*=\s*["\'][^\n]*$', SEL_SECURISE.rstrip("\n"), src, count=1)
        if n:
            src, sel_ok, modifie = nouveau, True, True
        if modifie:
            ast.parse(src)           # refuse d'écrire un notebook invalide
            cell["source"] = src.splitlines(keepends=True)
            cell["outputs"] = []

    if not (lecture_ok and sel_ok):
        sys.exit(f"Correctif incomplet (lecture={lecture_ok}, sel={sel_ok}) : rien n'a été modifié.")

    texte = "".join("".join(c["source"]) for c in nb["cells"] if c.get("cell_type") == "code")
    ancien_sel_restant = re.search(r'(?m)^PSEUDO_SALT\s*=\s*["\']', texte) is not None
    print("Lecture CSV robuste :", "OK")
    print("Sel via secret scope :", "OUI" if ("dbutils.secrets.get" in texte and not ancien_sel_restant) else "NON")
    NB.write_text(json.dumps(nb, indent=1, ensure_ascii=False), encoding="utf-8")
    print("Notebook corrigé. L'original est dans backup/ (ne jamais le commiter).")


if __name__ == "__main__":
    main()