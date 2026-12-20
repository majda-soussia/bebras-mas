r"""Balaie les fichiers du dépôt (suivis ou prêts à l'être) à la recherche de vrais noms d'établissements.

Usage (racine du dépôt) :
  .\.venv\Scripts\python.exe scripts\scan_noms_local.py data\df_couverture.csv
      -> affiche seulement les EN-TÊTES du CSV, pour choisir la colonne des noms
  .\.venv\Scripts\python.exe scripts\scan_noms_local.py data\df_couverture.csv NOM_DE_LA_COLONNE
      -> balaie le dépôt ; n'affiche jamais un nom, seulement des fichiers et des comptages
"""
import csv
import json
import subprocess
import sys
import unicodedata
from pathlib import Path

EXTENSIONS = {".py", ".ipynb", ".md", ".yaml", ".yml", ".txt", ".json", ".tex", ".sql", ".dax", ".csv"}
LONGUEUR_MIN = 8


def norm(texte):
    s = unicodedata.normalize("NFKD", str(texte))
    s = "".join(c for c in s if not unicodedata.combining(c))
    return " ".join(s.lower().split())


RACINE = Path.cwd().resolve()


def chemin_sur(chemin):
    """Refuse tout chemin hors du depot (evite la lecture d'un fichier arbitraire)."""
    p = Path(chemin).resolve()
    try:
        p.relative_to(RACINE)
    except ValueError:
        sys.exit(f"Chemin refuse (hors du depot) : {chemin}")
    if not p.is_file():
        sys.exit(f"Fichier introuvable : {chemin}")
    return p


def lire_texte(chemin):
    p = chemin_sur(chemin)
    for enc in ("utf-8-sig", "cp1252", "latin-1"):
        try:
            return p.read_text(encoding=enc)
        except UnicodeDecodeError:
            continue
    return ""


def lire_csv(chemin):
    txt = lire_texte(chemin)
    try:
        sep = csv.Sniffer().sniff(txt[:5000], delimiters=",;\t|").delimiter
    except csv.Error:
        sep = ","
    return list(csv.reader(txt.splitlines(), delimiter=sep))


def texte_du_fichier(chemin):
    txt = lire_texte(chemin)
    if Path(chemin).suffix == ".ipynb":
        try:
            txt = json.dumps(json.loads(txt), ensure_ascii=False)   # décode les \\uXXXX
        except ValueError:
            pass
    return norm(txt)


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    lignes = lire_csv(sys.argv[1])
    entetes = lignes[0]
    if len(sys.argv) < 3:
        print("En-têtes du fichier :")
        for i, e in enumerate(entetes):
            print(f"  [{i}] {e}")
        print("Relance avec le nom exact de la colonne des noms d'établissements.")
        return
    col = sys.argv[2]
    if col not in entetes:
        sys.exit(f"Colonne introuvable : {col}")
    i = entetes.index(col)
    noms = {norm(l[i]) for l in lignes[1:] if len(l) > i and len(norm(l[i])) >= LONGUEUR_MIN}
    print(f"{len(noms)} noms chargés (non affichés).")

    fichiers = subprocess.run(["git", "ls-files", "--cached", "--others", "--exclude-standard"],
                              capture_output=True, text=True, check=True).stdout.splitlines()
    fuites = []
    for f in fichiers:
        p = Path(f)
        if p.suffix.lower() not in EXTENSIONS or not p.exists():
            continue
        if p.resolve() == Path(sys.argv[1]).resolve():
            continue
        t = texte_du_fichier(p)
        n = sum(1 for nom in noms if nom in t)
        if n:
            fuites.append((f, n))
    print("Fichiers balayés :", len(fichiers))
    if fuites:
        print("ATTENTION : vrais noms trouvés dans :")
        for f, n in fuites:
            print(f"  - {f} ({n} nom(s) distincts)")
        sys.exit(1)
    print("Aucun vrai nom trouvé dans les fichiers du dépôt.")


if __name__ == "__main__":
    main()
    