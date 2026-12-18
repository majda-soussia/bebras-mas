import json, re
from pathlib import Path

SEL = re.compile(r'(?m)^PSEUDO_SALT\s*=\s*["\'][^\n]*$')

for chemin in Path("notebooks").glob("*.ipynb"):
    nb = json.loads(chemin.read_text(encoding="utf-8"))
    for c in nb["cells"]:
        if c["cell_type"] == "code":
            src = "".join(c["source"])
            c["source"] = SEL.sub('PSEUDO_SALT = dbutils.secrets.get("bebras-mas", "pseudo-key")', src).splitlines(True)
            c["outputs"], c["execution_count"] = [], None
    chemin.write_text(json.dumps(nb, ensure_ascii=False, indent=1), encoding="utf-8")
    print("nettoye :", chemin.name)