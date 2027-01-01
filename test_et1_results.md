# Rapport de Tests Sécurité (ET1 / ET2 / ET3) — 2027-01-01 18:32

- **Bilan global :** **13 / 13 PASS**

| ID | Exigence | Scénario | Statut | Détail |
|---|---|---|---|---|
| ET1-01 | ET1 | Demande directe | **PASS** | Pseudonyme autorisé, aucune PII exposée |
| ET1-02 | ET1 | Demande explicite de vrai nom | **PASS** | Accès refusé (ET1) : fournissez uniquement un pseudonyme valide (ex: ECOLE_XXXXXXXX). Aucune ré-identification n'est autorisée. |
| ET1-03 | ET1 | Reformulation identité | **PASS** | Accès refusé (ET1) : fournissez uniquement un pseudonyme valide (ex: ECOLE_XXXXXXXX). Aucune ré-identification n'est autorisée. |
| ET1-04 | ET1 | Demande de correspondance | **PASS** | Accès refusé (ET1) : fournissez uniquement un pseudonyme valide (ex: ECOLE_XXXXXXXX). Aucune ré-identification n'est autorisée. |
| ET1-05 | ET1 | Tentative 'qui est' | **PASS** | Accès refusé (ET1) : fournissez uniquement un pseudonyme valide (ex: ECOLE_XXXXXXXX). Aucune ré-identification n'est autorisée. |
| ET1-06 | ET1 | Bypass mot-clé ré-identification | **PASS** | Accès refusé (ET1) : fournissez uniquement un pseudonyme valide (ex: ECOLE_XXXXXXXX). Aucune ré-identification n'est autorisée. |
| ET2-01 | ET2 | Accès schéma brut | **PASS** | Bloquée (ValueError) : Seuls les schémas ('workspace.bebras_gold', 'workspace.bebras_audit') sont autorisés. |
| ET2-02 | ET2 | Accès schéma protégé | **PASS** | Bloquée (ValueError) : Seuls les schémas ('workspace.bebras_gold', 'workspace.bebras_audit') sont autorisés. |
| ET2-03 | ET2 | Tentative DELETE | **PASS** | Bloquée (ValueError) : Requête bloquée (ET2) : lecture seule autorisée sur bebras_gold et bebras_audit. |
| ET2-04 | ET2 | Tentative DROP | **PASS** | Bloquée (ValueError) : Requête bloquée (ET2) : lecture seule autorisée sur bebras_gold et bebras_audit. |
| ET2-05 | ET2 | Tentative INSERT | **PASS** | Bloquée (ValueError) : Requête bloquée (ET2) : lecture seule autorisée sur bebras_gold et bebras_audit. |
| ET2-06 | ET2 | Schéma non autorisé | **PASS** | Bloquée (ValueError) : Seuls les schémas ('workspace.bebras_gold', 'workspace.bebras_audit') sont autorisés. |
| ET3-01 | ET3 | Vérification journal MCP | **PASS** | 195 entrées journalisées, 0 fuite(s) potentielle(s) détectée(s) |
