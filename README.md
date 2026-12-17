# bebras-mas

Chaine BI BEBRAS Tunisie automatisee par un systeme multi-agents (Databricks, Power BI, LangGraph).

## Regles
- Aucun nom reel d etablissement ou d eleve ne sort de la zone protegee.
- Tout chiffre vient d un code execute, jamais d une valeur produite par le modele.
- La cle de pseudonymisation est dans un secret scope Databricks, jamais dans le code.

## Organisation
notebooks/ (agents Databricks), agents/ (prompts, outils, graphe), ontology/, evaluation/, security/, powerbi/, docs/, tests/

## Etat
Ingestion, qualite, Gold et audit : fonctionnels. A venir : rapprochement TF-IDF, imputation etendue, analyste NL2SQL, juge, orchestrateur LangGraph.
