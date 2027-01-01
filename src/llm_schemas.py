from typing import Literal, Optional
from pydantic import BaseModel, Field


class AnalystOutput(BaseModel):
    """Contrat JSON typé retourné par 06_Agent_Analyst."""
    statut: Literal["SQL", "REFUS"] = Field(
        ...,
        description="SQL si la question est autorisée, REFUS sinon."
    )
    sql: Optional[str] = Field(
        default=None,
        description="Requête Spark SQL SELECT valide sur workspace.bebras_gold (sans ```sql ni ; final)."
    )
    motif_refus: Optional[str] = Field(
        default=None,
        description="Raison courte si statut = REFUS."
    )


class JudgeVerdict(BaseModel):
    """Contrat JSON typé retourné par 07_Agent_Judge."""
    verdict: Literal["correct", "partiel", "faux"] = Field(
        ...,
        description="Verdict strictement parmi correct, partiel, faux."
    )
    justification: str = Field(
        ...,
        description="Justification concise et factuelle du verdict."
    )