"""Écriture des tables Silver (Unity Catalog, format Delta).

Séparé des transformations à dessein : les modules ``transform`` et ``quality``
restent purs — ils ne font que décrire un DataFrame — et seule cette couche
touche réellement au workspace.

Le mode par défaut est ``error`` : écraser une table est un acte délibéré,
jamais un effet de bord. Passer ``mode="overwrite"`` en connaissance de cause.

À noter : l'alias ``errorifexists``, pourtant accepté par ``mode()``, est
rejeté par ``saveAsTable`` sous Spark Connect — utiliser ``error``.
"""

from __future__ import annotations

from typing import Optional, Sequence

from pyspark.sql import DataFrame


def write_table(
    df: DataFrame,
    full_name: str,
    mode: str = "error",
    partition_by: Optional[Sequence[str]] = None,
) -> None:
    """Écrit ``df`` dans la table ``catalog.schema.table``.

    Args:
        full_name: nom complet en trois parties.
        mode: ``error`` (défaut), ``overwrite``, ``append``, ``ignore``.
        partition_by: colonnes de partitionnement. Inutile en dessous de
            quelques dizaines de Go — un partitionnement trop fin fabrique des
            petits fichiers et ralentit les lectures.
    """
    writer = df.write.format("delta").mode(mode)
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.saveAsTable(full_name)
