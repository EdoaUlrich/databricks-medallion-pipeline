"""Écriture des tables Silver (Unity Catalog, format Delta).

L'écriture est séparée des transformations pour que ``transform`` et
``quality`` restent purs, c'est-à-dire qu'ils se contentent de décrire un
DataFrame. Seul ce module touche vraiment au workspace.

Le mode par défaut est ``error``. Écraser une table doit rester un acte
délibéré, pas un effet de bord, donc ``mode="overwrite"`` se passe en
connaissance de cause.

Un détail qui coûte du temps : l'alias ``errorifexists``, pourtant accepté par
``mode()``, est rejeté par ``saveAsTable`` sous Spark Connect. Il faut écrire
``error``.
"""

from __future__ import annotations

from typing import Optional, Sequence

from pyspark.sql import DataFrame


def write_table(
    df: DataFrame,
    full_name: str,
    mode: str = "error",
    partition_by: Optional[Sequence[str]] = None,
    overwrite_schema: bool = False,
) -> None:
    """Écrit ``df`` dans la table ``catalog.schema.table``.

    Args:
        full_name: nom complet en trois parties.
        mode: ``error`` (défaut), ``overwrite``, ``append``, ``ignore``.
        overwrite_schema: autorise un ``overwrite`` à changer le schéma de la
            table. Désactivé par défaut, parce que sans ce garde-fou une
            colonne supprimée par erreur dans le code disparaîtrait
            silencieusement de la table. Tant qu'on ne l'a pas autorisé, Delta
            refuse l'écriture avec ``DELTA_METADATA_MISMATCH``.
        partition_by: colonnes de partitionnement. Inutile en dessous de
            quelques dizaines de Go, et contre-productif s'il est trop fin : on
            fabrique alors des petits fichiers qui ralentissent les lectures.
    """
    writer = df.write.format("delta").mode(mode)
    if overwrite_schema:
        writer = writer.option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.saveAsTable(full_name)
