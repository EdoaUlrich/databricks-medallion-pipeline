"""Contrôles qualité Silver : aiguillage des lignes aberrantes.

Les lignes douteuses ne sont pas supprimées. Elles partent vers une table de
rejets, avec le motif qui les y a envoyées. Une donnée écartée sans trace est
une donnée perdue ; ici tout ce qui sort du flux principal reste auditable et
rejouable.

Règles appliquées, sur les noms de colonnes *Silver* (après
``rename_columns``) :

- ``distance_non_positive`` : ``trip_distance`` nulle, zéro ou négative ;
- ``duree_non_positive``    : arrivée antérieure ou égale au départ ;
- ``duree_trop_longue``     : trajet de plus de ``max_duree_heures`` ;
- ``hors_periode``          : départ hors de la fenêtre attendue, ou arrivée
                              au-delà de la tolérance de fin de fenêtre.

Les motifs sont cumulatifs, une ligne pouvant en porter plusieurs. D'où une
colonne ``_reject_reasons`` de type ``array<string>``.

La fenêtre par défaut correspond aux données observées, soit janvier 2015. Elle
est paramétrable, et il vaut mieux la fixer explicitement sur une autre
source.

Exemple::

    valides, rejets = split_rejects(to_silver(bronze))
"""

from __future__ import annotations

from typing import Mapping

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

#: Colonne portant les motifs de rejet.
REASONS_COLUMN = "_reject_reasons"

#: Horodatage de l'aiguillage, pour tracer quand une ligne a été écartée.
REJECTED_AT = "_rejected_at"

#: Fenêtre attendue : début inclus, fin exclue.
PERIOD_START = "2015-01-01"
PERIOD_END = "2015-02-01"

#: Un trajet plus long est considéré comme impossible.
MAX_DURATION_HOURS = 24

#: Tolérance au-delà de la fin de fenêtre, un trajet entamé le dernier jour
#: pouvant légitimement s'achever après.
DROPOFF_GRACE_HOURS = 24


def reject_rules(
    period_start: str = PERIOD_START,
    period_end: str = PERIOD_END,
    max_duration_hours: int = MAX_DURATION_HOURS,
    dropoff_grace_hours: int = DROPOFF_GRACE_HOURS,
) -> Mapping[str, Column]:
    """Construit les règles : motif -> condition, vraie quand la ligne est aberrante."""
    pickup = F.col("pickup_datetime")
    dropoff = F.col("dropoff_datetime")
    distance = F.col("trip_distance")
    start = F.to_timestamp(F.lit(period_start))
    end = F.to_timestamp(F.lit(period_end))
    dropoff_limit = end + F.expr(f"INTERVAL {dropoff_grace_hours} HOURS")
    max_dropoff = pickup + F.expr(f"INTERVAL {max_duration_hours} HOURS")

    return {
        "distance_non_positive": distance.isNull() | (distance <= 0),
        "duree_non_positive": dropoff.isNull() | (dropoff <= pickup),
        "duree_trop_longue": dropoff > max_dropoff,
        "hors_periode": (
            pickup.isNull()
            | (pickup < start)
            | (pickup >= end)
            | (dropoff < start)
            | (dropoff >= dropoff_limit)
        ),
    }


def with_reject_reasons(df: DataFrame, **kwargs) -> DataFrame:
    """Ajoute ``_reject_reasons``, tableau vide quand la ligne est saine."""
    rules = reject_rules(**kwargs)
    reasons = F.array_compact(
        F.array(
            *[
                F.when(condition, F.lit(reason))
                for reason, condition in rules.items()
            ]
        )
    )
    return df.withColumn(REASONS_COLUMN, reasons)


def split_rejects(df: DataFrame, **kwargs) -> tuple[DataFrame, DataFrame]:
    """Sépare le flux en ``(valides, rejets)``.

    Les valides ne portent pas la colonne de motifs, qui serait toujours vide.
    Les rejets reçoivent en plus ``_rejected_at``, ce qui permet de distinguer
    deux passages successifs du pipeline.
    """
    marked = with_reject_reasons(df, **kwargs)
    is_clean = F.size(F.col(REASONS_COLUMN)) == 0

    valides = marked.where(is_clean).drop(REASONS_COLUMN)
    rejets = marked.where(~is_clean).withColumn(REJECTED_AT, F.current_timestamp())
    return valides, rejets


def count_by_reason(rejects: DataFrame) -> DataFrame:
    """Compte les rejets par motif.

    Une ligne qui cumule deux motifs est comptée dans chacun. La somme des
    effectifs dépasse donc le nombre de lignes rejetées.
    """
    return (
        rejects.select(F.explode(F.col(REASONS_COLUMN)).alias("motif"))
        .groupBy("motif")
        .count()
        .orderBy(F.col("count").desc())
    )
