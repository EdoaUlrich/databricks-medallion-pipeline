"""KPI de la couche Gold.

Les indicateurs sont définis **une seule fois** ici, puis réutilisés par chaque
agrégat. Sans cela, « course moyenne » finit par signifier deux choses
différentes selon la table interrogée.

Les cinq indicateurs :

===========================  =================================================
``courses``                  nombre de courses
``revenus``                  somme de ``total_amount``
``course_moyenne``           revenu moyen par course
``taux_pourboire``           pourboires / montant de la course, **cartes
                             seules** (voir ci-dessous)
``duree_moyenne_min``        durée moyenne en minutes
===========================  =================================================

Deux colonnes de service accompagnent le taux de pourboire : ``pourboires`` et
``montant_carte``, ses composantes additives. Un ratio ne s'agrège pas — leur
présence permet de recalculer le taux exactement sur n'importe quel
sous-ensemble de lignes Gold, sans revenir à Silver.

Pourquoi les cartes seules : dans ces données, un pourboire en espèces n'est
jamais saisi. Les 4 775 497 courses réglées en espèces affichent toutes
``tip_amount = 0``, contre 2,99 $ en moyenne par carte. Un taux calculé sur
l'ensemble serait mécaniquement sous-estimé d'environ un tiers — il mesurerait
le mode de paiement, pas la générosité. ``courses_carte`` est donc exposé en
même temps, pour que le dénominateur reste lisible.
"""

from __future__ import annotations

from typing import Mapping

from pyspark.sql import Column
from pyspark.sql import functions as F

#: Code ``payment_type`` du paiement par carte.
PAYMENT_CARD = 1


def duration_minutes() -> Column:
    """Durée de la course en minutes, en décimal."""
    return (
        F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")
    ) / F.lit(60)


def kpis() -> Mapping[str, Column]:
    """Expressions d'agrégation des KPI, prêtes pour un ``agg``."""
    est_carte = F.col("payment_type") == PAYMENT_CARD
    return {
        "courses": F.count(F.lit(1)),
        "revenus": F.round(F.sum("total_amount"), 2),
        "course_moyenne": F.round(F.avg("total_amount"), 2),
        "courses_carte": F.count_if(est_carte),
        # Composantes additives du taux de pourboire. Un ratio ne s'agrège pas :
        # sans ces deux sommes, impossible de recalculer le taux sur un
        # sous-ensemble de lignes Gold (un mois, une sélection de zones) sans
        # repasser par Silver. Avec elles, `pourboires / montant_carte` reste
        # exact à n'importe quel grain.
        "pourboires": F.round(F.sum(F.when(est_carte, F.col("tip_amount"))), 2),
        "montant_carte": F.round(F.sum(F.when(est_carte, F.col("fare_amount"))), 2),
        "taux_pourboire": F.round(
            F.sum(F.when(est_carte, F.col("tip_amount")))
            / F.nullif(F.sum(F.when(est_carte, F.col("fare_amount"))), F.lit(0)),
            4,
        ),
        "duree_moyenne_min": F.round(F.avg(duration_minutes()), 2),
    }


def aggregate_by(df, *dimensions: str):
    """Agrège ``df`` selon ``dimensions`` en appliquant tous les KPI."""
    expressions = [column.alias(name) for name, column in kpis().items()]
    return df.groupBy(*dimensions).agg(*expressions)
