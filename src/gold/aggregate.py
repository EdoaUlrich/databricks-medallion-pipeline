"""Agrégats Gold : par jour, par zone, par tranche horaire.

Trois tables, trois axes de lecture, mais les **mêmes** KPI partout (voir
``src.gold.kpi``). Chacune reste minuscule — quelques dizaines à quelques
milliers de lignes — ce qui permet de répondre à une question métier sans
rebalayer les 12,7 millions de courses Silver.

La « zone » n'existe pas dans la source : les données portent des coordonnées,
pas d'identifiant de quartier. Elle est donc dérivée en cellules H3, ce qui
donne un maillage régulier et indépendant de tout référentiel externe. Les
coordonnées manifestement fausses — 227 267 courses à (0, 0), soit 1,8 % —
ne sont pas supprimées : elles tombent dans une zone ``NULL``, pour que la
somme des agrégats reste égale au total Silver.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from src.gold.kpi import aggregate_by

#: Résolution H3 : ~0,74 km² par cellule, pertinent à l'échelle d'un quartier.
H3_RESOLUTION = 8

#: Emprise géographique plausible pour New York.
NYC_BOUNDS = {
    "lon_min": -74.3,
    "lon_max": -73.7,
    "lat_min": 40.5,
    "lat_max": 41.0,
}

#: Tranches horaires, bornes basses incluses.
TIME_BANDS = (
    (0, "nuit"),
    (6, "matin"),
    (12, "apres_midi"),
    (18, "soir"),
)


def _coordonnees_plausibles() -> Column:
    """Vrai si le point de départ tombe dans l'emprise new-yorkaise."""
    return F.col("pickup_longitude").between(
        NYC_BOUNDS["lon_min"], NYC_BOUNDS["lon_max"]
    ) & F.col("pickup_latitude").between(NYC_BOUNDS["lat_min"], NYC_BOUNDS["lat_max"])


def with_zone(df: DataFrame, resolution: int = H3_RESOLUTION) -> DataFrame:
    """Ajoute ``zone_h3``, ``NULL`` si les coordonnées sont inexploitables."""
    cellule = F.expr(
        f"h3_longlatash3string(pickup_longitude, pickup_latitude, {resolution})"
    )
    return df.withColumn(
        "zone_h3", F.when(_coordonnees_plausibles(), cellule)
    )


def with_time_buckets(df: DataFrame) -> DataFrame:
    """Ajoute ``jour``, ``heure`` et ``tranche_horaire``."""
    heure = F.hour("pickup_datetime")
    tranche = F.lit(TIME_BANDS[0][1])
    for borne, nom in TIME_BANDS[1:]:
        tranche = F.when(heure >= borne, F.lit(nom)).otherwise(tranche)
    return (
        df.withColumn("jour", F.to_date("pickup_datetime"))
        .withColumn("heure", heure)
        .withColumn("tranche_horaire", tranche)
    )


def par_jour(df: DataFrame) -> DataFrame:
    """Un enregistrement par journée."""
    return aggregate_by(with_time_buckets(df), "jour").orderBy("jour")


def par_zone(df: DataFrame, resolution: int = H3_RESOLUTION) -> DataFrame:
    """Un enregistrement par zone de départ."""
    return aggregate_by(with_zone(df, resolution), "zone_h3").orderBy(
        F.col("courses").desc()
    )


def par_tranche_horaire(df: DataFrame) -> DataFrame:
    """Un enregistrement par heure de la journée, avec sa tranche.

    ``heure`` et ``tranche_horaire`` sont conservées ensemble : l'heure permet
    le détail, la tranche un regroupement direct sans recalcul.
    """
    return aggregate_by(
        with_time_buckets(df), "heure", "tranche_horaire"
    ).orderBy("heure")
