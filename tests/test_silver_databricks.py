"""Tests de ``src.silver`` sur une session Databricks Connect.

Les transformations ont besoin d'un vrai moteur Spark, mais pas de la table
Bronze : chaque test construit son propre jeu de données, minimal et explicite.
Aucune écriture — ``write_table`` n'est pas exercée ici, pour ne rien créer
dans le workspace.

Le module est ignoré si databricks-connect n'est pas installé.

    pytest tests/test_silver_databricks.py
"""

from __future__ import annotations

import datetime as dt

import pytest

pytest.importorskip("databricks.connect", reason="databricks-connect non installé")

from src.silver.quality import (  # noqa: E402
    REASONS_COLUMN,
    REJECTED_AT,
    count_by_reason,
    split_rejects,
)
from src.silver.transform import (  # noqa: E402
    cast_types,
    drop_duplicates,
    rename_columns,
    to_silver,
)

# Schéma d'entrée : noms et types tels qu'ils sortent de Bronze.
BRONZE_SCHEMA = (
    "VendorID bigint, tpep_pickup_datetime timestamp, "
    "tpep_dropoff_datetime timestamp, passenger_count bigint, "
    "trip_distance double, RateCodeID bigint, store_and_fwd_flag string, "
    "payment_type bigint, total_amount double"
)

JANVIER = dt.datetime(2015, 1, 15, 8, 0, 0)


def ligne(
    pickup: dt.datetime = JANVIER,
    dropoff: dt.datetime | None = None,
    distance: float = 2.5,
    flag: str | None = "N",
    total: float = 12.5,
) -> tuple:
    """Fabrique une ligne Bronze, saine par défaut."""
    if dropoff is None:
        dropoff = pickup + dt.timedelta(minutes=10)
    return (2, pickup, dropoff, 1, distance, 1, flag, 1, total)


@pytest.fixture(scope="module")
def spark():
    from databricks.connect import DatabricksSession

    session = DatabricksSession.builder.serverless(True).getOrCreate()
    yield session
    session.stop()


@pytest.fixture
def bronze(spark):
    """Fabrique un DataFrame Bronze à partir de lignes."""

    def _bronze(*lignes: tuple):
        return spark.createDataFrame(list(lignes), BRONZE_SCHEMA)

    return _bronze


# --- Renommage ------------------------------------------------------------


def test_rename_columns_applique_le_snake_case(bronze) -> None:
    df = rename_columns(bronze(ligne()))

    assert "vendor_id" in df.columns
    assert "pickup_datetime" in df.columns
    assert "is_store_and_fwd" in df.columns
    assert "VendorID" not in df.columns


def test_rename_columns_ignore_les_colonnes_absentes(spark) -> None:
    # Schéma partiel : seules deux colonnes renommables sur cinq.
    df = spark.createDataFrame([(1, "N")], "VendorID bigint, store_and_fwd_flag string")

    renomme = rename_columns(df)

    assert renomme.columns == ["vendor_id", "is_store_and_fwd"]


# --- Types ----------------------------------------------------------------


def test_cast_types_resserre_les_types(bronze) -> None:
    df = cast_types(rename_columns(bronze(ligne())))
    types = dict(df.dtypes)

    assert types["vendor_id"] == "int"
    assert types["passenger_count"] == "int"
    assert types["total_amount"] == "decimal(12,2)"
    assert types["is_store_and_fwd"] == "boolean"
    assert types["pickup_datetime"] == "timestamp"


@pytest.mark.parametrize(
    "flag, attendu",
    [("Y", True), ("N", False), ("y", True), (" n ", False), ("X", None), (None, None)],
)
def test_cast_types_convertit_le_flag(bronze, flag, attendu) -> None:
    df = cast_types(rename_columns(bronze(ligne(flag=flag))))

    assert df.collect()[0]["is_store_and_fwd"] is attendu


def test_cast_types_encaisse_les_valeurs_extremes(bronze) -> None:
    """Régression : un decimal trop étroit lève une erreur en mode ANSI."""
    df = cast_types(rename_columns(bronze(ligne(distance=15_420_004.5, total=3_950_611.6))))

    row = df.collect()[0]
    assert float(row["trip_distance"]) == pytest.approx(15_420_004.5)
    assert float(row["total_amount"]) == pytest.approx(3_950_611.6)


# --- Doublons -------------------------------------------------------------


def test_drop_duplicates_supprime_les_lignes_identiques(bronze) -> None:
    df = bronze(ligne(), ligne(), ligne(distance=9.9))

    assert drop_duplicates(df).count() == 2


def test_drop_duplicates_sur_un_sous_ensemble(bronze) -> None:
    # Mêmes horodatages, distances différentes : un seul survivant par clé.
    df = bronze(ligne(distance=1.0), ligne(distance=2.0))

    assert drop_duplicates(df, ["tpep_pickup_datetime"]).count() == 1


# --- Rejets ---------------------------------------------------------------


@pytest.mark.parametrize(
    "ligne_aberrante, motif",
    [
        (ligne(distance=0.0), "distance_non_positive"),
        (ligne(distance=-3.0), "distance_non_positive"),
        (ligne(distance=None), "distance_non_positive"),
        (ligne(dropoff=JANVIER), "duree_non_positive"),
        (ligne(dropoff=JANVIER - dt.timedelta(hours=1)), "duree_non_positive"),
        (ligne(dropoff=JANVIER + dt.timedelta(hours=25)), "duree_trop_longue"),
        (ligne(pickup=dt.datetime(2014, 12, 31, 23, 0)), "hors_periode"),
        (ligne(pickup=dt.datetime(2015, 3, 1, 10, 0)), "hors_periode"),
    ],
)
def test_split_rejects_ecarte_les_aberrations(bronze, ligne_aberrante, motif) -> None:
    _, rejets = split_rejects(to_silver(bronze(ligne_aberrante)))

    assert rejets.count() == 1
    assert motif in rejets.collect()[0][REASONS_COLUMN]


def test_split_rejects_garde_les_lignes_saines(bronze) -> None:
    valides, rejets = split_rejects(to_silver(bronze(ligne())))

    assert valides.count() == 1
    assert rejets.count() == 0
    # La colonne de motifs ne pollue pas le flux principal.
    assert REASONS_COLUMN not in valides.columns


def test_split_rejects_conserve_toutes_les_lignes(bronze) -> None:
    df = to_silver(bronze(ligne(), ligne(distance=0.0), ligne(dropoff=JANVIER)))
    valides, rejets = split_rejects(df)

    assert valides.count() + rejets.count() == df.count()


def test_les_rejets_sont_horodates(bronze) -> None:
    _, rejets = split_rejects(to_silver(bronze(ligne(distance=0.0))))

    assert REJECTED_AT in rejets.columns
    assert rejets.collect()[0][REJECTED_AT] is not None


def test_une_ligne_peut_cumuler_plusieurs_motifs(bronze) -> None:
    # Distance nulle *et* arrivée avant le départ.
    _, rejets = split_rejects(to_silver(bronze(ligne(distance=0.0, dropoff=JANVIER))))

    motifs = rejets.collect()[0][REASONS_COLUMN]
    assert {"distance_non_positive", "duree_non_positive"} <= set(motifs)


def test_count_by_reason_compte_chaque_motif(bronze) -> None:
    # Les deux premières lignes doivent différer : `to_silver` dédoublonne,
    # deux lignes identiques ne compteraient que pour une.
    df = to_silver(
        bronze(
            ligne(distance=0.0),
            ligne(distance=0.0, total=99.0),
            ligne(dropoff=JANVIER),
        )
    )
    _, rejets = split_rejects(df)

    counts = {r["motif"]: r["count"] for r in count_by_reason(rejets).collect()}

    assert counts["distance_non_positive"] == 2
    assert counts["duree_non_positive"] == 1
