"""Tests d'intégration contre un vrai workspace Databricks (Databricks Connect).

Ces tests sont en lecture seule. Ils ne créent, ne modifient ni ne suppriment
rien dans le workspace : ils lisent une table existante que vous désignez.

Pré-requis :

1. ``pip install "databricks-connect==<version du DBR du cluster>"``
   (databricks-connect remplace pyspark : les deux ne cohabitent pas dans le
   même environnement) ;
2. authentification configurée, soit par ``databricks auth login`` et un
   profil dans ``~/.databrickscfg``, soit par les variables
   ``DATABRICKS_HOST`` et ``DATABRICKS_TOKEN`` ;
3. la cible de calcul : le serverless par défaut, ou ``DATABRICKS_CLUSTER_ID``
   pour viser un cluster ;
4. ``DATABRICKS_TEST_TABLE`` : nom complet d'une table existante et lisible,
   au format ``<catalog>.<schema>.<table>``.

Le module est ignoré si ``DATABRICKS_TEST_TABLE`` n'est pas défini, ou si
databricks-connect n'est pas installé (environnement pyspark local).

    DATABRICKS_TEST_TABLE=<catalog>.<schema>.<table> pytest tests/test_read_databricks.py
"""

from __future__ import annotations

import os

import pytest

TABLE = os.environ.get("DATABRICKS_TEST_TABLE")

if not TABLE:
    pytest.skip(
        "DATABRICKS_TEST_TABLE non défini : tests workspace ignorés",
        allow_module_level=True,
    )

from src.bronze.read import read_table, read_table_by_name  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    """Session Databricks Connect (cluster ou serverless)."""
    connect = pytest.importorskip(
        "databricks.connect", reason="databricks-connect non installé"
    )
    builder = connect.DatabricksSession.builder
    # Serverless par défaut ; un DATABRICKS_CLUSTER_ID explicite l'emporte.
    if not os.environ.get("DATABRICKS_CLUSTER_ID"):
        builder = builder.serverless(True)
    session = builder.getOrCreate()
    yield session
    session.stop()


def test_lit_les_donnees_de_la_table(spark) -> None:
    df = read_table_by_name(spark, TABLE)

    assert df.columns, "la table lue n'expose aucune colonne"
    # `limit` borne le volume rapatrié : on valide la lecture, pas le contenu.
    rows = df.limit(5).collect()
    assert all(len(r) == len(df.columns) for r in rows)


def test_read_table_resout_le_nom_en_trois_parties(spark) -> None:
    parts = TABLE.split(".")
    if len(parts) != 3:
        pytest.skip(f"DATABRICKS_TEST_TABLE n'est pas en 3 parties : {TABLE}")
    catalog, schema, table = parts

    df = read_table(spark, catalog, schema, table)

    # Même table que par nom complet : schéma identique.
    assert df.schema == read_table_by_name(spark, TABLE).schema


def test_table_inexistante_remonte_une_erreur(spark) -> None:
    catalog = TABLE.split(".")[0]
    absente = f"{catalog}.default.table_inexistante_test_bronze"

    with pytest.raises(Exception, match="(?i)not_found|cannot be found|does not exist"):
        read_table_by_name(spark, absente).schema
