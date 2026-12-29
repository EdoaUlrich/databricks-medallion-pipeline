"""Lecture des données d'une table.

Ce module se contente de lire. Pas d'écriture, pas de transformation métier.
La seule source supportée est une table du metastore Unity Catalog, typiquement
quand le Silver relit la Bronze.

Exemples
--------
Lecture ponctuelle d'une table::

    df = read_table(spark, "main", "bronze", "orders")

Lecture par nom complet, déjà qualifié::

    df = read_table_by_name(spark, "main.bronze.orders")
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession


def get_spark(app_name: str = "medallion-bronze") -> SparkSession:
    """Retourne la session Spark.

    Sur Databricks elle existe déjà et on la récupère. En local, pour les
    tests, elle est créée à la volée.
    """
    return SparkSession.builder.appName(app_name).getOrCreate()


def read_table_by_name(spark: SparkSession, name: str) -> DataFrame:
    """Lit la table ``name``, déjà qualifiée (``catalog.schema.table``).

    Spark résout un nom non qualifié avec le catalog et le schéma courants de
    la session. Mieux vaut passer le nom complet en production.
    """
    return spark.table(name)


def read_table(
    spark: SparkSession, catalog: str, schema: str, table: str
) -> DataFrame:
    """Lit une table Unity Catalog, par exemple la Bronze depuis le Silver."""
    return read_table_by_name(spark, f"{catalog}.{schema}.{table}")
