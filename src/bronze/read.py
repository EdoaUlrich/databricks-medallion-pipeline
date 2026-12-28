"""Lecture des données d'une table.

Ce module ne fait que *lire* : pas d'écriture, pas de transformation métier.
La seule source supportée est une table du metastore (Unity Catalog), ex. pour
que Silver relise Bronze.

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

    Sur Databricks la session existe déjà et est simplement récupérée ; en
    local (tests) elle est créée à la volée.
    """
    return SparkSession.builder.appName(app_name).getOrCreate()


def read_table_by_name(spark: SparkSession, name: str) -> DataFrame:
    """Lit la table ``name``, déjà qualifiée (``catalog.schema.table``).

    Un nom non qualifié est résolu par Spark avec le catalog et le schéma
    courants de la session — en production, préférer le nom complet.
    """
    return spark.table(name)


def read_table(
    spark: SparkSession, catalog: str, schema: str, table: str
) -> DataFrame:
    """Lit une table Unity Catalog, ex. pour que Silver relise Bronze."""
    return read_table_by_name(spark, f"{catalog}.{schema}.{table}")
