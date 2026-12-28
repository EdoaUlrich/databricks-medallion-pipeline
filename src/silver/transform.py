"""Transformations Bronze -> Silver.

Trois opérations, volontairement séparées et chacune applicable seule :

- ``rename_columns`` : noms d'origine -> ``snake_case`` homogène ;
- ``cast_types``     : types resserrés (entiers dimensionnés, flag booléen,
                       montants en décimal) ;
- ``drop_duplicates``: suppression des doublons.

``to_silver`` les enchaîne dans cet ordre. L'ordre compte : les casts
s'appuient sur les noms finaux, et la déduplication intervient **après** les
casts pour que deux lignes ne différant que par la représentation d'un flottant
soient reconnues comme identiques.

Choix de typage, calibrés sur les données réelles :

- ``vendor_id``, ``passenger_count``, ``rate_code_id``, ``payment_type`` passent
  de ``bigint`` à ``int`` : leurs valeurs observées plafonnent à 2, 9, 99 et 5 ;
- ``store_and_fwd_flag`` ne contient que ``'Y'`` et ``'N'`` : il devient un
  vrai booléen ``is_store_and_fwd``. Toute autre valeur donnerait ``NULL``
  plutôt qu'un faux ``False`` ;
- les montants deviennent ``decimal(10,2)`` : ce sont des devises, et le
  ``double`` traîne des artefacts de représentation ;
- les coordonnées restent en ``double``, correct pour des degrés décimaux, et
  les horodatages sont déjà des ``timestamp``.

Exemple::

    from src.bronze.read import read_table
    from src.silver.transform import to_silver

    silver = to_silver(read_table(spark, "<catalog>", "<schema>", "<table>"))
"""

from __future__ import annotations

from typing import Mapping, Sequence

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# Nom d'origine -> nom Silver. Les colonnes absentes de la table sont ignorées,
# ce qui rend la fonction tolérante à un schéma source partiel.
RENAMES: Mapping[str, str] = {
    "VendorID": "vendor_id",
    "tpep_pickup_datetime": "pickup_datetime",
    "tpep_dropoff_datetime": "dropoff_datetime",
    "RateCodeID": "rate_code_id",
    "store_and_fwd_flag": "is_store_and_fwd",
}

# Nom Silver -> type cible. Seuls les types réellement corrigés figurent ici.
#
# `decimal(12,2)` n'est pas un choix esthétique : les valeurs observées montent
# à 15 420 004,5 pour `trip_distance` et 3 950 611,6 pour `total_amount`. Un
# `decimal(8,2)` déborde, et Databricks étant en mode ANSI, un dépassement
# **lève une erreur** au lieu de produire NULL. Ces extrêmes sont des anomalies
# de données, pas des courses réelles : les typer largement les conserve pour
# que la couche qualité les traite, plutôt que de les masquer ici.
CASTS: Mapping[str, str] = {
    "vendor_id": "int",
    "passenger_count": "int",
    "rate_code_id": "int",
    "payment_type": "int",
    "trip_distance": "decimal(12,2)",
    "fare_amount": "decimal(12,2)",
    "extra": "decimal(12,2)",
    "mta_tax": "decimal(12,2)",
    "tip_amount": "decimal(12,2)",
    "tolls_amount": "decimal(12,2)",
    "improvement_surcharge": "decimal(12,2)",
    "total_amount": "decimal(12,2)",
}

# Colonne texte 'Y'/'N' convertie en booléen.
FLAG_COLUMN = "is_store_and_fwd"


def rename_columns(
    df: DataFrame, renames: Mapping[str, str] = RENAMES
) -> DataFrame:
    """Renomme les colonnes présentes, en ignorant les absentes."""
    for source, target in renames.items():
        if source in df.columns:
            df = df.withColumnRenamed(source, target)
    return df


def cast_types(df: DataFrame, casts: Mapping[str, str] = CASTS) -> DataFrame:
    """Resserre les types, et convertit le flag ``'Y'``/``'N'`` en booléen.

    Une valeur de flag inattendue donne ``NULL``, pas ``False`` : mieux vaut
    une absence explicite qu'une négation inventée.
    """
    if FLAG_COLUMN in df.columns:
        flag = F.upper(F.trim(F.col(FLAG_COLUMN)))
        df = df.withColumn(
            FLAG_COLUMN,
            F.when(flag == "Y", F.lit(True))
            .when(flag == "N", F.lit(False))
            .otherwise(F.lit(None).cast("boolean")),
        )
    for column, dtype in casts.items():
        if column in df.columns:
            df = df.withColumn(column, F.col(column).cast(dtype))
    return df


def drop_duplicates(
    df: DataFrame, subset: Sequence[str] | None = None
) -> DataFrame:
    """Supprime les doublons.

    Args:
        subset: colonnes formant la clé. Par défaut ``None`` : la ligne entière
            fait clé, ce qui n'élimine que les doublons strictement identiques.
            Passer un sous-ensemble (p. ex. véhicule + horodatages) élargit la
            déduplication, mais choisit alors une ligne arbitraire parmi les
            candidates — à ne faire qu'avec une règle de tri explicite.
    """
    return df.dropDuplicates(list(subset)) if subset else df.dropDuplicates()


def to_silver(
    df: DataFrame, subset: Sequence[str] | None = None
) -> DataFrame:
    """Enchaîne renommage, casts puis déduplication."""
    return drop_duplicates(cast_types(rename_columns(df)), subset)
