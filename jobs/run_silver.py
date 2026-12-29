"""Tâche 2, Silver : types, renommage, doublons, puis aiguillage des rejets.

Les deux tables sont écrites en ``overwrite``. La couche est donc recalculée
entièrement depuis la Bronze à chaque exécution, ce qui la rend rejouable sans
état intermédiaire à nettoyer.
"""

from __future__ import annotations

from _commun import Etape, arguments, nom_table

from src.bronze.read import get_spark, read_table_by_name
from src.silver import split_rejects, to_silver, write_table


def main() -> None:
    args = arguments()
    spark = get_spark("medallion-silver")
    source = nom_table(args, "bronze_trips")
    cible = nom_table(args, "silver_trips")
    rejets = nom_table(args, "silver_rejects")

    bronze = read_table_by_name(spark, source)
    valides, ecartes = split_rejects(to_silver(bronze))

    with Etape(f"ecriture de {cible}"):
        write_table(valides, cible, mode="overwrite", overwrite_schema=True)
    with Etape(f"ecriture de {rejets}"):
        write_table(ecartes, rejets, mode="overwrite", overwrite_schema=True)

    nb_valides = spark.table(cible).count()
    nb_rejets = spark.table(rejets).count()
    print(f"[OK] {nb_valides} lignes retenues, {nb_rejets} ecartees", flush=True)


if __name__ == "__main__":
    main()
