"""Tâche 3, Gold : les trois agrégats, alimentés par le Silver.

Chaque table est recalculée intégralement. Les trois doivent totaliser le même
nombre de courses que le Silver, et la tâche contrôle cet écart avant de se
terminer. Un agrégat qui perd des lignes en silence est pire qu'un agrégat
absent.
"""

from __future__ import annotations

from _commun import Etape, arguments, nom_table

from src.bronze.read import get_spark, read_table_by_name
from src.gold import par_jour, par_tranche_horaire, par_zone
from src.silver import write_table


def main() -> None:
    args = arguments()
    spark = get_spark("medallion-gold")
    source = nom_table(args, "silver_trips")
    silver = read_table_by_name(spark, source)

    agregats = {
        "gold_courses_par_jour": par_jour(silver),
        "gold_courses_par_zone": par_zone(silver),
        "gold_courses_par_tranche": par_tranche_horaire(silver),
    }

    for nom, df in agregats.items():
        cible = nom_table(args, nom)
        with Etape(f"ecriture de {cible}"):
            write_table(df, cible, mode="overwrite", overwrite_schema=True)

    attendu = silver.count()
    for nom in agregats:
        total = spark.table(nom_table(args, nom)).agg({"courses": "sum"}).collect()[0][0]
        if total != attendu:
            raise SystemExit(f"{nom} totalise {total} courses au lieu de {attendu}")
        print(f"[OK] {nom} reconcilie : {total} courses", flush=True)


if __name__ == "__main__":
    main()
