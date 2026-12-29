"""Tâche 1, Bronze : contrôle de la source avant tout traitement.

La Bronze est alimentée en amont, donc ce module ne la réécrit pas. Il vérifie
qu'elle est lisible et non vide, puis publie son effectif. Si la source manque,
autant échouer ici qu'au milieu des transformations Silver.
"""

from __future__ import annotations

from _commun import Etape, arguments, nom_table

from src.bronze.read import get_spark, read_table_by_name


def main() -> None:
    args = arguments()
    spark = get_spark("medallion-bronze")
    table = nom_table(args, "bronze_trips")

    with Etape(f"lecture de {table}"):
        lignes = read_table_by_name(spark, table).count()

    if lignes == 0:
        raise SystemExit(f"{table} est vide : les tâches suivantes n'ont rien à traiter")

    print(f"[OK] {table} : {lignes} lignes", flush=True)


if __name__ == "__main__":
    main()
