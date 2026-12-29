"""Socle commun aux trois tâches du Job.

Chaque script de `jobs/` est un point d'entrée exécuté par Databricks. Le
catalogue et le schéma arrivent en paramètres, donc rien n'est codé en dur et
le même Job peut viser un environnement de test comme la production.
"""

from __future__ import annotations

import argparse
import pathlib
import sys
import time

# Rend le paquet `src` importable : les scripts vivent dans `jobs/`, le code
# dans `src/`, et Databricks n'ajoute que le dossier du script au chemin.
RACINE = pathlib.Path(__file__).resolve().parents[1]
if str(RACINE) not in sys.path:
    sys.path.insert(0, str(RACINE))


def arguments() -> argparse.Namespace:
    """Lit ``--catalog`` et ``--schema``, obligatoires."""
    parseur = argparse.ArgumentParser()
    parseur.add_argument("--catalog", required=True)
    parseur.add_argument("--schema", required=True)
    return parseur.parse_args()


def nom_table(args: argparse.Namespace, table: str) -> str:
    """Compose le nom complet en trois parties."""
    return f"{args.catalog}.{args.schema}.{table}"


class Etape:
    """Chronomètre une étape et journalise son résultat.

    La sortie standard d'une tâche devient son journal d'exécution. Sans trace
    explicite, un run réussi ne dit pas ce qu'il a produit.
    """

    def __init__(self, libelle: str) -> None:
        self.libelle = libelle

    def __enter__(self) -> "Etape":
        self.debut = time.time()
        print(f"[DEBUT] {self.libelle}", flush=True)
        return self

    def __exit__(self, type_exc, valeur, trace) -> bool:
        duree = time.time() - self.debut
        etat = "ECHEC" if type_exc else "FIN"
        print(f"[{etat}] {self.libelle} en {duree:.1f} s", flush=True)
        return False
