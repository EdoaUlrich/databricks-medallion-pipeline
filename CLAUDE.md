# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

Le dépôt, son code et sa documentation sont rédigés en français. S'y tenir.

## Commandes

Il n'y a ni `pyproject.toml` ni `requirements.txt` : les dépendances sont
installées à la main dans deux environnements distincts, décrits plus bas.

```bash
# Suite complète (nécessite databricks-connect + une authentification CLI)
DATABRICKS_TEST_TABLE=<catalog>.<schema>.<table> pytest tests

# Un seul fichier, un seul test
pytest tests/test_silver_databricks.py
pytest tests/test_gold_databricks.py::test_le_taux_de_pourboire_ignore_les_especes

# Tests purement locaux, sans workspace (environnement pyspark uniquement)
pytest tests/test_read.py
```

Pipeline et déploiement :

```bash
databricks jobs run-now <job_id>

# Surcharge des paramètres : --json interdit l'argument positionnel,
# le job_id doit figurer dans le corps.
databricks jobs run-now --json '{"job_id": <id>, "job_parameters": {"catalog": "<c>", "schema": "<s>"}}'

# Le workspace lit le code via un Git folder : un push ne le met pas à jour.
databricks repos update <repo_id> --branch main
```

## Deux environnements Python, obligatoirement

`databricks-connect` remplace `pyspark` et les deux ne cohabitent pas dans le
même venv. Le projet en utilise donc deux, et **Python 3.12 est requis** : sous
3.11, `databricks-connect` se résout en 16.1, qui épingle `numpy<2` et casse
l'import de pyarrow. Ne jamais « corriger » ce symptôme en pinnant numpy, c'est
la version de Python qu'il faut changer.

Les modules de test se *skippent* d'eux-mêmes selon l'environnement :
`test_read.py` s'ignore si `databricks.connect` est installé (son pyspark
refuse une session locale), et les trois `*_databricks.py` s'ignorent s'il est
absent. Une suite qui affiche beaucoup de `skipped` est donc normale.

Spark local ne peut pas exécuter de job sur la machine de développement
(Windows sans `winutils.exe`). Les tests qui écrivent sur disque le détectent
et se skippent. Attention : `spark.range(1).collect()` passe malgré tout, car
il ne touche pas au système de fichiers, donc il ne prouve rien.

## Architecture

Pipeline médaillon : une table Bronze alimentée en amont, un Silver typé et
nettoyé, trois agrégats Gold, un tableau de bord AI/BI. Les chiffres, les
règles qualité et l'historique des décisions sont dans `README.md`.

**La règle structurante : les transformations sont pures, l'écriture est
isolée.** `silver/transform.py`, `silver/quality.py`, `gold/kpi.py` et
`gold/aggregate.py` se contentent de décrire un DataFrame. Ils ne lisent rien,
n'écrivent rien, ne déclenchent aucun calcul. Seuls `bronze/read.py` et
`silver/write.py` touchent au workspace. C'est ce qui permet de tester sur des
jeux synthétiques de trois lignes sans rien créer dans Unity Catalog. Toute
nouvelle logique métier va dans un module pur, jamais dans un script de
`jobs/`.

`jobs/` ne contient que des points d'entrée pour les tâches du Job.
`_commun.py` y fait trois choses : insérer la racine du dépôt dans `sys.path`
(Databricks n'ajoute que le dossier du script), lire `--catalog` et `--schema`,
et chronométrer les étapes. Aucune logique métier ne doit y apparaître.

**Aucun nom d'environnement dans le dépôt**, qui est public. Catalogue et
schéma transitent par les paramètres du Job ou par `DATABRICKS_TEST_TABLE`. Un
nom de table codé en dur a déjà dû être retiré par réécriture d'historique :
ne pas en réintroduire, même dans un exemple de docstring.

## Pièges rencontrés, à ne pas réintroduire

**Mode ANSI.** Databricks lève une erreur sur un dépassement de `decimal` au
lieu de produire `NULL`. Les largeurs de `src/silver/transform.py` sont
calibrées sur les valeurs réellement observées (jusqu'à 15 420 004,5 sur
`trip_distance`). Mesurer avant de resserrer un type.

**Un ratio ne s'agrège pas.** `taux_pourboire` est accompagné de ses
composantes additives `pourboires` et `montant_carte` dans `gold/kpi.py`, sans
quoi il devient faux dès qu'on agrège des lignes Gold. Tout nouveau ratio doit
suivre la même règle.

**Les pourboires en espèces ne sont jamais saisis** dans la source. Les KPI de
pourboire se calculent sur les paiements par carte uniquement
(`payment_type = 1`), sinon ils mesurent le mode de paiement.

**Les lignes aberrantes ne se suppriment pas.** `silver/quality.py` les aiguille
vers `silver_rejects` avec leurs motifs. `write_table` refuse par défaut
d'écraser une table (`mode="error"`) et de changer un schéma
(`overwrite_schema=False`) : ces garde-fous sont volontaires. À noter, l'alias
`errorifexists` est rejeté par `saveAsTable` sous Spark Connect, utiliser
`error`.

**Fuseau horaire dans les tests.** `hour()` dépend de
`spark.sql.session.timeZone`. Les tests qui construisent des horodatages
doivent les créer en UTC explicite et aligner la session, sinon les tranches
horaires décalent du fuseau de la machine cliente.

**Tableau de bord AI/BI.** Le nom d'affichage d'une mesure ne doit jamais être
identique à celui d'une colonne du dataset, le widget casse silencieusement
(l'API accepte le déploiement, seule la page le révèle). Et sur un widget
`combo`, le `scale` reste au niveau `y` : le déplacer dans `primary` ou
`secondary` vide le graphique.

## Vérification

Un déploiement accepté ne prouve pas qu'une page s'affiche, et une suite verte
ne prouve pas qu'un job tourne. Pour une modification du pipeline, relancer le
Job et lire les journaux des tâches ; pour une modification du tableau de bord,
ouvrir la page.
