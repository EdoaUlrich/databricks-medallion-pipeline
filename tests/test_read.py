"""Tests de ``src.bronze.read``.

Deux niveaux :

- des tests unitaires avec une fausse session, qui contrôlent le nom de table
  transmis à Spark sans démarrer de JVM ;
- des tests d'intégration qui écrivent puis relisent une vraie table via une
  session Spark locale, ignorés si pyspark n'est pas installé.
"""

from __future__ import annotations

import importlib.util

import pytest

# `read.py` importe pyspark : sans lui, tout le module est ignoré.
pyspark = pytest.importorskip("pyspark", reason="pyspark non installé")

# Le pyspark livré avec databricks-connect ne sait pas ouvrir de session
# locale (`CONNECT_URL_NOT_SET`) et entre en conflit avec la session distante
# (`SESSION_ALREADY_EXIST`). Dans cet environnement, voir test_read_databricks.
try:
    _dbconnect = importlib.util.find_spec("databricks.connect") is not None
except ModuleNotFoundError:  # paquet parent `databricks` absent
    _dbconnect = False

if _dbconnect:
    pytest.skip(
        "databricks-connect installé : pas de session Spark locale possible",
        allow_module_level=True,
    )

from src.bronze.read import get_spark, read_table, read_table_by_name  # noqa: E402


class FakeSpark:
    """Session minimale : enregistre les noms passés à ``table()``."""

    def __init__(self) -> None:
        self.asked: list[str] = []

    def table(self, name: str) -> str:
        self.asked.append(name)
        return f"df({name})"


def test_read_table_qualifie_le_nom() -> None:
    spark = FakeSpark()

    df = read_table(spark, "main", "bronze", "orders")

    assert spark.asked == ["main.bronze.orders"]
    assert df == "df(main.bronze.orders)"


def test_read_table_by_name_passe_le_nom_tel_quel() -> None:
    spark = FakeSpark()

    read_table_by_name(spark, "main.bronze.orders")
    read_table_by_name(spark, "orders")

    assert spark.asked == ["main.bronze.orders", "orders"]


# --- Intégration : vraie session Spark locale -----------------------------


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    warehouse = tmp_path_factory.mktemp("warehouse")
    session = (
        pyspark.sql.SparkSession.builder.appName("test-bronze-read")
        .master("local[1]")
        .config("spark.sql.warehouse.dir", warehouse.as_posix())
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="module")
def spark_jobs(spark):
    """Session capable d'*exécuter* un job, sinon skip.

    Sous Windows, Spark a besoin de ``winutils.exe``/``hadoop.dll`` et de
    ``HADOOP_HOME`` pour toucher le système de fichiers local : sans eux la
    session démarre mais le moindre job échoue. Voir le README.
    """
    try:
        # Volontairement un job qui touche le disque local : `spark.range(...)`
        # passerait même sans winutils et ne prouverait rien.
        spark.createDataFrame([(1,)], "id int").collect()
    except Exception as exc:  # pragma: no cover - dépend de la machine
        pytest.skip(f"Spark local ne peut pas exécuter de job ici : {exc!r}"[:300])
    return spark


@pytest.fixture(scope="module")
def orders_table(spark_jobs) -> str:
    """Crée une table ``orders`` et renvoie son nom court."""
    spark_jobs.createDataFrame(
        [(1, "FR", 12.5), (2, "BE", 30.0)], "id int, pays string, montant double"
    ).write.mode("overwrite").saveAsTable("orders")
    return "orders"


def test_get_spark_retourne_la_session_courante(spark) -> None:
    # `getOrCreate` doit récupérer la session existante, pas en créer une autre.
    assert get_spark() is spark


def test_read_table_by_name_relit_les_donnees(spark_jobs, orders_table) -> None:
    df = read_table_by_name(spark_jobs, orders_table)

    assert df.columns == ["id", "pays", "montant"]
    assert sorted(r.id for r in df.collect()) == [1, 2]


def test_read_table_avec_nom_en_trois_parties(spark_jobs, orders_table) -> None:
    # En local le catalog s'appelle `spark_catalog` et le schéma `default`.
    df = read_table(spark_jobs, "spark_catalog", "default", orders_table)

    assert df.count() == 2


def test_read_table_echoue_si_la_table_nexiste_pas(spark) -> None:
    with pytest.raises(Exception, match="(?i)table_or_view_not_found|unresolved"):
        read_table_by_name(spark, "table_inexistante")
