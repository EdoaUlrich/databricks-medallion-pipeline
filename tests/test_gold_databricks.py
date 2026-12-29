"""Tests de ``src.gold`` sur une session Databricks Connect.

Chaque test construit son propre jeu de données Silver, minimal et explicite.
Aucune écriture dans le workspace.

Le module est ignoré si databricks-connect n'est pas installé.
"""

from __future__ import annotations

import datetime as dt
from decimal import Decimal

import pytest

pytest.importorskip("databricks.connect", reason="databricks-connect non installé")

from src.gold.aggregate import (  # noqa: E402
    par_jour,
    par_tranche_horaire,
    par_zone,
    with_time_buckets,
    with_zone,
)
from src.gold.kpi import aggregate_by  # noqa: E402

# Schéma d'entrée : noms et types tels qu'ils sortent de Silver.
SILVER_SCHEMA = (
    "pickup_datetime timestamp, dropoff_datetime timestamp, "
    "payment_type int, fare_amount decimal(12,2), tip_amount decimal(12,2), "
    "total_amount decimal(12,2), pickup_longitude double, pickup_latitude double"
)

CARTE, ESPECES = 1, 2

# Coordonnées de Midtown Manhattan, dans l'emprise attendue.
LON, LAT = -73.98, 40.75


def quand(*args: int) -> dt.datetime:
    """Horodatage explicitement en UTC, pour un test reproductible partout."""
    return dt.datetime(*args, tzinfo=dt.timezone.utc)


def course(
    pickup: dt.datetime = quand(2015, 1, 15, 8, 0, 0),
    minutes: int = 10,
    paiement: int = CARTE,
    fare: float = 10.0,
    tip: float = 2.0,
    total: float = 12.0,
    lon: float = LON,
    lat: float = LAT,
) -> tuple:
    """Fabrique une course Silver, saine par défaut.

    Les montants sont convertis en ``Decimal`` : Spark refuse un ``float`` pour
    une colonne ``decimal``.
    """
    return (
        pickup,
        pickup + dt.timedelta(minutes=minutes),
        paiement,
        Decimal(str(fare)),
        Decimal(str(tip)),
        Decimal(str(total)),
        lon,
        lat,
    )


@pytest.fixture(scope="module")
def spark():
    from databricks.connect import DatabricksSession

    session = DatabricksSession.builder.serverless(True).getOrCreate()
    # Les horodatages de test sont construits en UTC : sans aligner la session,
    # `hour()` décalerait les tranches du fuseau de la machine cliente.
    session.conf.set("spark.sql.session.timeZone", "UTC")
    yield session
    session.stop()


@pytest.fixture
def silver(spark):
    def _silver(*courses: tuple):
        return spark.createDataFrame(list(courses), SILVER_SCHEMA)

    return _silver


# --- KPI ------------------------------------------------------------------


def test_les_kpi_sont_calcules(silver) -> None:
    df = silver(
        course(total=12.0, minutes=10),
        course(total=18.0, minutes=20),
    )

    r = aggregate_by(with_time_buckets(df), "jour").collect()[0]

    assert r["courses"] == 2
    assert float(r["revenus"]) == 30.0
    assert float(r["course_moyenne"]) == 15.0
    assert float(r["duree_moyenne_min"]) == 15.0


def test_le_taux_de_pourboire_ignore_les_especes(silver) -> None:
    """Un pourboire en espèces n'est jamais saisi : l'inclure fausserait le taux."""
    df = silver(
        course(paiement=CARTE, fare=10.0, tip=2.0),
        course(paiement=ESPECES, fare=10.0, tip=0.0),
    )

    r = aggregate_by(with_time_buckets(df), "jour").collect()[0]

    # 2 / 10 sur la seule course par carte, et non 2 / 20.
    assert float(r["taux_pourboire"]) == 0.2
    assert r["courses_carte"] == 1
    assert r["courses"] == 2
    # Composantes additives : elles ne retiennent que la course par carte.
    assert float(r["pourboires"]) == 2.0
    assert float(r["montant_carte"]) == 10.0


def test_le_taux_de_pourboire_se_recalcule_par_agregation(silver) -> None:
    """Un ratio ne s'agrège pas, ses composantes si.

    Le taux global doit être reconstituable depuis les lignes Gold, sans quoi
    toute sélection (un mois, quelques zones) afficherait un taux faux.
    """
    df = silver(
        course(pickup=quand(2015, 1, 15, 8, 0), fare=10.0, tip=1.0),
        course(pickup=quand(2015, 1, 16, 8, 0), fare=100.0, tip=30.0),
    )

    lignes = par_jour(df).collect()
    tips = sum(float(r["pourboires"]) for r in lignes)
    fares = sum(float(r["montant_carte"]) for r in lignes)

    # 31 / 110, et non la moyenne des taux quotidiens (0,10 et 0,30 -> 0,20).
    assert round(tips / fares, 4) == 0.2818


def test_le_taux_de_pourboire_vaut_null_sans_carte(silver) -> None:
    """Aucune course par carte : le dénominateur est nul, pas une division par zéro."""
    df = silver(course(paiement=ESPECES, fare=10.0, tip=0.0))

    r = aggregate_by(with_time_buckets(df), "jour").collect()[0]

    assert r["taux_pourboire"] is None
    assert r["courses_carte"] == 0


# --- Zones ----------------------------------------------------------------


def test_with_zone_affecte_une_cellule_h3(silver) -> None:
    df = with_zone(silver(course()))

    zone = df.collect()[0]["zone_h3"]
    assert zone is not None and len(zone) == 15


def test_with_zone_ecarte_les_coordonnees_invalides(silver) -> None:
    df = with_zone(silver(course(lon=0.0, lat=0.0)))

    assert df.collect()[0]["zone_h3"] is None


def test_par_zone_conserve_les_courses_sans_coordonnees(silver) -> None:
    """Les coordonnées fausses ne font pas disparaître la course du total."""
    df = par_zone(silver(course(), course(lon=0.0, lat=0.0)))

    assert df.agg({"courses": "sum"}).collect()[0][0] == 2
    assert df.where("zone_h3 IS NULL").collect()[0]["courses"] == 1


# --- Temps ----------------------------------------------------------------


@pytest.mark.parametrize(
    "heure, tranche",
    [
        (0, "nuit"),
        (5, "nuit"),
        (6, "matin"),
        (11, "matin"),
        (12, "apres_midi"),
        (17, "apres_midi"),
        (18, "soir"),
        (23, "soir"),
    ],
)
def test_les_tranches_horaires(silver, heure, tranche) -> None:
    df = with_time_buckets(silver(course(pickup=quand(2015, 1, 15, heure, 30))))

    r = df.collect()[0]
    assert r["heure"] == heure
    assert r["tranche_horaire"] == tranche


def test_par_jour_regroupe_par_journee(silver) -> None:
    df = par_jour(
        silver(
            course(pickup=quand(2015, 1, 15, 8, 0)),
            course(pickup=quand(2015, 1, 15, 20, 0)),
            course(pickup=quand(2015, 1, 16, 8, 0)),
        )
    )

    jours = {r["jour"]: r["courses"] for r in df.collect()}
    assert jours == {dt.date(2015, 1, 15): 2, dt.date(2015, 1, 16): 1}


def test_par_tranche_horaire_detaille_les_heures(silver) -> None:
    df = par_tranche_horaire(
        silver(
            course(pickup=quand(2015, 1, 15, 8, 0)),
            course(pickup=quand(2015, 1, 16, 8, 30)),
            course(pickup=quand(2015, 1, 15, 22, 0)),
        )
    )

    lignes = {(r["heure"], r["tranche_horaire"]): r["courses"] for r in df.collect()}
    assert lignes == {(8, "matin"): 2, (22, "soir"): 1}
