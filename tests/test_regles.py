import sys
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).parents[1] / "detection"))
import detection
import regles

DEBUT = datetime(2026, 1, 1, 12, 0, 0)


@pytest.fixture(scope="session")
def session():
    session = (SparkSession.builder.master("local[1]")
               .config("spark.sql.shuffle.partitions", "1")
               .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    yield session
    session.stop()


def creer(session, transactions):
    """Chaque transaction : (secondes après le début, type, expéditeur, destinataire, montant)."""
    lignes = [(str(numero), DEBUT + timedelta(seconds=secondes), type_transaction,
               expediteur, destinataire, Decimal(str(montant)), "normal", None)
              for numero, (secondes, type_transaction, expediteur, destinataire, montant)
              in enumerate(transactions)]
    return session.createDataFrame(lignes, detection.SCHEMA)


def clients_signales(alertes):
    return {ligne["client"] for ligne in alertes.collect()}


@pytest.mark.parametrize("montant, attendu", [(9999.99, set()), (10000, {"CLIENT_1"})])
def test_montant_eleve(session, montant, attendu):
    transactions = creer(session, [(0, "TRANSFERT", "CLIENT_1", "CLIENT_2", montant)])
    assert clients_signales(regles.montant_eleve(transactions)) == attendu


@pytest.mark.parametrize("nombre, ecart, attendu", [
    (5, 5, {"CLIENT_1"}),   # 5 transactions en 20 secondes
    (4, 5, set()),          # pas assez de transactions
    (5, 60, set()),         # trop espacées
])
def test_rafale(session, nombre, ecart, attendu):
    transactions = creer(session, [
        (ecart * numero, "PAIEMENT", "CLIENT_1", "MARCHAND", 100) for numero in range(nombre)])
    assert clients_signales(regles.rafale(transactions)) == attendu


def test_rafale_ignore_les_agents(session):
    transactions = creer(session, [
        (numero, "DEPOT", "AGENT_1", "CLIENT_1", 100) for numero in range(10)])
    assert clients_signales(regles.rafale(transactions)) == set()


@pytest.mark.parametrize("montant, attendu", [
    (9000, {"CLIENT_1"}), (7999, set()), (10000, set())])
def test_fractionnement(session, montant, attendu):
    transactions = creer(session, [
        (40 * numero, "TRANSFERT", "CLIENT_1", "CLIENT_2", montant) for numero in range(3)])
    assert clients_signales(regles.fractionnement(transactions)) == attendu


@pytest.mark.parametrize("secondes, montant_retire, attendu", [
    (60, 4500, {"CLIENT_2"}),
    (301, 4500, set()),     # après 5 minutes
    (60, 3900, set()),      # moins de 80 % retirés
    (-60, 4500, set()),     # retrait avant la réception
])
def test_retrait_rapide(session, secondes, montant_retire, attendu):
    transactions = creer(session, [
        (0, "TRANSFERT", "CLIENT_1", "CLIENT_2", 5000),
        (secondes, "RETRAIT", "CLIENT_2", "AGENT_1", montant_retire)])
    assert clients_signales(regles.retrait_rapide(transactions)) == attendu


def test_message_illisible_est_rejete(session):
    messages = session.createDataFrame([('{"id_transaction": "coupé',), ("{}",)], "valeur STRING")
    assert [ligne["valide"] for ligne in detection.decoder(messages).collect()] == [False, False]
