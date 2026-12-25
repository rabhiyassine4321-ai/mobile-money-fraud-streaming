"""Génère des transactions mobile money FICTIVES, avec quelques fraudes injectées.

Deux destinations :
  python generateur/generateur.py --destination kafka
  python generateur/generateur.py --destination fichiers --minutes 30
"""
import argparse
import heapq
import json
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

NOMBRE_CLIENTS = 2000
NOMBRE_AGENTS = 50
TRANSACTIONS_PAR_SECONDE = 5
PROBABILITE_FRAUDE = 0.01       # chance d'injecter une fraude à chaque transaction
PROBABILITE_CORROMPU = 0.002    # chance d'envoyer un message illisible


def client_au_hasard():
    return f"CLIENT_{random.randint(1, NOMBRE_CLIENTS):05d}"


def agent_au_hasard():
    return f"AGENT_{random.randint(1, NOMBRE_AGENTS):03d}"


def creer_transaction(date, type_transaction, expediteur, destinataire, montant,
                      scenario="normal", id_fraude=None):
    """scenario et id_fraude servent uniquement à évaluer les règles après coup."""
    return {
        "id_transaction": str(uuid.uuid4()),
        "date_transaction": date.isoformat(timespec="milliseconds"),
        "type_transaction": type_transaction,
        "expediteur": expediteur,
        "destinataire": destinataire,
        "montant": round(montant, 2),
        "scenario": scenario,
        "id_fraude": id_fraude,
    }


def transaction_normale(date):
    type_transaction = random.choices(
        ["TRANSFERT", "PAIEMENT", "DEPOT", "RETRAIT"], weights=[40, 30, 15, 15])[0]
    # Beaucoup de petits montants, quelques gros (médiane autour de 200 DH)
    montant = max(5, random.lognormvariate(5.3, 1.1))
    if type_transaction == "DEPOT":
        expediteur, destinataire = agent_au_hasard(), client_au_hasard()
    elif type_transaction == "RETRAIT":
        expediteur, destinataire = client_au_hasard(), agent_au_hasard()
    elif type_transaction == "PAIEMENT":
        expediteur, destinataire = client_au_hasard(), "MARCHAND"
    else:
        expediteur, destinataire = client_au_hasard(), client_au_hasard()
    return creer_transaction(date, type_transaction, expediteur, destinataire, montant)


def transactions_frauduleuses(date):
    """Retourne la liste des transactions d'une fraude, étalées dans le temps."""
    scenario = random.choice(["montant_eleve", "rafale", "fractionnement", "retrait_rapide"])
    id_fraude = str(uuid.uuid4())
    fraudeur = client_au_hasard()
    transactions = []

    def ajouter(date_transaction, type_transaction, expediteur, destinataire, montant):
        transactions.append(creer_transaction(
            date_transaction, type_transaction, expediteur, destinataire, montant,
            scenario, id_fraude))

    if scenario == "montant_eleve":
        ajouter(date, "TRANSFERT", fraudeur, client_au_hasard(), random.uniform(10000, 30000))
    elif scenario == "rafale":
        for numero in range(random.randint(6, 10)):
            ajouter(date + timedelta(seconds=5 * numero), "TRANSFERT",
                    fraudeur, client_au_hasard(), random.uniform(50, 500))
    elif scenario == "fractionnement":
        for numero in range(random.randint(3, 4)):
            ajouter(date + timedelta(seconds=40 * numero), "TRANSFERT",
                    fraudeur, client_au_hasard(), random.uniform(8000, 9990))
    else:
        montant_recu = random.uniform(2500, 7500)
        ajouter(date, "TRANSFERT", client_au_hasard(), fraudeur, montant_recu)
        ajouter(date + timedelta(seconds=random.randint(20, 180)), "RETRAIT",
                fraudeur, agent_au_hasard(), montant_recu * random.uniform(0.85, 1))
    return transactions


def flux_de_messages(date_debut, date_fin=None):
    """Produit (date, clé, texte JSON) dans l'ordre chronologique."""
    fraudes_en_attente = []  # file triée par date
    date = date_debut
    while date_fin is None or date < date_fin:
        date += timedelta(seconds=random.expovariate(TRANSACTIONS_PAR_SECONDE))

        # D'abord, les transactions frauduleuses dont l'heure est arrivée
        while fraudes_en_attente and fraudes_en_attente[0][0] <= date:
            date_fraude, _, transaction = heapq.heappop(fraudes_en_attente)
            yield date_fraude, transaction["expediteur"], json.dumps(transaction)

        if random.random() < PROBABILITE_CORROMPU:
            yield date, "inconnu", '{"id_transaction": "message coupé'
            continue

        transaction = transaction_normale(date)
        yield date, transaction["expediteur"], json.dumps(transaction)

        if random.random() < PROBABILITE_FRAUDE:
            for transaction in transactions_frauduleuses(date):
                date_fraude = datetime.fromisoformat(transaction["date_transaction"])
                heapq.heappush(fraudes_en_attente,
                               (date_fraude, transaction["id_transaction"], transaction))


def envoyer_vers_kafka(configuration, sujet, date_fin=None):
    """Envoie les messages en temps réel."""
    from confluent_kafka import Producer

    def verifier_envoi(erreur, message):
        if erreur is not None:
            print(f"Échec d'envoi : {erreur}", flush=True)

    producteur = Producer(configuration)
    nombre_envoyes = 0
    try:
        for date, cle, texte in flux_de_messages(datetime.now(timezone.utc), date_fin):
            attente = (date - datetime.now(timezone.utc)).total_seconds()
            if attente > 0:
                time.sleep(attente)
            producteur.produce(sujet, key=cle, value=texte, callback=verifier_envoi)
            producteur.poll(0)
            nombre_envoyes += 1
            if nombre_envoyes % 100 == 0:
                print(f"{nombre_envoyes} messages envoyés", flush=True)
    finally:
        producteur.flush(10)
    return nombre_envoyes


def ecrire_fichiers(dossier, minutes):
    """Écrit un fichier par minute simulée, sans attendre (utile pour tester sans Kafka)."""
    dossier = Path(dossier)
    dossier.mkdir(parents=True, exist_ok=True)
    date_fin = datetime.now(timezone.utc)
    lignes_par_minute = {}
    for date, _, texte in flux_de_messages(date_fin - timedelta(minutes=minutes), date_fin):
        lignes_par_minute.setdefault(date.strftime("%Y%m%d_%H%M"), []).append(texte)
    for minute, lignes in sorted(lignes_par_minute.items()):
        fichier_temporaire = dossier / f".{minute}.tmp"
        fichier_temporaire.write_text("\n".join(lignes) + "\n", encoding="utf-8")
        fichier_temporaire.rename(dossier / f"{minute}.json")
        time.sleep(0.01)  # Spark lit les fichiers dans l'ordre de leur date de création
    print(f"{sum(map(len, lignes_par_minute.values()))} messages écrits dans {dossier}")


if __name__ == "__main__":
    analyseur = argparse.ArgumentParser()
    analyseur.add_argument("--destination", choices=["kafka", "fichiers"], default="kafka")
    analyseur.add_argument("--minutes", type=int, default=30)
    analyseur.add_argument("--dossier", default="donnees")
    options = analyseur.parse_args()
    if options.destination == "kafka":
        envoyer_vers_kafka(
            {"bootstrap.servers": os.getenv("KAFKA_SERVEUR", "localhost:9092"),
             "enable.idempotence": True},  # évite les doublons en cas de nouvel essai
            os.getenv("KAFKA_SUJET", "transactions"))
    else:
        ecrire_fichiers(options.dossier, options.minutes)
