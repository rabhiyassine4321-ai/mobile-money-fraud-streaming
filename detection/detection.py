"""Lit le flux de transactions, applique les règles et écrit dans PostgreSQL."""
import os

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import regles

SOURCE = os.getenv("SOURCE", "kafka")  # "kafka" ou "fichiers"
KAFKA_SERVEUR = os.getenv("KAFKA_SERVEUR", "localhost:9092")
KAFKA_SUJET = os.getenv("KAFKA_SUJET", "transactions")
DOSSIER_DONNEES = os.getenv("DOSSIER_DONNEES", "donnees")
DOSSIER_REPRISE = os.getenv("DOSSIER_REPRISE", "reprise")
BASE_URL = os.getenv("BASE_URL", "postgresql://fraude:fraude@localhost:5433/fraude")
CONNECTEUR_KAFKA = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"

SCHEMA = """id_transaction STRING, date_transaction TIMESTAMP, type_transaction STRING,
            expediteur STRING, destinataire STRING, montant DECIMAL(12,2),
            scenario STRING, id_fraude STRING"""
FORMAT_DATE = "yyyy-MM-dd HH:mm:ss.SSSXXX"

INSERER_TRANSACTIONS = """
    INSERT INTO transactions (id_transaction, date_transaction, type_transaction, expediteur,
                              destinataire, montant, scenario, id_fraude)
    VALUES %s ON CONFLICT (id_transaction) DO NOTHING"""
INSERER_REJETS = """
    INSERT INTO messages_rejetes (empreinte, contenu) VALUES %s
    ON CONFLICT (empreinte) DO UPDATE SET nombre = messages_rejetes.nombre + 1"""
INSERER_ALERTES = """
    INSERT INTO alertes (cle_alerte, regle, client, date_debut, date_fin,
                         nombre_transactions, montant_total)
    VALUES %s ON CONFLICT (cle_alerte) DO UPDATE SET
        date_debut = EXCLUDED.date_debut, date_fin = EXCLUDED.date_fin,
        nombre_transactions = EXCLUDED.nombre_transactions,
        montant_total = EXCLUDED.montant_total"""


def creer_session():
    constructeur = (
        SparkSession.builder.appName("detection-fraude")
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2"))
    if SOURCE == "kafka":
        constructeur = constructeur.config("spark.jars.packages", CONNECTEUR_KAFKA)
    session = constructeur.getOrCreate()
    session.sparkContext.setLogLevel("WARN")
    return session


def lire_messages(session):
    """Retourne un flux avec une seule colonne texte : valeur."""
    if SOURCE == "kafka":
        return (session.readStream.format("kafka")
                .option("kafka.bootstrap.servers", KAFKA_SERVEUR)
                .option("subscribe", KAFKA_SUJET)
                .option("startingOffsets", "earliest")
                .load().select(F.col("value").cast("string").alias("valeur")))
    return (session.readStream.format("text")
            .option("maxFilesPerTrigger", 5)
            .load(DOSSIER_DONNEES).withColumnRenamed("value", "valeur"))


def decoder(messages):
    """Transforme le texte JSON en colonnes et marque les messages valides."""
    colonnes = messages.select("valeur", F.from_json("valeur", SCHEMA).alias("donnees"))
    colonnes = colonnes.select("valeur", "donnees.*")
    est_valide = (F.col("id_transaction").isNotNull() & F.col("date_transaction").isNotNull()
                  & F.col("expediteur").isNotNull() & (F.col("montant") > 0))
    return colonnes.withColumn("valide", F.coalesce(est_valide, F.lit(False)))


def executer_insertion(requete, lignes):
    if not lignes:
        return
    connexion = psycopg2.connect(BASE_URL)
    try:
        with connexion, connexion.cursor() as curseur:
            execute_values(curseur, requete, lignes)
    finally:
        connexion.close()


def date_en_texte(colonne):
    return F.date_format(colonne, FORMAT_DATE).alias(colonne)


def enregistrer_transactions(lot, numero_lot):
    lot.persist()
    transactions = lot.where("valide").select(
        "id_transaction", date_en_texte("date_transaction"), "type_transaction",
        "expediteur", "destinataire", "montant", "scenario", "id_fraude").collect()
    rejets = (lot.where("NOT valide")
              .select(F.md5("valeur").alias("empreinte"), "valeur")
              .distinct().collect())
    lot.unpersist()
    executer_insertion(INSERER_TRANSACTIONS, [tuple(ligne) for ligne in transactions])
    executer_insertion(INSERER_REJETS, [tuple(ligne) for ligne in rejets])


def enregistrer_alertes(lot, numero_lot):
    alertes = lot.select(
        "cle_alerte", "regle", "client", date_en_texte("date_debut"), date_en_texte("date_fin"),
        "nombre_transactions", "montant_total").collect()
    alertes_uniques = {ligne["cle_alerte"]: tuple(ligne) for ligne in alertes}
    executer_insertion(INSERER_ALERTES, list(alertes_uniques.values()))


def demarrer(flux, nom, enregistrer, mode):
    ecriture = (flux.writeStream.queryName(nom).outputMode(mode)
                .foreachBatch(enregistrer)
                .option("checkpointLocation", f"{DOSSIER_REPRISE}/{nom}"))
    if SOURCE == "fichiers":
        ecriture = ecriture.trigger(availableNow=True)  # traite tout puis s'arrête
    else:
        ecriture = ecriture.trigger(processingTime="5 seconds")
    return ecriture.start()


def principal():
    session = creer_session()
    messages = decoder(lire_messages(session))
    transactions = messages.where("valide").drop("valeur", "valide")

    requetes = [
        demarrer(messages, "transactions", enregistrer_transactions, "append"),
        demarrer(regles.montant_eleve(transactions), "montant_eleve", enregistrer_alertes, "append"),
        demarrer(regles.rafale(transactions), "rafale", enregistrer_alertes, "update"),
        demarrer(regles.fractionnement(transactions), "fractionnement", enregistrer_alertes, "update"),
        demarrer(regles.retrait_rapide(transactions), "retrait_rapide", enregistrer_alertes, "append"),
    ]
    print("Détection démarrée", flush=True)
    if SOURCE == "fichiers":
        for requete in requetes:
            requete.awaitTermination()
    else:
        session.streams.awaitAnyTermination()  # une erreur arrête tout, Docker relance


if __name__ == "__main__":
    principal()
