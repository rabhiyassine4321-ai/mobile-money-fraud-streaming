"""Les 4 règles de détection. Chaque fonction reçoit les transactions et retourne des alertes.

Toutes les alertes ont les mêmes colonnes :
cle_alerte, regle, client, date_debut, date_fin, nombre_transactions, montant_total
"""
from pyspark.sql import functions as F

SEUIL_MONTANT_ELEVE = 10000      # DH
RAFALE_MINIMUM = 5               # transactions en 2 minutes
FRACTIONNEMENT_MINIMUM = 3       # transactions juste sous le seuil, en 10 minutes
FRACTIONNEMENT_PART_SEUIL = 0.8  # « juste sous le seuil » = entre 80 % et 100 %
RETRAIT_RECEPTION_MINIMUM = 2000 # DH
RETRAIT_PART_MINIMUM = 0.8       # part de l'argent reçu qui est retirée
RETARD_ACCEPTE = "2 minutes"     # retard maximal garanti pour une transaction


def montant_eleve(transactions):
    """Une seule transaction d'un client atteint le seuil."""
    return (
        transactions
        .where(F.col("expediteur").startswith("CLIENT_"))
        .where(F.col("montant") >= SEUIL_MONTANT_ELEVE)
        .select(
            F.concat(F.lit("montant_eleve|"), "id_transaction").alias("cle_alerte"),
            F.lit("montant_eleve").alias("regle"),
            F.col("expediteur").alias("client"),
            F.col("date_transaction").alias("date_debut"),
            F.col("date_transaction").alias("date_fin"),
            F.lit(1).cast("long").alias("nombre_transactions"),
            F.col("montant").alias("montant_total"),
        )
    )


def _compter_par_fenetre(transactions, nom_regle, duree, glissement, minimum):
    """Compte les transactions de chaque client dans une fenêtre de temps glissante."""
    return (
        transactions
        .where(F.col("expediteur").startswith("CLIENT_"))
        .withWatermark("date_transaction", RETARD_ACCEPTE)
        .groupBy(F.window("date_transaction", duree, glissement).alias("fenetre"), "expediteur")
        .agg(
            F.count("*").alias("nombre_transactions"),
            F.sum("montant").alias("montant_total"),
            F.min("date_transaction").alias("date_debut"),
            F.max("date_transaction").alias("date_fin"),
        )
        .where(F.col("nombre_transactions") >= minimum)
        .select(
            F.concat_ws("|", F.lit(nom_regle), "expediteur",
                        F.unix_timestamp("fenetre.start")).alias("cle_alerte"),
            F.lit(nom_regle).alias("regle"),
            F.col("expediteur").alias("client"),
            "date_debut", "date_fin", "nombre_transactions", "montant_total",
        )
    )


def rafale(transactions):
    """Beaucoup de transactions en très peu de temps."""
    return _compter_par_fenetre(transactions, "rafale", "2 minutes", "1 minute", RAFALE_MINIMUM)


def fractionnement(transactions):
    """Plusieurs montants juste sous le seuil, pour éviter la règle montant_eleve."""
    juste_sous_le_seuil = transactions.where(
        (F.col("montant") >= SEUIL_MONTANT_ELEVE * FRACTIONNEMENT_PART_SEUIL)
        & (F.col("montant") < SEUIL_MONTANT_ELEVE))
    return _compter_par_fenetre(juste_sous_le_seuil, "fractionnement",
                                "10 minutes", "5 minutes", FRACTIONNEMENT_MINIMUM)


def retrait_rapide(transactions):
    """Un client reçoit de l'argent et en retire presque tout en moins de 5 minutes."""
    receptions = (
        transactions
        .where((F.col("type_transaction") == "TRANSFERT")
               & (F.col("montant") >= RETRAIT_RECEPTION_MINIMUM))
        .select(
            F.col("id_transaction").alias("id_reception"),
            F.col("destinataire").alias("client_receveur"),
            F.col("montant").alias("montant_recu"),
            F.col("date_transaction").alias("date_reception"))
        .withWatermark("date_reception", RETARD_ACCEPTE)
    )
    retraits = (
        transactions
        .where(F.col("type_transaction") == "RETRAIT")
        .select(
            F.col("id_transaction").alias("id_retrait"),
            F.col("expediteur").alias("client"),
            F.col("montant").alias("montant_retire"),
            F.col("date_transaction").alias("date_retrait"))
        .withWatermark("date_retrait", RETARD_ACCEPTE)
    )
    condition = (
        (F.col("client_receveur") == F.col("client"))
        & (F.col("date_retrait") >= F.col("date_reception"))
        & (F.col("date_retrait") <= F.col("date_reception") + F.expr("INTERVAL 5 MINUTES"))
        & (F.col("montant_retire") >= F.col("montant_recu") * RETRAIT_PART_MINIMUM)
    )
    return receptions.join(retraits, condition).select(
        F.concat_ws("|", F.lit("retrait_rapide"), "id_reception", "id_retrait").alias("cle_alerte"),
        F.lit("retrait_rapide").alias("regle"),
        "client",
        F.col("date_reception").alias("date_debut"),
        F.col("date_retrait").alias("date_fin"),
        F.lit(2).cast("long").alias("nombre_transactions"),
        F.col("montant_retire").alias("montant_total"),
    )
