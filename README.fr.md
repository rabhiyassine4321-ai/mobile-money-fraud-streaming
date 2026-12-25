# Détection de fraude mobile money en temps réel

Pipeline de streaming qui repère des transactions suspectes quelques secondes après leur envoi.
**Toutes les données sont fictives** : elles sont créées par un générateur.

```
générateur (Python) → Kafka → Spark Structured Streaming → PostgreSQL → Streamlit
```

## Règles de détection

| Règle | Une alerte est créée quand un client… |
|---|---|
| `montant_eleve` | envoie 10 000 DH ou plus en une fois |
| `rafale` | fait au moins 5 transactions en 2 minutes |
| `fractionnement` | envoie au moins 3 montants entre 8 000 et 10 000 DH en 10 minutes |
| `retrait_rapide` | reçoit au moins 2 000 DH et en retire 80 % ou plus en 5 minutes |

Les seuils sont des exemples. Ils se modifient en haut de `detection/regles.py`.

## Lancer le projet

Il faut Docker avec environ 4 Go de mémoire.

```bash
docker compose up --build -d
docker compose logs -f detection
```

Tableau de bord : http://localhost:8501. PostgreSQL : port 5433, utilisateur, mot de passe et base `fraude`.

```bash
docker compose down      # arrêter
docker compose down -v   # arrêter et tout effacer
```

## Tests

Avec Python 3.12 et Java 17 :

```bash
pip install -r requirements.txt
pytest
```

Le pipeline peut aussi tourner sans Kafka, sur une heure de données simulées :

```bash
docker compose up -d postgres
python generateur/generateur.py --destination fichiers --minutes 60
SOURCE=fichiers python detection/detection.py
```

## Choix techniques

- **Reprise après panne** : Spark enregistre sa position (checkpoints). Les insertions utilisent `ON CONFLICT`, donc relire un message ne crée ni transaction ni alerte en double.
- **Transactions en retard** : un watermark de 2 minutes limite la mémoire utilisée. Au-delà, une transaction peut être ignorée par les règles de fenêtre.
- **Messages illisibles** : ils vont dans `messages_rejetes` sans bloquer le flux.
- **Évaluation** : le générateur étiquette les fraudes injectées. La vue `performance_regles` compare ces étiquettes aux alertes. Les règles ne lisent jamais les étiquettes.

## Résultat d'un essai

Une heure simulée (18 671 transactions, mode fichiers) :

| Règle | Fraudes détectées | Alertes justes |
|---|---|---|
| `fractionnement` | 54 / 54 | 101 / 101 |
| `montant_eleve` | 49 / 49 | 49 / 53 |
| `rafale` | 46 / 47 | 86 / 89 |
| `retrait_rapide` | 39 / 39 | 40 / 41 |

Ces scores sont élevés parce que les fraudes simulées correspondent aux règles. Ils ne prédisent pas le résultat sur de vraies données.

## Limites

- Les fenêtres glissantes se chevauchent : un même comportement peut créer deux alertes.
- Un seul serveur Kafka et Spark en mode local : c'est une démonstration, pas une installation de production.
- Les lots sont écrits depuis le programme principal de Spark, ce qui convient à un faible débit.
