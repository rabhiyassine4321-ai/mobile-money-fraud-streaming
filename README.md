# Real-Time Mobile Money Fraud Detection

A streaming pipeline that flags suspicious mobile money transactions as they arrive.
**All data is synthetic**, produced by the included generator. [Version française](README.fr.md)

```
Python generator → Kafka → Spark Structured Streaming → PostgreSQL → Streamlit
```

![Dashboard](docs/dashboard.png)

## Detection rules

| Rule | Name in code | An alert is raised when a customer… |
|---|---|---|
| Large amount | `montant_eleve` | sends 10,000 MAD or more at once |
| Burst | `rafale` | makes 5 or more transactions within 2 minutes |
| Structuring | `fractionnement` | sends 3 or more amounts between 8,000 and 10,000 MAD within 10 minutes |
| Rapid cash-out | `retrait_rapide` | receives 2,000 MAD or more and withdraws at least 80% within 5 minutes |

Thresholds are examples, set at the top of `detection/regles.py`. Code comments are in French.

## Run it

Requires Docker with about 4 GB of memory.

```bash
docker compose up --build -d
docker compose logs -f detection
```

Dashboard: http://localhost:8501. PostgreSQL: port 5433; user, password and database are all `fraude` (local demo only).

```bash
docker compose down      # stop
docker compose down -v   # stop and delete all data
```

## Tests

With Python 3.12 and Java 17:

```bash
pip install -r requirements.txt
pytest
```

The pipeline also runs without Kafka, on one simulated hour of files:

```bash
docker compose up -d postgres
python generateur/generateur.py --destination fichiers --minutes 60
SOURCE=fichiers python detection/detection.py
```

## Design choices

- **Recovery**: Spark checkpoints track progress, and inserts use `ON CONFLICT`, so replayed messages create no duplicate transactions or alerts.
- **Late data**: a 2-minute watermark bounds the state Spark keeps. Later events may be ignored by the time-based rules.
- **Bad messages**: unreadable messages go to `messages_rejetes` without stopping the stream.
- **Evaluation**: the generator labels injected frauds. The `performance_regles` view compares labels with alerts. The rules never read the labels.

## Sample result

One simulated hour (18,671 transactions, file mode):

| Rule | Frauds detected | Correct alerts |
|---|---|---|
| Structuring | 54 / 54 | 101 / 101 |
| Large amount | 49 / 49 | 49 / 53 |
| Burst | 46 / 47 | 86 / 89 |
| Rapid cash-out | 39 / 39 | 40 / 41 |

Scores are high because the simulated frauds match the rules. They do not predict results on real data.

## Limitations

- Sliding windows overlap, so one behaviour can raise two alerts.
- Single Kafka broker and Spark in local mode: a demo, not a production setup.
- Batches are written from the Spark driver, which suits low volumes.
