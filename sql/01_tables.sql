CREATE TABLE transactions (
    id_transaction    TEXT PRIMARY KEY,
    date_transaction  TIMESTAMPTZ NOT NULL,
    type_transaction  TEXT NOT NULL,
    expediteur        TEXT NOT NULL,
    destinataire      TEXT,
    montant           NUMERIC(12,2) NOT NULL,
    scenario          TEXT,   -- vérité terrain, jamais lue par les règles
    id_fraude         TEXT
);
CREATE INDEX index_transactions_date ON transactions (date_transaction);
CREATE INDEX index_transactions_fraude ON transactions (id_fraude) WHERE id_fraude IS NOT NULL;

CREATE TABLE alertes (
    cle_alerte           TEXT PRIMARY KEY,
    regle                TEXT NOT NULL,
    client               TEXT NOT NULL,
    date_debut           TIMESTAMPTZ NOT NULL,
    date_fin             TIMESTAMPTZ NOT NULL,
    nombre_transactions  BIGINT NOT NULL,
    montant_total        NUMERIC(14,2) NOT NULL,
    date_creation        TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX index_alertes_client ON alertes (client, regle);

CREATE TABLE messages_rejetes (
    empreinte      TEXT PRIMARY KEY,
    contenu        TEXT,
    nombre         BIGINT NOT NULL DEFAULT 1,  -- nombre de lots où ce message est apparu
    date_creation  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Une ligne par fraude injectée par le générateur
CREATE VIEW fraudes_injectees AS
SELECT id_fraude,
       scenario AS regle,
       CASE WHEN scenario = 'retrait_rapide'
            THEN max(expediteur) FILTER (WHERE type_transaction = 'RETRAIT')
            ELSE max(expediteur) END AS client,
       min(date_transaction) AS date_debut,
       max(date_transaction) AS date_fin,
       count(*) AS nombre_transactions
FROM transactions
WHERE id_fraude IS NOT NULL
GROUP BY id_fraude, scenario;

-- Rappel    = part des fraudes injectées qui ont été détectées
-- Précision = part des alertes qui correspondent à une vraie fraude
CREATE VIEW performance_regles AS
WITH rappel AS (
    SELECT fraude.regle, count(*) AS fraudes,
           count(*) FILTER (WHERE EXISTS (
               SELECT 1 FROM alertes alerte
               WHERE alerte.regle = fraude.regle AND alerte.client = fraude.client
                 AND alerte.date_debut <= fraude.date_fin
                 AND alerte.date_fin >= fraude.date_debut)) AS fraudes_detectees
    FROM fraudes_injectees fraude GROUP BY fraude.regle
), precision_regle AS (
    SELECT alerte.regle, count(*) AS alertes,
           count(*) FILTER (WHERE EXISTS (
               SELECT 1 FROM fraudes_injectees fraude
               WHERE alerte.regle = fraude.regle AND alerte.client = fraude.client
                 AND alerte.date_debut <= fraude.date_fin
                 AND alerte.date_fin >= fraude.date_debut)) AS alertes_justes
    FROM alertes alerte GROUP BY alerte.regle
)
SELECT regle, coalesce(fraudes, 0) AS fraudes,
       coalesce(fraudes_detectees, 0) AS fraudes_detectees,
       coalesce(alertes, 0) AS alertes, coalesce(alertes_justes, 0) AS alertes_justes,
       round(100.0 * fraudes_detectees / nullif(fraudes, 0), 1) AS rappel_pct,
       round(100.0 * alertes_justes / nullif(alertes, 0), 1) AS precision_pct
FROM rappel FULL JOIN precision_regle USING (regle);
