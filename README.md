# TP Big Data — Analyse de Données Financières avec Hadoop MapReduce

Projet M2 Informatique (Sujet 3) : analyse de données financières avec Hadoop MapReduce — tendances de marché, performance des investissements (rendements, ratio de Sharpe), volatilité.

**Livrables (05/12/2026)** : rapport + codes sources.

## Sources de données

### Décisions
- **Corpus principal** : [Stock Market Data (NASDAQ, NYSE, S&P500) — Kaggle](https://www.kaggle.com/datasets/paultimothymooney/stock-market-data) (~9210 CSV, 1 par ticker) → chargé sur HDFS
- **Complément analyse** : [NASDAQ-100 Daily 2000–2026 — Kaggle](https://www.kaggle.com/datasets/jacksaleeby/nasdaq100-historical-data-2000-2026-upvote/data) (prix ajustés, 26 ans : dotcom, 2008, COVID)
- **Taux sans risque (Sharpe)** : FRED 13-week T-bill via [Nasdaq Data Link](https://data.nasdaq.com/) (gratuit)
- **Bonus si temps** : sentiment [StockTwits](https://api.stocktwits.com/docs) / [Reddit API (PRAW)](https://praw.readthedocs.io/)

### Autres sources explorées
- [US Stock Market History Data CSV (1,6 GB, CC0) — Kaggle](https://www.kaggle.com/datasets/ericstanley/us-stock-market-history-data-csv)
- [Yahoo Finance via yfinance](https://github.com/ranaroussi/yfinance) (données récentes, usage recherche/éducation)
- [Alpha Vantage](https://www.alphavantage.co/documentation/) (clé gratuite : 25 req/jour)

## Format des données (corpus principal)

Le corpus (`stock_market_data/`, ~9,6 GB, doublé csv/json) contient **4194 tickers** répartis en 4 dossiers : `nasdaq` (1564), `nyse` (1145), `sp500` (409), `forbes2000` (1076). Chaque ticker = 1 CSV d'historique quotidien, jusqu'à 40+ ans (ex: AAPL de 1980 à 2022).

7 colonnes : `Date,Low,Open,Volume,High,Close,Adjusted Close`

**Extrait réel** de `nasdaq/csv/AAPL.csv` :

| Date | Low | Open | Volume | High | Close | Adjusted Close |
|---|---|---|---|---|---|---|
| 12-12-1980 | 0.1283 | 0.1283 | 469033600 | 0.1289 | 0.1283 | 0.0999 |
| 15-12-1980 | 0.1217 | 0.1222 | 175884800 | 0.1222 | 0.1217 | 0.0947 |
| 09-12-2022 | 140.90 | 142.34 | 76069500 | 145.57 | 142.16 | 142.16 |
| 12-12-2022 | 141.07 | 142.70 | 21904917 | 143.00 | 142.32 | 142.32 |

**Les 7 colonnes expliquées (pour non-initiés)** :

Une séance de bourse, c'est une journée où les investisseurs achètent et vendent des actions. Chaque ligne d'un CSV résume **une journée de trading** pour une entreprise :

- **`Date`** — le jour de la séance, format `JJ-MM-AAAA`. Attention : la bourse est fermée week-ends et jours fériés → les dates manquantes dans le fichier sont *normales*, pas des données corrompues.
- **`Open`** — le prix du **premier échange** de la journée (à l'ouverture, 9h30 heure de New York). C'est le point de départ de la journée.
- **`High`** — le prix **le plus haut** atteint pendant la journée, toutes transactions confondues.
- **`Low`** — le prix **le plus bas** atteint pendant la journée. `High` et `Low` ensemble donnent l'amplitude de la journée : un écart énorme signale une journée agitée (annonce, crise…).
- **`Close`** — le prix du **dernier échange** de la journée. C'est LE chiffre de référence : quand les médias disent « Apple a clôturé à 142,16 $ », c'est ce nombre. Il sert à mesurer la performance d'un jour à l'autre.
- **`Volume`** — le **nombre d'actions échangées** ce jour-là. Un volume élevé = beaucoup d'intérêt et d'activité ; un volume faible = le prix bouge sur peu d'échanges et ses variations sont moins significatives.
- **`Adjusted Close`** — le `Close` **corrigé rétroactivement** des événements qui modifient le prix sans enrichir ni appauvrir l'actionnaire :
  - *split* (division d'action) : une action à 100 $ divisée en deux devient 2 actions à 50 $. Le cours brut semble chuter de 50 % d'un jour à l'autre, alors que rien n'a changé pour l'investisseur. Exemple : AAPL a fait 4 splits depuis 1987.
  - *dividende* : quand l'entreprise verse une partie de ses profits en cash, le cours baisse mécaniquement du montant versé, sans perte réelle.
  
  L'`Adjusted Close` gomme ces effets fictifs pour rendre les prix **comparables dans le temps**. C'est sur cette colonne qu'on calcule rendements et ratio de Sharpe — sinon on mesurerait des chutes qui n'ont jamais existé. Exemple concret dans l'extrait ci-dessus : le 12-12-1980, AAPL clôture à 0,1283 $ (brut) mais 0,0999 $ (ajusté), l'écart venant de tous les dividendes versés depuis.

En résumé : `Open`, `High`, `Low`, `Close` racontent la journée ; `Volume` dit combien de monde y participait ; `Adjusted Close` permet de comparer les années entre elles honnêtement.

**Points d'attention pour le prétraitement (job 1)** :

- dates au format **JJ-MM-AAAA** → normaliser en ISO `AAAA-MM-JJ`
- prix flottants à 14 décimales → arrondir
- **rendements et Sharpe à calculer sur `Adjusted Close`** (close brut ≠ ajusté sur l'historique : dividendes/splits)
- traiter doublons et jours manquants (fermeture bourse) exigés par le sujet

## Contenu

- `Sujet 3 - Analyse de Données Financières avec Hadoop MapReduce.pdf` — énoncé du projet
- `stock_market_data/` — corpus principal (local uniquement, ignoré par git)

lien du dataset : https://www.kaggle.com/datasets/tsaustin/us-historical-stock-prices-with-earnings-data
