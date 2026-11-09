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

**Points d'attention pour le prétraitement (job 1)** :
- dates au format **JJ-MM-AAAA** → normaliser en ISO `AAAA-MM-JJ`
- prix flottants à 14 décimales → arrondir
- **rendements et Sharpe à calculer sur `Adjusted Close`** (close brut ≠ ajusté sur l'historique : dividendes/splits)
- traiter doublons et jours manquants (fermeture bourse) exigés par le sujet

## Contenu

- `Sujet 3 - Analyse de Données Financières avec Hadoop MapReduce.pdf` — énoncé du projet
- `stock_market_data/` — corpus principal (local uniquement, ignoré par git)

lien du dataset : https://www.kaggle.com/datasets/tsaustin/us-historical-stock-prices-with-earnings-data
