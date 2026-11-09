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

## Contenu

- `Sujet 3 - Analyse de Données Financières avec Hadoop MapReduce.pdf` — énoncé du projet

lien du dataset : https://www.kaggle.com/datasets/tsaustin/us-historical-stock-prices-with-earnings-data
