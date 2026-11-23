# TP Big Data — Analyse de Données Financières avec Hadoop MapReduce

Projet M2 Informatique (Sujet 3) : analyse de données financières avec Hadoop MapReduce — tendances de marché, performance des investissements (rendements, ratio de Sharpe), volatilité.

**Livrables (05/12/2026)** : rapport + codes sources.

## Sources de données

### Décisions
- **Corpus principal** : [Stock Market Data (NASDAQ, NYSE, S&P500) — Kaggle](https://www.kaggle.com/datasets/paultimothymooney/stock-market-data) (~4194 CSV, 1 par ticker) → à charger sur HDFS
- **Complément analyse** : [NASDAQ-100 Daily 2000–2026 — Kaggle](https://www.kaggle.com/datasets/jacksaleeby/nasdaq100-historical-data-2000-2026-upvote/data) (prix ajustés, 26 ans : dotcom, 2008, COVID)
- **Taux sans risque (Sharpe)** : FRED 13-week T-bill via [Nasdaq Data Link](https://data.nasdaq.com/) (gratuit)
- **Bonus si temps** : sentiment via le dump [Reddit WallStreetBets (Kaggle, CC0)](https://www.kaggle.com/datasets/mattpodolak/reddit-wallstreetbets-comments) ; collecte live [StockTwits](https://api.stocktwits.com/docs) / [Reddit API (PRAW)](https://praw.readthedocs.io/) en secours

### Autres sources explorées
- [US Stock Market History Data CSV (1,6 GB, CC0) — Kaggle](https://www.kaggle.com/datasets/ericstanley/us-stock-market-history-data-csv)
- [Yahoo Finance via yfinance](https://github.com/ranaroussi/yfinance) (données récentes, usage recherche/éducation)
- [Alpha Vantage](https://www.alphavantage.co/documentation/) (clé gratuite : 25 req/jour)

## Format des données (corpus principal)

Le corpus (`stock_market_data/`) contient **4194 tickers** répartis en 4 dossiers : `nasdaq` (1564), `nyse` (1145), `sp500` (409), `forbes2000` (1076). Chaque ticker = 1 CSV d'historique quotidien, jusqu'à 40+ ans (ex: AAPL de 1980 à 2022). Volume : **≈ 2,3 GB de CSV** (les doublons JSON du téléchargement initial ont été supprimés).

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
  - *split* (division d'action) : une action à 100 $ divisée en deux devient 2 actions à 50 $. Le cours brut semble chuter de 50 % d'un jour à l'autre, alors que rien n'a changé pour l'investisseur. Exemple : AAPL a fait 5 splits depuis 1987 (1987, 2000, 2005, 2014, 2020).
  - *dividende* : quand l'entreprise verse une partie de ses profits en cash, le cours baisse mécaniquement du montant versé, sans perte réelle.
  
  L'`Adjusted Close` gomme ces effets fictifs pour rendre les prix **comparables dans le temps**. C'est sur cette colonne qu'on calcule rendements et ratio de Sharpe — sinon on mesurerait des chutes qui n'ont jamais existé. Exemple concret dans l'extrait ci-dessus : le 12-12-1980, AAPL clôture à 0,1283 $ (brut) mais 0,0999 $ (ajusté), l'écart venant de tous les dividendes versés depuis.

En résumé : `Open`, `High`, `Low`, `Close` racontent la journée ; `Volume` dit combien de monde y participait ; `Adjusted Close` permet de comparer les années entre elles honnêtement.

**Points d'attention pour le prétraitement (job 1)** :

- dates au format **JJ-MM-AAAA** → normaliser en ISO `AAAA-MM-JJ`
- prix flottants à 14 décimales → arrondir
- **rendements et Sharpe à calculer sur `Adjusted Close`** (close brut ≠ ajusté sur l'historique : dividendes/splits)
- traiter doublons et jours manquants (fermeture bourse) exigés par le sujet

**Extrait du complément d'analyse** (NASDAQ-100 2000–2026, format `Ticker,Date,Open,High,Low,Close,Adj Close,Volume` — mêmes données que le dataset Kaggle, source Yahoo Finance) — AAPL à 5 dates clés :

| Ticker | Date | Open | High | Low | Close | Adj Close | Volume |
|---|---|---|---|---|---|---|---|
| AAPL | 2000-01-03 | 0.94 | 1.00 | 0.91 | 1.00 | 0.84 | 535 796 800 |
| AAPL | 2008-09-15 | 5.07 | 5.27 | 5.01 | 5.01 | 4.20 | 920 634 400 |
| AAPL | 2020-03-16 | 60.49 | 64.77 | 60.00 | 60.55 | 58.42 | 322 423 600 |
| AAPL | 2022-12-09 | 142.34 | 145.57 | 140.90 | 142.16 | 139.67 | 76 097 000 |
| AAPL | 2026-02-17 | 258.05 | 266.29 | 255.54 | 263.88 | 263.41 | 58 469 100 |
| AAPL | 2026-11-06 | 338.73 | 345.79 | 338.30 | 342.37 | 342.37 | 44 676 300 |

(*la ligne du 2026-02-17 correspond à la dernière séance du dataset Kaggle ; celle du 2026-11-06 vient d'une collecte Yahoo en direct et illustre l'ajout de données récentes au-delà du dataset*)

Les dates racontent déjà le sujet : krach de la bulle Internet (2000), faillite de Lehman Brothers (2008), krach COVID (2020), et le bull market IA récent. À noter : le corpus principal s'arrête fin 2022 — ce complément apporte donc les **années 2023–2026** et des prix ajustés recalculés.

**À quoi sert ce complément / comment le lier au corpus principal** :

1. **Étendre les séries jusqu'en 2026** — le corpus principal s'arrête fin 2022 ; le complément couvre 2000–2026. Union par `(Ticker, Date)` pour disposer d'un historique continu de 26 ans (dotcom → IA), idéal pour l'*analyse de tendances et d'événements*.
2. **Univers d'analyse cohérent** — les 100 constituents actuels du NASDAQ-100 : parfait pour comparer tickers entre eux (volatilité, Sharpe, portefeuilles) sans mélanger des profils d'entreprises hétéroclites.
3. **Jointure MapReduce sur `(Ticker, Date)`** — le complément est petit (~28 MB, 1 fichier) vs corpus massif (~2,3 GB, 4194 fichiers) : jointure *map-side* (réplication du petit fichier via DistributedCache) ou *reduce-side join* classique — deux stratégies à démontrer dans le rapport.
4. **Contrôle qualité croisé** — sur les dates communes, les valeurs doivent coïncider : ex. AAPL 2022-12-09 → `Close` identique (142.16) dans les deux sources, mais `Volume` légèrement différent (76 069 500 vs 76 097 000). À utiliser comme test d'intégrité du prétraitement, et à choisir une source de vérité en cas d'écart.
5. **⚠️ Ne pas mélanger les "vintages" d'ajustement** — l'`Adjusted Close` dépend de la date de téléchargement : celui du corpus est ajusté à sa date de construction (2022), celui du complément à 2026. Pour AAPL 2022-12-09 : 142.16 (corpus) vs 139.67 (complément). Un même calcul de rendement doit n'utiliser qu'une seule source par ticker.
6. **Biais de survie à signaler dans le rapport** — le dataset prend les constituents *actuels* du NASDAQ-100 et remonte leur historique : les entreprises disparues (ex. Sun Microsystems) sont absentes, ce qui flatte mécaniquement les performances longues. À mentionner honnêtement dans les limites de l'analyse.

### Datasets additionnels identifiés (recherche 09/11/2026)

| Rôle | Source | Volume | Notes |
|---|---|---|---|
| Événementiel | [US prices + earnings/dividends/splits — Kaggle tsaustin](https://www.kaggle.com/datasets/tsaustin/us-historical-stock-prices-with-earnings-data) | 2,1 GB | 7786 tickers 1998→2021 ; jointure prix × earnings (event study) |
| Taux de change (cité au sujet) | [Dukascopy tick/m1 — dukascopy-node](https://www.dukascopy-node.app/) | 3–5 GB possible | Forex 348 paires ; CLI avec cache+retries ; rate-limit par IP |
| Indices longue durée | [Stooq bulk](https://stooq.com/db/h/) | ~1 GB | Zip officiel US (~333 MB) + indices + FX ; CSV direct sans clé |
| Fondamentaux | [SEC EDGAR companyfacts.zip](https://www.sec.gov/search-filings/edgar-application-programming-interfaces) | variable | XBRL de toutes les sociétés US, sans clé |
| Bonus sentiment | [Reddit WallStreetBets Comments (CC0)](https://www.kaggle.com/datasets/mattpodolak/reddit-wallstreetbets-comments) | **11,9 GB** | ~10 M commentaires (à vérifier au téléchargement), idéal pour évaluer les jobs MapReduce |
| (Si besoin de volume extrême) | [Binance public data](https://github.com/binance/binance-public-data) | 10+ GB facile | Klines 1s→1mo, HTTP direct sans clé ; timestamps µs depuis 2025 |

Techniques de collecte : CLI Kaggle, wget direct (Stooq/Binance), `dukascopy-node --cache --retries`, clé Alpha Vantage éducation (illimitée, sur demande), `companyfacts.zip` SEC.

## Contenu

- `Sujet 3 - Analyse de Données Financières avec Hadoop MapReduce.pdf` — énoncé du projet
- `stock_market_data/` — corpus principal (local uniquement, ignoré par git)
