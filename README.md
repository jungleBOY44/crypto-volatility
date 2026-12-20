# Crypto Volatility Monitor

Plateforme de bout en bout qui ingère en temps réel les données de marché Binance, les traite selon une architecture Medallion sur Databricks et prédit, toutes les heures, si l'heure suivante sera volatile pour 5 cryptomonnaies.

Le projet couvre toute la chaîne de la donnée : streaming (WebSocket, Kafka), stockage Delta Lake, contrôle qualité, feature engineering sur séries temporelles, machine learning suivi dans MLflow, orchestration et tableau de bord de suivi en production.

## Résultats clés

| Indicateur | Valeur |
| --- | --- |
| Cryptomonnaies suivies | 5 (BTC, ETH, SOL, BNB, XRP) |
| Bougies d'une minute dans Silver | environ 2,7 millions (12 mois d'historique + flux live) |
| Lignes d'entraînement (crypto × heure) | environ 45 000 |
| Modèle retenu | HistGradientBoosting |
| F1 sur le test (nov.–déc. 2026) | **0,75**, contre 0,72 pour la baseline |
| ROC-AUC sur le test | **0,88** |
| Rappel sur le test | **0,83**, contre 0,72 pour la baseline |
| Fréquence de prédiction | toutes les heures, sans intervention |

## Architecture

![Architecture technique du projet](docs/architectur.jpeg)

Deux flux alimentent la plateforme. Le flux **temps réel** part du WebSocket Binance : un producteur Python, sur une VM Oracle Cloud, publie chaque message dans Kafka, que Databricks lit en micro-batch. Le flux **historique** charge les fichiers de data.binance.vision dans un volume. Les deux rejoignent la même table Silver, qui alimente les tables Gold, le modèle MLflow, les prédictions et le tableau de bord.

Kafka sert de tampon entre la source et Databricks : le producteur écrit en continu, Databricks lit par micro-batch toutes les heures, sans perdre de message entre deux exécutions (rétention de 7 jours).

## Infrastructure d'ingestion

L'ingestion temps réel tourne sur une VM Oracle Cloud (VM.Standard.E5.Flex, Ubuntu 22.04 Minimal, 1 OCPU, 8 Go). Elle héberge deux composants, qui redémarrent seuls après une panne ou un redémarrage de la VM.

| Composant | Rôle | Fichier |
| --- | --- | --- |
| Kafka (Docker, mode KRaft) | Tampon entre Binance et Databricks, rétention de 7 jours | [`infra/kafka/docker-compose.yml`](infra/kafka/docker-compose.yml) |
| Producteur Python | Lit le WebSocket Binance et publie chaque message dans Kafka | [`infra/producer/producer.py`](infra/producer/producer.py) |
| Service systemd | Fait tourner le producteur 24h/24 et le relance s'il s'arrête | [`infra/producer/crypto-producer.service`](infra/producer/crypto-producer.service) |

Kafka expose deux points d'entrée :

| Port | Utilisé par | Accès | Sécurité |
| --- | --- | --- | --- |
| 9092 | le producteur | VM uniquement (`127.0.0.1`) | aucune, car non joignable de l'extérieur |
| 9093 | Databricks | internet | authentification SASL/PLAIN |

Le mot de passe et l'IP publique sont lus dans un fichier `.env` sur la VM (modèle : [`infra/kafka/.env.example`](infra/kafka/.env.example)), jamais versionné. Côté Databricks, ils sont stockés dans les secrets.

![VM Oracle Cloud](docs/vm_oracle.png)

Au 20 décembre 2026, le conteneur Kafka tournait depuis 11 jours sans interruption, et le producteur depuis le 10 décembre. Chaque minute, il publie une bougie fermée pour chacune des 5 cryptos :

![Kafka, service et logs du producteur](docs/producer_logs.png)

## Stack technique

| Couche | Technologie |
| --- | --- |
| Source | API WebSocket Binance, fichiers historiques data.binance.vision |
| Ingestion | Python (websocket-client, confluent-kafka), service systemd |
| Infrastructure | VM Oracle Cloud, Docker, Docker Compose |
| Transport | Apache Kafka (mode KRaft), authentification SASL |
| Traitement | Databricks Free Edition, PySpark, Structured Streaming |
| Stockage | Delta Lake, Unity Catalog, Liquid Clustering |
| Machine learning | scikit-learn, MLflow (suivi et registre de modèles) |
| Orchestration | Lakeflow Jobs |
| Restitution | Databricks AI/BI Dashboards |
| Versionnement | GitHub, Databricks Git folders, secrets Databricks |

## Pipeline de données

Toutes les tables sont dans le catalogue Unity Catalog `crypto`.

| Couche | Table | Contenu |
| --- | --- | --- |
| Bronze | `bronze.klines_raw` | Message JSON brut de Kafka, avec topic, partition, offset et horodatage d'ingestion. Append-only. |
| Bronze | volume `bronze.history` | Fichiers CSV Binance (mensuels et quotidiens) |
| Silver | `silver.klines` | Une ligne par bougie fermée : symbol, open_time, OHLC, volume, nombre de transactions, source (`live` ou `historical`) |
| Silver | `silver.klines_quarantine` | Lignes rejetées par le contrôle qualité |
| Gold | `gold.klines_1h` | Bougies horaires agrégées |
| Gold | `gold.indicators_1h` | Volatilité réalisée, rendements, moyennes mobiles MA20 et MA50, RSI 14 |
| Gold | `gold.features_ml` | Une ligne par crypto et par heure : 15 features et la cible |
| Gold | `gold.predictions` | Probabilité qu'une heure soit volatile, alerte, version du modèle |
| Gold | vue `gold.predictions_eval` | Prédictions rapprochées de la réalité, pour le suivi en production |

**Contrôle qualité.** Chaque bougie doit avoir des prix positifs, un plus haut supérieur au plus bas, un plus haut et un plus bas cohérents avec l'ouverture et la clôture, et un volume positif ou nul. Une valeur manquante compte comme un échec, grâce à `coalesce(..., False)`, pour qu'aucune ligne ne disparaisse sans trace : elle part en quarantaine.

**Déduplication.** Le flux live et l'historique passent par la même fonction `merge_into_silver` : dédoublonnage du lot, quarantaine des lignes invalides, puis `MERGE` sur la clé (symbol, open_time) qui n'insère que les bougies absentes. Relancer un chargement ne crée jamais de doublon, et une bougie historique n'écrase jamais une bougie live.

**Reprise du streaming.** Les checkpoints Spark enregistrent le dernier offset Kafka traité par partition (Bronze) et la dernière version Delta lue (Silver). Chaque exécution ne traite que les nouvelles données, avec `trigger(availableNow=True)` pour rester dans les quotas de Free Edition.

**Réparation automatique.** Chaque jour, `03_history_backfill` recharge les fichiers quotidiens Binance des 3 derniers jours. Toute minute manquée par le producteur (reconnexion, redémarrage) est comblée le lendemain.

## Modèle de machine learning

**Question posée :** l'heure suivante sera-t-elle volatile pour cette crypto ?

**Cible.** La volatilité réalisée d'une heure est l'écart-type des rendements logarithmiques d'une minute. Une heure est « volatile » quand cette volatilité dépasse le 75e percentile des 30 derniers jours de la même crypto. Le seuil s'adapte donc à chaque crypto et au régime de marché, et environ 25 % des heures sont volatiles.

**Features.** Toutes sont calculées uniquement à partir de l'heure courante et des heures passées :

- volatilité relative sur 1 h, 4 h et 24 h (divisée par le seuil de la crypto, pour être comparable entre cryptos)
- rendements sur 1 h, 4 h et 24 h
- ratio de volume par rapport à la moyenne sur 24 h, amplitude haut-bas
- RSI 14, distance à la moyenne mobile 20
- heure et jour de la semaine
- volatilité et rendement de BTC (les autres cryptos suivent souvent BTC)

**Validation.** Découpage strictement temporel, sans mélange aléatoire. Le premier mois est exclu, le seuil sur 30 jours n'y étant pas encore fiable. Le modèle doit battre une **baseline de persistance** : « l'heure suivante sera volatile si l'heure courante l'est ».

**Résultats.**

| Modèle | Validation F1 (sept.–oct.) | Validation AUC | Test F1 (nov.–déc.) | Test AUC |
| --- | --- | --- | --- | --- |
| Baseline de persistance | 0,571 | – | 0,720 | – |
| Régression logistique | 0,580 | 0,826 | – | – |
| Random Forest | 0,639 | 0,859 | – | – |
| **HistGradientBoosting** | **0,649** | **0,867** | **0,750** | **0,882** |

Le gradient boosting bat la baseline de 7,8 points de F1 en validation et de 3 points sur le test. L'écart est plus faible sur le test parce que la volatilité de novembre-décembre a été très persistante, ce qui rend la baseline difficile à battre. Le modèle se distingue surtout par son rappel : il détecte 83 % des heures volatiles, contre 72 % pour la baseline.

**Cycle de vie.** Le modèle est enregistré dans Unity Catalog (`crypto.ml.volatility_model`). Chaque semaine, un modèle challenger est entraîné et évalué sur les 6 dernières semaines, avec le champion actuel. Il ne reçoit l'alias `champion` que s'il fait au moins aussi bien. Le scoring charge toujours `@champion`, sans modification de code.

## Orchestration

| Job | Tâches | Fréquence |
| --- | --- | --- |
| `crypto_hourly` | bronze → silver → gold → score | toutes les heures, à h:05 |
| `crypto_daily` | réparation de l'historique | tous les jours à 10h17 |
| `crypto_weekly` | réentraînement et comparaison champion / challenger | chaque dimanche |

Les tâches sont chaînées par dépendances : si une étape échoue, les suivantes ne tournent pas, et une alerte e-mail est envoyée.

## Tableau de bord

![Tableau de bord](docs/dashboard_bnb.png)

Le tableau de bord se met à jour toutes les heures et affiche :

- la fraîcheur des données et le nombre d'alertes actives
- le risque de volatilité de l'heure suivante pour chaque crypto
- le prix horaire sur 7 jours, avec un filtre par crypto
- la probabilité prédite comparée à la volatilité réelle
- la qualité quotidienne des alertes (alertes justes, fausses alertes, volatilités manquées)

Les Jobs tournent sans intervention : chaque exécution horaire enchaîne ses quatre tâches, et la réparation quotidienne s'exécute chaque matin.

![Job horaire](docs/hourly_job.png)

![Job quotidien](docs/daily_job.png)

## Choix techniques et problèmes résolus

| Problème | Solution |
| --- | --- |
| VM ARM gratuite indisponible dans la région Casablanca (un seul domaine de disponibilité) | VM AMD sur les crédits d'essai, migration prévue vers ARM |
| Images Ubuntu d'Oracle qui bloquent tous les ports sauf 22 | Règle dans la Security List du réseau et règle iptables persistée |
| Spark ne distingue pas les champs `t` et `T` du JSON Binance | `T` non lu ; heure de fermeture recalculée (`open_time` + 59 999 ms) |
| Fichiers Binance récents en microsecondes, anciens en millisecondes | Détection de la taille du timestamp et conversion automatique |
| Trou de 8 jours entre historique mensuel et flux live | Chargement des fichiers quotidiens et requête de détection des trous |
| Fichier quotidien pas encore publié juste après minuit | Fenêtre glissante des 3 derniers jours, tâche planifiée en fin de matinée |
| Mot de passe Kafka dans le code | Secrets Databricks, aucune valeur sensible dans le dépôt |

## Structure du dépôt

```
crypto-volatility/
├── config.py                 paramètres et fonctions partagées
├── 01_bronze_ingest.py       Kafka → Bronze
├── 02_silver.py              Bronze → Silver
├── 03_history_backfill.py    fichiers Binance → Silver, réparation quotidienne
├── 04_gold_tables.py         agrégats horaires, indicateurs, features
├── 05_train_model.py         entraînement hebdomadaire, champion / challenger
├── 06_score.py               prédictions horaires
├── infra/
│   ├── kafka/
│   │   ├── docker-compose.yml    Kafka KRaft, écoutes interne et externe
│   │   └── .env.example          modèle du fichier de configuration
│   └── producer/
│       ├── producer.py           producteur Binance → Kafka
│       ├── requirements.txt      dépendances Python
│       └── crypto-producer.service   service systemd
├── docs/                     schéma et captures d'écran
└── README.md
```

## Reproduire le projet

1. **VM :** créer une VM Ubuntu et installer Docker. Copier `infra/kafka/`, créer `.env` à partir de `.env.example`, puis lancer `docker compose up -d` et créer le topic :

   ```bash
   docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
     --create --topic crypto-klines --partitions 3 --replication-factor 1
   ```

2. **Producteur :** copier `infra/producer/` dans `~/producer`, puis :

   ```bash
   python3 -m venv venv && venv/bin/pip install -r requirements.txt
   sudo cp crypto-producer.service /etc/systemd/system/
   sudo systemctl daemon-reload && sudo systemctl enable --now crypto-producer
   ```

3. **Réseau :** ouvrir le port 9093 dans la Security List et dans iptables.
4. **Databricks :** créer un scope de secrets `crypto` avec les clés `kafka-server` et `kafka-password`, puis cloner ce dépôt dans un Git folder.
5. **Données :** exécuter `03_history_backfill` avec une plage de dates pour charger l'historique, puis `01`, `02` et `04`.
6. **Modèle :** exécuter `05_train_model` une première fois pour enregistrer le champion.
7. **Jobs :** créer les trois Jobs décrits plus haut et le tableau de bord.

## Limites et perspectives

- **Chiffrement :** Kafka utilise SASL sans TLS ; le mot de passe circule en clair. Passage prévu à `SASL_SSL`.
- **Pipeline déclaratif :** les notebooks pourraient être convertis en Lakeflow Declarative Pipeline, avec des expectations de qualité natives et un graphe de lignage automatique.
- **Période de test courte :** 6 semaines de test ; le suivi en production sur plusieurs mois confirmera ou non la stabilité des performances.
- **Seuil d'alerte :** fixé à 0,5 pour rester comparable à l'évaluation ; un seuil choisi selon le coût relatif d'une fausse alerte et d'une volatilité manquée serait plus adapté à un usage réel.
- **Calibration :** les probabilités du modèle entraîné avec `class_weight="balanced"` ne sont pas calibrées ; une calibration rendrait le pourcentage affiché directement interprétable.

## Auteur

**Laachir Haddi** — étudiant en 5e année d'école d'ingénieurs, spécialité IA et Data Science, EMSI Rabat.