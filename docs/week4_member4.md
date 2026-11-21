
# Rapport Semaine 4 — Membre 4(Oukaddi Douae): PostgreSQL et KPI

## 1. Objectif de la mission

L'objectif de ma mission est d'assurer la persistance des prédictions générées par le modèle Machine Learning dans PostgreSQL, de préparer les indicateurs de suivi et de faciliter la consultation des résultats.

## 2. Conception de la base de données

J'ai préparé un schéma SQL dans `db/schema.sql` pour créer la table `prediction_events`.

Cette table permet de conserver l'identifiant de la commande, l'événement associé, la prédiction, le score de risque, la version du modèle et la date de scoring.

Une clé primaire composée de `order_id` et `model_version` est prévue afin d'assurer l'unicité des prédictions.

## 3. Développement des indicateurs KPI

Le fichier `db/kpis.sql` regroupe les requêtes permettant de calculer :

- Le volume total des prédictions.
- Le nombre de commandes classées à risque.
- Le taux de risque prédit.
- L'évolution quotidienne des prédictions.
- La répartition par version du modèle et par topic Kafka.

## 4. Tests et validation

Les tests prévus portent sur :

- La création de la table PostgreSQL.
- La vérification de la structure de la table.
- L'exécution des requêtes KPI.
- Le comportement en cas de réinsertion d'une même commande et d'une même version du modèle.
- La vérification de l'absence de doublons après rejeu.

Résultats observés : [à compléter après exécution].

## 5. Dashboard et visualisation

Les résultats des requêtes SQL sont destinés à faciliter le suivi des prédictions. Des captures des résultats seront intégrées au rapport collectif. Un dashboard minimal pourra être ajouté si le temps et les données disponibles le permettent.

## 6. Difficultés et limites

L'intégration finale dépend de la compatibilité entre les colonnes produites par le job de scoring et le schéma PostgreSQL.

Le flux complet Kafka → Spark ML → PostgreSQL doit être validé avec les autres membres. Les tests SQL locaux ne constituent pas, à eux seuls, une preuve de fonctionnement de bout en bout.

## 7. Fichiers concernés

- `db/schema.sql`
- `db/kpis.sql`
- `db/test_member4.sql`
- `docs/week4_member4.md`
- `dashboard/` (si une interface est développée)
