# Contrat de données v1 — bloqué, non validé

Audit du 21 novembre 2026, Membre 2, branche `feature/member2-week5`.

Ce document ne définit pas encore un contrat exploitable. Le dépôt au commit
`a2e432f6cc43b6c4fbf8eded0b8bb55eeadd911f` ne contient ni données DataCo,
ni scripts d'ingestion, ni schéma Spark, ni contrat antérieur.

## Éléments à récupérer avant implémentation

| Élément du contrat | Preuve nécessaire | Statut |
| --- | --- | --- |
| Champs obligatoires, types et nullabilité | En-tête DataCo et préparation existante | Indéterminé |
| Timestamps, format et fuseau | Exemples réels et parsing Spark | Indéterminé |
| Identifiants et granularité d'un événement | Clés source et mapping existant | Indéterminé |
| Contraintes métier | Données et règles des semaines précédentes | Indéterminé |
| Schéma JSON Kafka et topic de production | Producteur et consommateur Spark du Membre 3 | Indéterminé |

## Stratégie à valider après récupération

Conserver l'identifiant existant s'il identifie bien un événement à la granularité
source. Sinon, définir une dérivation déterministe à partir des clés source
confirmées, avec sérialisation canonique documentée. Ne pas utiliser la position
de ligne, l'heure d'exécution ou un UUID aléatoire pour un identifiant stable.
Ne pas ajouter de champ au payload avant vérification du consommateur Spark.

Distinguer les répétitions exactes d'un même identifiant des conflits où un même
identifiant porte des contenus différents. Documenter la portée de déduplication
(fichier, exécution ou historique persistant) et ne pas promettre une garantie
exactly-once avec un simple contrôle en mémoire.

Ces principes sont des propositions, pas le contrat actuel du projet.
Les champs métier ne sont volontairement pas inventés.
