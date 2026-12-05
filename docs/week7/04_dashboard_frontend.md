# Dashboard : interface fournie et connexion réelle

Mise à jour du 5 décembre 2026, branche `integration/week7-final`.

## Changement

Le contenu HTML/CSS/JavaScript de `PAGE` dans `integration/dashboard.py` reprend
exactement le fichier fourni par l'utilisateur. Le thème maritime, les animations
SVG, les cartes, les graphiques et le tableau restent identiques à cette source.
La réponse HTML du serveur a été comparée intégralement au contenu fourni.

Le backend Python, les requêtes SQL, les routes `/api/metrics` et `/health`, les
schémas et les autres composants du pipeline restent inchangés. Seul le service
Docker `dashboard` a été redémarré. Aucun dataset ni secret n'est ajouté.

## Connexion aux données

```mermaid
flowchart LR
    K[Kafka] --> S[Spark Structured Streaming]
    S --> H[HDFS / Parquet]
    S --> M[Pipeline Spark ML]
    M --> P[PostgreSQL : prediction_events]
    P --> A[API Python /api/metrics]
    A --> D[Interface fournie]
```

Le navigateur interroge l'API toutes les 15 secondes et avec le bouton Actualiser.
Les cartes, la jauge, le diagramme circulaire, les barres, les badges de modèles
et le tableau utilisent cette réponse. La recherche et le tri opèrent sur les
pays renvoyés par l'API. Aucune valeur fictive ne remplace les prédictions réelles.

Les requêtes indépendantes sur `prediction_events` donnent les mêmes résultats
que l'API : **1 120 prédictions, 446 à risque, 22 pays et une version de modèle**
(`week7-full-20261204`). Le taux affiché est **39,8 %**. Les dix commandes de la
démonstration précédente expliquent l'écart avec les 1 110 commandes du rapport
initial, dont les preuves historiques sont conservées.

## Vérifications réalisées

Huit contrôles dans Microsoft Edge réel ont passé : contrat API et compteurs,
cartes et graphiques, recherche et résultat vide, tri numérique dans les deux
sens, actualisation manuelle et automatique, erreur réseau et rétablissement,
affichage mobile à 390 pixels et absence d'exception JavaScript. Le test réseau
simule l'erreur uniquement dans la page de test ; il n'arrête aucun service.

La comparaison directe PostgreSQL/API, l'identité du HTML fourni et servi, les
huit services Docker sains et l'application Spark active ont également passé.

- [Résultats navigateur](evidence/frontend_20261205/browser_validation.json)
- [Vérification PostgreSQL et services](evidence/frontend_20261205/connection_validation.json)
- [Capture bureau](evidence/frontend_20261205/dashboard_desktop.png)
- [Capture mobile](evidence/frontend_20261205/dashboard_mobile.png)

Commandes utilisées, depuis le clone de semaine 7 :

```powershell
git branch --show-current
docker --context desktop-linux compose --env-file .env.week7 -f infra/week7/compose.yml restart dashboard
node tmp/week7/frontend-20261205T111645Z/check_frontend.mjs
git diff --check
```

Le script de contrôle navigateur est un outil temporaire local utilisant Edge
et son protocole DevTools ; aucune dépendance applicative supplémentaire n'a été
installée. Les résultats et captures sont archivés ci-dessus.

## Lecture des indicateurs

Le parcours animé illustre l'architecture. Il ne mesure pas la santé de chaque
service ; LIVE indique que l'API a répondu. Les niveaux Faible/Moyen/Élevé
reprennent les seuils visuels fournis (30 % et 60 %). Les barres classent les
15 taux les plus élevés parmi les 30 pays au plus renvoyés par l'API. Ces taux
sont des proportions de prédictions à risque, pas des retards observés.

Le frontend est conservé tel que fourni, y compris ses animations et son
comportement en erreur. Les graphiques déjà chargés restent visibles lorsque
la bannière Hors ligne apparaît ; ils représentent alors la dernière réponse.

Accès : http://127.0.0.1:18501. Après une modification de `PAGE`, redémarrer
uniquement `dashboard`, puis recharger la page avec Ctrl + F5.
