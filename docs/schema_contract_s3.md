# Contrat de Schéma et Features - Semaine 3

## 1. La Cible (Label)
*   **Nom :** `late_delivery_risk`
*   **Définition :** 1 si la commande risque d'être en retard, 0 sinon.

## 2. Exclusions (Prévention de la fuite de données)
Les colonnes suivantes sont strictement **exclues** des features (car elles ne sont connues qu'après la livraison) :
*   `delay_hours`, `delay_days` (Le retard réel)
*   `delivery_status` (Le statut final)
*   `actual_shipping_days` (Le temps réel de livraison)
*   `order_id` (Identifiant, exclu du vecteur mais conservé pour le split)

## 3. Features Retenues (Disponibles au moment de la commande)
*   **Catégorielles (Texte) :** `shipping_mode`, `destination_country`, `destination_region`, `market`.
*   **Numériques :** `scheduled_shipping_days`, `order_item_quantity`.

## 4. Pipeline Spark ML
*   **Catégorielles :** `StringIndexer` (handleInvalid="keep") + `OneHotEncoder`.
*   **Numériques :** `Imputer` (remplacement des valeurs nulles par la moyenne).
*   **Assemblage :** `VectorAssembler` (handleInvalid="keep").
*   **Split :** 80% Train / 20% Test (Graine aléatoire `seed=42`).
*   **Anti-fuite de split :** Le split est effectué sur les `order_id` uniques pour garantir qu'aucune commande ne se retrouve à la fois dans le Train et le Test.