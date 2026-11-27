# DLQ et reprise durable

Activation explicite sur le producteur existant : `--dlq-topic
supply_chain_week6_dlq --dlq-journal tmp/member2/dlq.jsonl`. Le comportement
historique sans DLQ reste disponible. Les topics partagés ne changent pas.

Chaque rejet est enregistré et synchronisé sur disque **avant** sa
publication Kafka : rejection_id UUID, event_id lorsqu'il est valide,
timestamp UTC, motif sans valeur sensible, type, topic source, run_id,
version 1.0 et numéro de ligne. Le payload complet n'est conservé que si
le contrat le valide (par exemple un doublon); les objets invalides ou
JSON malformés sont omis explicitement pour éviter de conserver des secrets.
Le fichier CSV d'entrée reste nécessaire pour reconstruire les rejets
de préparation dont le payload n'a pas été normalisé.

```mermaid
flowchart LR
  Input[CSV ou JSONL] --> Validation
  Validation -->|valide| Normal[Topic normal]
  Validation -->|invalide| Journal[JSONL local + fsync]
  Journal --> Kafka[Topic DLQ isolé]
  Kafka -->|ACK| Sidecar[Journal des IDs acquittés]
  Journal -->|absence ACK| Replay[Reprise explicite]
  Replay --> Kafka
```

Reprise après panne :

```powershell
python -m ingestion.dlq --journal tmp/member2/dlq.jsonl --bootstrap-servers 127.0.0.1:29092 --topic supply_chain_week6_dlq
```

Le journal d'ACK est séparé par destination broker/topic. Une seconde
reprise ignore les rejets déjà acquittés. Les fichiers sont append-only,
jamais supprimés automatiquement. La commande doit fonctionner avec un
seul écrivain par journal; le lancement simultané de deux reprises n'est
pas supporté. Une ligne finale partiellement écrite exige une réparation
manuelle contrôlée; le script échoue au lieu de l'ignorer silencieusement.

Garantie : au moins une fois. Une panne entre ACK Kafka et écriture de
l'ACK local peut provoquer un doublon DLQ; le consommateur doit utiliser
rejection_id. Aucune transaction atomique disque/Kafka, aucun exactly-once
de bout en bout, aucune protection contre la perte du disque local.
Un disque plein provoque une erreur visible du producteur : il ne doit
pas perdre silencieusement les rejets. Le statut `dlq_durable_fallback`
indique les rejets encore non confirmés, même si les événements valides
ont été livrés. `--dry-run` ne contacte pas Kafka mais conserve les rejets
localement lorsque la DLQ est demandée.

Tests : JSON malformé, champ obligatoire/ID absent, type incorrect,
label hors domaine, date impossible, champ hors contrat, événement valide
après rejets, panne réelle sur endpoint indisponible et reprise après
retour vers le broker. Résultats dans `results/integration_tests.txt`.
