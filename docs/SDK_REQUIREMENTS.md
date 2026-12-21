# Exigences SDK et décisions du propriétaire

Source : `FLUXRUST_MASTER_DEVELOPMENT_v2.2.md` §16. Statuts : `DECIDED`, `PROVISIONAL`, `OPEN`.
Aucune cible chiffrée n'est fixée tant que les questions `OPEN` ne sont pas tranchées par le propriétaire.

## Décisions enregistrées (v2.2)

| ID | Décision | Statut |
|---|---|---|
| OWN-01 | Runtime/SDK générique, sans logique métier automobile. | DECIDED |
| OWN-02 | Le diagnostic automobile sert de charge de référence ; le cœur reste neutre. | DECIDED |
| OWN-03 | ISO-TP, UDS, OBD-II, KWP2000, DoIP, CANopen, J1939 : extensions composables, pas toutes à livrer. | DECIDED |
| OWN-04 | Ajouter un protocole = crate + manifeste + dépendances + tests, sans toucher runtime/core/CAN. | DECIDED |
| OWN-05 | Aucune interface physique ni adaptateur fournisseur. CAN et transports virtuels seulement. | DECIDED |
| OWN-06 | Linux d'abord ; Windows préparé (compilation), sans parité promise. | DECIDED |
| OWN-07 | Montée en charge jusqu'à la capacité de l'hôte, ressources toujours bornées. | DECIDED |
| OWN-08 | Cibles chiffrées (hôte, débits, latences, durabilité) non choisies. | OPEN |

## Réponses du propriétaire (phase B, 21/12/2026)

| ID | Question | Décision | Statut |
|---|---|---|---|
| Q-05 | Machine de référence | Ce poste : Manjaro, noyau 7.3.4, 8 cœurs, 12 Gio. Les chiffres ne valent que pour lui. | DECIDED |
| Q-06 | Profils de trafic | Les agents mesurent sur la machine de référence et proposent léger / nominal / lourd / stress ; le propriétaire valide. | DECIDED (méthode) ; valeurs OPEN |
| Q-07 | Latences prioritaires | Même méthode que Q-06 : mesurer, proposer p50/p95/p99, faire valider. | DECIDED (méthode) ; valeurs OPEN |
| Q-08 | Classes de perte | Deux niveaux. **Strict** : aucune perte silencieuse, on freine ou on échoue explicitement. **Télémétrie** : perte permise si comptée et marquée comme trou. | DECIDED |
| Q-09 | Place du journal | Module optionnel (pas un service du cœur), avec les deux niveaux de Q-08. Débits, rétention et disque : mesurés puis proposés. | DECIDED ; valeurs OPEN |
| Q-10 | Isolation par processus | ADR seulement. Modules dans un seul processus, avec droits et quotas ; processus séparés conçus, pas codés. | DECIDED |
| Q-11 | Budgets de ressources | Mesurés + refus : files, sessions et travail en cours bornés par module, refus explicite au-delà, compteurs visibles. Pas de limite dure mémoire/CPU. | DECIDED |
| Q-12 | Distribution des modules | Intégrés au workspace, déclarés par manifeste. Pas de signature ni de chargement externe. | DECIDED |
| Q-13 | Livrables SDK | Tous : traits + manifeste vérifié, crate modèle de pack, harnais de test virtuel + conformité, guide court. | DECIDED |
| Q-14 | Protocoles | Preuve seule : un protocole d'exemple minimal + carte des 7 familles en ADR. Aucun protocole réel codé. | DECIDED |

## Contradictions relevées en phase A

| ID | Contradiction | Décision | Statut |
|---|---|---|---|
| C-01 | SocketCAN / `vcan` | Virtuel pur : bus virtuel en mémoire seulement dans le dépôt, sans root ni noyau. SocketCAN reste dans le banc externe. Pas de job CI `vcan`. | DECIDED |
| C-02 | Langue | Français pour docs, ADR, commentaires, messages. Le plan reste en anglais. | DECIDED |
| C-03 | Ports DoIP | Sans objet : aucun protocole réel (Q-14), donc aucun port. Tout port futur demande l'accord du propriétaire. | DECIDED |
| C-04 | MSRV | 1.78 retenue d'abord, puis invalidée par l'essai (tokio 1.54.2 exige 1.85). Décision finale : `rust-version` = 1.85, vérifiée (check + 36 tests). | DECIDED, appliqué |
| C-05 | Nom du plan | Le plan reste `FLUXRUST_MASTER_DEVELOPMENT_v2.2.md`, non versionné, local seulement. | DECIDED |
