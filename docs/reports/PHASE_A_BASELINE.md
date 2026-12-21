# Rapport de départ — phase A

- Date : 21/12/2026. Commit de base : `c19e65f` (branche `main`), travail sur `docs/phase-a`.
- Poste : Manjaro, noyau 7.3.4, 8 cœurs, 12 Gio. Rust 1.100.1, cargo 1.100.1.
- Plan suivi : `FLUXRUST_MASTER_DEVELOPMENT_v2.2.md` (non versionné dans git).
- Audit : aucun audit ponytail lancé sur ce rapport (`NOT_RUN`). L'inventaire du journal a été produit par un agent Sonnet en lecture seule, puis les constats graves ont été revérifiés dans le code par le coordinateur.

## 1. Contrôles de base

| Commande | Résultat |
|---|---|
| `cargo fmt --all -- --check` | OK |
| `cargo check --workspace --all-targets` | OK, 0 warning |
| `cargo test --workspace` | OK : 36 tests (6 app, 6 core, 24 journal), 0 ignoré |
| `cargo clippy --workspace --all-targets -- -D warnings` | OK |
| `cargo doc --workspace --no-deps` | OK, 0 warning |
| MSRV 1.75 | NON EXÉCUTÉ. Impossible en l'état : `Cargo.lock` format 4 exige cargo ≥ 1.78 (voir `SDK_REQUIREMENTS.md` C-04) |
| Windows `cargo check` | NON EXÉCUTÉ localement ; job CI ajouté |
| Mesures `vcan0` / SocketCAN du README | NON REPRODUCTIBLES ICI : le banc `FluxRust_tests_limites/banc` n'est pas dans le dépôt ni sur ce poste. La création de `vcan0` demande root. |
| Mesures journal du README (≈ 5 100 trames/s, FULL vs NORMAL, rejeu 0,6 M/s…) | NON REPRODUITES : aucun benchmark dans le dépôt |

## 2. Ce qui existe, ce qui est démontré, ce qui est proposé

| Élément | Existe | Démontré par un test | Proposé par le plan |
|---|---|---|---|
| `CanFrame` CAN classique ≤ 8 octets, ID 11/29 bits | oui (`core`) | oui | CAN FD dès le départ : changement de contrat |
| Trait `CanDriver` | oui | aucune implémentation dans le dépôt | remplacé par la CAN Fabric + backend virtuel |
| Flux `canal` (`broadcast`, perte pour l'abonné lent) | oui | oui | une file bornée par abonné, politique de débordement explicite (§2.6) |
| `superviser` : relance avec attente 100 ms → 30 s | oui (`app/main.rs`) | oui (panique, erreur, plafond, remise à zéro) | états de cycle de vie, limite de relances, quarantaine, santé, arrêt borné |
| Arrêt propre (Ctrl+C) | non | — | requis |
| Journal SQLite : enregistrer, rejouer, handshake | oui (`journal`), non câblé dans `app` | 24 tests | sémantique de durabilité, trous marqués, rétention, migration |
| Manifeste, droits, registre de modules | non | — | requis |
| Backend CAN virtuel | non (seulement le `broadcast`) | — | requis |
| CI | ajoutée en phase A (`.github/workflows/ci.yml`), jamais exécutée | — | requis |

## 3. Inventaire des défaillances du journal

Références : `J` = `crates/journal/src/lib.rs`, `C` = `crates/core/src/lib.rs`, `A` = `crates/app/src/main.rs`.

| ID | Défaillance | Comportement actuel | Gravité | Test |
|---|---|---|---|---|
| E1 | Lecteur lent | La lecture s'arrête quand le lot atteint 256 trames pendant une écriture (J:349) ; le `broadcast` déborde ensuite | Haute | partiel |
| E2 | Pertes non marquées dans la base | Pas de ligne « trou » ; compteur global au processus, sans flux, perdu au redémarrage (J:17) | Haute | aucun |
| E3 | Signalement des pertes | Bilan ≤ 1/s, dernier bilan différé, flux non nommé (C:104-131) | Moyenne | oui |
| E4 | Relance de l'enregistreur | Re-souscription après l'attente de relance : trames perdues, ni comptées ni signalées | Haute | aucun |
| E5 | Ouverture lente au démarrage | Jusqu'à 5 s de `busy_timeout` ; erreur → relance | Moyenne | aucun |
| L2 | Écriture en échec | Lot perdu, log, pas de relance, pas de réouverture ; log à chaque lot en panne durable ; `Ok` final malgré les pertes (J:341-344) | Haute | oui |
| L3 | `SQLITE_BUSY` | Après 5 s : lot perdu, non distingué des autres erreurs | Moyenne | aucun |
| L5 | Panique de la tâche d'écriture | Module relancé, lot non compté | Basse | aucun |
| S2 | `-wal` pendant un rejeu long | Peut grossir (hypothèse non mesurée) | Basse | aucun |
| A1 | Ctrl+C | Aucun gestionnaire ni drain ; feature tokio `signal` absente | Haute | aucun |
| A3 | Échec de `finir` | Un arrêt normal devient une erreur → relance (cause plausible : lecteur ouvert) | Moyenne | aucun |
| A4 | `-wal` d'un jour passé | Jamais fusionné après un kill ; copier le `.db` seul perd ces trames | Moyenne | aucun |
| K1 | Kill / coupure | Lots commités conservés (WAL + FULL) ; lot en mémoire, écriture en cours et tampon perdus | Moyenne | aucun |
| R1 | Rotation à minuit | Correcte ; un échec perd la fin du lot | Moyenne | oui |
| R2 | Recul d'horloge | Fermeture/réouverture répétée des fichiers ; horloge système non monotone | Basse | aucun |
| R3 | Horodatage | Heure de dépilement, pas de réception : écarts comprimés sous charge (J:350) | Moyenne | aucun |
| R4 | Rétention | Aucune | Moyenne | aucun |
| R5 | Disque plein / quota | Aucune détection ; même chemin que L2 | Haute | aucun |
| P3 | Fichier corrompu au rejeu | Le rejeu entier s'arrête, fichiers suivants jamais envoyés | Moyenne | partiel |
| P4 | Jour manquant | Ignoré sans signalement | Basse | oui (aucun fichier) |
| P2 | Fidélité temporelle du rejeu | Pause plafonnée à 10 s, dérive cumulée des `sleep` | Basse | oui |
| P6 | Rejeu sur le flux enregistré | Doublons possibles, rien ne l'empêche | Basse | aucun |
| M1 | Schéma | Pas de version ni de migration ; table différente acceptée sans contrôle | Moyenne | aucun |
| I1 | Isolation des fichiers | Chemin libre dans `enregistrer`/`rejouer` : deux modules peuvent écrire le même fichier | Basse | partiel |
| H1 | handshake concurrents | Deux appels au même prédicat peuvent prendre la même réponse | Moyenne | partiel |
| H2 | handshake et débordement | La réponse peut être sautée → `Delai` | Moyenne | aucun |

Correct aujourd'hui : lot atomique (tout ou rien), un fichier par jour UTC, rejeu ordonné, lecture trame par trame, fichier neuf en 0600, fin propre quand le flux est fermé (mais rien dans `app` ne ferme le flux).

Toutes les affirmations du README et de `readmeIA.md` sur le journal vérifiables par lecture sont confirmées. Deux réserves : l'heure enregistrée est déformée sous charge (R3), et la fusion du `-wal` ne vaut que pour le fichier du jour (A4).

Non vérifié (aucun test de reproduction écrit) : kill -9, coupure, disque plein, contention entre processus, `journal_mode=DELETE` avec un lecteur ouvert, croissance du `-wal`.

## 4. Limites et dette relevées hors journal

- `superviser` relance sans limite : pas de quarantaine, pas d'historique, pas d'état de santé.
- Aucun arrêt coordonné : `main` attend la fin de tous les modules.
- `signaler_pertes` est global au processus (statiques) : pas de compteur par flux ni par abonné.
- `CanDriver::open(&str)` : identifiant de bus en texte libre, pas d'identité logique.
- Aucun backend CAN dans le dépôt ; le seul pilote (SocketCAN) est dans le banc externe.
