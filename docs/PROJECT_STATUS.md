# État du projet

Mis à jour : 21/12/2026. Branche : `docs/phase-a` (base `c19e65f`).

## Phase A — reconnaissance (terminée)

| Livrable phase A | Statut |
|---|---|
| Inspection du dépôt, historique, crates, tests | fait |
| Portée confirmée par le propriétaire (OWN-01 à 07) | enregistrée dans `SDK_REQUIREMENTS.md` |
| Contrôles de base fmt/check/test/clippy/doc | fait, tous verts (voir rapport) |
| Reproduction des mesures du README | non faisable ici (banc absent, pas de benchmark) |
| Inventaire des défaillances du journal | fait (`reports/PHASE_A_BASELINE.md` §3) |
| Questions au propriétaire (§16) | posées ; réponses reçues le 21/12/2026 (`SDK_REQUIREMENTS.md`) |
| Pipeline CI minimal | écrit (`.github/workflows/ci.yml`), jamais exécuté : le dépôt reste en local |
| Découverte de ponytail + repli manuel | fait (`AI_AGENT_PROTOCOL.md`) |
| Rapport de départ et backlog | fait |

## Backlog priorisé

| ID | Tâche | Phase | Niveau d'audit | Dépend de |
|---|---|---|---|---|
| B-01 | Dépôt local seulement (décision du propriétaire) : la CI GitHub ne tourne pas, les contrôles cargo sont lancés en local | A | 0 | — |
| B-02 | MSRV 1.85 appliquée et vérifiée (C-04) — fait | A | 0 | — |
| B-03 | `AGENTS.md`, conventions de branches, registre des tâches et des audits — rédigé, relu (`MANUAL_FALLBACK`), corrigé | B | 0 | — |
| B-04 | Spécifier la durabilité du journal (`JOURNAL_STORAGE_SPEC.md`) — rédigé, relu (`MANUAL_FALLBACK`), corrigé | B | 2 | Q-08, Q-09 |
| B-05 | Tests de reproduction : E1, E4, L2/R5 (disque plein simulé), A1, A4, K1 (liste : `JOURNAL_STORAGE_SPEC.md` §14) | B/D | 2 | B-04 |
| B-06 | Arrêt propre : Ctrl+C, drain borné, checkpoint | D | 2 | B-04 |
| B-07 | Modèle de domaines de panne et de droits (ADR-0001) — rédigé, relu (`MANUAL_FALLBACK`), corrigé ; accepté par le propriétaire le 21/12/2026 — fait | B | 3 | Q-10, Q-11 |
| B-14 | — fait, relu (`MANUAL_FALLBACK`). Retirer du README et de `readmeIA.md` les promesses SocketCAN contraires à C-01 ; corriger « heure de réception » (J:278, readmeIA §5). Passages : `README.md`:3, :5 (« parle à des adaptateurs CAN via des pilotes », « isolée » sans domaine), :36, :219, :341, :362-369, :381 ; `readmeIA.md`:6, :66, :86 (numéros du README au 21/12/2026). | B | 0 | — |
| B-08 | Contrat de module : manifeste, cycle de vie, `ModuleContext` | C | 2 | B-07 |
| B-09 | `CanFrame` compatible CAN FD (changement de contrat, ADR) | C | 2 | — |
| B-10 | CAN Fabric + backend virtuel déterministe | C/D | 2 | B-08, B-09, C-01 |
| B-11 | Carte des couches des 7 protocoles (ADR) | C | 2 | Q-14 |
| B-12 | Premier pack de protocole de référence (preuve d'extension) | D | 2 | B-08, B-10, B-11 |
| B-13 | Superviseur : limite de relances, quarantaine, santé | D | 2 | B-08 |

## Phase B — gouvernance et contrats (commencée le 21/12/2026)

Décisions du propriétaire reçues : Q-05 à Q-14 et C-01 à C-05 (`SDK_REQUIREMENTS.md`). Effets sur le backlog :
- B-10 : backend CAN virtuel en mémoire seulement (C-01).
- B-11/B-12 : un protocole d'exemple + ADR des 7 familles, aucun protocole réel (Q-14).
- B-07 : processus séparés en ADR seulement (Q-10) ; budgets mesurés + refus (Q-11).
- B-04 : journal optionnel, niveaux strict et télémétrie (Q-08, Q-09).
- B-02 : `rust-version` passé à 1.85, vérifié avec cargo 1.85 (C-04) — fait.

## Bloquants

Aucun pour la phase B. Valeurs chiffrées (Q-06, Q-07, Q-09) : à proposer après mesures.

Accords reçus le 21/12/2026 : ADR-0001 accepté ; format du journal (tables `sessions` et `trous`) accepté ; B-14 autorisé (réécriture des passages SocketCAN et de l'horodatage) ; commit local autorisé une fois l'identité git réglée par le propriétaire.

En attente du propriétaire : identité git (`user.name`, `user.email`) dans le dépôt.

## Estimation

Phase B (documents et ADR, sans code de production) : quelques sessions. Phases C/D : pas d'estimation fiable avant les ADR de B-07 et B-08.
