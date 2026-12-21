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
| B-08 | Contrat de module (`MODULE_CONTRACTS.md`, ADR-0003) — rédigé, relu (`MANUAL_FALLBACK`), corrigé ; accepté le 21/12/2026 (Q-22) | C | 3 | B-07 |
| B-09 | `CanFrame` CAN FD et enveloppe (ADR-0002) — rédigé, relu, corrigé ; accepté le 21/12/2026 (Q-24) | C | 2 | — |
| B-10 | Bus CAN logiciel + bus virtuel déterministe (`CAN_FABRIC_SPEC.md`) — spécifié, relu, corrigé ; accepté le 21/12/2026 (Q-24) ; code en phase D | C/D | 2 | B-08, B-09, C-01 |
| B-11 | Carte des 7 protocoles et pack d'exemple Pico (ADR-0004) — rédigé, relu, corrigé ; accepté le 21/12/2026 (Q-24) | C | 2 | Q-14 |
| B-12 | Premier pack de protocole de référence (preuve d'extension) | D | 2 | B-08, B-10, B-11 |
| B-13 | Superviseur : limite de relances, quarantaine, santé | D | 2 | B-08 |
| B-15 | Démonstrateur SDK et méthode de mesure (`DEMONSTRATOR_AND_BENCHMARKS.md`) — rédigé, relu, corrigé ; accepté le 21/12/2026 (Q-24) ; campagnes en phase D | C | 0 | — |

## Phase B — gouvernance et contrats (commencée le 21/12/2026)

Décisions du propriétaire reçues : Q-05 à Q-14 et C-01 à C-05 (`SDK_REQUIREMENTS.md`). Effets sur le backlog :
- B-10 : backend CAN virtuel en mémoire seulement (C-01).
- B-11/B-12 : un protocole d'exemple + ADR des 7 familles, aucun protocole réel (Q-14).
- B-07 : processus séparés en ADR seulement (Q-10) ; budgets mesurés + refus (Q-11).
- B-04 : journal optionnel, niveaux strict et télémétrie (Q-08, Q-09).
- B-02 : `rust-version` passé à 1.85, vérifié avec cargo 1.85 (C-04) — fait.

## Phase C — architecture et contrats (terminée le 21/12/2026)

Décisions Q-15 à Q-24 (`SDK_REQUIREMENTS.md`). Documents : ADR-0002, ADR-0003, ADR-0004, `MODULE_CONTRACTS.md`, `CAN_FABRIC_SPEC.md`, `DEMONSTRATOR_AND_BENCHMARKS.md` ; `JOURNAL_STORAGE_SPEC.md` v0.2. Relecture Fable : `reports/audits/2026-12-21-phase-c.md`.

## Backlog de la phase D (ordre fixé par la direction technique)

1. `CanFrame` FD et enveloppe `TrameBus` (ADR-0002) — fait (D-01, relu, fusionné le 21/12/2026).
2. Crate `fluxrust-runtime` : registre et manifeste (ADR-0003, `MODULE_CONTRACTS.md`) — fait (D-02, relu niveau 3, fusionné le 21/12/2026).
3. Bus CAN logiciel et bus virtuel (`CAN_FABRIC_SPEC.md`) — en cours : D-04a (bus virtuel), D-04b1 (bus logiciel, réception) et D-04b2 (émission, `Degrade`, transitions comptées) faits et fusionnés le 21/12/2026. D-05c (relance d'une tâche de bus après panique, quarantaine, FAB-04) fait et fusionné le 21/12/2026. D-05b1 (droits et budgets du CAN, niveau 3, accord du propriétaire) fait et fusionné le 21/12/2026. D-05d (budgets du bus : jeton `travaux`, purge amortie, plafonds de durées, réveils piégés gardés, relais de la file de commandes ; niveau 3, accord du propriétaire Q-48) fait et fusionné le 22/12/2026. D-05b2 (liens `lien` et `lien_fourni`, stockage, configuration ; une table par lien fourni ; niveau 3, fusion autonome Q-50, commit `0729594`) fait et fusionné le 22/12/2026 : 423 tests (0 app, 19 core, 316 runtime, 88 journal). D-05b3 (délai de démarrage au manifeste, cascade `Degrade` vers les dépendants, A7b ; ADR-0006 appliqué ; niveau 2, relu par Fable, commit `30a54bb`) fait et fusionné le 21/12/2026 : 490 tests (0 app, 19 core, 364 runtime, 107 journal). Points ouverts « échéance de `pret()` » et « cascade » de `MODULE_CONTRACTS.md` §13 fermés.
4. Superviseur : états, limite de relances, quarantaine (B-13) — en cours : D-03a (supervision d'un module) et D-03b (orchestration, arrêt ordonné, Ctrl+C, Q-25/Q-26) faits et fusionnés le 21/12/2026 ; D-05a (lancement non séquentiel, D03B-01 et D03B-03) fait et fusionné le 21/12/2026.
5. Journal porté sur le bus logiciel, format v1, cause `non_representable` (B-05, B-06) — en cours : D-07a1 (format v1, stockage), D-07a2 (enregistrer : niveaux, trous, bilan) et D-07c (rejeu avec bilan) faits et fusionnés le 21/12/2026 ; D-07b1 (enregistreur sur le bus logiciel, horodatage de l'enveloppe) fait et fusionné le 21/12/2026 ; D-07b2 (`FinAbonnement::Panne`, ADR-0007 ; arrêt de l'enregistreur sur signal sous délai, JRN-23 à JRN-25 ; rejeu sur `EmetteurCan` ; `AbonnementCan::fin_constatee`, Q-51 ; niveau 2, fusion autonome Q-50, commit `48691d8`) fait et fusionné le 22/12/2026 : 450 tests (0 app, 19 core, 324 runtime, 107 journal). D-07b3 (enregistreur et rejeu comme modules supervisés, branchés dans `app` sur deux bus virtuels ; `AbonnementModule::fin_constatee`, Q-52 ; niveau 2, relu par Fable, commit `4e6b72c`, fusion `bb83a8b`) fait et fusionné le 21/12/2026 : 516 tests (0 app, 19 core, 365 runtime, 132 journal). Suivis ouverts : essais du délai d'arrêt sans borne en temps réel (D07B2-03) ; abonnement gardé pendant le drain d'arrêt (D07B2-06). L'emplacement réel des bases de `app` et le scénario complet sont faits (D-08d).
6. Liens de messages et harnais de conformité — fait : D-06a (liens bornés en mémoire et virtuels, `PointAcces` dans `core`) fait et fusionné le 21/12/2026 ; droits des liens faits en D-05b2 ; D-06b (harnais `fluxrust_runtime::harnais` : banc d'essai sur le vrai `Orchestre`, rapport de fin, `ecarts_de_conformite`, essais MOD-39 à MOD-44, table des scénarios liée à la compilation ; niveau 2, commits `58674bc` et `3f63d73`, fusion `9823489`) fait et fusionné le 22/12/2026 : 24 tests ajoutés au runtime (389).
7. `packs/modele`, `pico-liaison`, `pico-requete` (B-12) — fait : D-08a (`packs/modele`, crate modèle de pack, première application de la liste d'audit des packs, aucun fichier de `crates/` modifié) fait et fusionné (`3446587`) ; D-08b (`packs/pico-liaison` : découpage et réassemblage en trames `0x600` et `0x601`, lien `pico`, liste d'audit des packs tenue, aucun fichier de `crates/` modifié) fait, relu niveau 2 et fusionné (`731c2fe`), 587 tests ; D-08c (`packs/pico-requete` : requêtes `Echo` et `Compter` sur un lien, répondeur et `Session`, liste d'audit des packs tenue) fait, relu niveau 2 et fusionné (`a2b9e2a`), 619 tests dont 32 dans le pack. **OWN-04 prouvé, relativement à la fusion de D-08a** : `git diff --stat 3446587 a2b9e2a -- crates/` est vide ; hors `packs/`, seuls `Cargo.toml` (une entrée de `members` par pack) et `Cargo.lock` (un bloc par pack) ont changé ; `pico-requete` et `pico-liaison` ne se connaissent pas par le code. La preuve ne dit rien d'un appareil réel ; les services utilisés (`ctx.lien`, `ctx.lien_fourni`) datent de D-05b2, avant les packs. D-08d (démonstrateur dans `crates/app` : deux phases sur une `Fabric`, `pico-liaison` A et B, répondeur, demandeur écrit dans `app`, enregistreur, puis rejeu sur un autre bus ; compteurs affichés, quatre constats vérifiés par le binaire ; `module_exemple` retiré, Q-43 ; bases sous `donnees/demonstration/`, D07B3-06 fermé ; niveau 1, relu par Fable, commit `01f5fa7`, corrections `f0db27b`) fait et fusionné (`05da04f`) : 624 tests dont 5 dans `app`. Étape 7 du backlog faite.
8. Campagnes de mesure (B-15).
9. Guide court du développeur.
10. Migration v2 du journal pour le CAN FD : par ADR, pas avant l'étape 1.

## Bloquants

Aucun. Valeurs chiffrées (Q-06, Q-07, Q-09) : à proposer après les campagnes de mesure (B-15).

## Estimation

Phase D : pas d'estimation fiable avant la fin de l'étape 3 du backlog (bus CAN logiciel et bus virtuel).
