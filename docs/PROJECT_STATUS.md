# État du projet

Mis à jour : 22/12/2026, après les fusions dans `main` de D-14a (`947c517`), D-15 (`aead914`) et D-14b (`426eb9d`), et la campagne M7 du même jour. Branche : `main`, HEAD `426eb9d`. La phase D (branche `docs/phase-a`, base `c19e65f`) a été fusionnée dans `main` à `2e904f1` par décision du propriétaire ; **rien n'est poussé**. Fusions précédentes du même jour : D-13 (journal v2, ADR-0008 ; `1e2f7cc`), D-11a (`016b34c`), D-12a (`50c5c5e`), D-11b (`a29c9f2`), D-12c (`22c7644`) et D-12b (`9320fe7`) ; campagne de mesure à `5ffdd30`.
Version minimale de Rust : 1.89 depuis D-16 (22/12/2026), demandée par le propriétaire (`rusqlite` 0.41, `libsqlite3-sys` 0.39, SQLite 3.54.1, correctif de RUSTSEC-2026-0459) ; les lignes B-02 ci-dessous (1.85) restent l'historique.


En bref : phases A à C terminées. Phase D : étapes 1 à 7 et 9 du backlog ci-dessous livrées ; étape 8 en cours (D-09a fait, D-09b répondu par le propriétaire le 22/12/2026, corrections D-11a et D-11b fusionnées, valeurs appliquées par D-12a à D-12c, QP-16 et QP-17 répondues le 22/12/2026) ; étape 10 faite (D-13, fusion `1e2f7cc`). Le backlog de la phase D n'a plus d'étape à commencer ; ce qui reste est sous « Suite ». Depuis : D-14a (noms finissant par une date refusés), D-14b (`verifier` linéaire) et D-15 (mesures M7 et M8) fusionnés ; M7 mesuré sur machine chargée ; QP-18 répondue le 22/12/2026 (option C précisée : repères gardés, écart documenté) ; plus aucune question n'attend le propriétaire. À `426eb9d` : 681 tests réussis, 0 échec, 13 ignorés (`cargo test --workspace --locked --offline`, relancé à l'intégration) ; `cargo run -p fluxrust` : non relancé à cette intégration (à `1e2f7cc` : « démonstration complète », code 0). Contrôles et compte de tests attendus : `../AGENTS.md` §5.

## Phase A — reconnaissance (terminée)

| Livrable phase A | Statut |
|---|---|
| Inspection du dépôt, historique, crates, tests | fait |
| Portée confirmée par le propriétaire (OWN-01 à 07) | enregistrée dans `SDK_REQUIREMENTS.md` |
| Contrôles de base fmt/check/test/clippy/doc | fait, tous verts (voir rapport) |
| Reproduction des mesures du README | non faisable en phase A (banc absent, pas de benchmark). Depuis : ces mesures sont recopiées, non refaites, dans `reports/mesures/2026-12-19-mesures-anterieures.md` (D-10) ; les mesures du SDK actuel sont dans `reports/mesures/` (D-09a) |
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
| B-06 | Arrêt propre : Ctrl+C, drain borné, checkpoint — fait : Ctrl+C et arrêt ordonné (D-03b, Q-25/Q-26) ; arrêt de l'enregistreur sur signal sous délai, sortie du WAL (D-07b2, D-07b3, JRN-23 à JRN-25). Suivis ouverts : D07B2-03, D07B2-06 | D | 2 | B-04 |
| B-07 | Modèle de domaines de panne et de droits (ADR-0001) — rédigé, relu (`MANUAL_FALLBACK`), corrigé ; accepté par le propriétaire le 21/12/2026 — fait | B | 3 | Q-10, Q-11 |
| B-14 | — fait, relu (`MANUAL_FALLBACK`) ; `README.md` et `readmeIA.md` ont été récrits depuis (D-10), les numéros de ligne ci-après ne valent plus. Retirer du README et de `readmeIA.md` les promesses SocketCAN contraires à C-01 ; corriger « heure de réception » (J:278, readmeIA §5). Passages : `README.md`:3, :5 (« parle à des adaptateurs CAN via des pilotes », « isolée » sans domaine), :36, :219, :341, :362-369, :381 ; `readmeIA.md`:6, :66, :86 (numéros du README au 21/12/2026). | B | 0 | — |
| B-08 | Contrat de module (`MODULE_CONTRACTS.md`, ADR-0003) — rédigé, relu (`MANUAL_FALLBACK`), corrigé ; accepté le 21/12/2026 (Q-22) | C | 3 | B-07 |
| B-09 | `CanFrame` CAN FD et enveloppe (ADR-0002) — rédigé, relu, corrigé ; accepté le 21/12/2026 (Q-24) | C | 2 | — |
| B-10 | Bus CAN logiciel + bus virtuel déterministe (`CAN_FABRIC_SPEC.md`) — spécifié, relu, corrigé ; accepté le 21/12/2026 (Q-24) ; code fait en phase D (D-04a, D-04b1, D-04b2, D-05c, D-05d ; étape 3 ci-dessous) | C/D | 2 | B-08, B-09, C-01 |
| B-11 | Carte des 7 protocoles et pack d'exemple Pico (ADR-0004) — rédigé, relu, corrigé ; accepté le 21/12/2026 (Q-24) | C | 2 | Q-14 |
| B-12 | Premier pack de protocole de référence (preuve d'extension) — fait : D-08a à D-08c, OWN-04 prouvé, démonstrateur D-08d (étape 7 ci-dessous) | D | 2 | B-08, B-10, B-11 |
| B-13 | Superviseur : limite de relances, quarantaine, santé — fait : D-03a, D-03b, D-05a (étape 4 ci-dessous) | D | 2 | B-08 |
| B-15 | Démonstrateur SDK et méthode de mesure (`DEMONSTRATOR_AND_BENCHMARKS.md`) — rédigé, relu, corrigé ; accepté le 21/12/2026 (Q-24) ; campagnes en phase D : première courbe faite (D-09a), propositions déposées (D-09b), réponses du propriétaire reçues le 22/12/2026, campagne de réception, d'arrêt sur signal et de M5b le 22/12/2026 (étape 8 ci-dessous) | C | 0 | — |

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
8. Campagnes de mesure (B-15) — en cours : D-09a (outillage `crates/app/tests/mesures.rs`, mesures M1 à M5b en `--release`, `#[ignore]` ; première courbe sur machine non isolée, `reports/mesures/2026-12-21-d09a-premiere-courbe.md` ; niveau 1, relu par Fable, commits `16e33ae`, `4099fd2`, `dba70b3`, fusion `095d743`) fait et fusionné le 21/12/2026. Campagne au calme : `reports/mesures/2026-12-21-d09a-campagne-calme.md`. D07A1-04 et D02-05 mesurés, non décidés. D-09b (`PROFILES_AND_VALUES.md` : 43 lignes `VAL`, 27 proposées, 16 non proposées ; niveau 0, relu par Fable, commit `b6e377c`, corrections de relecture D09B-01 à D09B-10 `1184571`, fusion `3b21232`) fait et fusionné le 21/12/2026. Réponses du propriétaire à QP-01 à QP-15 reçues le 22/12/2026 (`SDK_REQUIREMENTS.md`, trace : `DECISIONS_ATTENDUES.md`) : 25 valeurs validées comme repères, pas comme seuils (QP-14) ; rétention des captures de 24 heures (QP-07) ; aucune valeur encore dans le code. D07A1-04 : laissé, clos (QP-09). D02-05 : parcours itératif (QP-10). D09A-10 : correction du bus virtuel (QP-15). Fusionnés le 22/12/2026 : D-11a (`016b34c` : `NoeudVirtuel::recv` n'attend plus la minuterie quand l'échéance est passée ; D09A-10 FIXED) ; D-11b (`a29c9f2` : parcours itératif du registre, niveau 3 ; D02-05 FIXED ; `verifier` reste quadratique, D11B-03 accepté avec justification) ; D-12a (`50c5c5e` : repères validés dans `GUIDE_DEVELOPPEUR.md` §8, `PLANCHER_ARRET_CAPTURE` gardé par une assertion de compilation dans `crates/app/src/main.rs`, aucune valeur de démonstration changée) ; D-12b (`9320fe7` puis `5ffdd30` : `ReglagesCapture.retention`, `RETENTION_CAPTURES` de 24 heures dans l'assemblage, JRN-30, ADR-0005 D6quinquies ; le propriétaire a confirmé le 22/12/2026 « garde au moins 24 heures » : au moins 24 heures par trame, jusqu'à environ 48 heures sur disque) ; D-12c (`22c7644` : mesure M6 de l'arrêt de l'enregistreur sur signal, outil seulement). **Nom des paquets (Q-45) : « D-11 » reste le nom de la migration v2 du journal (étape 10) ; D-11a et D-11b sont deux paquets distincts, sans rapport avec elle.** Campagne du 22/12/2026 à `5ffdd30` (`reports/mesures/2026-12-22-reception-arret-registre.md`) : la réception tient jusqu'à 256 000 trames par seconde offertes sans trame saturée ni perdue, puis décroche ; 48 arrêts sur signal de 14,6 à 24,7 ms, sous le plancher de 26,4 ms (VAL-31) ; M5b ne s'arrête plus sur la pile mais sur le temps (16 000 inscriptions en 5,02 s, plus de 30 s à 32 000). `PROFILES_AND_VALUES.md` : 56 lignes `VAL` ; QP-16 et QP-17 posées puis répondues le 22/12/2026 (A aux deux : même règle qu'en émission pour la réception ; plancher de 26,4 ms gardé, aucun code changé) ; VAL-05 à VAL-08 et VAL-44 à VAL-56 au statut « Validé (repère, QP-14) », soit 42 valeurs validées comme repères ; repères de réception et d'arrêt sur signal dans `GUIDE_DEVELOPPEUR.md` §8. Registre des relectures : `reports/audits/2026-12-21-phase-d.md`, blocs D-11a à D-12c. Fusionnés ensuite dans `main` le 22/12/2026 : D-14a (`947c517`, niveau 2 : `nom_valide` refuse un nom qui finit par `-AAAA-MM-JJ`, `Dossier::fichier` suit `nom_valide` ; D12B-02 et D13B-08 FIXED) ; D-15 (`aead914`, niveau 1 : mesures M7, journal v2 en trames FD, et M8, durée de la purge à la rotation ; outils seulement) ; D-14b (`426eb9d`, niveau 3, accord du propriétaire : `verifier` construit un index une fois et passe en temps linéaire, résultat identique à l'ancien code sur 21 000 tirages et sur un fuzz de 10 000 000 de tirages ; D11B-03 FIXED ; M5b va au bout, 1 024 000 inscriptions en 4 s environ). Campagne M7 du 22/12/2026 à `426eb9d`, **machine chargée (3,1 à 3,4)** (`reports/mesures/2026-12-22-journal-v2-fd.md`) : 93 points sans perte ; 65,25 octets par trame classique de 8 octets en v2 (58,37 en v1 au même nombre de trames), 124,31 pour une trame FD de 64 octets ; médianes de débit de 50 000 à 58 700 trames écrites par seconde, mais minimums sous VAL-27 et VAL-28 (38 366 et 31 447) et 6 clôtures au-dessus du plancher VAL-31 (32,8 ms au pire). `PROFILES_AND_VALUES.md` : 60 lignes `VAL` (VAL-57 à VAL-60 proposées), QP-18 posée, puis répondue le 22/12/2026 (option C précisée : repères gardés, écart documenté ; aucune remesure au calme). Campagne M8 : non lancée, le propriétaire a répondu « pas maintenant » le 22/12/2026. Registre : blocs D-14a, D-14b, D-15. Ce qui reste : « Suite » ci-dessous.
9. Guide court du développeur — fait : D-10 (`GUIDE_DEVELOPPEUR.md`, `ARCHITECTURE.md`, `README.md` et `readmeIA.md` remis à plat, mesures antérieures recopiées ; niveau 0, relu par Fable, commits `766568a`, `cb72287`, fusion `9b88efb`) fait et fusionné le 21/12/2026.
10. Migration v2 du journal pour le CAN FD : par ADR, pas avant l'étape 1 — fait : ADR-0008 accepté par le propriétaire le 22/12/2026 (nouvelle cause `bus_en_panne` ; pas de retour arrière ; sens de la trame non enregistré). D-13a (format v2, migration en place v0 et v1 vers v2, relecture des trois versions, `Cause::BusEnPanne`, retrait de `ErreurJournal::NonRepresentable` ; commit `b590b06`, essais de relecture `5a0e878`) et D-13b (la capture écrit les trames FD et distantes, `seq` et `session`, et la cause `bus_en_panne` ; commit `40f9ecf`, corrections de relecture `94d6d25`), niveau 2, relus, fusionnés le 22/12/2026 (`1e2f7cc`) : 670 tests (7 app, 19 core, 7 pack-modele, 40 pack-pico-liaison, 32 pack-pico-requete, 394 runtime, 171 journal). Q-17 close, Q-21 réduite aux trous déjà écrits, Q-45 tranchée, FAB-26 levée. Registre : `reports/audits/2026-12-21-phase-d.md`.

## Bloquants

QP-01 à QP-18 ont reçu une réponse le 22/12/2026 (Q-06, Q-07, Q-09 ; `SDK_REQUIREMENTS.md`). QP-16 (profils et latences de réception) et QP-17 (arrêt sur signal) : option A aux deux (`DECISIONS_ATTENDUES.md`, « Nouvelles questions »). QP-18 (journal en format v2, mesuré sur machine chargée) : option C précisée : repères gardés, écart documenté (`DECISIONS_ATTENDUES.md`, « Question sur le journal en nouveau format »). Plus aucune question n'attend.

**En attente du propriétaire :**
- **Campagne M8** (purge à la rotation, environ 113 Gio écrits) : « pas maintenant » (22/12/2026). Elle attend son accord.

Elle ne bloque pas le code.

Fait le 22/12/2026 :
- D-11a (runtime, D09A-10) et D-11b (registre, D02-05) : fusionnés. Ce sont deux paquets distincts de « D-11 », le nom que Q-45 donnait à la migration v2 du journal ; elle a été livrée sous le nom D-13.
- Migration v2 du journal : livrée (D-13a et D-13b, ADR-0008).
- M1 en réception : refaite ; VAL-05 à VAL-08 et VAL-44 à VAL-55 validées comme repères (QP-16).
- Valeurs validées : appliquées dans `crates/app` et le guide (D-12a).
- Rétention d'au moins 24 heures : livrée (D-12b).
- Arrêt de la capture sur signal : outil livré (D-12c), mesuré, VAL-56 validée comme repère (QP-17) ; plancher de 26,4 ms gardé.
- D07A1-04 (journal) : laissé par décision (QP-09), pas de paquet.
- Fusion de la phase D dans `main` : faite (`2e904f1`), non poussée.
- D-14a : un nom ne finit plus par une date (`947c517`) ; D12B-02 et D13B-08 fermés.
- D-14b : `verifier` linéaire par un index (`426eb9d`) ; D11B-03 fermé.
- D-15 : outils de mesure M7 et M8 (`aead914`).
- Journal remesuré en format v2 avec des trames FD : M7, trois lancements, machine chargée (`reports/mesures/2026-12-22-journal-v2-fd.md`) ; rien n'est validé.
- QP-18 : répondue (option C précisée : repères gardés, écart documenté). VAL-27 à VAL-29 et VAL-31 restent tels quels, mesurés en v1 ; aucune remesure au calme ; l'écart en v2 sous charge est écrit dans `PROFILES_AND_VALUES.md` §7.1 et dans le guide §8.

Suite :
- **Campagne M8** (durée de la purge d'un gros fichier à la rotation, D12B-09) : outil livré en D-15, campagne en attente du propriétaire (« pas maintenant », 22/12/2026). Avant de la lancer : vérifier l'espace libre par `df` (D15-04, pas de garde dans l'outil). En lisant le résultat : la fenêtre de purge majore la mesure, lire l'écart au point témoin (D15-01). Après une panique : un gros fichier peut rester dans `target/tmp/d09a-*` (D15-05).
- D14A-04 (ouvert, faible) : la doc de `NomBus` (`crates/runtime/src/bus.rs:24`) porte l'ancienne règle de nom, et les messages « nom invalide » ne disent pas pourquoi. Commentaire et messages de code : au prochain paquet du runtime.
- D15-01, D15-04, D15-05 (ouverts, faibles) : limites de l'outil M8, voir ci-dessus et le registre.
- Poussée de `main` : décision du propriétaire, non prise.
- Résumé `graphify-out/` : régénéré par le propriétaire à `f962b32`, donc périmé à nouveau depuis les fusions de D-14a, D-15 et D-14b ; à régénérer.

## Estimation

Phase D : pas d'estimation fiable avant la fin de l'étape 3 du backlog (bus CAN logiciel et bus virtuel).
