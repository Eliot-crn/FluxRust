# ADR-0001 : domaines de panne, niveaux d'exécution, droits et budgets

- Statut : `Accepté` (accord du propriétaire le 21/12/2026, après relecture Fable `MANUAL_FALLBACK`)
- Précisé par : ADR-0003 D7 pour D8 (accord du propriétaire le 21/12/2026, Q-23).
- Date : 21/12/2026
- Niveau d'audit : 3
- Références plan (`FLUXRUST_MASTER_DEVELOPMENT_v2.2.md`) : §2.2.1, §2.2.2, §2.2.3, §2.3, §2.3.1, §2.5, §2.7
- Décisions du propriétaire (`docs/SDK_REQUIREMENTS.md`) : Q-10, Q-11, Q-12 (et Q-08, Q-09 pour le journal)
- Backlog (`docs/PROJECT_STATUS.md`) : B-07 (cet ADR), B-08 (contrat de module), B-13 (superviseur)

Cet ADR ne contient aucun code. Il fixe, pour le code tel qu'il est aujourd'hui, ce qu'une panne
peut atteindre, à quel niveau un module s'exécute, quels droits il reçoit et ce qui se passe
quand un budget est épuisé. Le plan n'est pas recopié : on renvoie à ses sections.

## 1. Contexte (faits du code)

Tous les numéros sont de la forme fichier:ligne, vérifiés le 21/12/2026.

### 1.1 Exécution et supervision

- Un seul processus, runtime tokio multi-thread : `#[tokio::main]` en `crates/app/src/main.rs:39`,
  fonctionnalité `rt-multi-thread` en `Cargo.toml:11`.
- `superviser` (`crates/app/src/main.rs:15-37`) lance chaque module par `tokio::spawn`
  (`crates/app/src/main.rs:25`). Une panique de la fabrique ou du corps du module devient une
  erreur de `JoinHandle` (`crates/app/src/main.rs:28`), couverte par les tests
  `relance_apres_panique_de_la_fabrique` (`crates/app/src/main.rs:72`) et
  `relance_apres_panique_du_corps` (`crates/app/src/main.rs:78`).
- `Ok(())` arrête définitivement le module : `break` en `crates/app/src/main.rs:26`.
- Toute autre issue est relancée sans limite : attente initiale de 100 ms
  (`crates/app/src/main.rs:20`), doublée à chaque échec avec plafond de 30 s
  (`crates/app/src/main.rs:35`), remise à 100 ms si le module a tourné plus de 60 s
  (`crates/app/src/main.rs:31-33`).
- Le superviseur ne tient ni état, ni santé, ni quarantaine : il n'y a pas de compteur de
  relances (`crates/app/src/main.rs:15-37`).
- Le binaire n'assemble qu'un module de démonstration (`crates/app/src/main.rs:41`).
  `journal` n'est pas une dépendance de `app` (`crates/app/Cargo.toml:7-9`) : le journal
  n'est donc pas encore un module du binaire.
- `readmeIA.md:21` interdit `panic = "abort"` parce que l'isolation repose sur la panique attrapée.
  Aucun profil du workspace ne le positionne (`Cargo.toml:1-14`).

### 1.2 Flux et état global

- Un flux `canal` est un `tokio::sync::broadcast` (`crates/core/src/lib.rs:75-78`). L'émetteur
  n'attend jamais ; un abonné trop lent perd ses plus anciens messages sans gêner les autres
  (`crates/core/src/lib.rs:71-74`, `crates/core/src/lib.rs:94`).
- État global partagé entre tous les modules du processus :
  - les statiques de `signaler_pertes` : `DEBUT`, `EN_ATTENTE`, `DERNIER_BILAN_S`
    (`crates/core/src/lib.rs:107-109`) ;
  - le compteur `TRAMES_PERDUES` (`crates/journal/src/lib.rs:17`), « tous modules confondus »
    (`crates/journal/src/lib.rs:15`).

### 1.3 Journal et SQLite

- Les accès SQLite passent par `spawn_blocking` : ouverture (`crates/journal/src/lib.rs:291`),
  écriture d'un lot (`crates/journal/src/lib.rs:311`), fermeture (`crates/journal/src/lib.rs:322`),
  lecture du rejeu (`crates/journal/src/lib.rs:413`).
- `rusqlite` est en `bundled` (`Cargo.toml:14`) : du code C natif (SQLite) tourne dans le
  processus, sans frontière.
- Une panique d'une tâche d'écriture remonte comme erreur de jointure et fait retourner `Err` à
  `enregistrer` (`crates/journal/src/lib.rs:339`). Une erreur d'écriture simple, elle, perd le lot,
  incrémente `TRAMES_PERDUES` et n'arrête pas l'enregistreur (`crates/journal/src/lib.rs:341-344`).
- Les trames sautées faute de place sont comptées dans le même statique global
  (`crates/journal/src/lib.rs:346-349`).

### 1.4 Droits et ressources

- Il n'existe ni manifeste, ni droit, ni registre, ni `ModuleContext` dans le code
  (`crates/core/src/lib.rs`, `crates/app/src/main.rs`, `crates/journal/src/lib.rs`).
- `enregistrer` (`crates/journal/src/lib.rs:281-283`) et `rejouer`
  (`crates/journal/src/lib.rs:402-404`) acceptent un chemin libre : c'est le point I1 de
  `docs/reports/PHASE_A_BASELINE.md:65`.
- `CanDriver::open(&mut self, bus: &str)` accepte un nom de bus libre
  (`crates/core/src/lib.rs:136`).
- Rien n'empêche aujourd'hui qu'un module rejoue sur le flux qu'il enregistre
  (`docs/reports/PHASE_A_BASELINE.md:63`, point P6).

## 2. Décision

### D1. Quatre domaines de panne

Le plan (§2.2.2) définit les niveaux de confinement ; on fixe ici leur application au code existant.

- Domaine 1, tâche ou module : la panique est rattrapée à la frontière de tâche et devient `Err`.
- Domaine 2, sous-système : enregistreur, rejeu, futur travailleur de bus. La panne de l'un
  n'arrête ni un autre bus ni un autre module.
- Domaine 3, processus : tout le reste.
- Domaine 4, hôte : disque, horloge, coupure. On détecte et on signale, on ne promet jamais de contenir.

| Composant réel | Domaine | Pannes contenues | Pannes non contenues | Qui relance | Budget | Reprise |
|---|---|---|---|---|---|---|
| Module supervisé (`superviser`, `main.rs:15-37`) | 1 | panique de la fabrique ou du corps, `Err` | voir D2 | `superviser`, attente 100 ms doublée, plafond 30 s | relances sur une fenêtre (D7), non codé | relance ; `Ok(())` = arrêt définitif ; limite et quarantaine en B-13 |
| Enregistreur (`enregistrer`, `journal:281`) | 2 | panique d'une tâche d'écriture, erreur d'écriture, disque plein (traité comme une erreur d'écriture, non distingué : R5) | faute native de SQLite | `superviser` | file d'entrée, espace disque (D7), non codés | erreur d'écriture : lot perdu et compté, pas de relance (`journal:341-344`) ; panique d'écriture : `Err` puis relance, lot non compté (L5) |
| Tâche d'écriture SQLite (`spawn_blocking`, `journal:311`) | 2 | panique rattrapée par la jointure (`journal:339`) | thread bloqué par un verrou SQLite, code C fautif | l'enregistreur appelant | travail en cours (D7), non codé | l'enregistreur retourne `Err` ; le fichier du jour est rouvert à la relance |
| Rejeu (`rejouer`, `journal:402`) | 2 | panique de la lecture, fichier illisible (`Err`) | faute native de SQLite | `superviser` | travail en cours (D7), non codé | une relance recommence depuis le début (`journal:401`) |
| Flux `canal` (`core:75-78`) | 3 | abonné lent : lui seul perd des messages (le compte est global aujourd'hui, voir 1.2) | mémoire consommée par la capacité des files ; statiques partagés | personne : il vit avec le processus | capacité de file par abonné | aucune ; un flux fermé rend `None` (`core:95`) |
| Processus (binaire `fluxrust`) | 3 | rien | abort, mémoire, `unsafe`, boucle bloquante, `exit` | l'extérieur du dépôt | ressources du processus (mesurables, non limitables par module) | redémarrage complet par l'opérateur |
| Hôte (disque, horloge, coupure) | 4 | rien | tout | l'opérateur | aucun | détecter, signaler ; ex. R5 (`PHASE_A_BASELINE.md:59`) |

Le détail des seuils chiffrés n'est pas fixé ici : voir D7 et section 5.

### D2. Limites de l'isolation tokio

Ces limites ne sont pas adoucies. Les pannes suivantes ne sont PAS contenues par la séparation en tâches :

1. `abort` du processus, débordement de pile, double panique, panique dans un `Drop`
   pendant le déroulement de la pile.
2. Épuisement de la mémoire du processus.
3. Code `unsafe` ou natif fautif, SQLite compris (`Cargo.toml:14`).
4. Boucle sans `.await` ou appel bloquant qui garde un thread du runtime ; assez de tels threads
   figent aussi le superviseur (plan §2.3, §2.2.3).
5. `Mutex` empoisonné : l'empoisonnement atteint tous les modules qui partagent ce verrou.
6. `std::process::exit` appelé depuis n'importe quel module.

Conséquences :

- `panic = "abort"` reste interdit (`readmeIA.md:21`) : sans panique déroulée, il n'y a plus de domaine 1.
- La séparation par tâches n'est jamais appelée « isolation de processus » ni « bac à sable ».
  Les documents précisent le domaine chaque fois qu'ils écrivent « isolé » (plan §2.2.2, §2.3).

### D3. Trois niveaux d'exécution

| Niveau | Contenu | Statut dans ce programme |
|---|---|---|
| N1 | Module intégré dans le processus, tâche tokio | Seul niveau codé |
| N2 | Processus de travail relançable | Conçu, non codé (Q-10) |
| N3 | WASM ou équivalent | Hors programme |

N2, critères de passage d'un module : code natif ou bloquant, code non relu, consommation
lourde, besoin d'une limite dure.

N2, principes de conception (aucun n'est implémenté) :

- messages versionnés et bornés ;
- aucune ABI Rust à la frontière (plan §2.7) ;
- supervision avec délai puis arrêt forcé du processus de travail ;
- canal local hérité du parent (tubes ou paire de sockets Unix) ;
- JAMAIS de port réseau.

N3 : hors programme ; il exige d'abord un modèle de menace et une API hôte.

### D4. Classes de confiance

Seuls des modules intégrés au workspace, relus, déclarés par manifeste, sont admis (Q-12).
Pas de module tiers, pas de signature, pas de chargement externe (plan §2.7).

### D5. Droits, refus par défaut

Rien de cette section n'est codé (voir 1.4).

Un module n'a aucun droit qu'il n'a pas déclaré dans son manifeste et que le runtime ne lui a pas accordé au démarrage (plan §2.2.1, §2.5). Droit absent ou invalide : refus.

| Capacité | Sens |
|---|---|
| `can.lire:<bus>` | recevoir les trames d'un bus logique (filtre d'ID optionnel, forme fixée en B-08/B-10) |
| `can.emettre:<bus>` | émettre sur un bus logique |
| `flux.abonner:<flux>` | s'abonner à un flux interne |
| `flux.publier:<flux>` | publier sur un flux interne |
| `stockage.lire:<espace>` | lire un espace de stockage |
| `stockage.ecrire:<espace>` | écrire dans un espace de stockage |
| `config.lire` | lire sa propre configuration seulement |
| `privilegie.<operation>:<cible>` | famille réservée ; aucune n'est définie ni accordée dans ce programme |

Règles :

- lire n'implique jamais émettre, et inversement ;
- pas de joker `*` ;
- une dépendance n'hérite d'aucun droit de l'appelant ; toute délégation est déclarée ;
- le contrôle se fait à la frontière du service, quand le module obtient sa poignée ; la poignée
  porte sa portée ; pas de contrôle par trame ;
- un refus renvoie une erreur typée, incrémente un compteur par module et laisse un événement
  sans contenu de trame ;
- toute capacité `privilegie.*` demande un audit de niveau 3 et l'accord du propriétaire ;
- les droits sont fixés au démarrage ; pas de révocation en marche (révoquer = arrêter le module) ;
- l'espace de stockage est propre à chaque module et remplace le chemin libre (I1 de
  `docs/reports/PHASE_A_BASELINE.md:65`) ;
- un module qui enregistre un flux ne reçoit pas `flux.publier` sur ce même flux pour y rejouer
  (P6, `docs/reports/PHASE_A_BASELINE.md:63`).

### D6. Limite honnête des droits

Dans un même processus, rien n'empêche techniquement un module d'appeler `std::fs`, `std::net`
ou `rusqlite`. La frontière est fonctionnelle : elle est tenue par l'API, par la relecture et
par les contrôles de conformité. Ce n'est pas une frontière de sécurité (plan §2.2.1).

### D7. Budgets mesurés + refus (Q-11)

Budgets par module : capacité des files d'entrée, sessions ouvertes, travail en cours,
relances sur une fenêtre, espace disque de son stockage. Chaque budget a une limite déclarée au
manifeste et trois compteurs visibles : valeur courante, maximum atteint, refus.
Valeurs par défaut : à mesurer (Q-06/Q-07).

| Budget | À l'épuisement |
|---|---|
| File d'entrée, flux télémétrie | le plus ancien message est perdu, compté, marqué comme trou |
| File d'entrée, flux strict | l'émetteur est freiné jusqu'à un délai, puis reçoit une erreur. Sur le `broadcast` actuel, freiner est impossible : échec explicite (voir `docs/JOURNAL_STORAGE_SPEC.md`, JRN-06 et JRN-09) |
| Sessions ouvertes | la nouvelle session est refusée par une erreur typée ; les sessions en cours continuent |
| Travail en cours | la nouvelle demande est refusée ; rien n'est mis en attente sans borne |
| Relances | au-delà de la limite : quarantaine, plus de relance automatique (à coder en B-13) |
| Espace disque | l'écriture est refusée, même chemin que disque plein |

Il n'y a pas de limite dure de mémoire ni de CPU. La mémoire par module n'est pas mesurable dans
un même processus : seule celle du processus l'est. Une limite dure demande N2.

### D8. Le journal

Le journal est un module optionnel de domaine 2 (Q-09). Il est soumis à D5 (droits
`flux.abonner`, `stockage.ecrire` sur son espace) et à D7 (budgets, deux niveaux de perte de Q-08). Le rejeu reçoit `stockage.lire` sur son espace et `flux.publier` sur un flux autre que celui enregistré (P6).

## 3. Alternatives rejetées

- Un processus par module dès maintenant : coût de communication inter-processus non justifié,
  contraire à Q-10.
- WASM maintenant : ni modèle de menace ni API hôte (plan §2.7).
- Limites dures de mémoire ou de CPU dans le processus : infaisables sans frontière du système d'exploitation.
- Droits à jokers ou hérités : contraire au refus par défaut (plan §2.2.1).
- Contrôle à chaque trame : coût sans gain face au contrôle à la poignée.
- Chargement dynamique de bibliothèques Rust : pas d'ABI stable (plan §2.7).

## 4. Conséquences

- B-08 définit le manifeste, le `ModuleContext` et les poignées qui portent D5 et D7.
- B-13 code la limite de relances et la quarantaine (aujourd'hui sans limite :
  `crates/app/src/main.rs:15-37`).
- Les compteurs statiques (`crates/core/src/lib.rs:107-109`, `crates/journal/src/lib.rs:17`)
  deviennent des compteurs par module et par flux. C'est un changement de contrat à traiter selon
  le plan §4.2.
- Le chemin libre d'`enregistrer` et `rejouer` (`crates/journal/src/lib.rs:281-283`,
  `crates/journal/src/lib.rs:402-404`) est remplacé par un espace accordé.
- Les documents ne doivent plus écrire « isolé » sans préciser le domaine.
- Une capture stricte en échec rend `Err`, donc `superviser` la relance sans fin, avec une attente plafonnée à 30 s (`crates/app/src/main.rs:35`), jusqu'à la quarantaine de B-13.
- Coût accepté : une faute native de SQLite ou un module bloquant peut toujours arrêter tout le processus.

## 5. Points ouverts

- Valeurs par défaut des budgets : à mesurer (Q-06, Q-07) sur la machine de référence (Q-05).
- Forme du filtre d'ID de `can.lire` : B-08 et B-10.
- Moyen de contrôle de D6, à évaluer en B-08 : par exemple les lints clippy
  `disallowed_types` et `disallowed_methods`, et un contrôle des dépendances des crates de modules.
- Réserve d'exécution pour le superviseur et l'arrêt (plan §2.2.3) : aucune garantie dans un seul
  runtime ; à étudier en phase C.
- Premier composant candidat à N2.
- Révocation de droits en marche.
