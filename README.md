# FluxRust

FluxRust est un socle Rust pour construire une application en **modules supervisés** : chaque module lit et émet des trames CAN sur un bus logiciel, ou échange des messages par des liens. Une panique dans un module est rattrapée et le module est relancé ; les autres continuent (limites : [ADR-0001](docs/decisions/ADR-0001-domaines-de-panne-et-droits.md)).

Ce n'est pas une application de diagnostic. Le dépôt ne contient ni pilote matériel ni protocole réel : les bus sont virtuels, en mémoire, et les deux protocoles Pico d'exemple sont fictifs.

Pour un agent IA : lire d'abord le « Guide pour les agents IA » ci-dessous.

## Guide pour les agents IA

Aucune mémoire de conversation n'est partagée : seuls les fichiers du dépôt comptent. Chaque point tient en une ligne ; le détail est dans le document lié.

1. Ce que FluxRust est et n'est pas : [`AGENTS.md`](AGENTS.md) §1.
2. Architecture et carte des crates : [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).
3. Documents qui font foi (exigences, spécifications, ADR) : [`docs/INDEX.md`](docs/INDEX.md), puis [`docs/SDK_REQUIREMENTS.md`](docs/SDK_REQUIREMENTS.md) (décisions du propriétaire).
4. Ordre de lecture avant toute modification : [`docs/INDEX.md`](docs/INDEX.md), en commençant par [`AGENTS.md`](AGENTS.md) §2.
5. Skills de Claude Code, dont `ponytail` : [`docs/AI_AGENT_PROTOCOL.md`](docs/AI_AGENT_PROTOCOL.md), section « Skill `ponytail` ».
6. Agents disponibles et orchestration : [`docs/AI_AGENT_PROTOCOL.md`](docs/AI_AGENT_PROTOCOL.md), section « Capacités d'orchestration constatées » ; rôles : [`AGENTS.md`](AGENTS.md) §3.
7. Commandes de compilation, test, lint, format et documentation : [`AGENTS.md`](AGENTS.md) §5 (les comptes de tests y sont aussi).
8. Branches et worktrees : [`AGENTS.md`](AGENTS.md) §8.
9. Changement de contrat et ADR : [`AGENTS.md`](AGENTS.md) §9.
10. Tests attendus selon le type de changement : [`AGENTS.md`](AGENTS.md) §10 (niveaux d'audit) et §12 ; recettes d'essai : [`readmeIA.md`](readmeIA.md) §7.
11. Format du rapport de remise : [`AGENTS.md`](AGENTS.md) §7.
12. Mettre à jour le statut des tâches et les constats d'audit : [`AGENTS.md`](AGENTS.md) §10 ; registre des tâches : [`docs/PROJECT_STATUS.md`](docs/PROJECT_STATUS.md).
13. Pas de contexte caché : ne rien supposer qui ne soit pas dans un fichier ([`AGENTS.md`](AGENTS.md) §2, point 5).
14. Limites de plateforme et du CAN virtuel : « Prérequis » ci-dessous ; [`docs/CAN_FABRIC_SPEC.md`](docs/CAN_FABRIC_SPEC.md) FAB-20 (un passage en virtuel ne prouve rien sur du matériel).
15. Signaler un blocage ou un doute : [`AGENTS.md`](AGENTS.md) §11.

Le dépôt reste local : pas de push. Aucun port ouvert, aucun fichier supprimé sans accord du propriétaire ([`AGENTS.md`](AGENTS.md) §4 et §8).

## Prérequis

- Rust 1.89 ou plus récent avec `cargo` (par `rustup` ou par le paquet de ta distribution), édition 2021.
- Un compilateur C : SQLite est embarqué dans le journal et compilé avec le projet.
- Linux : seule plateforme validée (Windows : compilation seulement, OWN-06).

```
cargo --version
```

## Mise en place

```
cd FluxRust
cargo build
cargo test --workspace
cargo run -p fluxrust
```

Les tests doivent tous passer : le compte attendu est dans [`AGENTS.md`](AGENTS.md) §5 et [`readmeIA.md`](readmeIA.md) §4.

`cargo run -p fluxrust` lance le démonstrateur : il affiche le dossier de ses bases, les compteurs de chaque module, quatre constats, puis se termine seul. Sa dernière ligne est « démonstration complète », avec le code 0. Il écrit un dossier neuf sous `donnees/demonstration/` et ne supprime rien. Détail et conduite à tenir : [`AGENTS.md`](AGENTS.md) §5.

Contrôles avant de committer : les lignes de [`AGENTS.md`](AGENTS.md) §5. Le dossier `target/` est généré par le build ; `target/` et `donnees/` ne sont pas versionnés (`.gitignore`).

## Organisation

```
FluxRust/
├── Cargo.toml        # workspace : crates, packs et dépendances partagées
├── crates/
│   ├── core/         # types et contrats partagés (trame, manifeste, traits)
│   ├── runtime/      # registre, superviseur, orchestre, bus logiciel, bus virtuel, liens, harnais d'essai
│   ├── journal/      # enregistrer, rejouer, handshake (SQLite local), optionnel
│   └── app/          # binaire `fluxrust` : le démonstrateur, qui assemble les modules
├── packs/
│   ├── modele/       # modèle de pack à copier
│   ├── pico-liaison/ # pack de transport d'exemple (fictif)
│   └── pico-requete/ # pack d'application d'exemple (fictif)
├── docs/             # spécifications, ADR, état du projet, rapports
├── AGENTS.md         # règles des agents
├── readmeIA.md       # règles de code, API, recettes, pièges
└── README.md
```

## Par où continuer

- Ajouter un pack, pas à pas : [`docs/GUIDE_DEVELOPPEUR.md`](docs/GUIDE_DEVELOPPEUR.md).
- Comprendre la structure : [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).
- API par crate, recettes, pièges : [`readmeIA.md`](readmeIA.md).

## Règles à respecter

Le détail est dans [`readmeIA.md`](readmeIA.md) §3.

- Pas de `panic = "abort"` dans `Cargo.toml` : la reprise des modules repose sur la panique attrapée (voir ADR-0001).
- Chaque module garde son propre état. Pas de `Mutex` partagé entre modules : un `Mutex` empoisonné après une panique bloque tout le monde.
- Pas de port réseau ouvert sans décision explicite.
- Toute attente (lecture du bus, réseau) a une limite de temps, renvoyée en `Err` : sinon un bus silencieux bloque le module sans erreur.
- Pas d'attente bloquante dans un module (lecture `std` bloquante, `std::thread::sleep`) : elle garde un thread du runtime et peut figer tous les modules.
- Tout changement de type public, de trait ou de format de fichier demande un ADR ([`AGENTS.md`](AGENTS.md) §9).

## Pilotes d'interface CAN (hors du dépôt)

Les pilotes d'interface, SocketCAN compris, ne font pas partie du dépôt, par décision du propriétaire (C-01, OWN-05 : [`docs/SDK_REQUIREMENTS.md`](docs/SDK_REQUIREMENTS.md)). Le pilote SocketCAN et ses mesures vivent dans un banc externe, hors du dépôt. Les relevés qui en viennent sont gardés, non refaits : [`docs/reports/mesures/2026-12-19-mesures-anterieures.md`](docs/reports/mesures/2026-12-19-mesures-anterieures.md).

## Licence

Projet open source sous licence [MIT](LICENSE).
