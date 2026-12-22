# AGENTS — règle du jeu pour tout agent

Mis à jour : 22/12/2026 (comptes de tests et mesures, après D-11a à D-12c). Tâche B-03, niveau d'audit 0.

## 1. Objet

FluxRust est un socle runtime/SDK générique (OWN-01, OWN-02), pas une application de diagnostic.
Aucun pilote matériel, aucun protocole réel dans ce dépôt (OWN-05, Q-14, C-01).
Ce fichier fait foi pour les règles d'agent. Les règles de code et l'API sont dans [`readmeIA.md`](readmeIA.md) ; ponytail et la liste de contrôle d'audit sont dans [`docs/AI_AGENT_PROTOCOL.md`](docs/AI_AGENT_PROTOCOL.md).
En cas de conflit avec le plan [`FLUXRUST_MASTER_DEVELOPMENT_v2.2.md`](FLUXRUST_MASTER_DEVELOPMENT_v2.2.md), [`docs/SDK_REQUIREMENTS.md`](docs/SDK_REQUIREMENTS.md) l'emporte.
Ne rien recopier du plan : y renvoyer par numéro de section.

## 2. Avant de commencer

1. Lire dans l'ordre de [`docs/INDEX.md`](docs/INDEX.md) (pas de copie ici).
2. Lire l'entrée de sa tâche dans le « Backlog » de [`docs/PROJECT_STATUS.md`](docs/PROJECT_STATUS.md).
3. Si `graphify-out/` ou `instructions.md` existent dans le projet, les lire d'abord (règle de `~/IA/CLAUDE.md`). Absents au 21/12/2026.
4. Relever `git rev-parse --short HEAD` et `git status --short` : ils servent au rapport de remise (section 7).
5. Aucune mémoire de conversation n'est partagée : seuls les fichiers du dépôt comptent (plan §5.3).

## 3. Rôles et modèles

- Haiku et Sonnet rédigent et codent.
- Opus et Fable coordonnent et vérifient.
- L'auteur ne valide jamais son propre travail aux niveaux d'audit 2 et 3.
- Seul le coordinateur intègre.

## 4. Interdits

Détail des règles de code : [`readmeIA.md`](readmeIA.md) §3.

- Ouvrir un port réseau sans accord du propriétaire.
- Supprimer ou écraser un fichier sans accord, `donnees/` compris.
- `panic = "abort"`.
- `panic!` pour une erreur de bus ou de pilote ; `Mutex` partagé entre modules ; attente sans limite ; blocage dans une tâche async.
- Pilote d'interface physique, SocketCAN ou `vcan` dans le dépôt (C-01) ; protocole réel (Q-14).
- Inventer un seuil, un débit ou une latence (OWN-08) ; annoncer isolation, temps réel ou « zéro perte » non mesurés.
- Ajouter une dépendance sans accord du coordinateur.
- Désactiver un test ou un lint pour cacher un défaut.
- Git : `push`, `fetch`, `pull`, `gh`, `config`, `reset --hard`, `clean`, `restore`, `checkout -- <fichier>`, `stash`, `rebase`, `--amend`, `--force`.
- Écrire hors de `~/IA`.
- Versionner `donnees/` ou un secret.

## 5. Commandes locales

Depuis la racine. Ce sont celles de [`.github/workflows/ci.yml`](.github/workflows/ci.yml). La CI GitHub ne tourne pas (B-01) : tout se lance en local.

```
cargo fmt --all -- --check
cargo check --workspace --all-targets --locked
cargo test --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --locked
cargo +1.89 check --workspace --locked
```

Attendu : 681 tests réussis, 0 échec (8 app, 20 core, 7 pack-modele, 40 pack-pico-liaison, 32 pack-pico-requete, 400 runtime, 174 journal), plus 13 ignorés : les mesures M0 à M8 de `crates/app/tests/mesures.rs`. Total et détail par crate lus dans la sortie de `cargo test --workspace --locked --offline` à `426eb9d` (22/12/2026, après les fusions de D-14a, D-15 et D-14b) : la somme retombe sur 681. Les 8 de `app` : 5 dans `src/main.rs` et 3 essais non ignorés de `tests/mesures.rs`.
`cargo run -p fluxrust --locked` se termine seul (moins d'une seconde sur ce poste, ce n'est pas une mesure). Contrôle : dernière ligne de la sortie standard « démonstration complète », code 0. Un écart à l'un des quatre constats donne « démonstration en échec », l'écart sur la sortie d'erreur et le code 1. Ctrl+C donne « arrêt demandé », code 0. Il écrit un dossier neuf `donnees/demonstration/run-<secondes>-<pid>/` sous le dossier courant (ignoré par git depuis la racine) et ne supprime rien : les dossiers s'accumulent, à retirer par le propriétaire. Les lignes `bus N : Actif -> Arrete` de la sortie d'erreur viennent de la `Fabric` : ne rien en exiger.
Un contrôle non lancé se déclare « NON EXÉCUTÉ » avec la raison, jamais « OK ».
Le job Windows de `ci.yml` (compilation seulement) n'est pas repris ici : aucun support Windows promis.

Mesures (D-09a, D-12c, D-15) : hors contrôles, machine au repos, jamais en débogage.

```
cargo test -p fluxrust --release --locked --offline --test mesures -- --ignored --nocapture --test-threads=1 --skip m5_registre_profondeur_limite --skip m8_purge_gros_fichier_a_la_rotation
cargo test -p fluxrust --release --locked --offline --test mesures -- --ignored --nocapture --exact m5_registre_profondeur_limite
cargo test -p fluxrust --release --locked --offline --test mesures -- --ignored --nocapture --exact m7_journal_v2_trames_fd
cargo test -p fluxrust --release --locked --offline --test mesures -- --ignored --nocapture --exact m8_purge_gros_fichier_a_la_rotation
```

Quatre commandes. **Ne jamais retirer `--skip m8_purge_gros_fichier_a_la_rotation` de la première : sans lui, elle lance M8.**
- La première lance tout sauf M5b et M8, M7 compris.
- La deuxième lance M5b seul. Il n'est plus destructif depuis D-11b (plus de SIGABRT). Depuis D-14b (`verifier` linéaire), il ne finit plus sur `etat=limite_de_temps` : il va au bout de ses paliers et finit sur `etat=borne_atteinte_sans_debordement` à 1 024 000 inscriptions, code 0, en 4 s environ (mesure du paquet, machine non isolée). Sa crête mémoire est d'environ 1,2 Go : c'est pourquoi il reste lancé seul.
- La troisième relance M7 seul (journal en format v2, trames FD) : environ une minute.
- La quatrième lance M8 seul (durée de la purge à la rotation). **Il écrit environ 113 Gio par campagne, 16 Gio au plus à la fois, sous `target/tmp` (`CARGO_TARGET_TMPDIR`). Accord du propriétaire exigé avant chaque campagne** (le 22/12/2026 : « pas maintenant »). Avant de le lancer : vérifier l'espace libre par `df`, l'outil n'a pas de garde (D15-04). Après une panique : regarder `target/tmp/d09a-*`, un gros fichier peut y rester (D15-05) ; ne rien supprimer sans l'accord du propriétaire.
`MESURE_REDUITE=1` devant la commande : essai de bout en bout en une vingtaine de secondes. Les lignes portent `reduit=1` et ne sont pas des mesures.
Écrire une mesure : [`readmeIA.md`](readmeIA.md) §7. Rapports : [`docs/reports/mesures/`](docs/reports/mesures/).

## 6. Format d'une tâche (plan §5.1)

Douze champs :
1. ID et titre.
2. But et raison.
3. Rôle et agent.
4. Documents de référence et leur état.
5. Fichiers autorisés et zones interdites.
6. Dépendances et contrats amont.
7. Livrables.
8. Critères d'acceptation.
9. Tests exigés.
10. Niveau d'audit.
11. Branche.
12. Statut, blocages, risque.

Le registre des tâches est le tableau « Backlog » de [`docs/PROJECT_STATUS.md`](docs/PROJECT_STATUS.md).

## 7. Rapport de remise (plan §5.2)

À remettre en fin de tâche, dans ce gabarit (16 champs) :

```
TÂCHE :
RÔLE / AGENT :
COMMIT DE BASE + ÉTAT DE L'ARBRE :
DOCUMENTS DE RÉFÉRENCE :
BRANCHE :
FAIT :
FICHIERS MODIFIÉS :
CONTRATS PUBLICS MODIFIÉS :
TESTS LANCÉS :
RÉSULTATS :
TESTS NON LANCÉS ET POURQUOI :
AUDIT (statut) :
DÉFAUTS CONNUS :
RISQUES :
SUITES :
PROCHAIN RESPONSABLE :
```

## 8. Git en local

- Le dépôt reste local : aucun `push`, quel que soit le remote configuré.
- Aucune identité git n'est configurée : un agent ne lance jamais `git add`, `git commit` ni `git config`.
- Le coordinateur commite seulement après accord du propriétaire, qui fournit l'identité.
- Tant que le travail n'est pas commité : un seul arbre de travail, pas de worktree. Le coordinateur donne à chaque rédacteur des fichiers disjoints ; deux agents n'écrivent jamais le même fichier.
- Dès que les commits sont possibles (plan §6) :
  - branches `feat/`, `fix/`, `test/`, `docs/` suivies de `<zone>-<tâche>` ;
  - un worktree par tâche indépendante ;
  - fusion par le coordinateur seulement, avec les contrôles de la section 5 avant et après.
- Message de commit au style de l'historique (`journal: …`, `docs: …`), en français.

## 9. Changement de contrat (plan §4.2)

Tout changement de type public, de trait, de format de persistance, de manifeste, de droit ou d'API entre crates passe par un ADR `docs/decisions/ADR-NNNN-titre.md`.
Sections : contexte, décision, alternatives rejetées, conséquences, points ouverts. Statuts : `Proposé`, `Accepté`, `Remplacé`.
Exemples : [`docs/decisions/ADR-0001-domaines-de-panne-et-droits.md`](docs/decisions/ADR-0001-domaines-de-panne-et-droits.md) ; format du journal : [`docs/JOURNAL_STORAGE_SPEC.md`](docs/JOURNAL_STORAGE_SPEC.md).
Pas de changement silencieux. Spécification incomplète ou contradictoire : s'arrêter et poser la question.

## 10. Audits (plan §7.1.1, §7.2)

| Niveau | Portée | Exigence | Exemple du dépôt |
|---|---|---|---|
| 0 | Documents, exemples, métadonnées | Relecture par l'auteur ; liens et commandes vérifiés | ce fichier |
| 1 | Code sans effet sur un contrat, un cycle de vie ou une durabilité | Relecture indépendante du diff ; tests ciblés | le démonstrateur, `crates/app/src/main.rs` (D-08d) |
| 2 | Cycle de vie, concurrence, durabilité du journal, limites de ressources, API publique | Relecture spécialisée indépendante ; tests des chemins d'erreur | `crates/journal` ; `superviser` dans `crates/app` (B-13) |
| 3 | Frontière de droits, isolation, opération privilégiée | Relecture indépendante ; analyse de menace ; accord du propriétaire | ADR des domaines de panne et de droits (B-07) |

Statuts d'audit : `PONYTAIL` (lancé, résultat joint), `MANUAL_FALLBACK`, `NOT_RUN`, `NOT_RUN_UNAVAILABLE`.
Un repli manuel n'est jamais présenté comme un audit ponytail. Invocation et liste de contrôle : [`docs/AI_AGENT_PROTOCOL.md`](docs/AI_AGENT_PROTOCOL.md).

Chaque audit enregistre :
- date, commit et état de l'arbre, périmètre, relecteur ;
- constats, avec gravité : Critique, Haute, Moyenne, Basse, Info ;
- statut de chaque constat : `OPEN`, `IN_PROGRESS`, `FIXED`, `RETESTED`, `ACCEPTED_WITH_RATIONALE`, `BLOCKED`.

Lieu : `docs/reports/audits/`. Premier audit : `docs/reports/audits/2026-12-21-phase-b.md`. Base de départ : [`docs/reports/PHASE_A_BASELINE.md`](docs/reports/PHASE_A_BASELINE.md).

## 11. Blocage ou doute

S'arrêter, écrire la question dans le rapport de remise, ne rien inventer.
Statuts d'exigence dans [`docs/SDK_REQUIREMENTS.md`](docs/SDK_REQUIREMENTS.md) : `DECIDED`, `PROVISIONAL`, `OPEN`.

## 12. Fin de tâche

- [ ] Contrôles de la section 5 lancés (ou déclarés « NON EXÉCUTÉ »).
- [ ] Tests ajoutés pour toute nouvelle logique.
- [ ] Docs agents mises à jour dans le même changement (plan §10.3).
- [ ] Rapport de remise (section 7) rendu.
- [ ] Statut mis à jour par le coordinateur dans `docs/PROJECT_STATUS.md`.
