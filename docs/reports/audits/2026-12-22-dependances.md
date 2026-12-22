# Audit — sécurité des dépendances (22/12/2026)

Revue des crates externes verrouillés dans `Cargo.lock` et de l'usage que notre code en fait. Dépôt à `924f153`, branche `main`. Relecteur : Fable. Statut de la relecture : `MANUAL_FALLBACK`.

**Limite principale.** Tout est fait **sans réseau** : ni `cargo-audit`, ni `cargo-deny`, ni base RustSec locale (`~/.cargo/advisory-db` absent). Le croisement avec les avis de sécurité (§3) repose sur la mémoire du relecteur, qui a une date limite (mi-2026) et n'est pas une base à jour. Chaque conclusion du §3 vaut donc « selon la connaissance du relecteur, non vérifié contre la base RustSec du jour ». Plusieurs versions verrouillées sont plus récentes que ce que le relecteur connaît (§3.1) : pour elles, il ne peut rien conclure.

Aucun fichier de code n'a été modifié. Rien n'a été supprimé.

## 1. Résumé

| ID | Gravité | Constat (résumé) | Statut |
|---|---|---|---|
| DEP-01 | Moyenne — FIXED par D-16 (SQLite 3.54.1, §9) | SQLite embarqué en **3.46.0** (mai 2024), antérieur aux corrections d'au moins cinq CVE connues du relecteur. Exposition : seulement si un fichier `.db` fabriqué par un tiers est ouvert (capture ou rejeu). Notre SQL n'appelle aucune fonction touchée | OPEN (correction : monter `rusqlite`, réseau requis) |
| DEP-02 | Moyenne | Aucun contrôle outillé des avis de sécurité, ni ici ni dans la CI. Les versions récentes (tokio 1.54.2, libc 0.2.191, mio 1.2.6, syn 3…) dépassent la connaissance du relecteur | OPEN (réseau requis) |
| DEP-03 | Basse | Actions GitHub épinglées par étiquette mobile (`@v4`, `@v2`) ou par branche (`dtolnay/rust-toolchain@stable`), pas par hash | OPEN |
| DEP-04 | Basse | Les fonctions publiques du journal qui prennent un chemin libre (`Journal::ouvrir`, `ouvrir_lecture`, `enregistrer`, `rejouer`, `rejouer_bus`) ne valident pas le nom, suivent les liens symboliques et acceptent un chemin `file:` (URI SQLite). Seuls les modules passent par `nom_valide` | OPEN (à documenter ou à durcir) |
| DEP-05 | Basse | Le dossier des bases est créé avec les droits par défaut (`create_dir_all`, umask 022 ici, donc 0755) : les fichiers sont en 0600, mais leurs noms restent visibles | OPEN |
| DEP-06 | Basse | `#![forbid(unsafe_code)]` posé sur les trois packs seulement. `core`, `runtime`, `journal` et `app` n'ont aucun `unsafe`, mais rien ne l'interdit | OPEN |
| DEP-07 | Note | Doublon `syn` 2.0.119 et 3.0.10 dans `Cargo.lock`. Sur Linux, seul `syn` 3 est compilé | NOTE |
| DEP-08 | Note | 14 des 43 crates ne sont pas compilés sur Linux (wasm, Windows, UEFI). Les sources de `wasi` ne sont pas sur ce poste : licence et contenu non lus | NOTE |
| DEP-09 | Note | Licences : toutes permissives. `r-efi` propose la LGPL parmi trois choix (MIT retenu). `crates/app`, `core`, `journal`, `runtime` n'ont pas de champ `license` dans leur `Cargo.toml` | NOTE |
| DEP-10 | Note | `ahash` compilé sans graine aléatoire (`runtime-rng` absent). Sans effet ici : la table ne sert qu'au cache de requêtes de `rusqlite`, dont les clés sont notre propre SQL | NOTE |

Aucun constat bloquant.

## 2. Inventaire

### 2.1 Commandes

Variables pour toutes les commandes `cargo` :

```
TMPDIR=/home/erepar/IA/FluxRust/.claude/worktrees/adr5/t-main-tmp
CARGO_TARGET_DIR=/home/erepar/IA/FluxRust/.claude/worktrees/adr5/t-main
```

```
cargo tree --workspace --locked --offline -e normal,build
cargo tree --workspace --locked --offline -e dev
cargo tree --workspace --locked --offline -e features,normal,build -p journal
cargo tree --workspace --locked --offline -d
cargo tree --workspace --locked --offline --target all -d      # échoue, voir DEP-08
grep -c '^\[\[package\]\]' Cargo.lock                           # 50 : 43 externes + 7 du dépôt
grep -E '^source' Cargo.lock | sort | uniq -c                   # 43, tous crates.io
```

Outils : `cargo 1.100.1`, `rustc 1.100.1`.

### 2.2 Faits vérifiés

- `Cargo.lock` est suivi par git (`git ls-files Cargo.lock`) et cohérent avec les manifestes : `cargo tree --locked` passe.
- Les 43 crates externes viennent tous de `registry+https://github.com/rust-lang/crates.io-index`. Aucune dépendance git ni chemin externe.
- **Empreintes** : le SHA-256 de chaque archive `~/.cargo/registry/cache/*/<nom>-<version>.crate` a été recalculé et comparé au `checksum` de `Cargo.lock`. 42 identiques, 0 différente, 1 absente (`wasi`).
- Dépendances directes : `tokio` (tous les crates) et `rusqlite` (`journal` seul). Les dépendances de test n'ajoutent aucun crate : seulement la fonctionnalité `test-util` de `tokio`.
- 29 crates sont compilés sur Linux, dont 5 seulement pour les scripts de construction (`cc`, `find-msvc-tools`, `shlex`, `pkg-config`, `vcpkg`) et 1 pour un script de construction d'`ahash` (`version_check`). Macros procédurales compilées : `tokio-macros` seul (avec `proc-macro2`, `quote`, `syn` 3, `unicode-ident`).
- Scripts `build.rs` exécutés sur Linux : `ahash`, `libc`, `libsqlite3-sys`, `proc-macro2`, `quote`, `zerocopy`. Lus par `grep -nE 'Command::new|TcpStream|http|curl|fs::(write|remove|copy)'` : ils lancent `rustc` (détection de version ou essai de compilation) et, pour `libsqlite3-sys`, le compilateur C sur `sqlite3.c`. Aucun accès réseau trouvé. Lecture par motif, pas ligne à ligne.

### 2.3 Tableau

Colonne `unsafe` : nombre d'occurrences du mot `unsafe` dans les `.rs` du crate, hors `tests`, `benches`, `examples` (`grep -rIoE '\bunsafe\b'`). C'est un compte brut, commentaires compris : il indique un ordre de grandeur, pas un nombre de blocs.

Compilés sur Linux :

| Crate | Version | Rôle | `build.rs` | `unsafe` | Licence |
|---|---|---|---|---|---|
| tokio | 1.54.2 | exécuteur asynchrone (direct) | non | 1085 | MIT |
| tokio-macros | 2.7.2 | `#[tokio::main]`, `#[tokio::test]` (macro) | non | 0 | MIT |
| mio | 1.2.6 | epoll pour tokio (`signal`) | non | 164 | MIT |
| signal-hook-registry | 1.4.9 | capteurs de signal pour tokio | non | 38 | MIT OR Apache-2.0 |
| libc | 0.2.191 | liaisons vers la libc | oui | 810 | MIT OR Apache-2.0 |
| errno | 0.3.15 | lecture d'`errno` | non | 12 | MIT OR Apache-2.0 |
| pin-project-lite | 0.2.19 | projection de `Pin` | non | 16 | Apache-2.0 OR MIT |
| rusqlite | 0.32.1 | accès SQLite (direct, `journal`) | non | 346 | MIT |
| libsqlite3-sys | 0.30.1 | SQLite 3.46.0 en C et ses liaisons | oui | 2416 | MIT |
| hashlink | 0.9.1 | cache LRU des requêtes préparées | non | 81 | MIT OR Apache-2.0 |
| hashbrown | 0.14.5 | table de hachage de `hashlink` | non | 326 | MIT OR Apache-2.0 |
| ahash | 0.8.17 | fonction de hachage de `hashbrown` | oui | 22 | MIT OR Apache-2.0 |
| zerocopy | 0.8.66 | conversions d'octets pour `ahash` | oui | 607 | BSD-2-Clause OR Apache-2.0 OR MIT |
| once_cell | 1.21.4 | initialisation paresseuse (`ahash`) | non | 51 | MIT OR Apache-2.0 |
| cfg-if | 1.0.5 | macro de configuration | non | 0 | MIT OR Apache-2.0 |
| bitflags | 2.13.2 | drapeaux (`OpenFlags`) | non | 3 | MIT OR Apache-2.0 |
| smallvec | 1.16.7 | petit vecteur (`rusqlite`) | non | 86 | MIT OR Apache-2.0 |
| fallible-iterator | 0.3.0 | itérateur faillible (`rusqlite`) | non | 0 | MIT/Apache-2.0 |
| fallible-streaming-iterator | 0.1.9 | idem | non | 0 | MIT/Apache-2.0 |
| proc-macro2 | 1.0.107 | macros (construction) | oui | 6 | MIT OR Apache-2.0 |
| quote | 1.0.47 | macros (construction) | oui | 0 | MIT OR Apache-2.0 |
| syn | 3.0.10 | analyse de Rust pour `tokio-macros` | non | 97 | MIT OR Apache-2.0 |
| unicode-ident | 1.0.27 | tables Unicode pour `syn` | non | 2 | (MIT OR Apache-2.0) AND Unicode-3.0 |
| cc | 1.15.0 | lance le compilateur C (construction) | non | 36 | MIT OR Apache-2.0 |
| find-msvc-tools | 0.1.18 | dépendance de `cc` (construction) | non | 66 | MIT OR Apache-2.0 |
| shlex | 2.0.1 | découpe d'arguments pour `cc` (construction) | non | 7 | MIT OR Apache-2.0 |
| pkg-config | 0.3.34 | construction de `libsqlite3-sys` (non appelé avec `bundled`, sauf variable `LIBSQLITE3_SYS_USE_PKG_CONFIG`) | non | 0 | MIT OR Apache-2.0 |
| vcpkg | 0.2.15 | idem, Windows | non | 0 | MIT/Apache-2.0 |
| version_check | 0.9.5 | construction d'`ahash` | non | 0 | MIT/Apache-2.0 |

Dans `Cargo.lock` mais **non compilés sur Linux** (absents de `cargo tree` pour la cible du poste) :

| Crate | Version | Pourquoi il est verrouillé | `build.rs` | `unsafe` | Licence |
|---|---|---|---|---|---|
| getrandom | 0.4.4 | `ahash`, fonctionnalité `runtime-rng` non activée | oui | 114 | MIT OR Apache-2.0 |
| zerocopy-derive | 0.8.66 | `zerocopy`, fonctionnalité `derive` non activée | non | 819 | BSD-2-Clause OR Apache-2.0 OR MIT |
| syn | 2.0.119 | `zerocopy-derive` | non | 78 | MIT OR Apache-2.0 |
| windows-sys | 0.61.2 | `tokio`, `mio`, `errno` sous Windows | non | 12530 | MIT OR Apache-2.0 |
| windows-link | 0.2.1 | `windows-sys` | non | 0 | MIT OR Apache-2.0 |
| wasi | 0.11.1+wasi-snapshot-preview1 | `mio` sous WASI | non lu | non lu | **non lue** (sources absentes) |
| r-efi | 7.2.0 | `getrandom` sous UEFI | non | 349 | MIT OR Apache-2.0 OR LGPL-2.1-or-later |
| js-sys | 0.3.107 | `getrandom` sous wasm | non | 37 | MIT OR Apache-2.0 |
| wasm-bindgen | 0.2.130 | idem | oui | 141 | MIT OR Apache-2.0 |
| wasm-bindgen-macro | 0.2.130 | idem | non | 0 | MIT OR Apache-2.0 |
| wasm-bindgen-macro-support | 0.2.130 | idem | non | 61 | MIT OR Apache-2.0 |
| wasm-bindgen-shared | 0.2.130 | idem | oui | 0 | MIT OR Apache-2.0 |
| bumpalo | 3.20.4 | `wasm-bindgen-macro-support` | non | 239 | MIT OR Apache-2.0 |
| rustversion | 1.0.23 | `wasm-bindgen` | oui | 1 | MIT OR Apache-2.0 |

### 2.4 Licences (DEP-09)

- Fait : aucune licence copyleft imposée. 41 crates sont sous MIT, Apache-2.0 ou les deux au choix.
- `r-efi` : `MIT OR Apache-2.0 OR LGPL-2.1-or-later`. Le `OR` laisse le choix : MIT convient. Non compilé sur Linux.
- `unicode-ident` : `(MIT OR Apache-2.0) AND Unicode-3.0`. La licence Unicode-3.0 est permissive (mention à conserver).
- `zerocopy`, `zerocopy-derive` : BSD-2-Clause au choix, permissive.
- `wasi` : licence non lue. Selon la connaissance du relecteur : `Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT`. Non vérifié.
- SQLite lui-même (le C dans `libsqlite3-sys`) est dans le domaine public.
- Notre dépôt : `LICENSE` à la racine (MIT). Les trois packs déclarent `license = "MIT"` ; `crates/app`, `core`, `journal`, `runtime` ne déclarent rien. Sans effet tant que rien n'est publié sur crates.io.

### 2.5 Doublons (DEP-07, DEP-08)

- `syn` 2.0.119 et 3.0.10. `tokio-macros` et `wasm-bindgen-macro-support` demandent `syn` 3 ; `zerocopy-derive` demande `syn` 2. Sur Linux, `zerocopy-derive` n'est pas compilé : un seul `syn` dans la compilation. `cargo tree -d` rend « nothing to print ».
- `cargo tree --target all` échoue hors ligne : `failed to download wasi v0.11.1+wasi-snapshot-preview1`. Conséquence : une compilation pour WASI ne peut pas se faire sur ce poste sans réseau, et les doublons des autres cibles ne sont lus que dans `Cargo.lock`.

## 3. Avis de sécurité connus

Rappel : tout ce paragraphe est **selon la connaissance du relecteur, non vérifié contre la base RustSec du jour**.

### 3.1 Crates Rust

| Crate | Version | Avis connus du relecteur | Conclusion (selon la connaissance du relecteur, non vérifié contre la base RustSec du jour) |
|---|---|---|---|
| tokio | 1.54.2 | RUSTSEC-2025-0023 (canal `broadcast`, corrigé en 1.44.2 et rétroportages), RUSTSEC-2023-0005 (`ReadHalf::unsplit`), RUSTSEC-2023-0001 (tubes nommés Windows), avis de 2021 | Version postérieure à toutes les corrections connues. **Version plus récente que la connaissance du relecteur** : rien ne peut être dit des avis publiés depuis. `broadcast` est utilisé (`crates/core/src/lib.rs`) |
| rusqlite | 0.32.1 | RUSTSEC-2020-0014, RUSTSEC-2021-0128 (corrigés avant 0.26.2) | Non concerné. Version d'août 2024, plusieurs versions de retard |
| libsqlite3-sys | 0.30.1 | RUSTSEC-2022-0090 (CVE-2022-35737, corrigé en 0.25.1) | Non concerné par l'avis sur le crate. Le SQLite embarqué a ses propres CVE : §3.2 |
| hashbrown | 0.14.5 | RUSTSEC-2024-0402 (0.15.0 seule, sérialisation `borsh`) | Non concerné |
| ahash | 0.8.17 | Aucun avis de sécurité connu sur la série 0.8 (des versions retirées, sans faille) | Rien de connu. Voir DEP-10 |
| zerocopy | 0.8.66 | RUSTSEC-2023-0074 (corrigé en 0.7.31) | Non concerné. Version plus récente que la connaissance du relecteur |
| getrandom | 0.4.4 | Aucun | Non compilé sur Linux |
| libc | 0.2.191 | Aucun avis de sécurité connu (des versions retirées) | Rien de connu. Version plus récente que la connaissance du relecteur |
| mio | 1.2.6 | RUSTSEC-2024-0019 (tubes nommés Windows, corrigé en 0.8.11) | Non concerné. Version plus récente que la connaissance du relecteur |
| signal-hook-registry | 1.4.9 | Aucun | Rien de connu |
| smallvec | 1.16.7 | RUSTSEC-2019-0009, 2019-0012, 2021-0003 (corrigés avant 1.6.1) | Non concerné |
| shlex | 2.0.1 | RUSTSEC-2024-0006 (corrigé en 1.3.0) | Non concerné. Construction seulement. Série 2 inconnue du relecteur |
| bumpalo | 3.20.4 | RUSTSEC-2022-0078 (corrigé en 3.11.1) | Non concerné, non compilé sur Linux |
| les autres | — | Aucun avis de sécurité connu | Rien de connu |

Versions dont le relecteur ne connaît pas l'existence à sa date limite, et pour lesquelles l'absence d'avis connu ne prouve rien : `tokio` 1.54.2, `tokio-macros` 2.7.2, `libc` 0.2.191, `mio` 1.2.6, `syn` 3.0.10, `shlex` 2.0.1, `zerocopy` 0.8.66, `r-efi` 7.2.0, `smallvec` 1.16.7, `signal-hook-registry` 1.4.9, `wasm-bindgen` 0.2.130. C'est le cœur de DEP-02.

### 3.2 SQLite embarqué (DEP-01)

Fait vérifié :

```
grep -E '#define SQLITE_(VERSION|SOURCE_ID)\b' \
  ~/.cargo/registry/src/index.crates.io-6f17d22bba15001f/libsqlite3-sys-0.30.1/sqlite3/sqlite3.h
#define SQLITE_VERSION        "3.46.0"
#define SQLITE_SOURCE_ID      "2024-05-23 13:25:27 96c92aba…"
```

SQLite **3.46.0**, du 23 mai 2024. Options de compilation lues dans `libsqlite3-sys-0.30.1/build.rs` (lignes 122 à 137) : `ENABLE_FTS3`, `ENABLE_FTS5`, `ENABLE_JSON1`, `ENABLE_RTREE`, `ENABLE_DBSTAT_VTAB`, `ENABLE_LOAD_EXTENSION=1`, `USE_URI`, `SOUNDEX`, `ENABLE_API_ARMOR`, `DEFAULT_FOREIGN_KEYS=1`, `THREADSAFE=1`. Ces modules sont donc **dans le binaire**, même si notre code ne les appelle pas.

CVE connues du relecteur qui touchent 3.46.0 (selon la connaissance du relecteur, non vérifié contre la base RustSec ni contre la liste CVE du jour ; d'autres ont pu paraître depuis) :

| CVE | Corrigée en | Objet | Fonction en cause appelée par notre SQL ? |
|---|---|---|---|
| CVE-2025-6965 | 3.50.2 | corruption mémoire quand une requête a plus de termes d'agrégat que de colonnes disponibles | Non. Il faut du SQL choisi par l'attaquant |
| CVE-2025-29087 | 3.49.1 | débordement d'entier dans `concat_ws()` avec un séparateur très long (3.44.0 à 3.49.0) | Non. `concat_ws` est présent dans le binaire (`sqlite3.c` ligne 131285), jamais appelé |
| CVE-2025-3277 | 3.49.1 | débordement dans `concat_ws()`, même famille | Non |
| CVE-2025-29088 | 3.49.1 | `sqlite3_db_config` avec une valeur trop grande pour `SQLITE_DBCONFIG_LOOKASIDE` | Non. Notre code n'appelle pas `db_config` (`grep -nE 'DbConfig\|set_db_config' crates/journal/src/lib.rs` : rien) |
| CVE-2025-7709 | 3.50.3 | débordement d'entier dans FTS5 | Non. Aucune table FTS créée ni lue |

Non concernées, vérifié par la version : CVE-2022-35737 (corrigée en 3.39.2), CVE-2023-7104 (3.43.2), CVE-2024-0232 (3.43.2), CVE-2025-7458 (touche 3.39.2 à 3.41.1).

**Exposition du journal.**

Faits (lecture de `crates/journal/src/lib.rs`) :
- `rusqlite` n'a que la fonctionnalité `bundled` (plus `modern_sqlite`, qu'elle entraîne). `load_extension`, `functions`, `vtab`, `hooks`, `serialize`, `backup`, `blob` ne sont **pas** activées. Le chargement d'extension est compilé dans le C, mais désactivé par défaut à l'exécution et hors de portée depuis Rust.
- Le SQL écrit : `CREATE TABLE`, `CREATE INDEX`, `ALTER TABLE … ADD COLUMN`, `INSERT`, `SELECT`, `UPDATE`, et les `PRAGMA` `journal_mode`, `synchronous`, `user_version`, `table_info`, `wal_checkpoint`. Aucun FTS, JSON, R-Tree, `ATTACH`, `concat_ws`, ni agrégat exotique.
- Les valeurs venues de l'extérieur (flux, cause, niveau, état, trames) passent toutes par des paramètres liés (`params![…]`). Voir §4.3.

Conclusion : avec nos propres fichiers, aucune des cinq CVE n'est atteignable.

Hypothèse (non testée) : un fichier `.db` **fabriqué par un tiers** peut porter son propre SQL, dans un déclencheur (exécuté à nos `INSERT`) ou dans une vue nommée `trames` (exécutée à nos `SELECT` ; `PRAGMA table_info` rend aussi les colonnes d'une vue, donc `controler` ne la distinguerait pas d'une table). Ce SQL pourrait appeler `concat_ws`, un agrégat ou FTS5 et atteindre les CVE ci-dessus. Les essais du dépôt posent déjà des déclencheurs dans un fichier (`DROP TRIGGER panne`), ce qui montre que le journal les exécute. Deux chemins y mènent :
- le rejeu d'un fichier reçu d'ailleurs (`rejouer`, `rejouer_bus`, `module_rejeu`) ;
- un fichier déposé à l'avance dans le dossier des bases sous le nom du jour, par quelqu'un qui peut y écrire.

Les deux demandent un accès que le cahier ne donne à personne d'autre que l'exploitant. D'où la gravité moyenne et non haute.

## 4. Surface d'usage dans notre code

### 4.1 Fonctionnalités activées (fait)

- `tokio` : `rt-multi-thread`, `macros`, `time`, `sync`, `signal` ; `test-util` en test seulement. **Pas** de `net`, `fs`, `process`, `io-util`, `io-std`. `signal` entraîne `mio` avec `net`, `os-ext`, `os-poll`, `libc`, `signal-hook-registry` : `mio/net` est compilé, mais notre code n'ouvre aucune socket.
- `rusqlite` : `bundled` (donc `modern_sqlite`). `libsqlite3-sys` : `bundled`, `bundled_bindings`, `cc`, `pkg-config`, `vcpkg`, `min_sqlite_version_3_14_0`.
- `hashbrown` : `ahash`, `inline-more`. `ahash` sans fonctionnalité par défaut. `zerocopy` : `simd`. `once_cell` : `alloc`, `race`.

### 4.2 `unsafe` dans nos crates (fait)

```
grep -rnE '\bunsafe\b' --include='*.rs' crates packs        # aucune ligne
grep -rnE 'unsafe_code' --include='*.rs' crates packs
packs/modele/src/lib.rs:6:#![forbid(unsafe_code)]
packs/pico-requete/src/lib.rs:29:#![forbid(unsafe_code)]
packs/pico-liaison/src/lib.rs:27:#![forbid(unsafe_code)]
```

Aucun `unsafe` dans les 33 775 lignes du dépôt. L'interdiction n'est écrite que dans les packs (DEP-06). Un `Box::leak` existe dans un test du journal (ligne 7833) : sûr, test seulement.

### 4.3 Injection SQL (fait)

Quatre requêtes sont construites par `format!` dans le code hors test. Toutes n'insèrent que des constantes du code :

| Ligne (`crates/journal/src/lib.rs`) | Ce qui est inséré | Origine |
|---|---|---|
| 445 | `{colonnes}` | deux littéraux choisis par la version du fichier |
| 818 | `{nom} {definition}` | tableau constant `AJOUTS_V2` (ligne 46) |
| 850 | `{VERSION_SCHEMA}` | constante entière |
| — | (les autres `format!` produisent des messages d'erreur ou des noms de fichier, pas du SQL) | — |

Les noms de flux, les causes, les niveaux, les états et les trames sont liés par `params![…]`. Aucune concaténation de texte extérieur dans du SQL. Les `format!` de SQL restants sont dans les tests.

Les textes **relus** dans un fichier (niveau, état, cause) sont comparés à une liste fermée et rendent `ErreurJournal::Schema` sinon (lignes 131, 162, 217) : pas de panique sur un texte inattendu.

### 4.4 Chemins de fichiers

Faits :
- `nom_valide` (`crates/core/src/manifeste.rs:84`) n'accepte que les lettres et chiffres ASCII, `-` et `_`, refuse le nom vide et une fin en `-AAAA-MM-JJ`. Donc ni `/`, ni `.`, ni `..`, ni octet nul, ni caractère hors ASCII. Testé (`nom_valide_suit_la_regle`, `nom_valide_refuse_une_fin_en_date`).
- Il est appelé par `Dossier::fichier` (ligne 296), `module_enregistreur` (2705) et `module_rejeu` (2766), et par le registre et le bus pour les noms d'instance, de bus, d'espace et de lien. Un test vérifie qu'un nom `../…` ne crée rien hors de l'espace (`module_enregistreur_refuse_un_nom_de_fichier_invalide`).
- `purger` (ligne 2083) : ne supprime qu'un fichier dont le nom est **exactement** celui que `fichier_du_jour` produit (comparaison octet pour octet, `jour_exact_du_fichier`), lu par `read_dir` dans le dossier de la base. Il contrôle `symlink_metadata` et laisse tout ce qui n'est pas un fichier ordinaire, garde le fichier si une annexe `-wal` ou `-shm` existe, et `remove_file` sur un lien ne retire que le lien. Aucune suppression récursive. C'est le seul `remove_file` hors test.
- Fichier neuf créé en 0600 (ligne 327, Unix seulement).
- Le binaire `app` n'a aucun argument de ligne de commande : le dossier est `<dossier courant>/donnees/demonstration/run-<secondes>-<pid>` (`main.rs:720`), le nom de fichier est le littéral `"demonstration"`.

Constats :
- **DEP-04.** Les fonctions publiques `Journal::ouvrir`, `Journal::ouvrir_lecture`, `enregistrer`, `rejouer(chemin)` et `rejouer_bus(chemin)` prennent un chemin libre et ne passent pas par `nom_valide` : c'est l'appelant qui répond du chemin. Trois effets à connaître :
  - l'ouverture suit les liens symboliques (`OpenOptions` sans `O_NOFOLLOW`, puis SQLite). Un lien posé à l'avance sous le nom du jour détourne l'écriture. Il faut pouvoir écrire dans le dossier ;
  - SQLite est compilé avec `SQLITE_USE_URI` et `rusqlite` ouvre avec `SQLITE_OPEN_URI` (`rusqlite-0.32.1/src/lib.rs:1239`) : un chemin qui commence par `file:` est lu comme une URI, avec ses paramètres (`?mode=`, `?immutable=`). Hypothèse non testée ici ;
  - `":memory:"` est un chemin spécial, voulu et documenté.
  Aujourd'hui, aucun appelant du dépôt ne passe un chemin venu de l'extérieur.
- **DEP-05.** `Dossier::ouvrir` fait `create_dir_all` sans fixer les droits : 0755 avec l'umask du poste (022). Les bases sont illisibles pour les autres comptes, mais les noms (`<module>-AAAA-MM-JJ.db`) se listent.
- Course entre contrôle et action dans `purger` (`symlink_metadata` puis `remove_file`) : sans conséquence, la suppression ne suit pas les liens.

### 4.5 Processus, réseau, environnement (fait)

```
grep -rnE 'std::process|Command::|std::net|tokio::net|TcpListener|UdpSocket|UnixListener|std::env|env!\(' \
  --include='*.rs' crates packs
```

- `std::process` : seulement `ExitCode` et `process::id()` (nom de dossier). **Aucun lancement de programme.**
- Réseau : **aucun**. Ni `std::net`, ni `tokio::net`. Aucun port ouvert.
- Environnement : `current_dir()` dans `main.rs:720` ; `temp_dir()` dans les tests ; `MESURE_REDUITE` et `CARGO_TARGET_TMPDIR` dans `crates/app/tests/mesures.rs`. Aucune variable d'environnement lue par le code livré.
- À la construction : `LIBSQLITE3_SYS_USE_PKG_CONFIG` (lue par le `build.rs` de `libsqlite3-sys`, ligne 50) ferait lier le SQLite du système à la place du 3.46.0 embarqué. Non posée sur ce poste, non posée dans la CI.

### 4.6 CI (`.github/workflows/ci.yml`)

Faits :
- `--locked` sur `cargo check`, `cargo test`, `cargo clippy`, `cargo doc` des trois tâches. `cargo fmt` n'en a pas besoin.
- `permissions: contents: read` au niveau du fichier. Aucun secret utilisé. Déclencheurs : `push`, `pull_request`, `workflow_dispatch` ; pas de `pull_request_target`.
- La CI n'a jamais tourné (dépôt local, voir `docs/INDEX.md`).

Constats :
- **DEP-03.** `actions/checkout@v4` et `Swatinem/rust-cache@v2` sont des étiquettes mobiles ; `dtolnay/rust-toolchain@stable` et `@1.89` sont des **branches**. Aucune n'est épinglée par hash. Un dépôt d'action compromis changerait le code exécuté sans changement chez nous. Risque borné par `contents: read` et l'absence de secret.
- **DEP-02.** Aucune étape `cargo audit` ni `cargo deny` ; pas de `deny.toml`.

### 4.7 DEP-10 — `ahash` sans graine aléatoire

Fait : `hashbrown` 0.14.5 demande `ahash` avec `default-features = false`, donc sans `runtime-rng` (`getrandom` n'est pas compilé). Selon la connaissance du relecteur, `ahash` retombe alors sur des clés fixes, ce qui affaiblit la résistance aux collisions provoquées. Sans effet ici : `hashbrown` ne sert qu'à `hashlink`, le cache des requêtes préparées de `rusqlite`, dont les clés sont les textes SQL de notre code.

## 5. Recommandations

Bloquant : aucune.

Moyen :
1. **DEP-01** — monter `rusqlite` à une version qui embarque SQLite 3.50.4 ou plus récent. Demande un téléchargement et une relecture de niveau journal (l'API de `rusqlite` a changé entre 0.32 et les versions suivantes). En attendant, écrire dans le README que le rejeu ne doit ouvrir que des fichiers produits par FluxRust.
2. **DEP-02** — lancer `cargo audit` une fois avec réseau, puis l'ajouter à la CI.

Faible :
3. **DEP-03** — épingler les quatre actions par hash de commit, la version en commentaire.
4. **DEP-04** — au choix : documenter que le chemin des fonctions publiques est de confiance, ou refuser un chemin `file:` et un lien symbolique à l'ouverture. Durcissement possible en complément de DEP-01 : `PRAGMA trusted_schema = OFF` et `SQLITE_DBCONFIG_DEFENSIVE` à l'ouverture (ne ferme pas les CVE du §3.2, réduit ce qu'un fichier fabriqué peut faire).
5. **DEP-05** — créer le dossier des bases en 0700.
6. **DEP-06** — `#![forbid(unsafe_code)]` dans `core`, `runtime`, `journal` et `app` : une ligne par crate, aucun `unsafe` à retirer.

Notes : DEP-07 à DEP-10, aucune action.

## 6. Ce qui demande un téléchargement

Non fait, impossible hors ligne :
- cloner la base RustSec (`https://github.com/RustSec/advisory-db`) ;
- `cargo install cargo-audit --locked`, puis `cargo audit` : avis de sécurité, crates retirés (`yanked`), crates non maintenus ;
- `cargo install cargo-deny --locked`, puis `cargo deny check advisories licenses bans sources` : la même chose, plus les licences et les doublons, avec un `deny.toml` à écrire ;
- vérifier la liste CVE de SQLite du jour (`https://www.sqlite.org/cves.html`) pour 3.46.0 ;
- récupérer `wasi` pour lire sa licence et faire tourner `cargo tree --target all` ;
- connaître les versions courantes de `rusqlite` et le SQLite qu'elles embarquent (`cargo update --dry-run`).

## 7. Non vérifié

- Tout le §3 : mémoire du relecteur, pas une base.
- Les crates retirés (`yanked`) et non maintenus : l'index n'a pas été consulté.
- Le code des 43 crates n'a pas été relu : seuls les manifestes, les `build.rs` (par motif) et les comptes d'`unsafe` l'ont été.
- Les empreintes prouvent que les archives locales sont celles que `Cargo.lock` désigne, pas que crates.io servait le bon contenu le jour du verrouillage.
- Les hypothèses du §3.2 (vue ou déclencheur dans un fichier fabriqué) et du §4.4 (chemin `file:`) : raisonnées, pas essayées. Aucun test n'a été écrit (consigne : aucun code).
- Les cibles Windows et wasm : arbre non calculable hors ligne.
- La CI : jamais exécutée.

## 8. Contrôle outillé `cargo audit` (22/12/2026, après accord du propriétaire)

Le propriétaire a autorisé le téléchargement le 22/12/2026. Les sections 1 à 7 ont été écrites avant, sans réseau ; cette section les complète et prime sur elles en cas d'écart.

**Outil :** `cargo-audit` 0.23.0, installé par `cargo install cargo-audit --locked` dans `~/.cargo/bin`.

**Base :** RustSec, 1 683 avis, clonée dans `~/.cargo/advisory-db`.

**Commande :** `cargo audit`, lancée à la racine, à `924f153`. Elle a examiné 50 crates de `Cargo.lock`.

**Résultat :** 1 vulnérabilité, aucun avertissement. Aucun crate n'est signalé comme retiré (`yanked`) ou non maintenu.

| Avis | Crate | Gravité | Correction |
|---|---|---|---|
| RUSTSEC-2026-0459 (CVE-2026-119375, GHSA-72w2-rjgg-q729), publié le 30/10/2026 | `libsqlite3-sys` 0.30.1, SQLite 3.46.0 embarqué | 6,8, moyenne (CVSS 4.0, accès local, interaction requise) | `libsqlite3-sys` >= 0.39.0 (SQLite 3.54.0), livré avec `rusqlite` 0.41 |

**L'avis.** Avant 3.54.0, SQLite peut rendre de la mémoire de page non initialisée. Cela arrive quand une base est ouverte avec un `-wal` voisin dont la taille de page diffère de celle de la base. Une paire de fichiers fabriquée exprès peut donc faire lire au processus des octets périmés de sa propre mémoire.

**Exposition de FluxRust.** Elle est plus directe que celle des CVE de la §3.2, car le journal travaille en mode WAL.

- **Nos propres bases ne sont pas exposées.** L'enregistreur les écrit seul, avec une taille de page constante.
- **Un fichier déposé par un tiers est exposé.** C'est le cas d'un `.db` accompagné de son `-wal`, ouvert par `rejouer(chemin)`, `Journal::ouvrir_lecture`, ou placé dans le dossier des bases.
- **Le risque est une fuite d'information,** limitée à la mémoire du processus. Il n'y a ni exécution de code ni écriture.
- **La purge n'est pas concernée :** elle ne touche déjà pas un fichier accompagné d'un `-wal`.

**DEP-01 est confirmé et précisé** : la correction est connue et outillée.

**Ce qui bloque la correction : la version minimale de Rust.**
- `libsqlite3-sys` 0.39 demande Rust 1.88, et `rusqlite` 0.41 demande Rust 1.89.
- La version minimale du projet est Rust 1.85 (`rust-version`, ainsi que la tâche « MSRV » de la CI).
- Monter `rusqlite` impose donc de monter la version minimale du projet : **c'est une décision du propriétaire.** Elle doit être suivie d'une relecture de niveau journal (format, WAL, migration).

**En attendant, sans toucher au code :**
- ne rejouer que des captures produites par FluxRust ;
- ne pas déposer de fichiers étrangers dans le dossier des bases.

**DEP-02 est partiellement levé.** Le contrôle a été fait une fois. Il reste à l'ajouter à la CI : une étape `cargo audit`, ou `rustsec/audit-check` épinglé par hash (voir DEP-03).

## 9. Suite : D-16 (22/12/2026)

Le propriétaire a demandé la correction (« monte à Rust 1.89 et corrige la faille SQLite »). D-16 monte la version minimale à Rust 1.89 et `rusqlite` à 0.41.1. `libsqlite3-sys` passe ainsi en 0.39.1 et SQLite embarqué en 3.54.1. Le paquet a été relu par Fable, avec une exigence de niveau 3 sur le journal, et accepté.

Effets sur les constats :
- **RUSTSEC-2026-0459 et DEP-01 : FIXED.** `cargo audit` ne signale plus aucune vulnérabilité, sur 39 crates. Les consignes « en attendant » de la §8 ne sont plus nécessaires.
- **Compatibilité des fichiers :** un essai croisé du relecteur, hors dépôt, montre que les fichiers v0, v1 et v2 se lisent dans les deux sens entre SQLite 3.46 et 3.54, WAL non fusionné compris.
- **DEP-02 :** toujours partiel. Aucune étape `cargo audit` n'existe encore dans la CI.
- **DEP-03 :** toujours ouvert.
- **DEP-04 :** inchangé.
- **D16-05 (note) :** `default-features = false, features = ["bundled", "cache"]` retirerait du lock les quatre crates wasm. Non essayé.
