# ApplicationRustType

Application Rust découpée en modules. Une panne dans un module est isolée et le module est relancé automatiquement. L'application parle à des adaptateurs CAN via des pilotes.

Ce dépôt est le **squelette** : il compile et il est testé, mais il ne contient ni pilote CAN réel ni module métier.

## Prérequis

- Une chaîne Rust récente avec `cargo` (par `rustup` ou par le paquet de ta distribution). Le projet utilise l'édition Rust 2021.
- Linux, si tu utilises SocketCAN plus tard. L'ouverture d'un bus SocketCAN demande la capacité `CAP_NET_RAW` ou l'appartenance au groupe adapté.

Vérification :

```
cargo --version
```

## Mise en place

```
cd ApplicationRustType
cargo build
cargo test
cargo run -p apprusttype
```

Résultat attendu : les tests passent (4 au total) et le programme affiche `arrêt normal`.

Contrôles avant de committer :

```
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
```

Le dossier `target/` est généré par le build. Il n'est pas versionné (déjà exclu par `.gitignore`).

## Organisation

```
ApplicationRustType/
├── Cargo.toml            # workspace : liste des crates et dépendances partagées
├── crates/
│   ├── core/             # types et contrats partagés (CanFrame, DriverError, trait CanDriver)
│   └── app/              # binaire : superviseur qui relance les modules
└── README.md
```

- Le crate `core` ne contient aucun module métier ni aucun pilote. Il ne doit dépendre de rien d'autre que du strict nécessaire.
- Le crate `app` lance les modules sous supervision.

## Réglages du superviseur

Dans `crates/app/src/main.rs`, fonction `superviser` :

- délai initial avant relance : `100 ms` ;
- délai maximal : `30 s` (le délai double à chaque échec) ;
- si le module a tourné plus de `60 s`, le délai repart de `100 ms`.

Ces valeurs sont en dur dans le code. Les changer demande de modifier le fichier.

## Ajouter un module

1. Créer le crate : `crates/<nom>/` avec son `Cargo.toml` et `src/lib.rs`.
2. Déclarer le crate dans `members` du `Cargo.toml` racine.
3. Si le module utilise les types partagés : ajouter `apprusttype-core = { path = "crates/core" }` dans `[workspace.dependencies]` du `Cargo.toml` racine, puis `apprusttype-core.workspace = true` dans le `Cargo.toml` du crate. Ajouter `tokio.workspace = true` s'il est asynchrone.
4. Lancer le module depuis `main` dans la même liste `tokio::join!` que les autres, par exemple `tokio::join!(superviser("bus", lire_bus), superviser("ui", afficher));`. Ne pas écrire un `.await` par module : le premier module qui tourne en continu bloquerait les suivants.

La fonction passée à `superviser` doit :
- être une fonction simple (`fn` ou `async fn`) sans état capturé, car elle est copiée à chaque relance ;
- renvoyer `Result<(), String>`. Renvoyer `Ok(())` arrête la supervision de ce module (aucune relance) : à réserver à un arrêt voulu.

Une panique à l'intérieur de la fonction ne fait pas tomber les autres modules.

## Licence

Projet open source sous licence [MIT](LICENSE).

## Ajouter un pilote CAN

1. Créer le crate `crates/can-socketcan/` (ou un autre nom de pilote).
2. Implémenter le trait `CanDriver` de `apprusttype-core`.
3. Valider les trames avec `CanFrame::new` avant de les envoyer. Cette fonction refuse les ID hors plage (11 bits en standard, 29 bits en étendu) et les données de plus de 8 octets.
4. Renvoyer les erreurs en `Result<_, DriverError>`. Ne pas utiliser `panic!` pour une erreur de bus.

## Règles à respecter

- Pas de `panic = "abort"` dans `Cargo.toml` : l'isolation des modules repose sur la panique attrapée.
- Chaque module garde son propre état. Pas de `Mutex` partagé entre modules sans raison forte, car un `Mutex` empoisonné après une panique bloque tout le monde.
- Pas de port réseau ouvert sans décision explicite.
- Toute attente (lecture du bus, réseau) doit avoir une limite de temps (`tokio::time::timeout`), renvoyée en `Err`. Sinon un bus silencieux bloque le module sans erreur, et le superviseur ne le relance jamais.
- Pas d'attente bloquante dans un module (lecture `std` bloquante, `std::thread::sleep`) : elle garde un thread du runtime et peut figer tous les modules. Utiliser une API async ou `tokio::task::spawn_blocking`.

## Prochaines étapes

- Crate du pilote SocketCAN.
- Premier module métier, lancé sous `superviser`.
- Configuration du bus (nom d'interface, débit) depuis un fichier au lieu du code.
