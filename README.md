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

Résultat attendu : les tests passent (11 au total) et le programme affiche `arrêt normal`.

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
3. Si le module utilise les types partagés : dans le `Cargo.toml` du crate, ajouter `apprusttype-core.workspace = true` (la dépendance `apprusttype-core` est déjà déclarée dans `[workspace.dependencies]`). Ajouter `tokio.workspace = true` s'il est asynchrone.
4. Dans le `Cargo.toml` du crate `app`, ajouter une dépendance vers le nouveau crate, par exemple `bus = { path = "../bus" }`. Sans cela, `main` ne peut pas l'appeler.
5. Lancer le module depuis `main` dans la même liste `tokio::join!` que les autres. Ne pas écrire un `.await` par module : le premier module qui tourne en continu bloquerait les suivants. Un module qui prend des arguments s'enveloppe dans une fermeture, car `superviser` attend une fonction sans argument :

```rust
let (tx, _) = apprusttype_core::canal::<apprusttype_core::CanFrame>(256);
let pour_ui = tx.clone();
tokio::join!(
    superviser("bus", move || bus::lire_bus(tx.clone())),
    superviser("ui", move || {
        let rx = pour_ui.subscribe();
        bus::afficher(rx)
    }),
);
```

Le module de démonstration `module_exemple` dans `crates/app/src/main.rs` ne sert qu'à montrer la forme. Quand il n'est plus appelé, le supprimer : sinon le compilateur signale du code mort, et `cargo clippy -- -D warnings` échoue.

La fonction passée à `superviser` doit :
- être une fonction (`fn` ou `async fn`) implémentant `Clone`, car elle est clonée à chaque relance. Elle peut capturer des clones d'émetteurs de flux ou d'autres valeurs `Clone` peu coûteuses ;
- renvoyer `Result<(), String>`. Renvoyer `Ok(())` arrête la supervision de ce module (aucune relance) : à réserver à un arrêt voulu.

Une panique à l'intérieur de la fonction ne fait pas tomber les autres modules.

## Échanger des données entre modules

Le crate `core` fournit `canal` : un émetteur et un premier abonné, basés sur `tokio::sync::broadcast`.

```rust
let (tx, mut lecteur) = canal::<CanFrame>(256);  // capacité par abonné (≥ 1)
let autre = tx.subscribe();                       // un abonné par consommateur
let _ = tx.send(trame);                           // n'attend jamais
let suite = suivant(&mut lecteur).await;          // Some(trame), ou None si fermé
```

- Chaque abonné reçoit une copie de chaque message. `CanFrame` est `Copy` et sans allocation, donc la copie est bon marché.
- L'émetteur ne bloque jamais, même si un abonné est lent.
- Un abonné trop lent perd ses plus anciens messages. Pour lire, utiliser `suivant` : il écrit la perte dans les logs (`[flux] n messages perdus`), la saute, et le module ne redémarre pas. Ne pas lire avec `recv()` et `?` : une perte ferait tomber le module, le superviseur le relancerait après un délai qui double à chaque perte.
- Pas de `Mutex` partagé pour passer des données : utiliser `canal`.

## Modules à flux

Un module supervisé qui consomme un flux s'abonne lui-même dans sa fabrique. Il capture un clone de l'émetteur :

```rust
let (tx, _) = canal::<CanFrame>(256);
let source = tx.clone();
tokio::join!(
    superviser("lecture", move || { let t = source.clone(); async move { /* let _ = t.send(trame); */ Ok(()) } }),
    superviser("traitement", move || {
        let t = tx.clone();
        async move {
            let mut rx = t.subscribe();
            while let Some(trame) = suivant(&mut rx).await { /* traiter */ }
            Ok(())
        }
    }),
);
```

Après une relance, le module repart sur les messages suivants, sans rattrapage. C'est le comportement voulu pour des données temps réel. Un module se termine proprement (`Ok`) quand le flux est fermé.

## Exemple : un petit moniteur de bus

Cet exemple construit un logiciel complet avec le dépôt. Un module lit un pilote factice et publie chaque trame sur un flux. Un second module lit le flux et affiche le nombre de trames reçues. Les deux sont supervisés : si l'un tombe, il redémarre sans toucher à l'autre. Le pilote factice est remplaçable plus tard par un vrai pilote CAN.

Il faut une chaîne Rust récente (`cargo`). Depuis la racine du dépôt :

**1. Créer le crate du module** `crates/bus/Cargo.toml` :

```toml
[package]
name = "bus"
version.workspace = true
edition.workspace = true
rust-version.workspace = true

[dependencies]
tokio.workspace = true
apprusttype-core.workspace = true
```

**2. Écrire le module** `crates/bus/src/lib.rs` :

```rust
use apprusttype_core::{suivant, CanDriver, CanFrame, DriverError};
use std::time::Duration;
use tokio::sync::broadcast;

/// Pilote factice : une trame toutes les 10 ms.
pub struct Faux {
    n: u8,
}

impl CanDriver for Faux {
    async fn open(&mut self, _bus: &str) -> Result<(), DriverError> {
        Ok(())
    }
    async fn send(&mut self, _frame: CanFrame) -> Result<(), DriverError> {
        Ok(())
    }
    async fn recv(&mut self) -> Result<CanFrame, DriverError> {
        tokio::time::sleep(Duration::from_millis(10)).await;
        self.n = self.n.wrapping_add(1);
        CanFrame::new(0x123, false, &[self.n])
    }
    async fn close(&mut self) {}
}

/// Module producteur : lit le pilote et publie chaque trame.
pub async fn lire_bus(tx: broadcast::Sender<CanFrame>) -> Result<(), String> {
    let mut pilote = Faux { n: 0 };
    pilote.open("can0").await.map_err(|e| e.to_string())?;
    loop {
        let trame = pilote.recv().await.map_err(|e| e.to_string())?;
        let _ = tx.send(trame);
    }
}

/// Module consommateur : compte les trames reçues.
pub async fn afficher(mut rx: broadcast::Receiver<CanFrame>) -> Result<(), String> {
    let mut total = 0usize;
    while let Some(_trame) = suivant(&mut rx).await {
        total += 1;
        if total % 50 == 0 {
            println!("{total} trames reçues");
        }
    }
    Ok(())
}
```

**3. Déclarer le crate** dans `Cargo.toml` racine, dans `members` :

```toml
members = ["crates/core", "crates/app", "crates/bus"]
```

**4. Brancher le module dans `app`.** Dans `crates/app/Cargo.toml`, ajouter sous `[dependencies]` :

```toml
bus = { path = "../bus" }
```

Dans `crates/app/src/main.rs`, remplacer la fonction `main` par celle-ci, et supprimer `module_exemple` (fonction et appel) :

```rust
#[tokio::main]
async fn main() {
    let (tx, _) = apprusttype_core::canal::<apprusttype_core::CanFrame>(256);
    let pour_ui = tx.clone();
    tokio::join!(
        superviser("bus", move || bus::lire_bus(tx.clone())),
        superviser("ui", move || {
            let rx = pour_ui.subscribe();
            bus::afficher(rx)
        }),
    );
    println!("arrêt normal");
}
```

**5. Lancer** :

```
cargo run -p apprusttype
```

Le programme affiche `50 trames reçues`, `100 trames reçues`, et ainsi de suite, environ une ligne toutes les 0,5 s. Il tourne jusqu'à `Ctrl+C`.

**Pour aller plus loin** : remplacer `Faux` par un pilote qui lit un vrai bus (voir « Ajouter un pilote CAN »), et ajouter un module qui réagit à certaines trames en s'abonnant au même flux avec `tx.subscribe()`.

Cet exemple a été compilé et exécuté dans une copie du dépôt, avec cet ordre et ce contenu. Il compile sans avertissement une fois `module_exemple` retiré.

## Licence

Projet open source sous licence [MIT](LICENSE).

## Ajouter un pilote CAN

1. Créer le crate `crates/can-socketcan/` (ou un autre nom de pilote).
2. Implémenter le trait `CanDriver` de `apprusttype-core` : écrire `async fn` dans l'impl (le futur doit être `Send`).
3. Valider les trames avec `CanFrame::new` avant de les envoyer. Cette fonction refuse les ID hors plage (11 bits en standard, 29 bits en étendu) et les données de plus de 8 octets.
4. Renvoyer les erreurs en `Result<_, DriverError>`. Ne pas utiliser `panic!` pour une erreur de bus.

## Règles à respecter

- Pas de `panic = "abort"` dans `Cargo.toml` : l'isolation des modules repose sur la panique attrapée.
- Chaque module garde son propre état. Les échanges entre modules passent par `canal`, pas par un `Mutex` partagé : un `Mutex` empoisonné après une panique bloque tout le monde.
- Pas de port réseau ouvert sans décision explicite.
- Toute attente (lecture du bus, réseau) doit avoir une limite de temps (`tokio::time::timeout`), renvoyée en `Err`. Sinon un bus silencieux bloque le module sans erreur, et le superviseur ne le relance jamais.
- Pas d'attente bloquante dans un module (lecture `std` bloquante, `std::thread::sleep`) : elle garde un thread du runtime et peut figer tous les modules. Utiliser une API async ou `tokio::task::spawn_blocking`.

## Prochaines étapes

- Crate du pilote SocketCAN.
- Premier module métier, lancé sous `superviser`.
- Configuration du bus (nom d'interface, débit) depuis un fichier au lieu du code.
