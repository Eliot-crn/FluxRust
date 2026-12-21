# FluxRust

> Pour un agent IA : commencer par le « Guide pour les agents IA » ci-dessous.

Application Rust découpée en modules. Une panique dans un module est rattrapée et le module est relancé ; voir [ADR-0001](docs/decisions/ADR-0001-domaines-de-panne-et-droits.md) pour les limites. Le dépôt ne contient pas de pilote matériel : les trames passent par des flux internes.

Ce dépôt est le **squelette** : il compile et il est testé, mais il ne contient ni pilote CAN réel ni module métier.

## Guide pour les agents IA

FluxRust est un socle runtime/SDK générique : des modules supervisés échangent des trames CAN par des flux. Ce n'est pas une application de diagnostic. Le dépôt ne contient ni pilote matériel ni protocole réel ; le bus virtuel en mémoire prévu n'existe pas encore, et SocketCAN reste dans un banc externe.

Avant toute modification, lire dans cet ordre :

1. [`AGENTS.md`](AGENTS.md) : règles, interdits, commandes, format des tâches et du rapport de remise, branches, niveaux d'audit.
2. [`docs/INDEX.md`](docs/INDEX.md) : ordre de lecture des documents de référence.
3. [`readmeIA.md`](readmeIA.md) : règles de code, API actuelle, recettes, pièges.
4. [`docs/PROJECT_STATUS.md`](docs/PROJECT_STATUS.md) : phase en cours et tâches.
5. [`docs/SDK_REQUIREMENTS.md`](docs/SDK_REQUIREMENTS.md) : décisions du propriétaire. Elles font foi.

Crates : `crates/core` (types et flux partagés), `crates/journal` (enregistrement et rejeu, optionnel), `crates/app` (binaire et superviseur).

Contrôles à lancer avant de remettre un travail : `cargo fmt`, `check`, `test`, `clippy`, `doc` (lignes exactes dans `AGENTS.md`).

À retenir :

- Aucune mémoire de conversation n'est partagée : seuls les fichiers du dépôt comptent.
- Le dépôt reste local : pas de push. Aucun port ouvert, aucun fichier supprimé sans accord du propriétaire.
- Changer un type public, un trait ou un format de fichier demande un ADR dans `docs/decisions/`.
- Audits, skill `ponytail` et repli manuel : [`docs/AI_AGENT_PROTOCOL.md`](docs/AI_AGENT_PROTOCOL.md).
- En cas de doute ou de blocage : s'arrêter et poser la question. Ne rien inventer.

## Prérequis

- Rust 1.85 ou plus récent avec `cargo` (par `rustup` ou par le paquet de ta distribution). Le projet utilise l'édition Rust 2021.
- Linux : seule plateforme validée (Windows : compilation seulement, OWN-06). Le banc externe SocketCAN, hors dépôt, demande en plus la capacité `CAP_NET_RAW` ou l'appartenance au groupe adapté.

Vérification :

```
cargo --version
```

## Mise en place

```
cd FluxRust
cargo build
cargo test
cargo run -p fluxrust
```

Résultat attendu : les tests passent (205 au total : 18 core, 112 runtime, 75 journal ; `app` n'a plus de test, le superviseur est dans le runtime) et le programme affiche `arrêt normal`.

Contrôles avant de committer :

```
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
```

Le dossier `target/` est généré par le build. Il n'est pas versionné (déjà exclu par `.gitignore`).

## Organisation

```
FluxRust/
├── Cargo.toml            # workspace : liste des crates et dépendances partagées
├── crates/
│   ├── core/             # types et contrats partagés (CanFrame, DriverError, trait CanDriver)
│   ├── journal/          # aide : enregistrer, rejouer, handshake (SQLite local)
│   ├── runtime/          # registre : vérifie un assemblage de modules (rien n'est lancé)
│   └── app/              # binaire : superviseur qui relance les modules
└── README.md
```

- Le crate `core` ne contient aucun module métier ni aucun pilote. Il ne doit dépendre de rien d'autre que du strict nécessaire.
- Le crate `app` lance les modules sous supervision.

## Réglages du superviseur

Dans `crates/runtime/src/superviseur.rs`, fonction `superviser` :

- délai initial avant relance : `100 ms` ;
- délai maximal : `30 s` (le délai double à chaque échec) ;
- si le module a tourné plus de `60 s`, le délai repart de `100 ms`.

Ces valeurs sont en dur dans le code. Les changer demande de modifier le fichier.

## Ajouter un module

Cette section montre l'ancienne forme `superviser(nom, fabrique)`. Elle se branche maintenant par `adapter` (voir `readmeIA.md` §6) ; la réécriture complète viendra avec le guide du développeur.

1. Créer le crate : `crates/<nom>/` avec son `Cargo.toml` et `src/lib.rs`.
2. Déclarer le crate dans `members` du `Cargo.toml` racine.
3. Si le module utilise les types partagés : dans le `Cargo.toml` du crate, ajouter `fluxrust-core.workspace = true` (la dépendance `fluxrust-core` est déjà déclarée dans `[workspace.dependencies]`). Ajouter `tokio.workspace = true` s'il est asynchrone.
4. Dans le `Cargo.toml` du crate `app`, ajouter une dépendance vers le nouveau crate, par exemple `bus = { path = "../bus" }`. Sans cela, `main` ne peut pas l'appeler.
5. Lancer le module depuis `main` dans la même liste `tokio::join!` que les autres. Ne pas écrire un `.await` par module : le premier module qui tourne en continu bloquerait les suivants. Un module qui prend des arguments s'enveloppe dans une fermeture, car `superviser` attend une fonction sans argument :

```rust
let (tx, _) = fluxrust_core::canal::<fluxrust_core::CanFrame>(256);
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
- Un abonné trop lent perd ses plus anciens messages. Pour lire, utiliser `suivant` : il signale la perte dans les logs (`[flux] n messages perdus depuis le dernier bilan`, au plus une fois par seconde), la saute, et le module ne redémarre pas. Ne pas lire avec `recv()` et `?` : une perte ferait tomber le module, le superviseur le relancerait après un délai qui double à chaque perte.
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

## Enregistrer, rejouer, handshake (crate `journal`)

Le crate `journal` fournit les briques pour les modules d'enregistrement, de rejeu et d'échange requête/réponse. Tout est local : un fichier SQLite (embarqué, compilé avec le projet grâce à `rusqlite` en mode `bundled`), aucun serveur, aucun port réseau. La compilation demande un compilateur C (`cc`).

Format v1 : tables `sessions` et `trous`, `PRAGMA user_version` = 1 ; un fichier v0 est migré à l'ouverture en écriture et lu tel quel en lecture seule. Un fichier d'une version plus récente est refusé sans être modifié.

- **Enregistrer** : `enregistrer(chemin, "bus", reglages, rx)` écrit chaque trame du flux dans la base et rend un `BilanCapture` (trames observées, écrites, perdues, trous, fin complète ou non). `reglages` est un `ReglagesCapture { niveau, tentatives }` : en niveau strict la capture échoue à la première perte (`ErreurCapture::Perte`, session `echouee`), en télémétrie elle continue ; dans les deux cas chaque perte connue est une ligne de la table `trous`. Lancer avec `superviser`. Un fichier par jour UTC : `chemin` = `donnees/enregistreur.db` donne `donnees/enregistreur-2026-12-19.db` pour le 19 décembre 2026. Une trame est écrite dans le fichier de son propre jour, même si un lot passe minuit.
- **Rejouer** : `rejouer(chemin, "bus", ReglagesRejeu { facteur: 1.0, ecart_max: ECART_MAX }, tx)` republie les trames sur un flux, avec les mêmes écarts de temps (`facteur` : 1.0 = temps réel, 2.0 = deux fois plus vite). Le module se termine après la dernière trame. `chemin` est la base sans date (`donnees/enregistreur.db`) : le rejeu lit tous ses fichiers du jour, dans l'ordre. Aucun fichier : une erreur, et le rejeu ne crée jamais de fichier. Une pause entre deux trames est plafonnée par `ecart_max` (`ECART_MAX` = 10 s) : un saut d'horloge ne bloque pas le rejeu ; les pauses suivent des échéances absolues, un retard est rattrapé. Les trames sont lues une à une, sans tout charger en mémoire. Un fichier ou une ligne abîmés n'arrêtent pas le rejeu : le fichier est signalé dans le `BilanRejeu` rendu en `Ok` (trous, fichiers d'avant le format v1, fichiers avec `-wal`, jours manquants, rejeu interrompu). Les trames d'un fichier abîmé qui précèdent la ligne invalide sont rejouées, les suivantes de ce fichier non. Copier un `.db` sans son `-wal` est signalé au bilan.
- **Handshake** : `handshake(&tx, &mut rx, demande, |t| t.id() == 0x11, délai)` envoie une demande et attend la réponse qui satisfait le prédicat, avec une limite de temps. Créer `rx` juste avant l'appel. Les échanges passent par le flux : un module `enregistrer` abonné au même flux les enregistre aussi. Sous charge, la capacité du canal doit couvrir les trames reçues pendant le délai ; sinon la réponse peut être sautée et l'appel renvoie `Delai` (voir les limites).
- **Lire** : `Journal::ouvrir_lecture(fichier)?.lire_par("bus", |e| { ...; true })?` passe les `Enregistrement` (flux, horodatage en µs, trame) un à un. Le fichier est un fichier du jour, par exemple `donnees/enregistreur-2026-12-19.db`.
- **Dossier de données** : `Dossier::ouvrir("donnees")` crée le dossier commun ; `dossier.fichier("nom")` donne `donnees/nom.db`, le fichier propre du module. Le nom n'accepte que lettres, chiffres, `-` et `_`. Les droits sont ceux du système de fichiers : si l'utilisateur du programme n'a pas le droit d'écrire dans le fichier, l'erreur remonte au module (et au superviseur), sans contournement.

Exemple, dans `main` :

```rust
// Tous les fichiers de données vivent dans le dossier "donnees" ; chaque module a le sien.
let dossier = journal::Dossier::ouvrir("donnees").expect("dossier de données");
let chemin = dossier.fichier("enregistreur").expect("nom de module valide");
let (tx, _) = canal::<CanFrame>(65_536); // ≈ 5 Mo (65 536 × 76 octets) : absorbe une rafale de 65 536 trames
let pour_enregistrer = tx.clone();
tokio::join!(
    superviser("enregistrement", move || {
        let rx = pour_enregistrer.subscribe();
        // `superviser` attend `Result<(), String>` : on convertit le bilan.
        let reglages = journal::ReglagesCapture { niveau: journal::Niveau::Telemetrie, tentatives: 1 };
        async move {
            journal::enregistrer(chemin.clone(), "bus", reglages, rx)
                .await
                .map(|_| ())
                .map_err(|e| e.to_string())
        }
    }),
);
```

Limites connues :
- `enregistrer` n'écrit pas les trames perdues quand le module est trop lent (voir « Échanger des données entre modules ») : elles sont comptées dans le bilan et inscrites dans `trous` avec leur cause. Une erreur d'écriture fait perdre le lot en cours : en télémétrie la capture continue, en strict elle échoue après les essais prévus. Un trou qui ne peut pas lui-même être écrit est gardé en mémoire (un par cause) et réessayé ; s'il en reste un à la fin, la session reste `ouverte` et le bilan le dit (`fin_incomplete`).
- La capacité du canal fixe la taille de rafale absorbée : avec 256, une rafale de 300 000 trames ne garde que 256 trames (mesuré) ; l'exemple utilise 65 536.
- L'index `trames_flux` est créé à l'ouverture en écriture : un fichier ancien l'obtient à sa prochaine écriture. Une ouverture en lecture seule ne le crée pas.
- Une trame FD ou distante n'est pas enregistrée (Q-21) : `enregistrer` l'écarte, la compte perdue et écrit un trou `non_representable` ; `ecrire_lot` refuse le lot entier par une erreur.
- Les trames sont écrites par lots (jusqu'à 256 par transaction), hors de la tâche async.
- Un processus qui attend une base occupée par un autre processus patiente jusqu'à 5 s, puis renvoie une erreur.
- Chaque lot est validé sur disque (`synchronous = FULL`) : une coupure de courant ne perd pas les lots déjà écrits, mais les écritures sont plus lentes.
- L'heure de chaque trame est celle à laquelle l'enregistreur sort la trame du flux (pas l'heure de réception sur le bus) ; elle est comprimée sous charge.
- Une relance de `rejouer` recommence depuis le début du journal.
- Après un arrêt par `Ctrl+C`, les dernières trames peuvent rester dans le fichier annexe `-wal`. Pour copier un enregistrement, copier ensemble `.db`, `-wal` et `-shm`. Le prochain démarrage du module les fusionne dans le `.db`. L'orchestre arrête les modules sur Ctrl+C, mais le journal ne s'arrête pas encore sur signal : le fichier annexe reste à fusionner au démarrage suivant.
- Rien ne supprime les anciens fichiers : un fichier par jour s'accumule. Les supprimer à la main ou par une tâche planifiée.

Chiffres mesurés (poste Linux, valables sur ce poste seulement) :
- `enregistrer` : ≈ 5 100 trames/s en débit soutenu (1 M de trames en 195 s). Tenu 2 000 trames/s pendant 30 min sans perte. Un bus CAN chargé peut dépasser ce débit.
- `enregistrer` en rafale avec une file de 256 : 256 trames écrites sur 300 000 envoyées. Les trames en excès sont perdues sans erreur. Dimensionner la file selon la rafale attendue.
- Durabilité : `synchronous = FULL` est 51 fois plus lent que `NORMAL` (46,8 s contre 0,91 s pour 204 800 lignes). `NORMAL` en WAL peut perdre les derniers lots après une coupure de courant. Le choix retenu reste `FULL`.
- `rejouer` : ≈ 0,6 M trames/s ; hausse de mémoire de 2 Mo pour 1 M de lignes.
- Handshake : capacité 8 192 avec 2 000 échanges simultanés, aucun échec. Capacité 16 : 72 % de `Delai`.

## Valeurs testées

Mesures sur `vcan0`, bus CAN virtuel du noyau Linux, sur un seul poste (Arch Linux, noyau 7.x, `rmem_default` 212 992 octets, `rmem_max` 4 194 304 octets). Elles valent pour ce poste seulement. Le banc de test est hors de ce dépôt (`FluxRust_tests_limites/banc`). Les tests dépendent du matériel, donc ne pas comparer ces chiffres à un bus réel sans les refaire.

| Test | Réglage | Résultat mesuré |
|---|---|---|
| Aller-retour standard et étendu | — | OK |
| Bus silencieux | délai de `recv` | le délai est respecté |
| Charge : 50 000 trames de 1 octet, vitesse maximale | `SO_RCVBUF` par défaut | 48 895, 50 000, 37 885 et 47 932 reçues selon le lancement : 0 à 24 % perdues (4 lancements) |
| Charge : 50 000 trames de 1 octet, vitesse maximale | `SO_RCVBUF` 4 Mio | 50 000 sur 50 000, 0 perte (8 lancements sur 8) |
| Charge : 50 000 trames de 8 octets, plafond 10 Mbit/s | `SO_RCVBUF` par défaut | 42 579, 44 693, 43 853, 46 858 et 45 420 reçues : 6 à 15 % perdues (5 lancements). Le plafond seul ne suffit pas |
| Charge : 50 000 trames de 8 octets, plafond 10 Mbit/s | `SO_RCVBUF` 4 Mio | 50 000 sur 50 000, 0 perte (5 lancements sur 5). Émission en 556 ms, contre 555 ms attendues à 10 Mbit/s |
| Enregistrer puis rejouer sur le bus réel | `SO_RCVBUF` 4 Mio | 2 000 enregistrées sur 2 000, 2 000 rejouées sur 2 000, même ordre |
| Panne du bus (interface coupée) | délai de vérification 200 ms | `Disconnected` détecté après 7,04 s (mesure du 19/12). Une mesure antérieure donnait 3,8 s : la différence n'est pas expliquée |

Reproduire dans le banc externe, hors dépôt (`vcan0` demande les droits root pour sa création, pas pour le test) :

```
sudo sh banc/scripts/vcan_up.sh
cargo test --release --test pilote_vcan -- --ignored --test-threads=1
```

Le test de panne coupe l'interface avec `sudo` et n'est pas lancé par la commande ci-dessus.

## Exemple : un petit moniteur de bus

Cette section montre l'ancienne forme `superviser(nom, fabrique)`. Elle se branche maintenant par `adapter` (voir `readmeIA.md` §6) ; la réécriture complète viendra avec le guide du développeur.

Cet exemple construit un logiciel complet avec le dépôt. Un module lit un pilote factice et publie chaque trame sur un flux. Un second module lit le flux et affiche le nombre de trames reçues. Les deux sont supervisés : si l'un tombe, il redémarre sans toucher à l'autre. Le pilote factice est un exemple : le dépôt ne fournit pas de pilote d'interface (voir « Pilotes d'interface CAN »).

Il faut Rust 1.85 ou plus récent (`cargo`). Depuis la racine du dépôt :

**1. Créer le crate du module** `crates/bus/Cargo.toml` :

```toml
[package]
name = "bus"
version.workspace = true
edition.workspace = true
rust-version.workspace = true

[dependencies]
tokio.workspace = true
fluxrust-core.workspace = true
```

**2. Écrire le module** `crates/bus/src/lib.rs` :

```rust
use fluxrust_core::{suivant, CanDriver, CanFrame, DriverError};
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
journal = { path = "../journal" }
```

Dans `crates/app/src/main.rs`, remplacer la fonction `main` par celle-ci, et supprimer `module_exemple` (fonction et appel) :

```rust
#[tokio::main]
async fn main() {
    let (tx, _) = fluxrust_core::canal::<fluxrust_core::CanFrame>(256);
    let pour_ui = tx.clone();
    let pour_journal = tx.clone();
    // Tous les fichiers de données vivent dans "donnees" ; chaque module a le sien.
    let dossier = journal::Dossier::ouvrir("donnees").expect("dossier de données");
    let fichier = dossier.fichier("enregistreur").expect("nom de module valide");
    tokio::join!(
        superviser("bus", move || bus::lire_bus(tx.clone())),
        superviser("ui", move || {
            let rx = pour_ui.subscribe();
            bus::afficher(rx)
        }),
        superviser("enregistrement", move || {
            let rx = pour_journal.subscribe();
            let reglages = journal::ReglagesCapture { niveau: journal::Niveau::Telemetrie, tentatives: 1 };
            async move {
                journal::enregistrer(fichier.clone(), "bus", reglages, rx)
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string())
            }
        }),
    );
    println!("arrêt normal");
}
```

**5. Lancer** :

```
cargo run -p fluxrust
```

Le programme affiche `50 trames reçues`, `100 trames reçues`, et ainsi de suite, environ une ligne toutes les 0,5 s. Il tourne jusqu'à `Ctrl+C`. Pendant ce temps, les fichiers `donnees/enregistreur-AAAA-MM-JJ.db` (un par jour UTC) se remplissent : chaque trame du flux `bus` y est enregistrée.

**Pour aller plus loin** : remplacer `Faux` par le bus virtuel en mémoire quand il existera (B-10), et ajouter un module qui réagit à certaines trames en s'abonnant au même flux avec `tx.subscribe()`.

Pour rejouer le fichier enregistré, lancer un module `rejouer` dans un autre `superviser`. Il republie les trames sur le flux, avec les mêmes écarts de temps. Ajouter dans `main`, avant `tokio::join!`, les deux lignes `let pour_rejeu = tx.clone();` et `let fichier_rejeu = fichier.clone();`, puis dans la liste :

```rust
superviser("rejeu", move || {
    let t = pour_rejeu.clone();
    let r = journal::ReglagesRejeu { facteur: 1.0, ecart_max: journal::ECART_MAX };
    let f = fichier_rejeu.clone();
    async move { journal::rejouer(f, "bus", r, t).await.map(|_| ()).map_err(|e| e.to_string()) }
}),
```

Attention : rejouer sur le flux `bus` pendant que `enregistrement` l'écrit enregistre les trames une deuxième fois. Pour un rejeu seul, retirer le module `bus` et le module `enregistrement`, ou rejouer dans un autre flux.

Pour un échange requête/réponse (handshake), utiliser `journal::handshake` depuis un module qui a créé son `rx` juste avant l'appel (voir « Enregistrer, rejouer, handshake »).

Cet exemple a été compilé et exécuté dans une copie du dépôt, avec cet ordre et ce contenu. Il compile sans avertissement une fois `module_exemple` retiré.

## Licence

Projet open source sous licence [MIT](LICENSE).

## Pilotes d'interface CAN (hors du dépôt)

Les pilotes d'interface (SocketCAN compris) ne font pas partie du dépôt, par décision du propriétaire (C-01, OWN-05). Le pilote SocketCAN et ses mesures vivent dans le banc externe `FluxRust_tests_limites/banc`. Le dépôt prévoit un bus virtuel en mémoire (B-10), sans root ni noyau. Voir [`AGENTS.md`](AGENTS.md) (interdits) et [docs/SDK_REQUIREMENTS.md](docs/SDK_REQUIREMENTS.md). Le trait `CanDriver` reste dans `fluxrust-core` et sert à l'exemple `Faux` ; son avenir est décidé avec le bus virtuel (B-10).

Notes mesurées dans le banc externe (faits utiles, pas une recette du dépôt) :

- Le noyau ne signale pas une interface CAN passée à l'état down à une socket brute en lecture : `recv` reste bloqué. Le banc vérifie l'état de l'interface (`IFF_UP`) pendant les attentes. Mesuré sur `vcan0` : coupure détectée en 3,8 s, reconnexion correcte.
- Une file de réception du noyau peut déborder, sans erreur signalée. Mesuré sur `vcan0` : sans réglage, de 0 à 24 % des trames perdues à vitesse maximale, et de 6 à 15 % à 10 Mbit/s (voir « Valeurs testées »). Limiter le débit ne suffit pas. Avec `SO_RCVBUF` à 4 Mio, aucune perte dans les deux cas. Le noyau plafonne `SO_RCVBUF` à `net.core.rmem_max` (4 Mio sur le poste de test). Le pilote du banc fixe la valeur à l'ouverture (`banc/src/socketcan.rs`).

## Règles à respecter

- Pas de `panic = "abort"` dans `Cargo.toml` : la reprise des modules repose sur la panique attrapée (voir ADR-0001).
- Chaque module garde son propre état. Les échanges entre modules passent par `canal`, pas par un `Mutex` partagé : un `Mutex` empoisonné après une panique bloque tout le monde.
- Pas de port réseau ouvert sans décision explicite.
- Toute attente (lecture du bus, réseau) doit avoir une limite de temps (`tokio::time::timeout`), renvoyée en `Err`. Sinon un bus silencieux bloque le module sans erreur, et le superviseur ne le relance jamais.
- Pas d'attente bloquante dans un module (lecture `std` bloquante, `std::thread::sleep`) : elle garde un thread du runtime et peut figer tous les modules. Utiliser une API async ou `tokio::task::spawn_blocking`.

## Prochaines étapes

- Bus virtuel en mémoire (B-10).
- Contrat de module et manifeste (B-08).
- Pack de protocole d'exemple (B-12).
