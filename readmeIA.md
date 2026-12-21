# readmeIA — FluxRust (pour agent IA)

## 1. Projet
- Workspace Rust, édition 2021, `rust-version` 1.85. Runtime : `tokio`.
- But : application découpée en **modules supervisés** qui échangent des **trames CAN** via des **flux**. Un module qui tombe est relancé ; les autres ne bougent pas.
- État : squelette. Pas de pilote CAN dans le dépôt (décision C-01) ; un bus virtuel en mémoire est prévu (B-10). SocketCAN reste dans le banc externe. Pas de module métier. Un exemple `bus` est donné dans le README seulement (pas dans le dépôt).
- Langue : docs, commentaires et messages d'erreur en français. Garder ce style.

## 2. Carte du dépôt
| Chemin | Rôle | API clé |
|---|---|---|
| `crates/core` (`fluxrust-core`) | Types et contrats partagés, pas de métier | `CanFrame` (Copy, 76 octets sur ce poste, ID 11/29 bits, champs privés ; trois constructeurs validés : `new` classique ≤ 8 octets, `new_fd` longueurs 0 à 8, 12, 16, 20, 24, 32, 48, 64 avec `brs` et `esi`, `new_remote` trame distante `dlc` 0 à 8 ; accesseurs `is_fd`, `brs`, `esi`, `is_remote`, `dlc`), `IdBus` (numéro de bus), `Sens` (Recue/Emise), `TrameBus` (enveloppe bus, séquence, horodatage, sens, trame : remplie par le futur bus logiciel), `Manifeste`, `Version`, `Besoin`, `Dependance`, `Budgets`, `nom_valide`, `DriverError` (Disconnected/Invalid/Timeout), trait `CanDriver` (async open/send/recv/close, futurs `Send`), `canal::<T>(cap)` (broadcast, cap ≥ 1), `suivant(&mut rx)` (saute les pertes, `None` si fermé), `signaler_pertes(n)` (log ≤ 1/s) |
| `crates/app` (binaire `fluxrust`) | Assemble les modules (manifeste statique, inscription, point d'entrée), les lance par l'`Orchestre` et s'arrête sur Ctrl+C ou quand tout est fini ; code de sortie non nul si l'assemblage est refusé | `main.rs` ; `module_exemple` et son manifeste = démo à retirer |
| `crates/runtime` (`fluxrust-runtime`) | Registre, superviseur d'un module, orchestre, bus virtuel, bus logiciel, liens de messages | Registre : `verifier(&Assemblage) -> Result<Plan, ErreurRegistre>` (`Assemblage`, `Inscription`, `Liaison`, `Plan` dont `prerequis`, `Droit`, `ErreurRegistre`, `API`) ; superviseur d'un module : `superviser(Reglages, PointEntree) -> (Suivi, JoinHandle<Sante>)`, `Reglages`, `Suivi`, `Sante`, `EtatModule` (8 états), `ErreurModule`, `Bilan`, `ModuleContext`, `adapter`, `point_entree` ; contexte (D-05b1) : `ModuleContext::can_lire(role, filtres, politique, capacite)` (async) rend un `AbonnementModule`, `can_emettre(role)` un `EmetteurModule`, `compteurs()` un `CompteursModule` ; contexte (D-05b2) : `lien(role)` rend un `LienModule` (`PointAcces`), `lien_fourni(nom)` un `LiensFournis` (`consommateurs()`, `suivant(echeance)`), `stockage(role)` un `Stockage` (`dossier()`, `ecriture()`, `limite_octets()`, `declarer_occupation(n)`), `config(cle)` un `Option<&str>` ; `ErreurService` (`DroitRefuse`, `NonLie`, `BudgetEpuise`, `Fermee`) ; refus comptés et tracés (`Suivi::refus`, `EvenementRefus`) ; orchestre : `Orchestre::demarrer(Ressources { fabric: Option<Arc<Fabric>>, espaces, liens: Vec<LienAssemble> }, Vec<ModuleALancer>)` (`LienAssemble { ressource, genre: GenreLien }`, `ModuleALancer { inscription, entree, config }`) vérifie l'assemblage puis lance en tâche de fond : chaque module est lancé dès que ses prérequis sont en marche, sans attendre les modules sans lien (sinon il est écarté, `EtatLancement::non_lance` dit pourquoi) ; `suivi`, `etats`, `attendre_la_fin`, `arreter` (ordre inverse du plan, un module après l'autre, délai de chaque manifeste) ; `ModuleALancer`, `EtatLancement` ; `virtuel.rs` : réseau CAN en mémoire reproductible par graine (`ReseauVirtuel`, `NoeudVirtuel` qui implémente `CanDriver`) : latence, gigue, perte, duplication, réordonnancement, altération, déconnexion, erreur injectée, saturation ; ni arbitrage ni débit ; ne prouve rien sur du matériel ; `bus.rs` : bus CAN logiciel (`Fabric` : un bus logique par tâche, trames datées et numérotées, abonnés à file bornée en télémétrie ou strict avec frein, filtres accordé ET demandé, reconnexion) ; émission : `Fabric::emetteur(bus, qui)` donne un `EmetteurCan` dont `emettre(trame, echeance)` met en file bornée et attend l'acceptation du pilote, six erreurs `ErreurEmission` (`FilePleine`, `Echeance`, `BusDeconnecte`, `BusArrete`, `TrameInvalide`, `DroitRefuse` réservé à D-05) ; des `Timeout` consécutifs du backend mettent le bus en `Degrade`, le premier succès le rétablit ; un bus inscrit par `ajouter_bus_relancable(config, ReglagesRelance, fabrique)` est relancé après une panique de sa tâche, avec l'attente de MOD-36 et une limite sur fenêtre glissante, au-delà quarantaine (`Instantane.quarantaine`)) |
| `crates/journal` | Aide : enregistrer, rejouer, handshake, en SQLite local ; dépend de `fluxrust-core`, `fluxrust-runtime` (D-07b1) et `rusqlite` | voir §5 |
| `README.md` | Doc humaine (tutoriel) | — |

Dépendances : `tokio` (workspace, option `signal` pour Ctrl+C : elle ajoute `signal-hook-registry`, `mio`, `errno`, `wasi`, `windows-sys`, `windows-link` au `Cargo.lock`, accord Q-25), `rusqlite` 0.32 `bundled` (journal seulement). Aucune autre.

## 3. Règles impératives
1. Erreur de bus/pilote = `Result`, jamais `panic!`.
2. Pas de `panic = "abort"` (la reprise repose sur la panique attrapée).
3. Pas de `Mutex` partagé entre modules : passer par `canal`. Seule exception encadrée : le verrou interne du bus virtuel (`crates/runtime/src/virtuel.rs`), privé au fichier, jamais tenu pendant un `.await`, empoisonnement repris.
4. Toute attente (bus, réseau, délai) a une limite : `tokio::time::timeout`.
5. Pas de blocage dans une tâche async : `std::thread::sleep`, lecture bloquante → API async ou `spawn_blocking` (SQLite est traité ainsi).
6. Aucun port réseau ouvert sans accord explicite de l'utilisateur.
7. Ne pas modifier/supprimer de fichier sans accord de l'utilisateur (sauf demande explicite de le faire).
8. `donnees/` (bases des modules) : jamais versionné (`.gitignore`). Il contient des trames du bus.

## 4. Commandes (depuis la racine)
```
cargo build
cargo test --workspace            # attendu : 205 tests OK (0 app, 18 core, 112 runtime, 75 journal)
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo run -p fluxrust             # affiche "N trames reçues" si un bus existe ; "arrêt normal" à la fin
```
Avant de committer : fmt + clippy + tests doivent passer.

## 5. Crate `journal` — API
- `Dossier::ouvrir(racine)` crée le dossier. `dossier.fichier("nom")` → `<racine>/nom.db`. Nom : `[A-Za-z0-9_-]+` seulement, sinon `ErreurJournal::Nom`.
- `Journal::ouvrir(chemin)` (crée + WAL + tables `trames`, `sessions`, `trous`, attente base 5 s) ; `Journal::ouvrir_lecture(chemin)` (lecture seule, ne crée rien) ; `ecrire_lot(&mut, flux, &[(horodatage_us, trame)])` ; `lire_par(&self, flux, voir)` → `Enregistrement{flux, horodatage_us, trame}` trame par trame (`voir` renvoie `false` pour arrêter). Pas de `ecrire` ni `lire` seuls : retirés de l'API, les tests ont leurs aides.
- `ErreurJournal` (aucun type SQLite exposé) : `Base(String)`, `Occupee` (base tenue par un autre processus au-delà de l'attente), `Plein`, `Trame(DriverError)` (ligne relue invalide), `NonRepresentable`, `Dossier(io::Error)`, `Nom(String)`, `Version(i64)` (fichier plus récent que la version connue), `Schema(String)` (colonnes de `trames` inattendues, ou texte d'état ou de cause inconnu).
- Format v1 : tables `sessions` et `trous`, `PRAGMA user_version` = 1 ; un fichier v0 est migré à l'ouverture en écriture et lu tel quel en lecture seule. Une version plus récente ou une table `trames` inattendue est refusée avant toute écriture.
- Sessions et trous : `version()` ; `ouvrir_session(flux, Niveau, debut_us) -> id` ; `clore_session(id, EtatSession, fin_us, Compteurs)` (refuse `Ouverte` et une session déjà close) ; `ecrire_trou(&Trou)` ; `derniere_session(flux)` ; `sessions(flux)` ; `trous_par(flux, voir)` ; `interrompre_session(id, maintenant_us)` (passe une session `ouverte` à `interrompue` et écrit le trou `arret_non_propre`, en une transaction). Types : `Niveau`, `EtatSession`, `Cause` (méthode `texte()`), `Compteurs`, `Session`, `Trou`. Fichier v0 en lecture : `sessions` vide, `trous_par` sans appel, `version()` = 0.
- `async fn enregistrer(chemin: PathBuf, flux: &'static str, reglages: ReglagesCapture, rx) -> Result<BilanCapture, ErreurCapture>` : écrit par lots (≤ 256 par transaction) hors thread async, en lisant pendant l'écriture (horodatage = heure de dépilement du flux, pas de réception sur le bus, JRN-27) ; `synchronous = FULL`. Strict = échec à la première perte (`Err(Perte { cause, bilan })`, session `echouee`) ; télémétrie = la capture continue ; chaque perte est une ligne de `trous`. `ReglagesCapture { niveau, tentatives }` (`tentatives` ≥ 1, essais d'écriture d'un lot en strict ; 0 = `ErreurCapture::Reglage`). `BilanCapture { session, etat, compteurs, trous, fin_incomplete, fusions_en_echec }` + `complet()` ; `observees = commitees + perdues`. `ErreurCapture` : `Reglage`, `Ouverture(ErreurJournal)`, `Perte { cause, bilan }` (aussi pour une panique de la tâche d'écriture, cause `PaniqueEcriture`). Une session par fichier du jour. Au démarrage : fusion des `-wal`, session `ouverte` laissée par un arrêt brutal passée à `interrompue`, trou `relance` après une session `echouee`. `Journal::derniere_trame(flux)` rend `(id, horodatage)` de la dernière trame.
- `async fn enregistrer_bus(chemin, flux, reglages, horloge: Horloge, abonnement: AbonnementCan) -> Result<BilanCapture, ErreurCapture>` (D-07b1) : même capture, mais lit un `AbonnementCan` du bus logiciel. Chaque trame est datée par `TrameBus.horodatage_us` (JRN-27 acquis sur ce chemin) ; `Perte(n)` = trou `abonne_lent` de `n` trames exactement ; `Debordement` = trou de nombre inconnu, une perte comptée, session `echouee`, `Err(Perte)` aux deux niveaux ; `Ferme` = fin normale. Le sens et la séquence ne sont pas écrits. `horloge` = celle de la `Fabric` qui a donné l'abonnement. `AbonnementCan::suivante_sans_attente` : lecture sans attente, mêmes compteurs que `suivante`.
- `enregistrer` et `ecrire_lot` n'enregistrent pas une trame FD ou distante : `ecrire_lot` rend `ErreurJournal::NonRepresentable` sans rien écrire, `enregistrer` l'écarte et la compte perdue (Q-21).
- `async fn rejouer(chemin: PathBuf, flux: &'static str, reglages: ReglagesRejeu, tx: Sender<CanFrame>) -> Result<BilanRejeu, ErreurRejeu>` : rejoue avec les écarts réels / `facteur`, sur des échéances absolues (un retard est rattrapé) ; `ReglagesRejeu { facteur, ecart_max }` sans valeur par défaut (`ECART_MAX` = 10 s est publique) ; facteur ≤ 0 ou NaN → `Err(Facteur)` ; `chemin` = base sans date (`donnees/enregistreur.db`) : lit tous les fichiers `<nom>-AAAA-MM-JJ.db` dans l'ordre, trou entre jours compris ; aucun fichier → `Err(Fichiers)` (ne crée rien) ; lit trame par trame (pas de chargement complet) ; lecture seule. Un fichier ou une ligne abîmés n'arrêtent pas le rejeu : le fichier est au bilan et on passe au suivant ; un bilan incomplet est un `Ok`. `BilanRejeu { rejouees, fichiers_lus, trous, perdues_connues, trous_de_nombre_inconnu, fichiers_v0, fichiers_abimes, fichiers_en_wal, jours_manquants, interrompu }` + `complet()`. `ErreurRejeu` : `Facteur`, `Fichiers(ErreurJournal)`, `Interne(String)`.
- `async fn handshake(&tx, &mut rx, demande, prédicat, délai) -> Result<CanFrame, ErreurHandshake>` : `ErreurHandshake::Delai` (seule variante ; la fermeture du flux est impossible, `tx` étant emprunté). Saute une seule copie de sa propre demande (elle revient par le flux) ; un écho identique ensuite est accepté.

## 6. Recettes
**Ajouter un module supervisé** (dans `app`) : un `ModuleALancer { inscription, entree, config }` par module (inscription = instance, manifeste statique, liaisons ; `config` = paires clé-valeur de l'instance), confié à `Orchestre::demarrer(Ressources { fabric, espaces, liens }, modules)` ; pour le CAN, le manifeste déclare un besoin `can.lire` ou `can.emettre` sous un rôle, l'`Inscription` lie ce rôle à un bus, et le module appelle `ctx.can_lire(role, ..)` ou `ctx.can_emettre(role)` ; puis `select!` (`biased`) entre `ctrl_c()` et `orchestre.attendre_la_fin()`, et `orchestre.arreter().await`. Voir `crates/app/src/main.rs`. `superviser` seul reste possible pour un module isolé : `superviser(reglages, entree)` rend `(Suivi, JoinHandle<Sante>)`. `entree` est un `PointEntree` : `point_entree(|ctx| async move { ctx.pret(); … Ok(Bilan{..}) })`, ou `adapter(f)` pour l'ancienne signature `async fn() -> Result<(), String>` (`f` doit être `Fn`, capturer des clones : `tx.clone()`, `tx.subscribe()` dans la fonction, jamais de `Receiver` créé à l'extérieur). `Reglages::du_manifeste` tire délai d'arrêt, battement et relances du manifeste.
```rust
let (_suivi, fin_bus) = superviser(reglages_bus, adapter(move || bus::lire_bus(tx.clone())));
let (_suivi, fin_ui) = superviser(reglages_ui, adapter(move || { let rx = pour_ui.subscribe(); bus::afficher(rx) }));
let _ = tokio::join!(fin_bus, fin_ui);   // attendre tous les JoinHandle, jamais un seul .await
```
`Ok` = arrêt définitif (pas de relance) ; `Err` relançable (`Transitoire`, `Dependance`, `Ressource`) ou panique = relance avec attente 100 ms → ×2 → plafond 30 s ; reset à 100 ms après 60 s de marche. `Permanente` et `Configuration` arrêtent le module. Plus de `relances` échecs dans `fenetre_relances` : `Quarantaine` (plus de relance ; `Suivi::lever_quarantaine`). `Suivi::demander_arret` : arrêt coopératif (`ctx.arret()`), interrompu après `delai_arret` avec un bilan `complet: false`. `abort()` n'agit qu'à un point d'attente : un module qui bloque un thread n'est ni interrompu ni détecté par le battement.

**Fournir un lien** (D-05b2) : `fournit: &["nom"]` au manifeste, budgets `sessions` (un par `LiensFournis` ouvert plus un par extrémité) et `file_entree` (`capacite` par extrémité) non nuls ; dans le module, `ctx.pret()` **d'abord**, puis `let mut f = ctx.lien_fourni("nom")?;` et une boucle `f.suivant(echeance).await?` qui range chaque `(consommateur, extremite)`.

**Consommer un lien** : besoin `flux.publier` et/ou `flux.abonner` sous un rôle, liaison du rôle à `"<fournisseur>.<nom>"`, un `LienAssemble { ressource, genre }` de cette ressource dans `Ressources.liens` ; dans le module, `ctx.lien(role)?` puis `envoyer` / `recevoir` (`fluxrust_core::PointAcces`).

**Obtenir son dossier** : besoin `stockage.ecrire` (ou `stockage.lire`) lié à un `Espace { nom, dossier }` (dossier absolu, sans `..`) ; `let s = ctx.stockage(role)?; s.dossier()` ; déclarer l'occupation totale du module par `s.declarer_occupation(octets)?`.

**Lire sa configuration** : besoin `config.lire`, valeurs dans `ModuleALancer.config`, lecture par `ctx.config("cle")?` (`Ok(None)` si la clé n'existe pas).

**Enregistrer un flux** :
```rust
let dossier = journal::Dossier::ouvrir("donnees")?;   // ou .expect
let fichier = dossier.fichier("enregistreur")?;
let reglages = journal::ReglagesCapture { niveau: journal::Niveau::Telemetrie, tentatives: 1 };
superviser("enregistrement", move || { let rx = pour_journal.subscribe(); let (f, r) = (fichier.clone(), reglages); async move { journal::enregistrer(f, "bus", r, rx).await.map(|_| ()).map_err(|e| e.to_string()) } }),
```
**Rejouer** : `journal::rejouer(fichier.clone(), "bus", journal::ReglagesRejeu { facteur: 1.0, ecart_max: journal::ECART_MAX }, tx.clone())` dans un `superviser`, avec `.await.map(|_| ()).map_err(|e| e.to_string())` pour `adapter` (un bilan incomplet reste `Ok` : une erreur ferait recommencer le rejeu depuis le début). Ne pas rejouer sur le flux qu'on enregistre en même temps (doublons).

**Handshake** : créer `rx = tx.subscribe()` **juste avant** l'appel, puis `handshake(&tx, &mut rx, demande, |t| …, Duration::from_millis(…))`. Les échanges passent par le flux : un enregistreur abonné les garde.

**Pilote d'interface** : hors périmètre (C-01, OWN-05), voir `AGENTS.md` interdits.

**Nouveau crate** : ajouter à `members` du `Cargo.toml` racine ; `fluxrust-core.workspace = true`, `tokio.workspace = true` ; dans `app/Cargo.toml` sous `[dependencies]` (pas `[dev-dependencies]`).

## 7. Tests
- Temps simulé : `#[tokio::test(start_paused = true)]` (feature `test-util` en dev-dep). Pour les délais, ne pas attendre en vrai.
- Fichiers temporaires : `std::env::temp_dir()` + `std::process::id()` ; nettoyer `.db`, `-wal`, `-shm`.
- Un test de logique risquée (branche, lot, erreur) est attendu pour toute nouvelle logique.
- Essai de bus : `#[tokio::test(start_paused = true)]`, `ReseauVirtuel::new("nom", graine, ReglagesVirtuels::neutres(cap, fd))` puis réglages voulus, un `noeud()` par participant, `send`/`recv` via `CanDriver` ; l'horloge simulée avance seule, jamais d'attente réelle.
- Essai d'un bus logiciel : `ReseauVirtuel::new(..)`, `Fabric::new(Horloge::avec_epoque(0))`, `fabric.ajouter_bus(config, reseau.noeud()).await`, un second `reseau.noeud()` pour émettre ; `fabric.abonner(..)` donne un `AbonnementCan` dont `suivante().await` rend `Livraison::Trame` ou `Perte(n)` ; terminer par `fabric.arreter().await`.
- Essai d'émission : `fabric.emetteur(bus, qui)?.emettre(trame, echeance).await` ; la trame émise est redistribuée aux abonnés du bus avec `Sens::Emise`, sauf à l'abonné de même `qui` sans `echo`. Pour les chemins d'erreur, un backend d'essai scripté (voir `Scripte` dans les tests de `bus.rs`) vaut mieux que `injecter_erreur` du réseau virtuel.
- Essai de relance d'un bus : backend d'essai `Fragile` (trame « poison » qui fait paniquer la tâche) et fabrique `move || reseau.noeud()` ; instants vérifiés à 1 ms de part et d'autre, horloge en pause.
- Essai d'un lien : `lien_memoire(ReglagesLien { taille_max, capacite })` ou `lien_virtuel(nom, graine, ReglagesLienVirtuel { .. })` rendent deux `Lien` ; `envoyer`/`recevoir` via le trait `fluxrust_core::PointAcces` ; horloge en pause, aucun port.
- Essai de liens entre modules : `GenreLien::Virtuel { graine, reglages }` à la place de `GenreLien::Memoire(..)` dans le `LienAssemble`, sans toucher au module (MOD-32). Un test qui piège un `Waker` voit le message de panique sur la sortie d'erreur même quand la garde l'attrape.
- Essai d'enregistrement sur le bus : `fabric.abonner(..)` puis `enregistrer_bus(chemin, flux, reglages, horloge, abonnement)` ; une tâche `spawn_blocking` (SQLite) empêche l'horloge en pause d'avancer, donc un `sleep` simulé attend que la capture soit au repos.
- Reproductibilité du bus virtuel = même nom, même graine, mêmes réglages, mêmes appels, horloge en pause, runtime à un seul thread ⇒ mêmes trames aux mêmes instants ; rien n'est garanti en multi-thread.

## 8. Pièges connus
- `enregistrer` s'abonne dans la fabrique : une relance re-souscrit, les trames entre-temps sont perdues. Il ne rend plus `Result<(), String>` : pour `superviser`, convertir (`.map(|_| ()).map_err(|e| e.to_string())`). Télémétrie : une erreur d'écriture ne relance pas le module ; une erreur d'ouverture, si. Strict : la première perte rend `Err`, donc le superviseur relance et un trou `relance` est écrit.
- `suivant` saute les pertes (`Lagged`) : ne jamais lire avec `recv()` + `?`.
- Pour relire un enregistrement, passer par `lire_par` (une trame à la fois), jamais un `Vec` de tout le fichier.
- Copier un `.db` sans son `-wal` perd les dernières trames : le rejeu le signale dans `fichiers_en_wal` du bilan. Après Ctrl+C, les dernières trames peuvent être dans `-wal` : copier `.db`, `-wal`, `-shm` ensemble. Le démarrage suivant fusionne le `-wal` (point de contrôle). L'orchestre arrête les modules, mais le journal ne s'arrête pas encore sur signal (D-07b) : son arrêt propre reste à faire (§9).
- Un horodatage vient de l'horloge système : un recul de l'horloge peut réduire un écart à 0 (géré), un saut en avant est plafonné à 10 s au rejeu.
- `Dossier::fichier` ne contrôle pas quel module écrit quel fichier : c'est le système de fichiers qui décide des droits.
- Tests exécutés ici en root : les refus de droits ne sont pas testés.
- Pilote SocketCAN (banc) sans `SO_RCVBUF` : 6 à 24 % de trames perdues sur `vcan0`, même à 10 Mbit/s. Un plafond de débit seul ne suffit pas. Avec `SO_RCVBUF` 4 Mio : 0 perte (détail §11).
- Orchestre : un module sans `battement_max` qui n'appelle jamais `pret()` retient seulement ceux qui en dépendent, jusqu'à l'arrêt ; les prérequis d'un même module sont attendus l'un après l'autre, donc un prérequis jamais prêt masque l'échec d'un prérequis suivant. Lâcher l'orchestre sans `arreter` laisse les supervisions déjà lancées continuer, et plus aucun module n'est lancé. Entre modules sans lien, aucun ordre de lancement n'est promis.
- Bus : un abonné voit des numéros de séquence non contigus (filtres, écho) : un saut n'est pas une perte. Pendant un `send`, le bus ne lit pas le backend et ne sert pas les commandes (tête de file, bornée par l'échéance de l'appelant). `Ok` de `emettre` ne prouve ni la remise à un pair, ni une présence sur un fil.
- Liens : `Ok` de `envoyer` ne prouve pas la remise (sur le lien virtuel, le message peut être perdu par tirage). File pleine = `Echeance` après attente bornée par l'échéance, jamais `Refus` (réservé aux droits, D-05b). Lâcher une extrémité ferme le lien : `envoyer` rend `Ferme` aussitôt ; `recevoir` rend d'abord les messages restés en file. Le lien virtuel retient jusqu'à `capacite + 1` messages par sens.
- Bus relancé : après une panique, chaque `AbonnementCan` rend `Ferme` pour toujours, il faut rappeler `abonner` (`Ferme` ne dit pas si le bus reviendra). `BusArrete` peut être passager : un `EmetteurCan` d'avant la panique refonctionne après la relance. Les trames reçues pendant la panne sont perdues sans être comptées.
- Droits (D-05b1) : une sous-tâche détachée qui garde une poignée garde aussi son budget jusqu'à son `drop`, même morte. `travaux` borne les émissions dont l'appel n'est pas revenu ou dont la demande est encore dans la file du bus ; il ne borne pas le débit. `can_lire` refuse plus de 32 filtres ou une capacité au-dessus de 65 536 (plafonds de sûreté). La frontière est une frontière d'API : elle ne vaut que si chaque pack est audité (Q-35).
- Après un `Echeance`, attendre avant de réémettre si `travaux` est petit : la part reste prise tant que le bus n'a pas retiré la trame (`FilePleine`).
- Un manifeste au-delà de 60 s de `delai_arret` ou de `battement_max` est refusé (`DureeHorsBornes`) ; pour un battement plus lent, `None`. `superviser` seul : ne jamais donner un `battement_max` énorme, la supervision panique (corrigé en D-05b3).
- Bus : `Instantane.abonnements` peut compter des abonnements lâchés (purge amortie, plancher 16). `reveils_en_panique` non nul = un module a un `Waker` qui panique : à chercher à l'audit du pack. `abonner` s'appelle dans le runtime tokio.
- Dans `bus.rs`, deux règles : ne jamais lâcher à la main un `Sender` qui mène à un module (passer par `Enveloppe`) ; ne jamais faire attendre un futur de module sur un canal borné ou un sémaphore dont la tâche du bus rend les places (passer par le relais, qui dépose lui-même la commande), sinon le réveil du module tourne dans la tâche du bus (P1) ou un module oublieux vole les places des autres (V1).
- Liens entre modules (D-05b2) : après `Ferme`, lâcher l'extrémité puis rappeler `ctx.lien(role)` ; tant que l'ancienne vit, `lien` rend `BudgetEpuise`. Un fournisseur appelle `pret()` avant d'attendre `suivant` : ses consommateurs ne sont lancés qu'ensuite. `suivant` peut rendre une extrémité déjà morte (consommateur reparti) : lire `Ferme`, la lâcher. Après `BudgetEpuise` de `suivant`, l'extrémité attend toujours : lâcher une poignée avant de rappeler, sinon la boucle tourne à vide. `lien_fourni` prend une session par `LiensFournis` ouvert : en garder un par lien, pas un par appel.
- Stockage et assemblage (D-05b2) : un dossier d'espace doit être absolu et sans `..` ; les dossiers se comparent par leur texte, les liens symboliques ne sont pas vus. L'occupation disque est déclarée par le module, pour tous ses espaces à la fois ; le runtime ne mesure rien. Dossier refusé, doublon d'espace ou de réglage de lien : `RessourceExclusive`, dont le message parle à tort de « deux écrivains ».
- Dans `contexte.rs` : ne jamais rendre `true` depuis un `send_if_modified` appelé dans un `Drop` (réveil non gardé) ; tout réveil d'une table de lien passe par `gardee`.
- `fetch_update` des atomiques est déprécié sur la chaîne récente et `try_update` n'existe pas en 1.85 : écrire la boucle `compare_exchange_weak`.
- `enregistrer_bus` : choisir la politique de l'abonnement selon `reglages.niveau` (strict avec strict, télémétrie avec télémétrie). Un trou `Perte(n)` est daté à la lecture, donc après les trames qui le suivent.
- Une trame FD ou distante n'est pas enregistrée par le journal actuel (comptée perdue, trou `non_representable`).

## 9. Non fait / hors périmètre actuel
Bus virtuel en mémoire (B-10, non fait) · pilote d'interface (hors périmètre, C-01) · configuration depuis fichier · arrêt du journal sur signal (D-07b) · mesure de débit sous charge · chiffrement des données enregistrées.

## 10. Historique utile
Audit fait (10 points) et corrigés : `/donnees` ignoré ; enregistrement par lots en transaction ; `busy_timeout` 5 s ; rejeu en lecture seule ; `signaler_pertes` ; handshake écho ; tests ajoutés.
Pertes de trames sur vcan : réglées dans le pilote du banc par `SO_RCVBUF` 4 Mio ; le test de charge plafonne l'émission à 10 Mbit/s. Valeurs dans §11 et dans README « Valeurs testées ».

## 11. Valeurs testées (vcan0, un seul poste)
- Charge, trames de 1 octet, vitesse maximale, 50 000 trames : défaut noyau 0 à 24 % perdues (4 lancements) ; `SO_RCVBUF` 4 Mio 0 perte (8/8).
- Charge, trames de 8 octets, plafond 10 Mbit/s : défaut noyau 6 à 15 % perdues (5/5) ; `SO_RCVBUF` 4 Mio 0 perte (5/5), émission en 556 ms (555 ms attendues).
- Aller-retour standard et étendu OK ; bus silencieux respecte le délai ; enregistrer puis rejouer : 2 000 sur 2 000, même ordre.
- Panne : `Disconnected` après 7,04 s (mesure du 19/12, non relancée ; une mesure antérieure donnait 3,8 s, non expliqué).
- `rmem_default` 212 992 octets, `rmem_max` 4 194 304 octets sur ce poste. Les chiffres ne valent pas pour un bus réel.
