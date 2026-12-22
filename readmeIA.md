# readmeIA — FluxRust (pour agent IA)

Ce fichier est la maison des règles de code, de l'API actuelle, des recettes et des pièges. Carte du dépôt pour un humain : [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md). Ajouter un pack pas à pas : [`docs/GUIDE_DEVELOPPEUR.md`](docs/GUIDE_DEVELOPPEUR.md). Règles des agents : [`AGENTS.md`](AGENTS.md). Les numéros de section de ce fichier sont cités ailleurs : ne pas les changer.

## 1. Projet
- Workspace Rust, édition 2021, `rust-version` 1.89. Runtime : `tokio`.
- But : application découpée en **modules supervisés** qui lisent et émettent des **trames CAN** sur un bus logiciel (`Fabric`) et s'échangent des messages par des liens. Un module qui tombe est relancé ; les autres ne bougent pas.
- État : le runtime existe (registre, superviseur, orchestre, contexte de module, bus logiciel, bus virtuel, liens de messages, harnais d'essai), ainsi que le journal (enregistreur et rejeu, modules supervisés), le démonstrateur `app` et trois packs (`modele`, `pico-liaison`, `pico-requete`).
- Pas de pilote CAN dans le dépôt (décision C-01) ; SocketCAN reste dans le banc externe. Pas de module métier.
- Langue : docs, commentaires et messages d'erreur en français. Garder ce style.

## 2. Carte du dépôt
| Chemin | Rôle | API |
|---|---|---|
| `crates/core` (`fluxrust-core`) | Types et contrats partagés, ni module métier ni pilote ; ne dépend de rien d'autre que du strict nécessaire (`tokio` seul) | §5.1 |
| `crates/runtime` (`fluxrust-runtime`) | Registre, superviseur d'un module, orchestre, contexte de module, bus logiciel, bus virtuel, liens de messages, harnais d'essai et de conformité. Dépend de `fluxrust-core` et `tokio` | §5.2 |
| `crates/journal` | Aide : enregistrer, rejouer, handshake, en SQLite local ; deux modules supervisés, enregistreur et rejeu (D-07b3). Dépend de `fluxrust-core`, `fluxrust-runtime` (D-07b1), `tokio` et `rusqlite` | §5.3 |
| `crates/app` (binaire `fluxrust`) | Démonstrateur du plan §16.4, en deux phases sur une même `Fabric` (D-08d). Dépend de `journal`, `fluxrust-pack-pico-liaison`, `fluxrust-pack-pico-requete` ; pas de `packs/modele` | §5.4 |
| `packs/modele` (`fluxrust-pack-modele`) | Modèle de pack à copier : compte les trames d'un bus (`can.lire`, rôle `bus`) ; ni inscrit dans `app`, ni dépendance d'`app` ; valeurs chiffrées d'exemple | §5.4 |
| `packs/pico-liaison` (`fluxrust-pack-pico-liaison`) | Pack de transport d'exemple (Pico, fictif) : trames CAN classiques `0x600` et `0x601`, relayées vers le lien `pico` ; assemblé dans `app` (D-08d) | §5.4 |
| `packs/pico-requete` (`fluxrust-pack-pico-requete`) | Pack d'application d'exemple (Pico, fictif) : requêtes `Echo` et `Compter` sur un lien ; ne voit ni trame ni bus ; assemblé dans `app` (D-08d) | §5.4 |
| `README.md` | Entrée pour un humain et « Guide pour les agents IA » (liens, pas de tutoriel) | — |
| `docs/` | Spécifications, ADR, état du projet, rapports ; ordre de lecture : `docs/INDEX.md` | — |

Dépendances : `tokio` (workspace, option `signal` pour Ctrl+C : elle ajoute `signal-hook-registry`, `mio`, `errno`, `wasi`, `windows-sys`, `windows-link` au `Cargo.lock`, accord Q-25), `rusqlite` 0.32 `bundled` (journal seulement). Aucune autre.

## 3. Règles impératives
1. Erreur de bus/pilote = `Result`, jamais `panic!`.
2. Pas de `panic = "abort"` (la reprise repose sur la panique attrapée).
3. Pas de `Mutex` partagé entre modules : passer par `canal` hors module, par les services du `ModuleContext` (bus, liens) dans un module. Seule exception encadrée : le verrou interne du bus virtuel (`crates/runtime/src/virtuel.rs`), privé au fichier, jamais tenu pendant un `.await`, empoisonnement repris.
4. Toute attente (bus, réseau, délai) a une limite : `tokio::time::timeout`.
5. Pas de blocage dans une tâche async : `std::thread::sleep`, lecture bloquante → API async ou `spawn_blocking` (SQLite est traité ainsi).
6. Aucun port réseau ouvert sans accord explicite de l'utilisateur.
7. Ne pas modifier/supprimer de fichier sans accord de l'utilisateur (sauf demande explicite de le faire).
8. `donnees/` (bases des modules) : jamais versionné (`.gitignore`). Il contient des trames du bus. Depuis D-08d, `app` y écrit de nouveau : un dossier neuf par lancement, `donnees/demonstration/run-<secondes>-<pid>/`, bâti sur le dossier courant (absolu). Lancé ailleurs qu'à la racine, il crée `donnees/` là où il est lancé, hors du `.gitignore` : ne pas publier ces bases.

## 4. Commandes (depuis la racine)
Les lignes de contrôle complètes (CI locale, MSRV, doc) sont dans `AGENTS.md` §5.
```
cargo build
cargo test --workspace            # attendu : 681 tests OK et 13 ignorés, les mesures M0 à M8 (détail par crate : AGENTS.md §5)
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo run -p fluxrust             # se termine seul par "démonstration complète", code 0 (contrôle : AGENTS.md §5)
```
Avant de committer : fmt + clippy + tests doivent passer.

Mesures, hors contrôles (machine au repos). Les deux `--skip` écartent M5b et M8, qui se lancent seuls : M5b prend environ 1,2 Go de mémoire ; **M8 écrit environ 113 Gio et demande l'accord du propriétaire**. Ne jamais retirer le `--skip` de M8. M5b seul, M7 seul, M8 seul et `MESURE_REDUITE` : `AGENTS.md` §5.
```
cargo test -p fluxrust --release --locked --offline --test mesures -- --ignored --nocapture --test-threads=1 --skip m5_registre_profondeur_limite --skip m8_purge_gros_fichier_a_la_rotation
```

## 5. API par crate

### 5.1 `core` (`fluxrust-core`)
- `CanFrame` : `Copy`, 76 octets sur ce poste, ID 11/29 bits, champs privés. Trois constructeurs validés :
  - `new` : trame classique, 8 octets au plus ;
  - `new_fd` : longueurs 0 à 8, 12, 16, 20, 24, 32, 48, 64, avec `brs` et `esi` ;
  - `new_remote` : trame distante, `dlc` 0 à 8.
- Accesseurs de `CanFrame` : `is_fd`, `brs`, `esi`, `is_remote`, `dlc`.
- `IdBus` (numéro de bus) ; `Sens` (`Recue`, `Emise`) ; `TrameBus` (enveloppe bus : séquence, horodatage, sens, trame ; remplie par le bus logiciel, `crates/runtime/src/bus.rs`).
- `Manifeste`, `Version`, `Besoin`, `Dependance`, `Budgets`, `nom_valide`.
- `nom_valide(nom)` : non vide ; lettres ASCII, chiffres, `-` et `_` seulement ; et, depuis D-14a, **le nom ne finit pas par `-AAAA-MM-JJ`** (onze derniers octets : tiret, quatre chiffres, tiret, deux chiffres, tiret, deux chiffres ; pas de contrôle de calendrier, `x-9999-99-99` est refusé aussi).
  - Refusés : `bus-2026-12-01`, `-2026-12-01`. Acceptés : `bus-2026-12`, `bus_2026-12-01`, `2026-12-01`, `bus-2026-12-01-a`.
  - Une seule règle pour tous les noms : `id` de module, instance, `fournit`, bus (`NomBus::new`), espace, `fichier` de l'enregistreur et du rejeu, `Dossier::fichier`.
  - Raison : `<nom>.db` porterait le nom du fichier du jour d'un autre flux, que la rétention supprime (D12B-02). Seul `Dossier::fichier` fabrique `<nom>.db` ; les autres noms suivent la même règle par simplicité.
  - Les messages d'erreur disent « nom invalide » sans dire pourquoi (D14A-04, ouvert).
- `DriverError` (`Disconnected`, `Invalid`, `Timeout`) ; trait `CanDriver` (async `open`, `send`, `recv`, `close`, futurs `Send`).
- `PointAcces` : trait des extrémités de lien (`envoyer`, `recevoir`).
- `canal::<T>(cap)` : un émetteur et un premier abonné, sur `tokio::sync::broadcast` ; capacité par abonné, `cap` ≥ 1 ; `tx.subscribe()` donne un abonné par consommateur ; `tx.send` n'attend jamais.
- `suivant(&mut rx)` : saute les pertes, rend `Some(trame)`, ou `None` si le flux est fermé.
- `signaler_pertes(n)` : écrit dans les logs `[flux] n messages perdus depuis le dernier bilan`, au plus une fois par seconde.
- Chaque abonné d'un `canal` reçoit une copie de chaque message ; `CanFrame` est `Copy` et sans allocation, la copie est bon marché.
- Un abonné trop lent perd ses plus anciens messages ; l'émetteur ne bloque jamais, même si un abonné est lent.
- Après une relance, un module à flux repart sur les messages suivants, sans rattrapage (comportement voulu pour des données temps réel) ; il se termine proprement (`Ok`) quand le flux est fermé.

### 5.2 `runtime` (`fluxrust-runtime`)
Registre (`registre.rs`) :
- `verifier(&Assemblage) -> Result<Plan, ErreurRegistre>` ; types `Assemblage`, `Inscription`, `Liaison`, `Plan` (dont `prerequis`), `Droit`, `ErreurRegistre`, `API`.

Superviseur et module (`superviseur.rs`, `module.rs`) :
- `superviser(Reglages, PointEntree) -> (Suivi, JoinHandle<Sante>)` ; types `Reglages`, `Suivi`, `Sante`, `EtatModule` (8 états), `ErreurModule`, `Bilan`, `ModuleContext`, `adapter`, `point_entree`.
- `Reglages` porte `delai_demarrage: Option<Duration>` : `None` = pas de limite, pour `superviser` seul ; le `Manifeste` porte `delai_demarrage: Duration`, obligatoire (D-05b3).

Contexte de module (`contexte.rs`) :
- D-05b1 : `ModuleContext::can_lire(role, filtres, politique, capacite)` (async) rend un `AbonnementModule` ; `can_emettre(role)` rend un `EmetteurModule` ; `compteurs()` rend un `CompteursModule`.
- D-05b2 : `lien(role)` rend un `LienModule` (`PointAcces`) ; `lien_fourni(nom)` rend un `LiensFournis` (`consommateurs()`, `suivant(echeance)`).
- D-05b2 : `stockage(role)` rend un `Stockage` (`dossier()`, `ecriture()`, `limite_octets()`, `declarer_occupation(n)`) ; `config(cle)` rend un `Option<&str>`.
- `ErreurService` : `DroitRefuse`, `NonLie`, `BudgetEpuise`, `Fermee`. Refus comptés et tracés : `Suivi::refus`, `EvenementRefus`.

Orchestre (`orchestre.rs`) :
- `Orchestre::demarrer(Ressources { fabric: Option<Arc<Fabric>>, espaces, liens: Vec<LienAssemble> }, Vec<ModuleALancer>)` vérifie l'assemblage puis lance en tâche de fond.
- `LienAssemble { ressource, genre: GenreLien }` ; `ModuleALancer { inscription, entree, config }` ; `EtatLancement`.
- Chaque module est lancé dès que ses prérequis sont en marche, sans attendre les modules sans lien ; sinon il est écarté, `EtatLancement::non_lance` dit pourquoi.
- `suivi`, `etats`, `attendre_la_fin`, `arreter` : l'arrêt suit l'ordre inverse du plan, un module après l'autre, avec le délai de chaque manifeste.

Bus virtuel (`virtuel.rs`) :
- Réseau CAN en mémoire reproductible par graine : `ReseauVirtuel`, `NoeudVirtuel` (qui implémente `CanDriver`).
- Réglages : latence, gigue, perte, duplication, réordonnancement, altération, déconnexion, erreur injectée, saturation. Ni arbitrage ni débit ; ne prouve rien sur du matériel.

Bus logiciel (`bus.rs`) :
- `Fabric` : un bus logique par tâche, trames datées et numérotées, abonnés à file bornée en télémétrie ou strict avec frein, filtres accordé ET demandé, reconnexion.
- Émission : `Fabric::emetteur(bus, qui)` donne un `EmetteurCan` dont `emettre(trame, echeance)` met en file bornée et attend l'acceptation du pilote.
- Six erreurs `ErreurEmission` : `FilePleine`, `Echeance`, `BusDeconnecte`, `BusArrete`, `TrameInvalide`, `DroitRefuse` (réservé à D-05).
- Des `Timeout` consécutifs du backend mettent le bus en `Degrade` ; le premier succès le rétablit.
- Un bus inscrit par `ajouter_bus_relancable(config, ReglagesRelance, fabrique)` est relancé après une panique de sa tâche, avec l'attente de MOD-36 et une limite sur fenêtre glissante ; au-delà, quarantaine (`Instantane.quarantaine`).
- `FinAbonnement` : `Debordement`, `Ferme` (arrêt demandé), `Panne` (tâche du bus tombée), ADR-0007. `AbonnementCan::fin_constatee()` lit la fin sans consommer.

Liens de messages (`liens.rs`) :
- `lien_memoire(ReglagesLien { taille_max, capacite })` et `lien_virtuel(nom, graine, ReglagesLienVirtuel { .. })` rendent deux `Lien` (essais : §7). `GenreLien::Memoire(..)` ou `GenreLien::Virtuel { graine, reglages }` dans un `LienAssemble`.

Harnais (essais seulement, sans `pub use` : `fluxrust_runtime::harnais::…`) :
- `Banc::monter(PlanEssai { bus, espaces, liens, modules }) -> Result<Banc, ErreurBanc>` ; `BusEssai::neutre(nom, graine)` ; `module_essai(instance, manifeste, liaisons, entree)`.
- `Banc::{pair, reseau, suivi, etats, compteurs, instantane, attendre, demonter}` ; `RapportBanc` ; `ecarts_de_conformite(&rapport, instance) -> Vec<Ecart>`.

### 5.3 `journal`
- `Dossier::ouvrir(racine)` crée le dossier. `dossier.fichier("nom")` → `<racine>/nom.db`. Nom : la règle de `nom_valide` (§5.1 : `[A-Za-z0-9_-]+`, sans date `-AAAA-MM-JJ` finale, depuis D-14a), sinon `ErreurJournal::Nom`. Les droits sont ceux du système de fichiers : si l'utilisateur du programme n'a pas le droit d'écrire dans le fichier, l'erreur remonte au module (et au superviseur), sans contournement.
- `Journal::ouvrir(chemin)` (crée + WAL + tables `trames`, `sessions`, `trous`, attente base 5 s) ; `Journal::ouvrir_lecture(chemin)` (lecture seule, ne crée rien) ; `ecrire_lot(&mut, flux, &[(horodatage_us, trame)])` ; `lire_par(&self, flux, voir)` → `Enregistrement{flux, horodatage_us, trame, seq, session}` trame par trame (`voir` renvoie `false` pour arrêter). `ecrire_lot` accepte les trames FD et distantes (format v2, ADR-0008) et laisse `seq` et `session` à NULL. `seq: Option<u64>` (séquence de l'enveloppe du bus) et `session: Option<i64>` (`id` de la session de capture) valent `None` pour une ligne écrite avant la v2 ou par `ecrire_lot`. Pas de `ecrire` ni `lire` seuls : retirés de l'API, les tests ont leurs aides.
- Lecture : `Journal::ouvrir_lecture(fichier)?.lire_par("bus", |e| { ...; true })?` ; le fichier est un fichier du jour, par exemple `donnees/enregistreur-2026-12-19.db`.
- `ErreurJournal` (aucun type SQLite exposé) : `Base(String)`, `Occupee` (base tenue par un autre processus au-delà de l'attente), `Plein`, `Trame(DriverError)` (ligne relue invalide), `Dossier(io::Error)`, `Nom(String)`, `Version(i64)` (fichier plus récent que la version connue), `Schema(String)` (colonnes de `trames` inattendues, ou texte d'état ou de cause inconnu). La variante `NonRepresentable` est retirée depuis D-13a (ADR-0008 D3).
- Un processus qui attend une base occupée par un autre processus patiente jusqu'à 5 s, puis renvoie une erreur.
- Format v2 (ADR-0008) : tables `trames`, `sessions` et `trous`, `PRAGMA user_version` = 2 ; `trames` a quatre colonnes de plus qu'en v1 (`drapeaux`, `dlc_rtr`, `seq`, `session`). Un fichier v0 ou v1 est migré en place à l'ouverture en écriture (`Journal::ouvrir`), sans toucher aux lignes, et lu tel quel en lecture seule (`ouvrir_lecture` ne migre jamais). Une version plus récente ou une table `trames` inattendue est refusée avant toute écriture, sans que le fichier soit modifié.
- L'index `trames_flux` est créé à l'ouverture en écriture : un fichier ancien l'obtient à sa prochaine écriture. Une ouverture en lecture seule ne le crée pas.
- La compilation demande un compilateur C (`cc`) : SQLite est embarqué (`rusqlite` en mode `bundled`), un fichier local, aucun serveur, aucun port réseau.
- Sessions et trous : `version()` ; `ouvrir_session(flux, Niveau, debut_us) -> id` ; `clore_session(id, EtatSession, fin_us, Compteurs)` (refuse `Ouverte` et une session déjà close) ; `ecrire_trou(&Trou)` ; `derniere_session(flux)` ; `sessions(flux)` ; `trous_par(flux, voir)`.
- `interrompre_session(id, maintenant_us)` passe une session `ouverte` à `interrompue` et écrit le trou `arret_non_propre`, en une transaction. Types : `Niveau`, `EtatSession`, `Cause` (méthode `texte()`), `Compteurs`, `Session`, `Trou`. `Cause::BusEnPanne` (`bus_en_panne`) est écrite depuis le format v2 ; `Cause::NonRepresentable` est seulement lue (trous de fichiers v1), plus jamais écrite.
- Fichier v0 en lecture : `sessions` vide, `trous_par` sans appel, `version()` = 0.

Enregistrer (flux) :
- `async fn enregistrer(chemin: PathBuf, flux: &'static str, reglages: ReglagesCapture, rx) -> Result<BilanCapture, ErreurCapture>` : écrit par lots (≤ 256 par transaction) hors thread async, en lisant pendant l'écriture ; `synchronous = FULL` : une coupure de courant ne perd pas les lots déjà écrits, mais les écritures sont plus lentes.
- Horodatage = heure de dépilement du flux, pas de réception sur le bus (JRN-27) ; il est comprimé sous charge.
- Strict = échec à la première perte (`Err(Perte { cause, bilan })`, session `echouee`) ; télémétrie = la capture continue ; dans les deux cas chaque perte est une ligne de `trous`.
- `ReglagesCapture { niveau, tentatives, retention }` : `tentatives` ≥ 1 (essais d'écriture d'un lot en strict) ; 0 = `ErreurCapture::Reglage`. `retention: Option<Duration>` (D-12b, JRN-30), sans valeur par défaut : `None` = rien n'est supprimé ; `Some(d)` = purge des fichiers du jour échus (§8.1) ; `Some(Duration::ZERO)` = `ErreurCapture::Reglage`.
- `BilanCapture { session, etat, compteurs, trous, fin_incomplete, fusions_en_echec }` + `complet()` ; `observees = commitees + perdues`.
- `ErreurCapture` : `Reglage`, `Ouverture(ErreurJournal)`, `Perte { cause, bilan }` (aussi pour une panique de la tâche d'écriture, cause `PaniqueEcriture`).
- Une session par fichier du jour. Au démarrage : fusion des `-wal`, session `ouverte` laissée par un arrêt brutal passée à `interrompue`, trou `relance` après une session `echouee`. `Journal::derniere_trame(flux)` rend `(id, horodatage)` de la dernière trame.
- Un fichier par jour UTC : `chemin` = `donnees/enregistreur.db` donne `donnees/enregistreur-2026-12-19.db` pour le 19 décembre 2026. Une trame est écrite dans le fichier de son propre jour, même si un lot passe minuit.
- Les trames perdues (module trop lent) ne sont pas écrites : elles sont comptées dans le bilan et inscrites dans `trous` avec leur cause. Une erreur d'écriture fait perdre le lot en cours : en télémétrie la capture continue, en strict elle échoue après les essais prévus.
- Un trou qui ne peut pas lui-même être écrit est gardé en mémoire (un par cause) et réessayé ; s'il en reste un à la fin, la session reste `ouverte` et le bilan le dit (`fin_incomplete`).
- La capacité du canal fixe la taille de rafale absorbée (mesure : dans le fichier des mesures antérieures, §A) ; l'exemple de recette utilise 65 536, soit environ 5 Mo (65 536 × 76 octets).
- Les trames FD et distantes sont enregistrées comme les autres (format v2, D-13b). `enregistrer` écrit `session` et laisse `seq` à NULL (un flux `broadcast` n'a pas d'enveloppe).

Enregistrer (bus) :
- `async fn enregistrer_bus(chemin, flux, reglages, horloge: Horloge, abonnement: AbonnementCan, arret: impl Future<Output = ()>, delai_arret: Duration) -> Result<BilanCapture, ErreurCapture>` (D-07b1, D-07b2) : même capture, mais lit un `AbonnementCan` du bus logiciel.
- Chaque trame est datée par `TrameBus.horodatage_us` (JRN-27 acquis sur ce chemin). La séquence de l'enveloppe est écrite dans `seq`, sans calcul (un saut n'est pas un trou) ; le sens n'est pas écrit (décision du propriétaire du 22/12/2026, ADR-0008). `horloge` = celle de la `Fabric` qui a donné l'abonnement.
- `Perte(n)` = trou `abonne_lent` de `n` trames exactement ; `Ferme` = fin normale.
- `Debordement` = trou de nombre inconnu, une perte comptée, session `echouee`, `Err(Perte)` aux deux niveaux.
- `Panne` = trou `bus_en_panne` de nombre inconnu, une perte comptée, `Err(Perte)` aux deux niveaux (le superviseur relance).
- Arrêt sur signal : la capture s'arrête quand `arret` se termine (`std::future::pending()` = jamais), écrit ce qu'elle a lu, clôt la session, sort du WAL, sans fermer le bus.
- Passé `delai_arret` (aucune valeur par défaut), le reste est compté perdu (trou `arret_delai` ; strict : `Err(Perte)`, télémétrie : `Ok` non complet).
- `AbonnementCan::suivante_sans_attente` : lecture sans attente, mêmes compteurs que `suivante`.

Rejouer :
- `async fn rejouer(chemin: PathBuf, flux: &'static str, reglages: ReglagesRejeu, tx: Sender<CanFrame>) -> Result<BilanRejeu, ErreurRejeu>` : republie les trames sur un flux avec les écarts réels / `facteur` (1.0 = temps réel, 2.0 = deux fois plus vite), sur des échéances absolues (un retard est rattrapé) ; le module se termine après la dernière trame.
- `ReglagesRejeu { facteur, ecart_max }` sans valeur par défaut (`ECART_MAX` = 10 s est publique) ; facteur ≤ 0 ou NaN → `Err(Facteur)`.
- Une pause entre deux trames est plafonnée par `ecart_max` : un saut d'horloge ne bloque pas le rejeu.
- `chemin` = base sans date (`donnees/enregistreur.db`) : lit tous les fichiers `<nom>-AAAA-MM-JJ.db` dans l'ordre, trou entre jours compris ; aucun fichier → `Err(Fichiers)` (ne crée rien, ne crée jamais de fichier) ; lecture seule.
- Lit trame par trame (pas de chargement complet en mémoire).
- Un fichier ou une ligne abîmés n'arrêtent pas le rejeu : le fichier est au bilan et on passe au suivant ; un bilan incomplet est un `Ok`. Les trames d'un fichier abîmé qui précèdent la ligne invalide sont rejouées, les suivantes de ce fichier non.
- `BilanRejeu { rejouees, fichiers_lus, trous, perdues_connues, trous_de_nombre_inconnu, fichiers_v0, fichiers_abimes, fichiers_en_wal, jours_manquants, interrompu, non_emises }` + `complet()`. `ErreurRejeu` : `Facteur`, `Fichiers(ErreurJournal)`, `Interne(String)`.
- Une relance de `rejouer` recommence depuis le début du journal.
- `async fn rejouer_bus(chemin, flux, reglages: ReglagesRejeu, emetteur: EmetteurCan, echeance: Duration) -> Result<BilanRejeu, ErreurRejeu>` (D-07b2) : comme `rejouer`, mais émet sur le bus logiciel ; `echeance` = celle de chaque `emettre`.
- Émission refusée : comptée dans `non_emises`, sans nouvel essai, le rejeu continue ; `BusArrete` : fin, `interrompu`. `complet()` exige `non_emises == 0`. Ne pas rejouer sur le bus qu'on enregistre.

Modules du journal (D-07b3) :
- Rôles `ROLE_BUS` (`"bus"`) et `ROLE_ESPACE` (`"espace"`).
- `const fn manifeste_enregistreur(budgets, delai_arret, delai_demarrage) -> Manifeste` (id `journal-enregistreur`, `can.lire` + `stockage.ecrire`) et `const fn manifeste_rejeu(budgets, delai_arret, delai_demarrage) -> Manifeste` (id `journal-rejeu`, `can.emettre` + `stockage.lire`) ; `battement_max: None`, aucune valeur par défaut.
- `module_enregistreur(ReglagesEnregistreur { fichier, flux, capture, capacite, horloge, delai_arret }) -> PointEntree` ; `module_rejeu(ReglagesModuleRejeu { fichier, flux, rejeu, echeance }) -> PointEntree`.
- Base : `<dossier de l'espace>/<fichier>-AAAA-MM-JJ.db`. Budget disque non déclaré (Q-41).
- Enregistreur : prêt après l'ouverture (JRN-42), arrêt par `ctx.arret()`, `Bilan` « N observées, N écrites, N perdues, N trous ». Erreurs : `Reglage`, nom invalide, espace sans écriture → `Configuration` ; `Ouverture` → `Ressource` ; `Perte` → `Transitoire`.
- Rejeu : `Bilan` « N rejouées, N non émises, N trous », un `Ok` incomplet est définitif ; `Facteur` → `Configuration`, aucun fichier → `Permanente`, `Interne` → `Transitoire` ; `BusArrete` arrête le rejeu.

Handshake :
- `async fn handshake(&tx, &mut rx, demande, prédicat, délai) -> Result<CanFrame, ErreurHandshake>` ; exemple d'appel : `handshake(&tx, &mut rx, demande, |t| t.id() == 0x11, délai)`.
- `ErreurHandshake::Delai` est la seule variante (la fermeture du flux est impossible, `tx` étant emprunté). Saute une seule copie de sa propre demande (elle revient par le flux) ; un écho identique ensuite est accepté.
- Sous charge, la capacité du canal doit couvrir les trames reçues pendant le délai ; sinon la réponse peut être sautée et l'appel renvoie `Delai`.

### 5.4 Packs et `app`
- `packs/modele` : `MANIFESTE`, `entree() -> PointEntree`, `ROLE_BUS`, `FILTRE` (standard `0x700`–`0x70F`) ; essais dans `tests/conformite.rs`, par `fluxrust_runtime::harnais`.
- `packs/pico-liaison` : un message de 0 à 448 octets découpé en trames CAN classiques `0x600` (A vers B) et `0x601` (B vers A), relayé vers le lien `pico`. `MANIFESTE` (id `pico-liaison`, `can.lire` et `can.emettre` sur le rôle `bus`, fournit `pico`).
- `pico-liaison` : `entree(ReglagesLiaison) -> PointEntree`, `ReglagesLiaison { cote, echeance_trame, echeance_remise, ecoute }`, `Cote::{A, B}`, `REGLAGES_LIEN`, `LIEN`, `ROLE_BUS`, `TAILLE_MAX`, `ID_A_VERS_B`, `ID_B_VERS_A` ; codec privé ; tests dans `src/tests.rs`.
- `packs/pico-requete` : requêtes `Echo` et `Compter` sur un lien (rôle `lien`, `flux.publier` et `flux.abonner`) ; ne dépend pas de `pico-liaison` (dépendance de test seulement). `MANIFESTE` (id `pico-requete`, le même pour le répondeur et pour tout demandeur).
- `pico-requete` : `repondeur(ReglagesRepondeur) -> PointEntree`, `Session::nouvelle(lien)`, `Session::demander(Requete, echeance) -> Result<Reponse, ErreurRequete>`, `ROLE_LIEN`, `CORPS_MAX` (447) ; essais dans `src/tests.rs`.
- `crates/app` (binaire `fluxrust`, tout est privé dans `main.rs`) : démonstrateur en deux phases sur une même `Fabric` (deux bus virtuels en mémoire, `capture` et `rejeu`).
- Phase 1 : `enregistreur`, `liaison-a`, `liaison-b`, `repondeur`, `demandeur` sur `capture`. Phase 2 : `rejeu` seul sur `rejeu`.
- Il affiche les compteurs, vérifie quatre constats et se termine seul ; code 1 sur préparation impossible, assemblage refusé ou écart ; Ctrl+C : « arrêt demandé », code 0.
- Fonctions de `main.rs` : `demonstration(dossier, arret) -> Result<Releve, String>`, `ecarts(&Faits) -> Vec<String>`, `afficher(&Releve)`, `demandeur(depart) -> PointEntree` (module écrit dans `app`, sous `pico_requete::MANIFESTE`).
- Bases dans `<dossier courant>/donnees/demonstration/run-<secondes>-<pid>/`. Valeurs chiffrées de démonstration, pas des cibles (Q-43).
- Constantes de `main.rs` issues des repères (D-12a, D-12b) : `PLANCHER_ARRET_CAPTURE` (26 355 663 ns, VAL-31), dans un bloc `const _` dont l'assertion de compilation exige `PLANCHER_ARRET_CAPTURE <= DELAI_ARRET_CAPTURE < DELAI_ARRET_MODULE` : descendre `DELAI_ARRET_CAPTURE` sous le plancher ne compile plus. `RETENTION_CAPTURES` = 24 heures (QP-07), sans effet dans le démonstrateur : chaque lancement écrit dans un dossier neuf, et les dossiers `run-…` ne sont pas purgés.

## 6. Recettes
Les recettes d'assemblage se lisent avec `crates/app/src/main.rs` ; pour un pack, le chemin suivi pas à pas est `docs/GUIDE_DEVELOPPEUR.md`.

### Ajouter un module supervisé (dans `app`)
1. Un `ModuleALancer { inscription, entree, config }` par module : inscription = instance, manifeste statique, liaisons ; `config` = paires clé-valeur de l'instance.
2. Les confier à `Orchestre::demarrer(Ressources { fabric, espaces, liens }, modules)`, puis `orchestre.arreter().await` en fin.
3. Pour le CAN : le manifeste déclare un besoin `can.lire` ou `can.emettre` sous un rôle, l'`Inscription` lie ce rôle à un bus, le module appelle `ctx.can_lire(role, ..)` ou `ctx.can_emettre(role)`.
4. Toute attente de l'assemblage passe par un `select!` `biased` avec la demande d'arrêt en tête. Voir `crates/app/src/main.rs`.
5. Remplir `delai_demarrage` au manifeste (durée entre le lancement et `ctx.pret()`, non nulle, à mesurer) : un module lent déclare un délai à sa mesure, ou appelle `pret()` tôt puis `degrade(..)` le temps de finir.

### Superviser un module isolé (hors module, sans orchestre)
`superviser` seul reste possible : `superviser(reglages, entree)` rend `(Suivi, JoinHandle<Sante>)`. `entree` est un `PointEntree` : `point_entree(|ctx| async move { ctx.pret(); … Ok(Bilan{..}) })`, ou `adapter(f)` pour l'ancienne signature `async fn() -> Result<(), String>` (`f` doit être `Fn`, capturer des clones : `tx.clone()`, `tx.subscribe()` dans la fonction, jamais de `Receiver` créé à l'extérieur). `Reglages::du_manifeste` tire délai d'arrêt, battement et relances du manifeste.
```rust
let (_suivi, fin_bus) = superviser(reglages_bus, adapter(move || bus::lire_bus(tx.clone())));
let (_suivi, fin_ui) = superviser(reglages_ui, adapter(move || { let rx = pour_ui.subscribe(); bus::afficher(rx) }));
let _ = tokio::join!(fin_bus, fin_ui);   // attendre tous les JoinHandle, jamais un seul .await
```
- Dans l'extrait, `bus::lire_bus` et `bus::afficher` sont deux fonctions d'exemple de l'ancienne signature : elles ne sont pas dans le dépôt.
- `Ok` = arrêt définitif (pas de relance). `Err` relançable (`Transitoire`, `Dependance`, `Ressource`) ou panique = relance avec attente 100 ms → ×2 → plafond 30 s ; reset à 100 ms après 60 s de marche (constantes en dur de `crates/runtime/src/superviseur.rs` : les changer demande de modifier le fichier). Une panique dans un module ne fait pas tomber les autres.
- `Permanente` et `Configuration` arrêtent le module.
- Plus de `relances` échecs dans `fenetre_relances` : `Quarantaine` (plus de relance ; `Suivi::lever_quarantaine`).
- `Suivi::demander_arret` : arrêt coopératif (`ctx.arret()`), interrompu après `delai_arret` avec un bilan `complet: false`.
- `abort()` n'agit qu'à un point d'attente : un module qui bloque un thread n'est ni interrompu ni détecté par le battement.
- Plusieurs modules sans orchestre : un seul `tokio::join!` sur tous les `JoinHandle`, jamais un `.await` par module (le premier module qui tourne en continu bloquerait les suivants).

### Fournir un lien (D-05b2)
1. `fournit: &["nom"]` au manifeste ; budgets `sessions` (un par `LiensFournis` ouvert plus un par extrémité) et `file_entree` (`capacite` par extrémité) non nuls.
2. Dans le module : `ctx.pret()` **d'abord**, puis `let mut f = ctx.lien_fourni("nom")?;`.
3. Une boucle `f.suivant(echeance).await?` qui range chaque `(consommateur, extremite)`.

### Consommer un lien
1. Besoin `flux.publier` et/ou `flux.abonner` sous un rôle ; liaison du rôle à `"<fournisseur>.<nom>"`.
2. Un `LienAssemble { ressource, genre }` de cette ressource dans `Ressources.liens`.
3. Dans le module : `ctx.lien(role)?` puis `envoyer` / `recevoir` (`fluxrust_core::PointAcces`).

### Obtenir son dossier
Besoin `stockage.ecrire` (ou `stockage.lire`) lié à un `Espace { nom, dossier }` (dossier absolu, sans `..`) ; `let s = ctx.stockage(role)?; s.dossier()` ; déclarer l'occupation totale du module par `s.declarer_occupation(octets)?`.

### Lire sa configuration
Besoin `config.lire`, valeurs dans `ModuleALancer.config`, lecture par `ctx.config("cle")?` (`Ok(None)` si la clé n'existe pas).

### Enregistrer un bus comme module (D-07b3)
1. Un `static` par manifeste : `journal::manifeste_enregistreur(budgets, delai_arret, delai_demarrage)` ; budgets `sessions` ≥ 2, `file_entree` ≥ `capacite`, `disque_octets` non nul.
2. Un `ModuleALancer` dont l'`Inscription` lie `ROLE_BUS` à un bus et `ROLE_ESPACE` à un `Espace` (dossier absolu, créé par l'assemblage hors du thread async).
3. `entree: journal::module_enregistreur(ReglagesEnregistreur { .. })`, avec `horloge` = celle passée à `Fabric::new` ; son champ `capture` est un `ReglagesCapture { niveau, tentatives, retention }` : écrire `retention: None` (rien n'est supprimé) ou `Some(durée)` (dans `app` : `Some(RETENTION_CAPTURES)`, 24 heures).
4. Rejeu : `manifeste_rejeu` et `module_rejeu`, liés à un **autre** bus. Voir `crates/app/src/main.rs`.

### Enregistrer un flux (hors module)
```rust
let dossier = journal::Dossier::ouvrir("donnees")?;   // ou .expect
let fichier = dossier.fichier("enregistreur")?;
let reglages = journal::ReglagesCapture { niveau: journal::Niveau::Telemetrie, tentatives: 1, retention: None };
let (_suivi, fin) = superviser(reglages_module, adapter(move || { let rx = pour_journal.subscribe(); let (f, r) = (fichier.clone(), reglages); async move { journal::enregistrer(f, "bus", r, rx).await.map(|_| ()).map_err(|e| e.to_string()) } }));
```
Le canal du flux se crée avec `canal::<CanFrame>(65_536)` (voir §5.3, capacité et rafale). `enregistrer` rend un `BilanCapture` : `adapter` attend `Result<(), String>`, d'où la conversion.

### Rejouer (hors module)
`journal::rejouer(fichier.clone(), "bus", journal::ReglagesRejeu { facteur: 1.0, ecart_max: journal::ECART_MAX }, tx.clone())` dans un `adapter`, avec `.await.map(|_| ()).map_err(|e| e.to_string())` (un bilan incomplet reste `Ok` : une erreur ferait recommencer le rejeu depuis le début). Ne pas rejouer sur le flux qu'on enregistre en même temps (doublons : les trames sont enregistrées une deuxième fois). Pour un rejeu seul, ne pas lancer l'enregistrement, ou rejouer dans un autre flux.

### Handshake
Créer `rx = tx.subscribe()` **juste avant** l'appel, puis `handshake(&tx, &mut rx, demande, |t| …, Duration::from_millis(…))`. Les échanges passent par le flux : un enregistreur abonné au même flux les garde.

### Pilote d'interface
Hors périmètre (C-01, OWN-05), voir `AGENTS.md` interdits.

### Nouveau pack
1. Copier `packs/modele` en `packs/<nom>`.
2. Renommer le paquet (`fluxrust-pack-<nom>`) et l'`id` du manifeste.
3. Déclarer ses besoins et ses budgets.
4. Écrire le point d'entrée : `pret()` une fois les ressources obtenues, `ctx.arret()` en tête d'un `select!` `biased`, `ctx.battement()` à chaque tour, toute attente bornée.
5. Garder et adapter `tests/conformite.rs`.
6. Ajouter `"packs/<nom>"` à `members` du `Cargo.toml` racine, et rien dans `[workspace.dependencies]` ni dans `app`.
7. Verrou : une seule commande sans `--locked`, hors ligne, `cargo check --offline -p fluxrust-pack-<nom>` ; `git diff Cargo.lock` ne doit montrer que le bloc du paquet (`cargo metadata --offline` écrit le même bloc mais sort en erreur : il veut les crates de toutes les plateformes).
8. Dépendances permises : `fluxrust-core`, `fluxrust-runtime`, `tokio`. Avant la remise : la « Liste d'audit des packs » de `docs/MODULE_CONTRACTS.md`, point par point ; aucun fichier sous `crates/` ne doit changer.
- Un passage sur le banc ne prouve rien sur du matériel.

### Assembler un pack dans `app` (D-08d)
1. Une ligne par pack dans `crates/app/Cargo.toml` (`{ path = "../../packs/<nom>" }`, rien dans `[workspace.dependencies]`) ; un `ModuleALancer` par instance avec le `MANIFESTE` du pack et ses liaisons.
2. Pour `pico-liaison` : `ROLE_BUS` lié à un bus, `entree(ReglagesLiaison { cote, .. })`, et un `LienAssemble { ressource: "<instance>.pico", genre: GenreLien::Memoire(REGLAGES_LIEN) }` par instance dans `Ressources.liens`.
3. Pour `pico-requete` : `ROLE_LIEN` lié à `"<instance de liaison>.pico"`, `repondeur(ReglagesRepondeur { .. })` d'un côté.
4. De l'autre côté, un module demandeur écrit dans `app` sous le même `MANIFESTE` : `Session::nouvelle(ctx.lien(ROLE_LIEN)?)`, `ctx.pret()`, puis chaque `session.demander(..)` dans un `select!` `biased` avec `ctx.arret()` en tête.
5. Pour qu'un enregistreur voie tout, retenir le demandeur par un `watch` de départ donné une fois tous les modules `EnMarche`, pas par une dépendance de manifeste (JRN-01).
6. Deux assemblages l'un après l'autre : deux `Orchestre::demarrer` sur le même `Arc<Fabric>`, le premier arrêté avant le second.

### Nouveau crate
Ajouter à `members` du `Cargo.toml` racine ; `fluxrust-core.workspace = true`, `tokio.workspace = true` ; dans `app/Cargo.toml` sous `[dependencies]` (pas `[dev-dependencies]`) si `app` l'assemble.

### Lancer le démonstrateur
`cargo run -p fluxrust` : voir `AGENTS.md` §5 (sortie, dossier écrit, code de sortie). Le titre affiche le dossier des bases ; la dernière ligne est « démonstration complète ».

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
- Essai d'enregistrement sur le bus : `fabric.abonner(..)` puis `enregistrer_bus(chemin, flux, reglages, horloge, abonnement, arret, delai_arret)` (sans arrêt : `std::future::pending()`) ; une tâche `spawn_blocking` (SQLite) empêche l'horloge en pause d'avancer, donc un `sleep` simulé attend que la capture soit au repos.
- Essai d'arrêt sur signal : un `oneshot` dont la réception est passée en `arret`, délai d'une heure simulée, capture bornée par `tokio::time::timeout` (un défaut donne un échec net, pas un blocage). Un `timeout` simulé ne tombe pas tant qu'une tâche `spawn_blocking` tourne.
- Essai de rejeu sur le bus : fichiers écrits par `ecrire_lot`, `fabric.emetteur(bus, qui)?` passé à `rejouer_bus`, le pair lit par `recv` ; un abonné d'une autre identité voit `Sens::Emise`.
- Reproductibilité du bus virtuel = même nom, même graine, mêmes réglages, mêmes appels, horloge en pause, runtime à un seul thread ⇒ mêmes trames aux mêmes instants ; rien n'est garanti en multi-thread.
- Essai d'un module sur le banc : `#[tokio::test(start_paused = true)]` ; `let banc = Banc::monter(PlanEssai { bus: vec![BusEssai::neutre("a", 1)], espaces, liens, modules: vec![module_essai("m", &MANIFESTE, &[("role", "a")], entree)] }).await?` ; `banc.pair("a")` donne un nœud du « monde extérieur », à créer avant le trafic à observer ; `banc.attendre("m", EtatModule::EnMarche, limite).await` ; `let r = banc.demonter().await` ; `assert!(ecarts_de_conformite(&r, "m").is_empty())`.
- Essai d'un module sur le banc, suite : une panne s'injecte par `banc.reseau("a")`. Aucun port, aucun fichier : les dossiers d'espaces sont des chemins fictifs absolus.

### Écrire une mesure (D-09a)
Commandes : `AGENTS.md` §5. Rapports : `docs/reports/mesures/`.
- Dans `crates/app/tests/mesures.rs`, un essai `#[ignore]` qui commence par `let _g = garde("nom");`. `garde` refuse le débogage et imprime `VmHWM`.
- Un résultat, un appel `ligne("nom", &[c("champ_unite", valeur)])` ; l'unité est dans le nom du champ.
- Un montage neuf par point.
- Chaque attente passe par `borne(..)`. Une mesure abandonnée imprime `etat=non_terminee`.
- Les bases vont sous `dossier("etiquette")` (`CARGO_TARGET_TMPDIR`) et sont effacées par `effacer` (raison : §8.8).
- Émetteur et abonné ont des identités différentes.
- Aucune valeur proposée (Q-43).
- Treize essais `#[ignore]`, M0 à M8 (le binaire compte 16 essais : 3 ne sont pas ignorés).
- M6 (`m6_enregistreur_arret_sur_signal`, D-12c) mesure l'arrêt de l'enregistreur sur signal.
- M7 (`m7_journal_v2_trames_fd`, D-15) mesure le journal en format v2 avec des trames FD ; il réemploie `point_journal`, le point de M2.
- M8 (`m8_purge_gros_fichier_a_la_rotation`, D-15) mesure la purge d'un gros fichier à la rotation. Il écrit environ 113 Gio : jamais sans l'accord du propriétaire, toujours seul (`--exact`).
- M5b (`m5_registre_profondeur_limite`) n'est plus destructif depuis D-11b. Depuis D-14b il finit sur `etat=borne_atteinte_sans_debordement` (1 024 000 inscriptions), code 0. Le commentaire de l'essai et l'en-tête de `mesures.rs` disent encore « plus de 30 s » et `etat=limite_de_temps` (D14B-05, ouvert).

## 8. Pièges connus

### 8.1 Flux et journal
- `enregistrer` s'abonne dans la fabrique : une relance re-souscrit, les trames entre-temps sont perdues.
- `enregistrer` ne rend plus `Result<(), String>` : pour `superviser`, convertir (`.map(|_| ()).map_err(|e| e.to_string())`).
- Télémétrie : une erreur d'écriture ne relance pas le module ; une erreur d'ouverture, si.
- Strict : la première perte rend `Err`, donc le superviseur relance et un trou `relance` est écrit.
- `suivant` saute les pertes (`Lagged`) : ne jamais lire avec `recv()` + `?` ; une perte ferait tomber le module, et le superviseur le relancerait après un délai qui double à chaque perte.
- Pour relire un enregistrement, passer par `lire_par` (une trame à la fois), jamais un `Vec` de tout le fichier.
- Copier un `.db` sans son `-wal` perd les dernières trames : le rejeu le signale dans `fichiers_en_wal` du bilan.
- Après un arrêt brutal, ou avec `enregistrer` (sans arrêt sur signal), les dernières trames peuvent être dans `-wal` : copier `.db`, `-wal`, `-shm` ensemble. Le démarrage suivant fusionne le `-wal` (point de contrôle).
- Le module enregistreur sur le bus s'arrête sur signal et sort du WAL (JRN-23, JRN-24, D-07b2, D-07b3) ; les trames encore en file au signal d'arrêt ne sont pas écrites.
- Rétention (D-12b, JRN-30) : avec `retention: None`, rien ne supprime les anciens fichiers, un fichier par jour s'accumule. Avec `Some(d)`, la purge tourne au démarrage de la capture et à chaque rotation (changement de jour), jamais entre les deux.
- Rétention : `Some(24 h)` veut dire **au moins** 24 heures (confirmé par le propriétaire le 22/12/2026). Un fichier du jour n'est supprimé que quand sa dernière trame possible a plus de 24 heures : le disque porte jusqu'à environ 48 heures de captures. Prévoir le disque pour 48 heures, pas 24.
- Rétention : la purge ne touche jamais le fichier ouvert, un nom qui n'est pas exactement un fichier du jour du flux, un lien, un dossier, ni un fichier accompagné d'un `-wal` ou d'un `-shm` : ces derniers sont gardés, sans limite de durée (une capture mal fermée reste sur le disque). Un échec de suppression est tracé, jamais une erreur.
- Rétention : un nom finissant par une date (`bus-2026-12-01`) est refusé depuis D-14a (`nom_valide`, §5.1 ; D12B-02 fermé). Il aurait porté le nom d'un fichier du jour d'un autre flux du même dossier. Un chemin libre passé à `enregistrer`, `enregistrer_bus`, `rejouer`, `rejouer_bus` ou `Journal::ouvrir` n'est pas contrôlé : garder un dossier par flux.
- Depuis D-14a, un assemblage hors dépôt dont un nom finit par une date est refusé au contrôle (`IdInvalide`, `NomInvalide`).
- Depuis D-14a, une capture faite avant avec un `fichier` finissant par une date ne se relit plus par `module_rejeu` (`Configuration("nom de fichier invalide")`) : la relire par `rejouer(chemin)`.
- Rétention : la durée de suppression d'un gros fichier à la rotation n'est pas mesurée. L'outil existe (M8, D-15) ; la campagne attend l'accord du propriétaire (D12B-09).
- Un horodatage vient de l'horloge système : un recul de l'horloge peut réduire un écart à 0 (géré), un saut en avant est plafonné à 10 s au rejeu.
- `enregistrer_bus` : choisir la politique de l'abonnement selon `reglages.niveau` (strict avec strict, télémétrie avec télémétrie).
- `enregistrer_bus` : un trou `Perte(n)` est daté à la lecture, donc après les trames qui le suivent.
- Pas de retour à un ancien binaire : dès qu'un fichier a été ouvert en écriture par un binaire v2, un binaire d'avant D-13 le refuse (`Version(2)`), en écriture comme en lecture. Aucune copie de sauvegarde n'est faite par le code (ADR-0008 D2).
- Un même dossier peut mêler durablement des fichiers v0, v1 et v2 : seul le fichier rouvert en écriture est migré ; la lecture et le rejeu les acceptent tous.
- Un trou `relance` écrit avant le format v2 reste ambigu (panne du bus, ou démarrage après un échec) : il n'est ni réécrit ni réinterprété. Un trou `non_representable` ne se trouve que dans un fichier écrit en v1.
- Modules du journal (D-07b3) : `delai_arret` des réglages plus court que celui du manifeste, sinon le superviseur coupe la capture avant sa clôture.
- Modules du journal (D-07b3) : `delai_demarrage` du manifeste plus long que l'ouverture (plusieurs appels SQLite bornés chacun à 5 s), sinon une base occupée arrête l'enregistreur pour de bon.
- Modules du journal (D-07b3) : ne jamais lier le rejeu au bus enregistré (rien ne le contrôle) ; un `static` de manifeste par module, pas par instance.
- Modules du journal (D-07b3) : deux enregistreurs sur le même espace sont refusés (`RessourceExclusive`) ; `capacite` au-dessus de `file_entree` : `BudgetEpuise`, relancé jusqu'à la quarantaine.
- Modules du journal (D-07b3) : le rejeu relit depuis le début à chaque lancement.
- Pour une capture complète, la finir par l'arrêt de la `Fabric`, pas par le signal (JRN-23, D-09a).
- Base ouverte, la taille du `.db` ne dit rien, car le `-wal` n'est pas tronqué : lire la taille après fermeture (D-09a).

### 8.2 Modules, superviseur, orchestre
- Orchestre : un module qui n'appelle pas `pret()` dans son `delai_demarrage` est arrêté pour de bon (pas de relance) et ses dépendants sont écartés avec la raison ; cela vaut à chaque relance.
- Orchestre : les prérequis d'un même module sont attendus l'un après l'autre, donc un prérequis jamais prêt masque l'échec d'un prérequis suivant (borné par le délai de démarrage).
- Orchestre : lâcher l'orchestre sans `arreter` laisse les supervisions déjà lancées continuer, plus aucun module n'est lancé, et la santé `Degrade` des dépendants n'est plus tenue à jour.
- Orchestre : entre modules sans lien, aucun ordre de lancement n'est promis.
- `Degrade` peut venir d'un prérequis tombé (raison `prérequis tombé : …`, D-05b3). `ctx.retabli()` ne l'efface pas. Le module n'est ni arrêté ni relancé.
- Un module `Degrade` à cause d'un prérequis y reste tant que le prérequis n'est pas revenu, donc pour de bon si le prérequis est en quarantaine ou arrêté sur erreur.
- `Sante.raison` est un texte que le module peut imiter : la santé du prérequis fait foi.
- Ne pas faire de long calcul sans `.await` avant `pret()` : le délai de démarrage n'interrompt qu'à un point d'attente.
- Un `pret()` appelé après l'échéance est refusé ; dans la dernière milliseconde, il n'est pas garanti.

### 8.3 Bus
- Un abonné voit des numéros de séquence non contigus (filtres, écho) : un saut n'est pas une perte.
- Pendant un `send`, le bus ne lit pas le backend et ne sert pas les commandes (tête de file, bornée par l'échéance de l'appelant).
- `Ok` de `emettre` ne prouve ni la remise à un pair, ni une présence sur un fil.
- Bus relancé : après une panique, chaque `AbonnementCan` rend `Panne` pour toujours (ADR-0007 ; `Ferme` est réservé à l'arrêt demandé), il faut rappeler `abonner` (`Panne` ne dit pas si le bus reviendra).
- Bus relancé : `BusArrete` peut être passager : un `EmetteurCan` d'avant la panique refonctionne après la relance.
- Bus relancé : les trames reçues pendant la panne sont perdues sans être comptées.
- `Instantane.abonnements` peut compter des abonnements lâchés (purge amortie, plancher 16).
- `reveils_en_panique` non nul = un module a un `Waker` qui panique : à chercher à l'audit du pack. `abonner` s'appelle dans le runtime tokio.
- Bus virtuel en horloge réelle : depuis D-11a, `recv` ne passe plus par la minuterie tokio quand l'échéance de la trame est déjà passée (D09A-10 corrigé). Avec une latence réglée non nulle, l'attente passe toujours par la minuterie, qui arrondit à la milliseconde supérieure.
- `filtrees` d'un bus compte un refus par abonné : 3 trames de bruit refusées par les deux liaisons donnent 6. L'enregistreur, sans filtre, les prend (138 observées) (D-08d).

### 8.4 Liens
- `Ok` de `envoyer` ne prouve pas la remise (sur le lien virtuel, le message peut être perdu par tirage).
- File pleine = `Echeance` après attente bornée par l'échéance, jamais `Refus` (réservé aux droits, D-05b).
- Lâcher une extrémité ferme le lien : `envoyer` rend `Ferme` aussitôt ; `recevoir` rend d'abord les messages restés en file.
- Le lien virtuel retient jusqu'à `capacite + 1` messages par sens.
- Liens entre modules (D-05b2) : après `Ferme`, lâcher l'extrémité puis rappeler `ctx.lien(role)` ; tant que l'ancienne vit, `lien` rend `BudgetEpuise`.
- Un fournisseur appelle `pret()` avant d'attendre `suivant` : ses consommateurs ne sont lancés qu'ensuite (D-05b2).
- `suivant` peut rendre une extrémité déjà morte (consommateur reparti) : lire `Ferme`, la lâcher (D-05b2).
- Après `BudgetEpuise` de `suivant`, l'extrémité attend toujours : lâcher une poignée avant de rappeler, sinon la boucle tourne à vide (D-05b2).
- `lien_fourni` prend une session par `LiensFournis` ouvert : en garder un par lien, pas un par appel (D-05b2).

### 8.5 Droits et budgets
- Droits (D-05b1) : une sous-tâche détachée qui garde une poignée garde aussi son budget jusqu'à son `drop`, même morte.
- `travaux` borne les émissions dont l'appel n'est pas revenu ou dont la demande est encore dans la file du bus ; il ne borne pas le débit (D-05b1).
- `can_lire` refuse plus de 32 filtres ou une capacité au-dessus de 65 536 (plafonds de sûreté, D-05b1).
- La frontière de droits est une frontière d'API : elle ne vaut que si chaque pack est audité (Q-35).
- Après un `Echeance`, attendre avant de réémettre si `travaux` est petit : la part reste prise tant que le bus n'a pas retiré la trame (`FilePleine`).
- Un manifeste au-delà de 60 s de `delai_arret` ou de `battement_max` est refusé (`DureeHorsBornes`) ; pour un battement plus lent, `None`.
- Un `battement_max` ou un `delai_demarrage` qui déborde vaut aucune surveillance ; `delai_demarrage` nul refusé (`DureeHorsBornes`), aucun plafond.

### 8.6 Stockage et assemblage
- Un dossier d'espace doit être absolu et sans `..` ; les dossiers se comparent par leur texte, les liens symboliques ne sont pas vus (D-05b2).
- L'occupation disque est déclarée par le module, pour tous ses espaces à la fois ; le runtime ne mesure rien (D-05b2).
- Dossier refusé, doublon d'espace ou de réglage de lien : `RessourceExclusive`, dont le message parle à tort de « deux écrivains » (D-05b2).
- `Dossier::fichier` ne contrôle pas quel module écrit quel fichier : c'est le système de fichiers qui décide des droits.

### 8.7 Packs Pico
- `pico-liaison` (D-08b) : donner `REGLAGES_LIEN` au lien `<instance>.pico`, sinon `Configuration` sans relance ; exactement un consommateur par instance.
- `pico-liaison` : `ecoute` non nulle et échéances plus courtes que `delai_arret` (5 s), sinon `Configuration`.
- `pico-liaison` : `Ok` d'`envoyer` ne dit pas que le pair a reçu : ni accusé, ni retransmission.
- `pico-liaison` : un message d'une trame dupliqué arrive deux fois ; des pertes peuvent mêler deux messages (448 octets au plus).
- `pico-liaison` : un consommateur qui ne lit pas retarde ses propres envois d'`echeance_remise` par message reçu.
- `pico-liaison` : après une relance de la liaison, le consommateur lit `Ferme` : lâcher l'extrémité, rappeler `ctx.lien`.
- `pico-liaison` : les abandons ne sont visibles que dans `ctx.log` et dans le `Bilan` de fin.
- `pico-requete` (D-08c) : pas d'identifiant de corrélation. Après une échéance ou une annulation, la session vide son lien avant la requête suivante ; une réponse tardive arrivée après l'envoi de la requête suivante est prise pour sa réponse.
- `pico-requete` : laisser passer la latence du lien avant de redemander, ou ne pas se fier à une réponse qui suit un `Echeance`.
- `pico-requete` : lien à régler à 1 message en file et 448 octets au moins (`file_entree` 1 ; plus d'un message : `BudgetEpuise`).
- `pico-requete` : `ecoute` nulle, ou `echeance_reponse` de 5 s ou plus (`delai_arret`) : `Configuration`, sans relance.
- `pico-requete` : après `Ferme`, lâcher la `Session` et en refaire une sur un nouveau `ctx.lien`.
- `pico-requete` : `Compter` compte les messages reçus, refus compris, et repart de zéro à chaque relance du répondeur.
- `Session` est générique sur `PointAcces` : la borne de temps de `demander` suppose un lien du runtime, qui rend la main. Un `PointAcces` écrit à la main et toujours prêt bloque le vidage.
- `demander` à échéance nulle : la requête part quand même si la session n'est pas « en doute » ; sinon rien ne part.

### 8.8 Harnais et essais
- Harnais (D-06b) : l'horloge doit être en pause, il ne le vérifie pas.
- `attendre` sur un module jamais lancé sonde chaque milliseconde simulée (environ 24 µs réelles par ms simulée en debug) : limite courte ; la limite est plafonnée à une heure simulée.
- `RapportBanc::modules` est dans l'ordre de lancement, pas celui du plan d'essai : lire par `rapport.module(nom)`.
- `ecarts_de_conformite` ne voit ni une fin spontanée (« fin normale »), ni un passage par `Degrade`, ni une tâche détachée.
- Pour compter les tâches restantes dans un test : `Handle::current().metrics().num_alive_tasks()`, sans `yield_now` avant.
- `/tmp` est en mémoire sur ce poste : les bases de mesure vont sous `CARGO_TARGET_TMPDIR` (D-09a).
- `VmHWM` vaut pour le processus entier et se lit de façon approchée (D-09a).
- Les essais tournent ici sans être root (`id -u` = 1000 le 21/12/2026) ; aucun essai ne provoque un refus de droits du système de fichiers (le seul essai de droits, `fichier_neuf_est_prive` dans `crates/journal/src/lib.rs`, lit le mode 0600 d'un fichier neuf).

### 8.9 `app` (démonstrateur, D-08d)
- L'égalité « rejouées = vues » tient à un repos de 200 ms avant l'arrêt de la phase 1 (valeur de démonstration) et à l'ordre du plan (l'enregistreur, premier inscrit, est arrêté en dernier), pas à un contrat du journal : les trames encore en file au signal d'arrêt ne sont pas écrites (JRN-23) ; si le repos ne suffit pas, le constat 3 échoue et le dit.
- `Orchestre::suivi` rend `None` tant que le module n'est pas lancé et l'orchestre n'offre pas d'attente « module lancé » : sonder à pas fixe sous une limite.
- `Suivi::attendre(EnMarche)` rend `false` pour un module qui a déjà fini (le rejeu finit seul, parfois avant d'être vu) : attendre sa fin (`attendre_la_fin`), pas son état. Il ne revient pas pour un module resté `Degrade` : le borner.
- Le rejeu relit **tous** les fichiers de son espace : un dossier par lancement, sinon il rejoue aussi les lancements d'avant.
- Les dossiers `donnees/demonstration/run-*` s'accumulent (environ 28 Kio chacun) ; un arrêt demandé très tôt en laisse un vide ; le binaire ne supprime rien.
- Ctrl+C sur `cargo run -p fluxrust` : le capteur est posé en tête de `main` (D08D-01) ; un signal reçu pendant le lancement du processus (avant la ligne de titre) le tue encore, rien n'est alors ouvert. Un second Ctrl+C n'a aucun effet.
- Sortie d'erreur du binaire : les lignes `bus N : Actif -> Arrete` viennent de la `Fabric`, pas d'`app`.

### 8.10 Pour qui modifie le runtime
- Dans `bus.rs`, ne jamais lâcher à la main un `Sender` qui mène à un module (passer par `Enveloppe`) : sinon le réveil du module tourne dans la tâche du bus (P1).
- Dans `bus.rs`, ne jamais faire attendre un futur de module sur un canal borné ou un sémaphore dont la tâche du bus rend les places (passer par le relais, qui dépose lui-même la commande) : sinon un module oublieux vole les places des autres (V1).
- Dans `contexte.rs` : ne jamais rendre `true` depuis un `send_if_modified` appelé dans un `Drop` (réveil non gardé) ; tout réveil d'une table de lien passe par `gardee`.
- `fetch_update` des atomiques est déprécié sur la chaîne récente et `try_update` n'est pas stable en 1.89 (version minimale) : écrire la boucle `compare_exchange_weak`.

## 9. Non fait / hors périmètre actuel
- Pilote d'interface (hors périmètre, C-01).
- Configuration depuis fichier.
- Quota disque du journal (Q-41).
- Contrôle « bus du rejeu ≠ bus enregistré ».
- Valeurs chiffrées et profils : repères validés pour l'émission, la réception, le journal, l'arrêt sur signal et Pico (D-09b, QP-16 et QP-17 répondues le 22/12/2026, guide §8 ; source : `docs/PROFILES_AND_VALUES.md`).
- Chiffrement des données enregistrées.
- Le démonstrateur ne prouve rien sur du matériel (tout est en mémoire) ni sur les performances (les durées observées ne sont pas des mesures, D-09a).
- Les étapes 6 à 8 du plan §16.4 (pannes injectées, module sans droit, conformité) sont prouvées par des essais, pas par le binaire.
- Aucun essai n'arrête la démonstration au milieu d'une phase ; `main` et `afficher` n'ont pas d'essai (codes de sortie vérifiés à la main).

## 10. Historique utile
Voir `docs/reports/audits/` (registre d'audit) et, pour l'historique de l'audit initial et des pertes sur `vcan`, `docs/reports/mesures/2026-12-19-mesures-anterieures.md` §E.

## 11. Valeurs testées
Déplacées : `docs/reports/mesures/2026-12-19-mesures-anterieures.md` (§B et §D).
