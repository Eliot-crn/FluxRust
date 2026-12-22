# ADR-0005 : API du journal v1 (erreurs, sessions, trous, capture)

- Statut : `Accepté` (décision du coordinateur le 21/12/2026 : enregistre des changements couverts par les accords du propriétaire sur la spécification du journal ; relecture Fable `MANUAL_FALLBACK`)
- Date : 21/12/2026
- Niveau d'audit : 2 (API publique)
- Spécification : [`docs/JOURNAL_STORAGE_SPEC.md`](../JOURNAL_STORAGE_SPEC.md) (JRN-02, JRN-05 à JRN-07, JRN-10 à JRN-22, JRN-39 à JRN-41)
- Décisions du propriétaire ([`docs/SDK_REQUIREMENTS.md`](../SDK_REQUIREMENTS.md)) : Q-08, Q-09, Q-17, Q-21
- Paquets : D-07a1, D-07a2, D-07c (déjà fusionnés)
- Constats ([`docs/reports/audits/2026-12-21-phase-d.md`](../reports/audits/2026-12-21-phase-d.md)) : D01-05, D07A1-03, D07A2-01 à D07A2-05

Cet ADR enregistre l'API publique du crate `journal` telle qu'elle est dans le code. Il ne décide rien de nouveau.
Numéros de la forme `crates/journal/src/lib.rs:ligne`, vérifiés sur le commit `a6dc691` (abrégés `lib.rs:ligne`).

## 1. Contexte

- Avant ces paquets, l'API exposait `ErreurJournal::Sqlite(rusqlite::Error)` et un `impl From<rusqlite::Error>`
  publics, `enregistrer(chemin, flux, rx) -> Result<(), String>` et un compteur global `trames_perdues()`.
  Le fichier ne gardait aucune trace des pertes. Ces éléments ont été retirés ; ils ne sont plus dans le code.
- Exigences : JRN-02 (aucun type SQLite public), JRN-22 (un bilan, jamais de succès nu après des pertes),
  JRN-13 (compteurs par session), Q-21 (trame FD ou distante refusée et comptée).

## 2. Décision

### D1. Erreurs sans type SQLite
`pub enum ErreurJournal` (`lib.rs:31`) : `Base(String)`, `Occupee`, `Plein`, `Trame(DriverError)`,
`NonRepresentable`, `Dossier(std::io::Error)`, `Nom(String)`, `Version(i64)`, `Schema(String)`.
La conversion est privée : `fn base(e: rusqlite::Error) -> ErreurJournal` (`lib.rs:79`). Elle rend `Occupee`
pour une base occupée ou verrouillée, `Plein` pour un disque plein, sinon `Base` avec le texte de l'erreur.
`NonRepresentable` signale une trame FD ou distante refusée à l'écriture (Q-21 ; prédicat privé `non_representable`, `lib.rs:16`).
Il clôt le constat D01-05.

### D2. Sessions et trous
- `pub enum Niveau { Strict, Telemetrie }` (`lib.rs:89`) ; `texte()` rend `"strict"` ou `"telemetrie"` (`lib.rs:96`).
- `pub enum EtatSession { Ouverte, Close, Echouee, Interrompue }` (`lib.rs:114`) ; textes `ouverte`, `close`,
  `echouee`, `interrompue` (`lib.rs:123`).
- `pub enum Cause` (`lib.rs:145`) : `AbonneLent`, `EcritureEchec`, `BaseOccupee`, `DisquePlein`,
  `PaniqueEcriture`, `Relance`, `ArretDelai`, `ArretNonPropre`, `Corruption`, `NonRepresentable` ;
  textes en minuscules avec `_` (`abonne_lent`, `ecriture_echec`, `base_occupee`, `disque_plein`,
  `panique_ecriture`, `relance`, `arret_delai`, `arret_non_propre`, `corruption`, `non_representable`, `lib.rs:160`).
- `pub struct Compteurs { observees, commitees, perdues : u64 }` (`lib.rs:194`).
- `pub struct Session { id, flux, niveau, debut_us, fin_us: Option<i64>, etat, compteurs: Option<Compteurs> }`
  (`lib.rs:202`) ; `compteurs` vaut `None` tant que la session n'est pas close.
- `pub struct Trou { session, flux, apres_trame: Option<i64>, debut_us, fin_us, nombre: Option<u64>, cause }` (`lib.rs:215`).
- Méthodes de `Journal` :
  - `pub fn version(&self) -> Result<i64, ErreurJournal>` (`lib.rs:362`)
  - `pub fn ouvrir_session(&mut self, flux: &str, niveau: Niveau, debut_us: i64) -> Result<i64, ErreurJournal>` (`lib.rs:439`)
  - `pub fn clore_session(&mut self, session: i64, etat: EtatSession, fin_us: i64, compteurs: Compteurs) -> Result<(), ErreurJournal>` (`lib.rs:455`) ;
    refuse l'état `Ouverte` et une session absente ou déjà close
  - `pub fn ecrire_trou(&mut self, trou: &Trou) -> Result<(), ErreurJournal>` (`lib.rs:491`)
  - `pub fn derniere_session(&self, flux: &str) -> Result<Option<Session>, ErreurJournal>` (`lib.rs:496`)
  - `pub fn derniere_trame(&self, flux: &str) -> Result<Option<(i64, i64)>, ErreurJournal>` (`lib.rs:396`)
  - `pub fn interrompre_session(&mut self, session: i64, maintenant_us: i64) -> Result<(), ErreurJournal>` (`lib.rs:502`) ;
    une seule transaction : état `interrompue` et trou `arret_non_propre` (JRN-16)
  - `pub fn sessions(&self, flux: &str) -> Result<Vec<Session>, ErreurJournal>` (`lib.rs:541`) ; vide pour un fichier v0
  - `pub fn trous_par(&self, flux: &str, voir: impl FnMut(Trou) -> bool) -> Result<(), ErreurJournal>` (`lib.rs:595`) ; `voir` rend `false` pour arrêter
- Règle : une session par fichier du jour. `changer_de_jour` (`lib.rs:999-1013`) appelle `quitter_le_jour` (`lib.rs:1015`),
  qui clôt la session du fichier quitté, puis ouvre une session dans le fichier suivant.

### D3. Capture
- `pub struct ReglagesCapture { niveau: Niveau, tentatives: u32 }` (`lib.rs:748`), sans valeur par défaut.
  `tentatives` : nombre total d'essais d'écriture d'un lot en strict, au moins 1 ; ignoré en télémétrie (`lib.rs:1064-1068`).
- `pub async fn enregistrer(chemin: PathBuf, flux: &'static str, reglages: ReglagesCapture, rx: broadcast::Receiver<CanFrame>) -> Result<BilanCapture, ErreurCapture>` (`lib.rs:1378`).
- `pub struct BilanCapture { session: i64, etat: EtatSession, compteurs: Compteurs, trous: u64, fin_incomplete: bool, fusions_en_echec: u64 }` (`lib.rs:757`).
  Les compteurs couvrent toute la capture, tous fichiers du jour confondus.
- `pub fn complet(&self) -> bool` (`lib.rs:775`) : `perdues == 0 && !fin_incomplete`. Aucune perte dans cette
  capture et fin écrite en entier. Un trou `relance` écrit au démarrage ne la rend pas incomplète (D07A2-01).
- `pub enum ErreurCapture { Reglage(&'static str), Ouverture(ErreurJournal), Perte { cause: Cause, bilan: BilanCapture } }` (`lib.rs:782`).
- Strict : échec à la première perte, `Err(Perte)`, session `echouee`. Télémétrie : la capture continue ; la
  session finit `close` ; ce sont les trous et `perdues` qui disent qu'elle est incomplète. Un flux fermé donne `Ok(bilan)` (`lib.rs:1450-1453`).
  Une panique de la tâche d'écriture donne `Err(Perte { cause: PaniqueEcriture, .. })` aux deux niveaux (`lib.rs:1478-1481`).

### D4. Reprise au démarrage
`demarrer` (`lib.rs:1231`) fusionne d'abord les `-wal` de tous les fichiers du jour du flux (`fusionner_wal`, `lib.rs:1563` ; JRN-17),
puis appelle `reprendre` (`lib.rs:1290`) sur le dernier fichier : une session restée `ouverte` devient `interrompue`
avec un trou `arret_non_propre` ; une session `echouee` donne un trou `relance` écrit dans la nouvelle session
(`lib.rs:1265-1283`). Les fusions en échec sont comptées dans `fusions_en_echec`.

### D5. Retraits
`trames_perdues()` et son statique ; `ErreurJournal::Sqlite` ; `impl From<rusqlite::Error>`. Plus aucune occurrence dans le crate.

### D6. Ce qui ne change pas
- Le format du fichier : tables `trames`, `sessions`, `trous`, version 1 (`VERSION_SCHEMA`, `lib.rs:25`), accepté le 21/12/2026. **Remplacé par le format v2 : voir D6sexies et ADR-0008.**
- Colonnes CAN FD (Q-17) : ajoutées par le format v2 (ADR-0008).
- `handshake` (`lib.rs:1844`) : inchangé.

### D6bis. API du rejeu (D-07c)
- `pub async fn rejouer(chemin: PathBuf, flux: &'static str, reglages: ReglagesRejeu, tx: broadcast::Sender<CanFrame>) -> Result<BilanRejeu, ErreurRejeu>` (`lib.rs:1763`).
  Tous les fichiers du jour de `chemin` sont lus dans l'ordre (par date, puis par `id`) ; les pauses suivent des échéances absolues.
  Le rejeu est en lecture seule. Une corruption n'est pas une erreur : elle est dite dans le bilan, rendu en `Ok`.
- `pub struct ReglagesRejeu { facteur: f64, ecart_max: Duration }` (`lib.rs:1593`), sans valeur par défaut ; `Debug, Clone, Copy, PartialEq`.
  `facteur` doit être > 0 (1.0 = temps réel) ; `ecart_max` plafonne la pause entre deux trames, après division par `facteur`.
- `pub struct BilanRejeu` (`lib.rs:1602`) : `rejouees: u64`, `fichiers_lus: u64`, `trous: u64`, `perdues_connues: u64`,
  `trous_de_nombre_inconnu: u64`, `fichiers_v0: u64`, `fichiers_abimes: Vec<PathBuf>`, `fichiers_en_wal: Vec<PathBuf>`,
  `jours_manquants: u64`, `interrompu: bool`, et depuis D-07b2 `non_emises: u64` (D6quater).
- `pub fn complet(&self) -> bool` (`lib.rs:1626`) : aucun trou, aucun fichier v0, abîmé ou en WAL, aucun jour manquant, rejeu non interrompu.
  `interrompu` est vrai quand plus personne n'écoute `tx`, ou quand le bus est arrêté (`rejouer_bus`, D6quater). Depuis D-07b2, `complet()` exige aussi `non_emises == 0`.
- `pub enum ErreurRejeu { Facteur, Fichiers(ErreurJournal), Interne(String) }` (`lib.rs:1638`) : seuls les défauts qui empêchent de rejouer
  (facteur nul, négatif ou non numérique ; aucun fichier du jour ou dossier illisible ; défaut de la tâche de lecture).
- `pub const ECART_MAX: Duration` (`lib.rs:22`), 10 s : valeur de référence publique pour `ReglagesRejeu::ecart_max`, qui reste libre.
- Les numéros de ligne de cet ADR valent pour `a6dc691` ; ils ont dérivé avec D-07c.

### D6ter. Enregistreur sur le bus logiciel (D-07b1)
- `journal` dépend désormais de `fluxrust-runtime` (aucun cycle : le runtime ne dépend pas de `journal`).
- `pub async fn enregistrer_bus(chemin: PathBuf, flux: &'static str, reglages: ReglagesCapture, horloge: Horloge, abonnement: AbonnementCan) -> Result<BilanCapture, ErreurCapture>` : expose deux types du runtime (`AbonnementCan`, `Horloge`). Signature remplacée par D6quater (deux paramètres de plus).
- Heure écrite = `TrameBus.horodatage_us` (JRN-27, FAB-25). `Livraison::Perte(n)` = trou `abonne_lent` de nombre exact `n`, daté à la lecture par l'horloge de la `Fabric`. `FinAbonnement::Debordement` = trou `abonne_lent` de nombre inconnu (NULL), une perte comptée (minimum connu), session `echouee`, `Err(ErreurCapture::Perte)` quel que soit le niveau. `FinAbonnement::Ferme` = fin normale (arrêt demandé). `FinAbonnement::Panne` : D6quater.
- L'ancienne entrée `enregistrer` (flux `broadcast`) est conservée, signature et comportement inchangés ; les deux entrées partagent une seule boucle privée (`capturer`). Son retrait éventuel est une suppression d'API publique, à décider plus tard (D-07b3 ou D-08d).
- `AbonnementCan` gagne `suivante_sans_attente`, aux mêmes compteurs que `suivante`.
- Le format du fichier et `VERSION_SCHEMA` (1) ne changent pas.

### D6quater. Arrêt sur signal, panne du bus, rejeu sur le bus (D-07b2)
- `pub async fn enregistrer_bus(chemin: PathBuf, flux: &'static str, reglages: ReglagesCapture, horloge: Horloge, abonnement: AbonnementCan, arret: impl Future<Output = ()>, delai_arret: Duration) -> Result<BilanCapture, ErreurCapture>`.
  `arret` : la capture s'arrête quand ce futur se termine (JRN-23) ; `std::future::pending()` = jamais ; pas de borne `Send` (le futur rendu est `Send` si celui de l'appelant l'est).
  `delai_arret` : temps laissé pour écrire ce qui a déjà été lu (JRN-24), sans valeur par défaut. Passé ce délai, le reste est compté perdu (trou `arret_delai`) ; strict : `Err(Perte)`, télémétrie : `Ok` non complet.
- `FinAbonnement::Panne` (ADR-0007) = trou `relance` (depuis D6sexies : `bus_en_panne`) de nombre inconnu (NULL), une perte comptée (pas un minimum connu), session `echouee`, `Err(ErreurCapture::Perte)` quel que soit le niveau. Au signal, une fin déjà survenue est lue par `AbonnementCan::fin_constatee` (ADR-0007 D6), sans vider la file.
- Échec de la sortie du WAL à l'arrêt : au bilan (`fin_incomplete`), résultat `Ok` (JRN-25).
- `pub async fn rejouer_bus(chemin: PathBuf, flux: &'static str, reglages: ReglagesRejeu, emetteur: EmetteurCan, echeance: Duration) -> Result<BilanRejeu, ErreurRejeu>` : comme `rejouer`, mais émet sur le bus logiciel ; `echeance` est celle de chaque émission. Expose un type de plus du runtime (`EmetteurCan`).
  `BusArrete` arrête le rejeu (`interrompu`) ; toute autre erreur d'émission est comptée et le rejeu continue, sans nouvel essai. L'écart entre deux trames ne dépend plus du nombre de trames rejouées ; il est calculé sans débordement sur des heures extrêmes.
- `BilanRejeu` gagne `non_emises: u64` (toujours 0 pour `rejouer`) ; `complet()` exige `non_emises == 0`.
- `enregistrer` et `rejouer` : signatures inchangées ; `enregistrer` ne s'arrête pas sur signal. `ReglagesCapture`, `ReglagesRejeu`, `BilanCapture`, `ErreurCapture`, `Cause`, `ErreurRejeu` inchangés.
- Le format du fichier et `VERSION_SCHEMA` (1) ne changent pas ; aucun texte de cause nouveau.

### D6quinquies. Rétention des fichiers du jour (D-12b)
- `ReglagesCapture` gagne `pub retention: Option<Duration>` (JRN-30). Pas de valeur par défaut : chaque appelant écrit `None` ou `Some(..)`. `None` : aucune suppression, aucun chemin de code n'atteint `remove_file`.
- Sens de « 24 heures » : un fichier du jour `J` couvre `[J 00:00, J+1 00:00[` UTC ; il est échu quand `(J + 1) × 86 400 s + retention <= maintenant` (l'égalité supprime). Chaque trame est gardée au moins la rétention ; le disque porte jusqu'à environ 48 heures avec 24 h.
  Rejetés : supprimer le fichier d'hier dès minuit (une trame de 23 h 59 vivrait une minute) ; `DELETE` puis `VACUUM` dans la base (réécrit le fichier pendant la capture) ; la date de modification (la sortie du WAL la change) ; des fichiers par heure (nommage, format, rejeu).
- Quand : à la fin de `changer_de_jour` (démarrage, après la fusion des `-wal` et la reprise, puis chaque rotation), dans la tâche bloquante. Pas de minuterie : un flux sans trafic garde ses fichiers jusqu'au prochain démarrage. L'instant passé à `purger` est l'heure système, bornée au début du jour ouvert : les jours des fichiers viennent de l'heure des trames (`Horloge` du bus, lue une fois puis monotone), qui peut retarder sur l'heure système (mise en veille, heure corrigée) ; sans la borne, un fichier quitté à l'instant serait supprimé.
- Jamais supprimés : le fichier ouvert ; tout nom qui n'est pas exactement `<nom>-AAAA-MM-JJ.db` d'une date réelle (aller-retour par `fichier_du_jour`) ; tout ce qui n'est pas un fichier ordinaire (`symlink_metadata`) ; tout fichier hors du dossier de `base` ; un fichier qui a un `-wal` ou un `-shm` ; les annexes elles-mêmes ; un jour futur.
- Un échec de suppression est tracé (nom seul), compté dans la passe, jamais une erreur : le bilan et `fin_incomplete` n'en disent rien. `Some(Duration::ZERO)` : `ErreurCapture::Reglage("retention : non nulle")`, avant toute ouverture. Calcul saturant : une rétention énorme ne supprime rien.
- Limites : un vieux fichier copié à la main au nom du flux est supprimé ; une `Fabric` dont l'époque n'est pas le jour courant écrit dans des fichiers anciens, jugés à l'heure des trames pendant la capture, puis à l'heure système au démarrage suivant ; un rejeu en cours sur un fichier supprimé continue (POSIX) ; un fichier gardé pour cause d'annexe reste jusqu'à la réussite de la fusion ; ni quota ni seuil d'espace libre (JRN-31).
- Le format du fichier et `VERSION_SCHEMA` (1) ne changent pas (remplacé par D6sexies).

### D6sexies. Format v2 (ADR-0008, D-13a et D-13b)
- Format : `user_version` 2, quatre colonnes de plus dans `trames` (`drapeaux`, `dlc_rtr`, `seq`, `session`). `Journal::ouvrir` migre v0 et v1 vers v2 en place ; `ouvrir_lecture` ne migre jamais.
- `Journal::ecrire_lot` : signature inchangée, accepte les trames FD et distantes, `seq` et `session` NULL ; `ErreurJournal::NonRepresentable` retirée. `Enregistrement` gagne `seq: Option<u64>` et `session: Option<i64>`.
- `Cause::BusEnPanne` (`bus_en_panne`) ajoutée et écrite pour `FinAbonnement::Panne` (D6quater écrivait `relance`) ; `Cause::NonRepresentable` gardée en lecture, jamais écrite ; `Cause::Relance` ne désigne plus que le démarrage après une session `echouee`.
- `enregistrer`, `enregistrer_bus`, `module_enregistreur` : signatures inchangées ; FD et distantes enregistrées ; les captures du bus écrivent `seq`, toutes écrivent `session`.
- `rejouer`, `rejouer_bus`, `module_rejeu` : inchangés, ils lisent v0, v1 et v2.

## 3. Alternatives rejetées

- Garder `Result<(), String>` et un compteur global : contraire à JRN-13 et JRN-22.
- Exposer `rusqlite::Error` dans une variante : contraire à JRN-02.
- Un trou final unique par capture au lieu d'un trou placé à son rang : on perdrait la position de la perte.
- Clore en `echouee` une session dont un trou n'a pas pu être écrit : la ligne annoncerait des pertes sans trou.
  La session reste `ouverte` et le démarrage suivant la marque (JRN-11 ; `lib.rs:1212-1214` ; constat D07A2-02).

## 4. Conséquences

- Tout appelant d'`enregistrer` change : réglages en entrée, bilan en sortie. Pour l'ancienne forme de module
  (`Result<(), String>`), la conversion est `.map(|_| ()).map_err(|e| e.to_string())`.
- Chaque littéral `ReglagesCapture` gagne un champ (`retention`, D-12b).
- Les tests ne lisent plus de compteur global : comparaisons en égalité exacte.
- Limites connues :
  - après une panique de la tâche d'écriture, tout le lot en cours est compté perdu, même s'il était écrit en
    partie : la perte peut être surestimée, jamais sous-estimée (`apres_panique`, `lib.rs:1308`, `apres_panique_async`, `lib.rs:1497`) ;
  - si la tâche de fin de capture panique elle-même, un trou `panique_ecriture` de nombre 0 est écrit et le
    résultat reste `Ok` en télémétrie (`lib.rs:1438-1449`, `lib.rs:1450-1453` ; constat D07A2-05) ;
  - en strict, les essais d'écriture s'enchaînent sans pause (`lib.rs:1070-1076`) ;
  - un trou en attente n'est réessayé qu'à l'écriture suivante et à la fin, sans minuteur (`lib.rs:1123`, appelée en `lib.rs:1140` et `lib.rs:1208`).

## 5. Points ouverts

- Nombre d'essais et pause entre essais en strict : à mesurer (Q-06, Q-07, Q-09).
- Arrêt sur signal et drain borné (JRN-23 à JRN-25), horodatage à la source (JRN-27), quota (JRN-31) : paquet D-07b.
- Compteur public des échecs de purge dans `BilanCapture` ; quota et seuil d'espace libre (JRN-31) : à décider.
- Colonnes CAN FD : faites par la migration v2 (ADR-0008, D6sexies).
