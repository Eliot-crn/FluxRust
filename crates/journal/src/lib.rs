//! Aide pour les modules d'enregistrement, de rejeu et de handshake.
//! Tout est local : un fichier SQLite, aucun serveur, aucun réseau.

use fluxrust_core::{signaler_pertes, suivant, suivant_avec, CanFrame, DriverError};
use rusqlite::ffi::ErrorCode;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{broadcast, mpsc};
use tokio::task::JoinHandle;

/// Trames écrites en une seule transaction.
const LOT: usize = 256;

/// Trames perdues depuis le démarrage (tous modules confondus) : erreurs d'écriture, trames sautées
/// faute de place dans la file d'`enregistrer`, trames FD ou distantes écartées (Q-21).
static TRAMES_PERDUES: AtomicU64 = AtomicU64::new(0);

/// Nombre de trames perdues par `enregistrer`.
pub fn trames_perdues() -> u64 {
    TRAMES_PERDUES.load(Ordering::Relaxed)
}

/// Le format actuel ne garde ni les drapeaux FD ni la trame distante (Q-21).
fn non_representable(trame: &CanFrame) -> bool {
    trame.is_fd() || trame.is_remote()
}
/// Attente maximale quand un autre processus tient la base.
const ATTENTE_BASE: Duration = Duration::from_secs(5);
/// Pause maximale entre deux trames au rejeu : un saut d'horloge ne bloque pas le rejeu.
const ECART_MAX: Duration = Duration::from_secs(10);

/// Version du format de fichier écrite par cette version (JRN-39).
const VERSION_SCHEMA: i64 = 1;
/// Colonnes attendues de la table `trames`, dans l'ordre.
const COLONNES_TRAMES: [&str; 6] = ["id", "flux", "horodatage_us", "can_id", "etendu", "donnees"];

/// Erreur de la base locale.
#[derive(Debug)]
pub enum ErreurJournal {
    /// Erreur de la base locale (texte seulement).
    Base(String),
    /// La base est restée occupée par un autre processus au-delà de l'attente.
    Occupee,
    /// Disque ou base pleine.
    Plein,
    /// Une ligne relue ne forme plus une trame valide.
    Trame(DriverError),
    /// Trame FD ou distante : ce format ne la garde pas (Q-21).
    NonRepresentable,
    /// Le dossier ou le fichier de données n'a pas pu être créé, ouvert ou lu.
    Dossier(std::io::Error),
    /// Nom de module refusé (caractères hors lettres, chiffres, `-`, `_`).
    Nom(String),
    /// Fichier d'une version de schéma plus récente que celle connue.
    Version(i64),
    /// La table `trames` n'a pas les colonnes attendues.
    Schema(String),
}

impl std::fmt::Display for ErreurJournal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Base(e) => write!(f, "base locale : {e}"),
            Self::Occupee => write!(
                f,
                "base occupée par un autre processus au-delà de l'attente"
            ),
            Self::Plein => write!(f, "disque ou base pleine"),
            Self::Trame(e) => write!(f, "trame enregistrée invalide : {e}"),
            Self::NonRepresentable => {
                write!(f, "trame FD ou distante non enregistrable dans ce format")
            }
            Self::Dossier(e) => write!(f, "dossier ou fichier de données : {e}"),
            Self::Nom(n) => write!(f, "nom de module invalide : {n:?}"),
            Self::Version(v) => write!(
                f,
                "fichier en version {v}, plus récente que la version {VERSION_SCHEMA} connue"
            ),
            Self::Schema(m) => write!(f, "schéma du fichier inattendu : {m}"),
        }
    }
}

impl std::error::Error for ErreurJournal {}

/// Convertit une erreur SQLite sans exposer son type (JRN-02).
fn base(e: rusqlite::Error) -> ErreurJournal {
    match e.sqlite_error_code() {
        Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked) => ErreurJournal::Occupee,
        Some(ErrorCode::DiskFull) => ErreurJournal::Plein,
        _ => ErreurJournal::Base(e.to_string()),
    }
}

/// Niveau d'une capture : aucune perte silencieuse, ou perte comptée (Q-08).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Niveau {
    Strict,
    Telemetrie,
}

impl Niveau {
    /// Texte écrit dans la colonne `niveau`.
    pub fn texte(self) -> &'static str {
        match self {
            Self::Strict => "strict",
            Self::Telemetrie => "telemetrie",
        }
    }

    fn depuis_texte(t: &str) -> Result<Self, ErreurJournal> {
        match t {
            "strict" => Ok(Self::Strict),
            "telemetrie" => Ok(Self::Telemetrie),
            _ => Err(ErreurJournal::Schema(format!("niveau inconnu : {t:?}"))),
        }
    }
}

/// État d'une session de capture.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EtatSession {
    Ouverte,
    Close,
    Echouee,
    Interrompue,
}

impl EtatSession {
    /// Texte écrit dans la colonne `etat`.
    pub fn texte(self) -> &'static str {
        match self {
            Self::Ouverte => "ouverte",
            Self::Close => "close",
            Self::Echouee => "echouee",
            Self::Interrompue => "interrompue",
        }
    }

    fn depuis_texte(t: &str) -> Result<Self, ErreurJournal> {
        match t {
            "ouverte" => Ok(Self::Ouverte),
            "close" => Ok(Self::Close),
            "echouee" => Ok(Self::Echouee),
            "interrompue" => Ok(Self::Interrompue),
            _ => Err(ErreurJournal::Schema(format!("état inconnu : {t:?}"))),
        }
    }
}

/// Cause d'un trou (spec §4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cause {
    AbonneLent,
    EcritureEchec,
    BaseOccupee,
    DisquePlein,
    PaniqueEcriture,
    Relance,
    ArretDelai,
    ArretNonPropre,
    Corruption,
    NonRepresentable,
}

impl Cause {
    /// Texte écrit dans la colonne `cause`.
    pub fn texte(self) -> &'static str {
        match self {
            Self::AbonneLent => "abonne_lent",
            Self::EcritureEchec => "ecriture_echec",
            Self::BaseOccupee => "base_occupee",
            Self::DisquePlein => "disque_plein",
            Self::PaniqueEcriture => "panique_ecriture",
            Self::Relance => "relance",
            Self::ArretDelai => "arret_delai",
            Self::ArretNonPropre => "arret_non_propre",
            Self::Corruption => "corruption",
            Self::NonRepresentable => "non_representable",
        }
    }

    fn depuis_texte(t: &str) -> Result<Self, ErreurJournal> {
        match t {
            "abonne_lent" => Ok(Self::AbonneLent),
            "ecriture_echec" => Ok(Self::EcritureEchec),
            "base_occupee" => Ok(Self::BaseOccupee),
            "disque_plein" => Ok(Self::DisquePlein),
            "panique_ecriture" => Ok(Self::PaniqueEcriture),
            "relance" => Ok(Self::Relance),
            "arret_delai" => Ok(Self::ArretDelai),
            "arret_non_propre" => Ok(Self::ArretNonPropre),
            "corruption" => Ok(Self::Corruption),
            "non_representable" => Ok(Self::NonRepresentable),
            _ => Err(ErreurJournal::Schema(format!("cause inconnue : {t:?}"))),
        }
    }
}

/// Compteurs d'une session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Compteurs {
    pub observees: u64,
    pub commitees: u64,
    pub perdues: u64,
}

/// Une session de capture (une ligne de `sessions`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Session {
    pub id: i64,
    pub flux: String,
    pub niveau: Niveau,
    pub debut_us: i64,
    pub fin_us: Option<i64>,
    pub etat: EtatSession,
    /// `None` tant que la session n'est pas close.
    pub compteurs: Option<Compteurs>,
}

/// Une perte connue (une ligne de `trous`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Trou {
    pub session: i64,
    pub flux: String,
    /// `id` de la dernière trame commitée avant le trou ; `None` s'il n'y en a pas.
    pub apres_trame: Option<i64>,
    pub debut_us: i64,
    pub fin_us: i64,
    /// `None` : nombre inconnu.
    pub nombre: Option<u64>,
    pub cause: Cause,
}

/// u64 vers le type entier de SQLite (valeurs au-delà de `i64::MAX` : plafonnées).
fn vers_i64(n: u64) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

fn en_u64(n: i64, nom: &str) -> Result<u64, ErreurJournal> {
    u64::try_from(n).map_err(|_| ErreurJournal::Schema(format!("{nom} négatif : {n}")))
}

/// Une trame enregistrée, avec le flux d'origine et l'heure où l'enregistreur l'a sortie du flux (JRN-27).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Enregistrement {
    pub flux: String,
    /// Microsecondes depuis l'époque Unix.
    pub horodatage_us: i64,
    pub trame: CanFrame,
}

/// Dossier commun de toutes les bases. Chaque module a son fichier `<nom>.db` dedans.
/// Les droits d'accès sont ceux du système de fichiers : un refus remonte en erreur, rien n'est contourné.
pub struct Dossier {
    racine: PathBuf,
}

impl Dossier {
    /// Ouvre le dossier, en le créant s'il n'existe pas.
    pub fn ouvrir(racine: impl Into<PathBuf>) -> Result<Self, ErreurJournal> {
        let racine = racine.into();
        std::fs::create_dir_all(&racine).map_err(ErreurJournal::Dossier)?;
        Ok(Self { racine })
    }

    /// Chemin du fichier du module `module` : `<racine>/<module>.db`.
    /// Le nom ne peut contenir que lettres, chiffres, `-` et `_` : pas de `/` ni de `..`.
    pub fn fichier(&self, module: &str) -> Result<PathBuf, ErreurJournal> {
        let valide = !module.is_empty()
            && module
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
        if !valide {
            return Err(ErreurJournal::Nom(module.to_string()));
        }
        Ok(self.racine.join(format!("{module}.db")))
    }
}

fn maintenant_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as i64
}

/// Base SQLite locale. Une seule connexion par processus et par fichier.
pub struct Journal {
    conn: Connection,
}

impl Journal {
    /// Ouvre (ou crée) le fichier, et le migre au format v1 si besoin. `":memory:"` donne une base temporaire.
    /// Une version plus récente ou une table `trames` inattendue est refusée avant toute écriture.
    pub fn ouvrir(chemin: impl AsRef<Path>) -> Result<Self, ErreurJournal> {
        Self::ouvrir_avec(chemin.as_ref(), ATTENTE_BASE)
    }

    /// `ouvrir` avec une attente choisie (les tests n'attendent pas 5 s).
    fn ouvrir_avec(chemin: &Path, attente: Duration) -> Result<Self, ErreurJournal> {
        if chemin != Path::new(":memory:") {
            // Fichier neuf en 0600 : seul le propriétaire lit les trames. Sans effet si le fichier existe.
            let mut droits = std::fs::OpenOptions::new();
            droits.create(true).append(true);
            #[cfg(unix)]
            std::os::unix::fs::OpenOptionsExt::mode(&mut droits, 0o600);
            droits.open(chemin).map_err(ErreurJournal::Dossier)?;
        }
        let mut conn = Connection::open(chemin).map_err(base)?;
        conn.busy_timeout(attente).map_err(base)?;
        let version = controler(&conn)?;
        // WAL + synchronous FULL : un lot validé survit à une coupure de courant.
        conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;")
            .map_err(base)?;
        // Un fichier déjà en v1 n'écrit rien (pas d'attente d'un autre écrivain).
        if version >= VERSION_SCHEMA && table_presente(&conn, "trames")? {
            return Ok(Self { conn });
        }
        // Migration additive (JRN-40) : tout ou rien, rien n'est supprimé.
        let tx = conn.transaction().map_err(base)?;
        tx.execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS trames (
                 id INTEGER PRIMARY KEY,
                 flux TEXT NOT NULL,
                 horodatage_us INTEGER NOT NULL,
                 can_id INTEGER NOT NULL,
                 etendu INTEGER NOT NULL,
                 donnees BLOB NOT NULL
             );
             CREATE INDEX IF NOT EXISTS trames_flux ON trames(flux, id);
             CREATE TABLE IF NOT EXISTS sessions (
                 id INTEGER PRIMARY KEY,
                 flux TEXT NOT NULL,
                 niveau TEXT NOT NULL,
                 debut_us INTEGER NOT NULL,
                 fin_us INTEGER,
                 etat TEXT NOT NULL,
                 observees INTEGER, commitees INTEGER, perdues INTEGER
             );
             CREATE TABLE IF NOT EXISTS trous (
                 id INTEGER PRIMARY KEY,
                 session INTEGER NOT NULL,
                 flux TEXT NOT NULL,
                 apres_trame INTEGER,
                 debut_us INTEGER NOT NULL,
                 fin_us INTEGER NOT NULL,
                 nombre INTEGER,
                 cause TEXT NOT NULL
             );
             PRAGMA user_version = {VERSION_SCHEMA};"
        ))
        .map_err(base)?;
        tx.commit().map_err(base)?;
        Ok(Self { conn })
    }

    /// Ouvre une base existante en lecture seule : rien n'est créé, rien n'est migré, pas de droit d'écriture requis.
    /// Un fichier v0 (sans `sessions` ni `trous`) est accepté tel quel.
    /// Vrai pour une base hors WAL, ce que `enregistrer` laisse en fin d'écriture.
    pub fn ouvrir_lecture(chemin: impl AsRef<Path>) -> Result<Self, ErreurJournal> {
        let conn =
            Connection::open_with_flags(chemin, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(base)?;
        conn.busy_timeout(ATTENTE_BASE).map_err(base)?;
        controler(&conn)?;
        Ok(Self { conn })
    }

    /// Version du format du fichier (0 : fichier d'avant les sessions et les trous).
    pub fn version(&self) -> Result<i64, ErreurJournal> {
        version_de(&self.conn)
    }

    /// Ajoute un lot de trames (horodatage en µs, trame) en une seule transaction.
    pub fn ecrire_lot(&mut self, flux: &str, lot: &[(i64, CanFrame)]) -> Result<(), ErreurJournal> {
        if lot.iter().any(|(_, t)| non_representable(t)) {
            return Err(ErreurJournal::NonRepresentable);
        }
        let tx = self.conn.transaction().map_err(base)?;
        {
            let mut insertion = tx
                .prepare_cached(
                    "INSERT INTO trames (flux, horodatage_us, can_id, etendu, donnees)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                )
                .map_err(base)?;
            for (horodatage_us, trame) in lot {
                insertion
                    .execute(params![
                        flux,
                        horodatage_us,
                        trame.id(),
                        trame.is_extended(),
                        trame.data()
                    ])
                    .map_err(base)?;
            }
        }
        tx.commit().map_err(base)?;
        Ok(())
    }

    /// Passe les trames du flux une à une, dans l'ordre d'écriture, sans tout charger.
    /// `voir` renvoie `false` pour arrêter la lecture.
    pub fn lire_par(
        &self,
        flux: &str,
        mut voir: impl FnMut(Enregistrement) -> bool,
    ) -> Result<(), ErreurJournal> {
        let mut requete = self
            .conn
            .prepare_cached(
                "SELECT horodatage_us, can_id, etendu, donnees FROM trames
             WHERE flux = ?1 ORDER BY id",
            )
            .map_err(base)?;
        let lignes = requete
            .query_map(params![flux], |l| {
                Ok((
                    l.get::<_, i64>(0)?,
                    l.get::<_, u32>(1)?,
                    l.get::<_, bool>(2)?,
                    l.get::<_, Vec<u8>>(3)?,
                ))
            })
            .map_err(base)?;
        for ligne in lignes {
            let (horodatage_us, id, etendu, donnees) = ligne.map_err(base)?;
            let enregistrement = Enregistrement {
                flux: flux.to_string(),
                horodatage_us,
                trame: CanFrame::new(id, etendu, &donnees).map_err(ErreurJournal::Trame)?,
            };
            if !voir(enregistrement) {
                break;
            }
        }
        Ok(())
    }

    /// Ouvre une session de capture, état `ouverte`. Rend son `id`.
    pub fn ouvrir_session(
        &mut self,
        flux: &str,
        niveau: Niveau,
        debut_us: i64,
    ) -> Result<i64, ErreurJournal> {
        self.conn
            .execute(
                "INSERT INTO sessions (flux, niveau, debut_us, etat) VALUES (?1, ?2, ?3, 'ouverte')",
                params![flux, niveau.texte(), debut_us],
            )
            .map_err(base)?;
        Ok(self.conn.last_insert_rowid())
    }

    /// Clôt une session `ouverte` avec son état final (pas `Ouverte`), sa fin et ses compteurs.
    pub fn clore_session(
        &mut self,
        session: i64,
        etat: EtatSession,
        fin_us: i64,
        compteurs: Compteurs,
    ) -> Result<(), ErreurJournal> {
        if etat == EtatSession::Ouverte {
            return Err(ErreurJournal::Base(
                "clore une session demande un état final".into(),
            ));
        }
        let touchees = self
            .conn
            .execute(
                "UPDATE sessions SET etat = ?2, fin_us = ?3, observees = ?4, commitees = ?5, perdues = ?6
                 WHERE id = ?1 AND etat = 'ouverte'",
                params![
                    session,
                    etat.texte(),
                    fin_us,
                    vers_i64(compteurs.observees),
                    vers_i64(compteurs.commitees),
                    vers_i64(compteurs.perdues)
                ],
            )
            .map_err(base)?;
        if touchees == 0 {
            return Err(ErreurJournal::Base(format!(
                "session {session} absente ou déjà close"
            )));
        }
        Ok(())
    }

    /// Écrit un trou.
    pub fn ecrire_trou(&mut self, trou: &Trou) -> Result<(), ErreurJournal> {
        ajouter_trou(&self.conn, trou)
    }

    /// Session la plus récente du flux, s'il y en a une.
    pub fn derniere_session(&self, flux: &str) -> Result<Option<Session>, ErreurJournal> {
        Ok(self.sessions(flux)?.pop())
    }

    /// Session restée `ouverte` : la passe à `interrompue` et écrit le trou `arret_non_propre` (JRN-16),
    /// dans une seule transaction.
    pub fn interrompre_session(
        &mut self,
        session: i64,
        maintenant_us: i64,
    ) -> Result<(), ErreurJournal> {
        let tx = self.conn.transaction().map_err(base)?;
        let (flux, debut_us): (String, i64) = tx
            .query_row(
                "SELECT flux, debut_us FROM sessions WHERE id = ?1 AND etat = 'ouverte'",
                params![session],
                |l| Ok((l.get(0)?, l.get(1)?)),
            )
            .optional()
            .map_err(base)?
            .ok_or_else(|| {
                ErreurJournal::Base(format!("session {session} absente ou déjà close"))
            })?;
        let derniere: Option<(i64, i64)> = tx
            .query_row(
                "SELECT id, horodatage_us FROM trames WHERE flux = ?1 ORDER BY id DESC LIMIT 1",
                params![flux],
                |l| Ok((l.get(0)?, l.get(1)?)),
            )
            .optional()
            .map_err(base)?;
        tx.execute(
            "UPDATE sessions SET etat = 'interrompue', fin_us = ?2 WHERE id = ?1",
            params![session, maintenant_us],
        )
        .map_err(base)?;
        ajouter_trou(
            &tx,
            &Trou {
                session,
                flux,
                apres_trame: derniere.map(|(id, _)| id),
                debut_us: derniere.map_or(debut_us, |(_, h)| h),
                fin_us: maintenant_us,
                nombre: None,
                cause: Cause::ArretNonPropre,
            },
        )?;
        tx.commit().map_err(base)
    }

    /// Sessions du flux, de la plus ancienne à la plus récente. Vide pour un fichier v0.
    pub fn sessions(&self, flux: &str) -> Result<Vec<Session>, ErreurJournal> {
        if !table_presente(&self.conn, "sessions")? {
            return Ok(Vec::new());
        }
        let mut requete = self
            .conn
            .prepare_cached(
                "SELECT id, flux, niveau, debut_us, fin_us, etat, observees, commitees, perdues
                 FROM sessions WHERE flux = ?1 ORDER BY id",
            )
            .map_err(base)?;
        let lignes = requete
            .query_map(params![flux], |l| {
                Ok((
                    l.get::<_, i64>(0)?,
                    l.get::<_, String>(1)?,
                    l.get::<_, String>(2)?,
                    l.get::<_, i64>(3)?,
                    l.get::<_, Option<i64>>(4)?,
                    l.get::<_, String>(5)?,
                    [
                        l.get::<_, Option<i64>>(6)?,
                        l.get::<_, Option<i64>>(7)?,
                        l.get::<_, Option<i64>>(8)?,
                    ],
                ))
            })
            .map_err(base)?;
        let mut sessions = Vec::new();
        for ligne in lignes {
            let (id, flux, niveau, debut_us, fin_us, etat, compteurs) = ligne.map_err(base)?;
            let compteurs = match compteurs {
                [Some(o), Some(c), Some(p)] => Some(Compteurs {
                    observees: en_u64(o, "observees")?,
                    commitees: en_u64(c, "commitees")?,
                    perdues: en_u64(p, "perdues")?,
                }),
                _ => None,
            };
            sessions.push(Session {
                id,
                flux,
                niveau: Niveau::depuis_texte(&niveau)?,
                debut_us,
                fin_us,
                etat: EtatSession::depuis_texte(&etat)?,
                compteurs,
            });
        }
        Ok(sessions)
    }

    /// Passe les trous du flux un à un, dans l'ordre d'écriture, sans tout charger.
    /// `voir` renvoie `false` pour arrêter la lecture. Rien pour un fichier v0.
    pub fn trous_par(
        &self,
        flux: &str,
        mut voir: impl FnMut(Trou) -> bool,
    ) -> Result<(), ErreurJournal> {
        if !table_presente(&self.conn, "trous")? {
            return Ok(());
        }
        let mut requete = self
            .conn
            .prepare_cached(
                "SELECT session, flux, apres_trame, debut_us, fin_us, nombre, cause
                 FROM trous WHERE flux = ?1 ORDER BY id",
            )
            .map_err(base)?;
        let lignes = requete
            .query_map(params![flux], |l| {
                Ok((
                    l.get::<_, i64>(0)?,
                    l.get::<_, String>(1)?,
                    l.get::<_, Option<i64>>(2)?,
                    l.get::<_, i64>(3)?,
                    l.get::<_, i64>(4)?,
                    l.get::<_, Option<i64>>(5)?,
                    l.get::<_, String>(6)?,
                ))
            })
            .map_err(base)?;
        for ligne in lignes {
            let (session, flux, apres_trame, debut_us, fin_us, nombre, cause) =
                ligne.map_err(base)?;
            let trou = Trou {
                session,
                flux,
                apres_trame,
                debut_us,
                fin_us,
                nombre: nombre.map(|n| en_u64(n, "nombre")).transpose()?,
                cause: Cause::depuis_texte(&cause)?,
            };
            if !voir(trou) {
                break;
            }
        }
        Ok(())
    }
}

fn ajouter_trou(conn: &Connection, trou: &Trou) -> Result<(), ErreurJournal> {
    conn.execute(
        "INSERT INTO trous (session, flux, apres_trame, debut_us, fin_us, nombre, cause)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            trou.session,
            trou.flux,
            trou.apres_trame,
            trou.debut_us,
            trou.fin_us,
            trou.nombre.map(vers_i64),
            trou.cause.texte()
        ],
    )
    .map_err(base)?;
    Ok(())
}

fn table_presente(conn: &Connection, nom: &str) -> Result<bool, ErreurJournal> {
    conn.query_row(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1",
        params![nom],
        |_| Ok(()),
    )
    .optional()
    .map(|r| r.is_some())
    .map_err(base)
}

fn version_de(conn: &Connection) -> Result<i64, ErreurJournal> {
    conn.query_row("PRAGMA user_version", [], |l| l.get(0))
        .map_err(base)
}

/// Contrôles d'ouverture, sans rien écrire : version connue, colonnes de `trames` (JRN-40). Rend la version.
fn controler(conn: &Connection) -> Result<i64, ErreurJournal> {
    let version = version_de(conn)?;
    if version > VERSION_SCHEMA {
        return Err(ErreurJournal::Version(version));
    }
    let mut requete = conn.prepare("PRAGMA table_info(trames)").map_err(base)?;
    let colonnes = requete
        .query_map([], |l| l.get::<_, String>(1))
        .map_err(base)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(base)?;
    if !colonnes.is_empty() && colonnes != COLONNES_TRAMES {
        return Err(ErreurJournal::Schema(format!(
            "colonnes de trames : {colonnes:?}"
        )));
    }
    Ok(version)
}

/// Fichier ouvert pour un jour UTC (nombre de jours depuis 1970-01-01).
type Ouvert = (i64, Journal);

/// Jour UTC d'un horodatage en microsecondes.
fn jour_de(horodatage_us: i64) -> i64 {
    horodatage_us.div_euclid(86_400_000_000)
}

/// Date civile (année, mois, jour) du jour UTC `jour`. Algorithme de H. Hinnant, sans dépendance.
fn date_du_jour(jour: i64) -> (i64, u32, u32) {
    let z = jour + 719_468;
    let ere = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let annee_ere = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let jour_annee = doe - (365 * annee_ere + annee_ere / 4 - annee_ere / 100);
    let mois_decale = (5 * jour_annee + 2) / 153; // 0 = mars
    let jour_du_mois = jour_annee - (153 * mois_decale + 2) / 5 + 1;
    let mois = if mois_decale < 10 {
        mois_decale + 3
    } else {
        mois_decale - 9
    };
    let annee = annee_ere + 400 * ere + i64::from(mois <= 2);
    (annee, mois as u32, jour_du_mois as u32)
}

/// Fichier du jour : `<nom>-AAAA-MM-JJ.db` dans le dossier de `base`.
fn fichier_du_jour(base: &Path, jour: i64) -> PathBuf {
    let (a, m, d) = date_du_jour(jour);
    let mut nom = base.file_stem().unwrap_or_default().to_os_string();
    nom.push(format!("-{a:04}-{m:02}-{d:02}.db"));
    base.with_file_name(nom)
}

/// Repasse le fichier en mode DELETE : il se relit ensuite sans fichier annexe.
fn finir(j: Journal) -> Result<(), ErreurJournal> {
    j.conn
        .execute_batch("PRAGMA journal_mode = DELETE;")
        .map_err(base)?;
    Ok(())
}

/// Écrit `lot` dans le fichier de chaque jour (UTC). Un lot qui passe minuit est coupé en deux.
/// Ouvre le fichier du jour au besoin et referme le précédent. `ecrites` compte les trames validées.
fn ecrire_par_jour(
    base: &Path,
    flux: &str,
    courant: &mut Option<Ouvert>,
    lot: &[(i64, CanFrame)],
    ecrites: &mut usize,
) -> Result<(), ErreurJournal> {
    let mut debut = 0;
    while debut < lot.len() {
        let jour = jour_de(lot[debut].0);
        let fin = debut
            + lot[debut..]
                .iter()
                .take_while(|(h, _)| jour_de(*h) == jour)
                .count();
        if courant.as_ref().map(|(j, _)| *j) != Some(jour) {
            if let Some((_, ancien)) = courant.take() {
                finir(ancien)?;
            }
            *courant = Some((jour, Journal::ouvrir(fichier_du_jour(base, jour))?));
        }
        if let Some((_, j)) = courant.as_mut() {
            j.ecrire_lot(flux, &lot[debut..fin])?;
            *ecrites += fin - debut;
        }
        debut = fin;
    }
    Ok(())
}

/// Module supervisé : écrit chaque trame du flux dans la base, par lots.
/// Un fichier par jour UTC : `<nom>-AAAA-MM-JJ.db`, à côté de `chemin`.
/// S'arrête proprement (`Ok`) quand le flux est fermé.
/// La lecture continue pendant qu'un lot s'écrit : l'heure d'une trame est celle où l'enregistreur la sort du flux (pas la réception sur le bus), comprimée sous charge.
/// Une erreur d'écriture est signalée et le lot perdu ; le module ne redémarre pas pour cela.
/// Un message perdu (abonné trop lent) n'est pas enregistré : voir `suivant`.
pub async fn enregistrer(
    chemin: PathBuf,
    flux: &'static str,
    mut rx: broadcast::Receiver<CanFrame>,
) -> Result<(), String> {
    let aujourdhui = jour_de(maintenant_us());
    // Ouverture hors du thread async : SQLite peut attendre 5 s un autre processus.
    // Le point de contrôle fusionne les trames restées dans le fichier annexe après un arrêt brutal (Ctrl+C).
    let racine = chemin.clone();
    let mut journal: Option<Ouvert> = Some(
        tokio::task::spawn_blocking(move || -> Result<Ouvert, ErreurJournal> {
            let j = Journal::ouvrir(fichier_du_jour(&racine, aujourdhui))?;
            j.conn
                .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
                .map_err(base)?;
            Ok((aujourdhui, j))
        })
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())?,
    );
    let mut lot: Vec<(i64, CanFrame)> = Vec::new();
    // Une écriture en cours : rend le fichier ouvert, le nombre de trames perdues et le résultat.
    type Ecriture = JoinHandle<(Option<Ouvert>, usize, Result<(), ErreurJournal>)>;
    let mut ecriture: Option<Ecriture> = None;
    let mut ouvert = true;
    loop {
        // Une seule écriture à la fois (SQLite est bloquant, elle tourne hors de l'async).
        if ecriture.is_none() && !lot.is_empty() {
            let a_ecrire = std::mem::take(&mut lot);
            let mut courant = journal.take();
            let base = chemin.clone();
            ecriture = Some(tokio::task::spawn_blocking(move || {
                let mut ecrites = 0;
                let resultat = ecrire_par_jour(&base, flux, &mut courant, &a_ecrire, &mut ecrites);
                // Seules les trames non écrites sont perdues (un lot qui passe minuit peut être écrit en partie).
                (courant, a_ecrire.len() - ecrites, resultat)
            }));
        }
        if ecriture.is_none() && !ouvert {
            // Sortie du mode WAL : le fichier se relit ensuite sans fichier annexe, même hors d'un dossier écrivable.
            if let Some((_, j)) = journal.take() {
                // SQLite peut attendre 5 s un autre processus : hors du thread async.
                tokio::task::spawn_blocking(move || finir(j))
                    .await
                    .map_err(|e| e.to_string())?
                    .map_err(|e| e.to_string())?;
            }
            return Ok(());
        }
        tokio::select! {
            // La branche est désactivée sans écriture : `pending` ne sert jamais.
            fini = async {
                match ecriture.as_mut() {
                    Some(h) => h.await,
                    None => std::future::pending().await,
                }
            },
                if ecriture.is_some() => {
                ecriture = None;
                let (j, perdues, resultat) = fini.map_err(|e| e.to_string())?;
                journal = j;
                if let Err(e) = resultat {
                    TRAMES_PERDUES.fetch_add(perdues as u64, Ordering::Relaxed);
                    eprintln!("[enregistrement] {flux} : {perdues} trames perdues : {e}");
                }
            }
            trame = suivant_avec(&mut rx, |n| {
                TRAMES_PERDUES.fetch_add(n, Ordering::Relaxed);
                signaler_pertes(n);
            }), if ouvert && lot.len() < LOT => match trame {
                Some(t) if non_representable(&t) => {
                    TRAMES_PERDUES.fetch_add(1, Ordering::Relaxed);
                    signaler_pertes(1);
                }
                Some(t) => lot.push((maintenant_us(), t)),
                None => ouvert = false,
            },
        }
    }
}

/// Fichiers du jour `<nom>-AAAA-MM-JJ.db` de `base`, du plus ancien au plus récent.
/// Aucun fichier : erreur, pour qu'un chemin inconnu ne donne pas un rejeu vide.
fn fichiers_du_flux(base: &Path) -> Result<Vec<PathBuf>, ErreurJournal> {
    let prefixe = format!(
        "{}-",
        base.file_stem().unwrap_or_default().to_string_lossy()
    );
    let dossier = match base.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    let mut fichiers = Vec::new();
    for entree in std::fs::read_dir(dossier).map_err(ErreurJournal::Dossier)? {
        let chemin = entree.map_err(ErreurJournal::Dossier)?.path();
        let jour = chemin
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_prefix(prefixe.as_str()))
            .and_then(|n| n.strip_suffix(".db"));
        let date_valide = |d: &str| {
            d.len() == 10
                && d.bytes().enumerate().all(|(i, b)| match i {
                    4 | 7 => b == b'-',
                    _ => b.is_ascii_digit(),
                })
        };
        if matches!(jour, Some(d) if date_valide(d)) {
            fichiers.push(chemin);
        }
    }
    if fichiers.is_empty() {
        let absent = std::io::Error::new(std::io::ErrorKind::NotFound, "aucun fichier du jour");
        return Err(ErreurJournal::Dossier(absent));
    }
    fichiers.sort();
    Ok(fichiers)
}

/// Fusionne le `-wal` de chaque fichier du jour de `base` qui en a un, puis le sort du mode WAL (JRN-17).
/// Rend les fichiers en échec ; un échec n'arrête pas les autres. Aucun fichier : liste vide.
/// Connexion directe : un fichier ancien n'est pas migré ici.
// Appelée par ses tests seulement dans D-07a1 : le démarrage la branchera ensuite.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn fusionner_wal(base: &Path) -> Vec<(PathBuf, ErreurJournal)> {
    let fichiers = match fichiers_du_flux(base) {
        Ok(f) => f,
        Err(ErreurJournal::Dossier(e)) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return vec![(base.to_path_buf(), e)],
    };
    let mut echecs = Vec::new();
    for fichier in fichiers {
        let mut annexe = fichier.clone().into_os_string();
        annexe.push("-wal");
        if !Path::new(&annexe).exists() {
            continue;
        }
        if let Err(e) = fusionner_un(&fichier) {
            echecs.push((fichier, e));
        }
    }
    echecs
}

fn fusionner_un(fichier: &Path) -> Result<(), ErreurJournal> {
    let conn =
        Connection::open_with_flags(fichier, OpenFlags::SQLITE_OPEN_READ_WRITE).map_err(base)?;
    conn.busy_timeout(ATTENTE_BASE).map_err(base)?;
    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA journal_mode = DELETE;")
        .map_err(base)
}

/// Module supervisé : rejoue le flux enregistré sur `tx`, avec les mêmes écarts de temps.
/// `chemin` est la base sans date (`donnees/enregistreur.db`) : tous ses fichiers du jour sont lus
/// dans l'ordre, un trou entre deux jours compris.
/// `facteur` : 1.0 = temps réel, 2.0 = deux fois plus vite. Doit être > 0.
/// Aucun fichier : erreur, rien n'est créé.
/// Termine après la dernière trame (`Ok`), ou tout de suite si plus personne n'écoute `tx`.
/// Une relance recommence depuis le début.
pub async fn rejouer(
    chemin: PathBuf,
    flux: &'static str,
    tx: broadcast::Sender<CanFrame>,
    facteur: f64,
) -> Result<(), String> {
    if facteur.is_nan() || facteur <= 0.0 {
        return Err("facteur de rejeu : doit être > 0".into());
    }
    // La lecture se fait trame par trame dans une tâche bloquante : rien n'est chargé en entier.
    let (envoi, mut recues) = mpsc::channel::<Enregistrement>(LOT);
    let lecture = tokio::task::spawn_blocking(move || -> Result<(), ErreurJournal> {
        for fichier in fichiers_du_flux(&chemin)? {
            if envoi.is_closed() {
                break;
            }
            Journal::ouvrir_lecture(&fichier)?
                .lire_par(flux, |e| envoi.blocking_send(e).is_ok())?;
        }
        Ok(())
    });
    let mut precedent: Option<i64> = None;
    while let Some(e) = recues.recv().await {
        if let Some(p) = precedent {
            let ecart =
                Duration::from_micros(((e.horodatage_us - p).max(0) as f64 / facteur) as u64)
                    .min(ECART_MAX);
            if !ecart.is_zero() {
                tokio::time::sleep(ecart).await;
            }
        }
        precedent = Some(e.horodatage_us);
        if tx.send(e.trame).is_err() {
            break;
        }
    }
    // Fermer la file avant d'attendre la lecture : sinon elle reste bloquée sur `blocking_send`.
    drop(recues);
    lecture
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())
}

/// Échec d'un handshake.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErreurHandshake {
    /// Pas de réponse acceptée dans le délai.
    Delai,
}

impl std::fmt::Display for ErreurHandshake {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Delai => write!(f, "pas de réponse dans le délai"),
        }
    }
}

impl std::error::Error for ErreurHandshake {}

/// Envoie `demande` sur `tx` et attend dans `rx` une trame qui satisfait `attendue`.
/// `rx` doit être créé juste avant l'appel, sinon la réponse peut arriver avant l'abonnement.
/// Notre propre demande revient par le flux : on la saute, une seule fois. Une réponse
/// identique à la demande (écho) est donc acceptée si elle arrive ensuite.
/// Les trames qui ne conviennent pas sont ignorées. Un module `enregistrer` abonné au même flux
/// garde aussi les échanges.
/// Capacité : si plus de trames que la capacité de `rx` arrivent pendant le délai, la réponse peut
/// être sautée et l'appel renvoie `Delai`. Mesuré : capacité 16 avec 2 000 échanges simultanés,
/// 72 % d'échecs ; capacité 8 192, aucun.
pub async fn handshake(
    tx: &broadcast::Sender<CanFrame>,
    rx: &mut broadcast::Receiver<CanFrame>,
    demande: CanFrame,
    attendue: impl Fn(&CanFrame) -> bool,
    delai: Duration,
) -> Result<CanFrame, ErreurHandshake> {
    let _ = tx.send(demande);
    let mut propre_pas_vue = true;
    tokio::time::timeout(delai, async {
        loop {
            match suivant(rx).await {
                Some(trame) if propre_pas_vue && trame == demande => propre_pas_vue = false,
                Some(trame) if attendue(&trame) => return trame,
                Some(_) => {}
                // `tx` est emprunté pendant l'appel : le flux ne peut pas se fermer. Ce bras
                // n'arrive donc pas ; s'il arrivait, le délai renverrait `Delai`.
                None => std::future::pending::<()>().await,
            }
        }
    })
    .await
    .map_err(|_| ErreurHandshake::Delai)
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluxrust_core::canal;

    fn trame(octet: u8) -> CanFrame {
        CanFrame::new(0x123, false, &[octet]).unwrap()
    }

    /// Aides des tests seulement : l'API publique passe par `ecrire_lot` et `lire_par`.
    impl Journal {
        fn ecrire(&mut self, flux: &str, trame: &CanFrame) -> Result<(), ErreurJournal> {
            self.ecrire_lot(flux, &[(maintenant_us(), *trame)])
        }

        fn lire(&self, flux: &str) -> Result<Vec<Enregistrement>, ErreurJournal> {
            let mut resultat = Vec::new();
            self.lire_par(flux, |e| {
                resultat.push(e);
                true
            })?;
            Ok(resultat)
        }
    }

    fn chemin_test(nom: &str) -> PathBuf {
        std::env::temp_dir().join(format!("journal-test-{}-{nom}.db", std::process::id()))
    }

    /// Fichier du jour d'aujourd'hui, celui qu'`enregistrer` écrit pour `chemin`.
    fn du_jour(chemin: &Path) -> PathBuf {
        fichier_du_jour(chemin, jour_de(maintenant_us()))
    }

    /// Efface `chemin` et le fichier du jour d'aujourd'hui, avec leurs fichiers annexes.
    fn effacer(chemin: &Path) {
        for c in [chemin.to_path_buf(), du_jour(chemin)] {
            let _ = std::fs::remove_file(&c);
            let _ = std::fs::remove_file(c.with_extension("db-wal"));
            let _ = std::fs::remove_file(c.with_extension("db-shm"));
        }
    }

    #[test]
    fn dossier_donne_un_fichier_par_module_et_refuse_les_noms_dangereux() {
        let racine = std::env::temp_dir().join(format!("journal-dossier-{}", std::process::id()));
        let d = Dossier::ouvrir(&racine).unwrap();
        assert!(racine.is_dir());
        assert_eq!(d.fichier("bus_1-a").unwrap(), racine.join("bus_1-a.db"));
        for mauvais in ["", "../x", "a/b", "a.b", "a b"] {
            assert!(
                matches!(d.fichier(mauvais), Err(ErreurJournal::Nom(_))),
                "{mauvais}"
            );
        }
        let _ = std::fs::remove_dir_all(&racine);
    }

    #[test]
    fn ecrit_et_relit_par_flux() {
        let mut j = Journal::ouvrir(":memory:").unwrap();
        j.ecrire("bus", &trame(1)).unwrap();
        j.ecrire("autre", &trame(9)).unwrap();
        j.ecrire("bus", &trame(2)).unwrap();

        let bus = j.lire("bus").unwrap();
        assert_eq!(bus.len(), 2);
        assert_eq!(bus[0].trame, trame(1));
        assert_eq!(bus[1].trame, trame(2));
        assert!(bus.iter().all(|e| e.flux == "bus" && e.horodatage_us > 0));
        assert_eq!(j.lire("absent").unwrap().len(), 0);
    }

    #[test]
    fn relit_id_etendu_et_donnees_vides() {
        let mut j = Journal::ouvrir(":memory:").unwrap();
        let t = CanFrame::new(0x1FFF_FFFF, true, &[]).unwrap();
        j.ecrire("x", &t).unwrap();
        assert_eq!(j.lire("x").unwrap()[0].trame, t);
    }

    #[tokio::test(start_paused = true)]
    async fn enregistre_puis_rejoue_dans_l_ordre() {
        let chemin = chemin_test("rejeu");
        effacer(&chemin);
        let (tx, rx) = canal::<CanFrame>(16);
        for i in 1..=3 {
            tx.send(trame(i)).unwrap();
        }
        // Émetteur fermé : `enregistrer` lit les trames déjà en file, puis s'arrête.
        drop(tx);
        enregistrer(chemin.clone(), "bus", rx).await.unwrap();

        let (sortie, mut lecteur) = canal::<CanFrame>(16);
        rejouer(chemin.clone(), "bus", sortie, 1.0).await.unwrap();
        assert_eq!(suivant(&mut lecteur).await, Some(trame(1)));
        assert_eq!(suivant(&mut lecteur).await, Some(trame(2)));
        assert_eq!(suivant(&mut lecteur).await, Some(trame(3)));
        effacer(&du_jour(&chemin));
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_respecte_les_ecarts_et_le_facteur() {
        let chemin = chemin_test("ecarts");
        effacer(&chemin);
        {
            let mut j = Journal::ouvrir(du_jour(&chemin)).unwrap();
            // 400 ms entre les deux trames ; facteur 2 : 200 ms de pause attendue.
            j.ecrire_lot("bus", &[(1_000_000, trame(1)), (1_400_000, trame(2))])
                .unwrap();
        }
        let (sortie, mut lecteur) = canal::<CanFrame>(16);
        let debut = tokio::time::Instant::now();
        rejouer(chemin.clone(), "bus", sortie, 2.0).await.unwrap();
        assert_eq!(debut.elapsed(), Duration::from_millis(200));
        assert_eq!(suivant(&mut lecteur).await, Some(trame(1)));
        assert_eq!(suivant(&mut lecteur).await, Some(trame(2)));
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_d_un_chemin_inconnu_est_une_erreur() {
        let chemin = chemin_test("absent");
        effacer(&chemin);
        let (tx, _) = canal::<CanFrame>(1);
        assert!(rejouer(chemin.clone(), "bus", tx, 1.0).await.is_err());
        assert!(!chemin.exists(), "le rejeu ne doit rien créer");
    }

    #[tokio::test(start_paused = true)]
    async fn enregistrer_continue_apres_une_erreur_d_ecriture() {
        let chemin = chemin_test("panne");
        effacer(&chemin);
        drop(Journal::ouvrir(du_jour(&chemin)).unwrap());
        // Un déclencheur fait échouer chaque écriture.
        let base = Connection::open(du_jour(&chemin)).unwrap();
        base.execute_batch(
            "CREATE TRIGGER panne BEFORE INSERT ON trames
             BEGIN SELECT RAISE(ABORT, 'panne simulée'); END;",
        )
        .unwrap();
        drop(base);

        let (tx, rx) = canal::<CanFrame>(16);
        tx.send(trame(1)).unwrap();
        tx.send(trame(2)).unwrap();
        drop(tx);
        let avant = trames_perdues();
        // Les erreurs sont signalées, mais le module ne tombe pas : il s'arrête à la fermeture.
        assert!(enregistrer(chemin.clone(), "bus", rx).await.is_ok());
        // Les deux trames perdues sont comptées (>= car le compteur est global aux tests).
        assert!(trames_perdues() >= avant + 2);
        // Le déclencheur a bien bloqué les écritures : aucune ligne.
        assert_eq!(
            Journal::ouvrir_lecture(du_jour(&chemin))
                .unwrap()
                .lire("bus")
                .unwrap()
                .len(),
            0
        );
        effacer(&du_jour(&chemin));
    }

    #[tokio::test]
    async fn enregistrer_compte_les_trames_sautees_faute_de_place() {
        let chemin = chemin_test("sautees");
        effacer(&chemin);
        // File de 2 : 5 trames envoyées d'un coup, donc 3 sautées avant que le module lise.
        let (tx, rx) = canal::<CanFrame>(2);
        let avant = trames_perdues();
        for i in 1..=5 {
            tx.send(trame(i)).unwrap();
        }
        drop(tx);
        enregistrer(chemin.clone(), "bus", rx).await.unwrap();
        // `>=` : d'autres tests peuvent aussi compter des pertes en même temps.
        assert!(trames_perdues() >= avant + 3);
        assert_eq!(
            Journal::ouvrir(du_jour(&chemin))
                .unwrap()
                .lire("bus")
                .unwrap()
                .len(),
            2
        );
        effacer(&du_jour(&chemin));
    }

    #[tokio::test(start_paused = true)]
    async fn rejouer_lit_tous_les_jours_dans_l_ordre() {
        let chemin = chemin_test("deux-jours");
        effacer(&chemin);
        for (jour, octet) in [(0i64, 1u8), (1, 2)] {
            let mut j = Journal::ouvrir(fichier_du_jour(&chemin, jour)).unwrap();
            j.ecrire_lot("bus", &[(jour * 86_400_000_000 + 1_000, trame(octet))])
                .unwrap();
        }
        let (sortie, mut lecteur) = canal::<CanFrame>(16);
        rejouer(chemin.clone(), "bus", sortie, 1.0).await.unwrap();
        assert_eq!(suivant(&mut lecteur).await, Some(trame(1)));
        assert_eq!(suivant(&mut lecteur).await, Some(trame(2)));
        effacer(&chemin);
        effacer(&fichier_du_jour(&chemin, 0));
        effacer(&fichier_du_jour(&chemin, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_s_arrete_sur_une_ligne_invalide() {
        let chemin = chemin_test("ligne-invalide");
        effacer(&chemin);
        // Valide, invalide, valide : la troisième trame ne doit jamais partir.
        let mut j = Journal::ouvrir(du_jour(&chemin)).unwrap();
        j.ecrire_lot("bus", &[(1_000, trame(1))]).unwrap();
        // can_id 2048 : hors plage pour une trame standard, donc refusée à la lecture.
        j.conn
            .execute(
                "INSERT INTO trames (flux, horodatage_us, can_id, etendu, donnees)
                 VALUES ('bus', 2000, 2048, 0, x'')",
                [],
            )
            .unwrap();
        j.ecrire_lot("bus", &[(3_000, trame(3))]).unwrap();
        drop(j);
        let (sortie, mut lecteur) = canal::<CanFrame>(16);
        assert!(rejouer(chemin.clone(), "bus", sortie, 1.0).await.is_err());
        assert_eq!(suivant(&mut lecteur).await, Some(trame(1)));
        assert_eq!(suivant(&mut lecteur).await, None);
        effacer(&chemin);
    }

    #[test]
    fn ecriture_compte_seulement_les_trames_non_ecrites() {
        let base = chemin_test("compte-minuit");
        for jour in [0, 1] {
            effacer(&fichier_du_jour(&base, jour));
        }
        // Le fichier du lendemain est un dossier : son ouverture échoue après l'écriture de la veille.
        std::fs::create_dir_all(fichier_du_jour(&base, 1)).unwrap();
        let lot = [(1_000i64, trame(1)), (86_400_000_000, trame(2))];
        let (mut courant, mut ecrites) = (None, 0);
        assert!(ecrire_par_jour(&base, "bus", &mut courant, &lot, &mut ecrites).is_err());
        assert_eq!(ecrites, 1);
        let _ = std::fs::remove_dir(fichier_du_jour(&base, 1));
        effacer(&fichier_du_jour(&base, 0));
    }

    #[test]
    fn date_du_jour_suit_le_calendrier() {
        assert_eq!(date_du_jour(0), (1970, 1, 1));
        assert_eq!(date_du_jour(-1), (1969, 12, 31));
        assert_eq!(date_du_jour(11_016), (2000, 2, 29));
        assert_eq!(date_du_jour(11_017), (2000, 3, 1));
    }

    #[test]
    fn lot_a_cheval_sur_minuit_va_dans_deux_fichiers() {
        let base = chemin_test("minuit");
        for jour in [0, 1] {
            effacer(&fichier_du_jour(&base, jour));
        }
        // 1 µs avant minuit UTC, puis minuit : deux jours différents.
        let lot = [(86_399_999_999i64, trame(1)), (86_400_000_000, trame(2))];
        let mut courant = None;
        ecrire_par_jour(&base, "bus", &mut courant, &lot, &mut 0).unwrap();
        drop(courant);
        for (jour, attendue) in [(0, trame(1)), (1, trame(2))] {
            let lus = Journal::ouvrir_lecture(fichier_du_jour(&base, jour))
                .unwrap()
                .lire("bus")
                .unwrap();
            assert_eq!(lus.len(), 1);
            assert_eq!(lus[0].trame, attendue);
            effacer(&fichier_du_jour(&base, jour));
        }
    }

    #[cfg(unix)]
    #[test]
    fn fichier_neuf_est_prive() {
        use std::os::unix::fs::PermissionsExt;
        let chemin = chemin_test("droits");
        effacer(&chemin);
        drop(Journal::ouvrir(&chemin).unwrap());
        let mode = std::fs::metadata(&chemin).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn enregistrer_laisse_la_base_hors_wal() {
        let chemin = chemin_test("hors-wal");
        effacer(&chemin);
        let (tx, rx) = canal::<CanFrame>(4);
        tx.send(trame(1)).unwrap();
        drop(tx);
        enregistrer(chemin.clone(), "bus", rx).await.unwrap();
        let mode: String = Connection::open(du_jour(&chemin))
            .unwrap()
            .query_row("PRAGMA journal_mode", [], |l| l.get(0))
            .unwrap();
        assert_eq!(mode, "delete");
        effacer(&du_jour(&chemin));
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_s_arrete_quand_personne_n_ecoute() {
        let chemin = chemin_test("sans-lecteur");
        effacer(&chemin);
        {
            let mut j = Journal::ouvrir(du_jour(&chemin)).unwrap();
            // Deux secondes entre les trames : sans arrêt, le rejeu attendrait avant la seconde.
            j.ecrire_lot("bus", &[(1_000_000, trame(1)), (3_000_000, trame(2))])
                .unwrap();
        }
        let (sortie, lecteur) = canal::<CanFrame>(16);
        drop(lecteur);
        let debut = tokio::time::Instant::now();
        rejouer(chemin.clone(), "bus", sortie, 1.0).await.unwrap();
        assert_eq!(debut.elapsed(), Duration::ZERO);
        effacer(&chemin);
    }

    #[tokio::test]
    async fn rejeu_s_arrete_si_le_lecteur_part_sur_un_flux_long() {
        let chemin = chemin_test("lecteur-parti");
        effacer(&chemin);
        {
            let mut j = Journal::ouvrir(du_jour(&chemin)).unwrap();
            // Plus de trames que la file du rejeu (LOT) : sans fermeture de la file, la lecture reste bloquée.
            let lot: Vec<(i64, CanFrame)> =
                (0..1_000i64).map(|i| (1_000_000 + i, trame(1))).collect();
            j.ecrire_lot("bus", &lot).unwrap();
        }
        let (sortie, lecteur) = canal::<CanFrame>(16);
        drop(lecteur);
        let resultat = tokio::time::timeout(
            Duration::from_secs(10),
            rejouer(chemin.clone(), "bus", sortie, 1.0),
        )
        .await;
        assert!(resultat.is_ok(), "rejouer est resté bloqué");
        resultat.unwrap().unwrap();
        effacer(&chemin);
    }

    #[test]
    fn lire_signale_une_ligne_invalide() {
        let j = Journal::ouvrir(":memory:").unwrap();
        // can_id 0x800 : hors plage pour une trame standard, donc refusée à la lecture.
        j.conn
            .execute(
                "INSERT INTO trames (flux, horodatage_us, can_id, etendu, donnees)
                 VALUES ('bus', 1, 2048, 0, x'')",
                [],
            )
            .unwrap();
        assert!(matches!(j.lire("bus"), Err(ErreurJournal::Trame(_))));
    }

    #[tokio::test(start_paused = true)]
    async fn enregistrer_ecrit_beaucoup_de_trames_dans_l_ordre() {
        let chemin = chemin_test("gros");
        effacer(&chemin);
        let (tx, rx) = canal::<CanFrame>(1000);
        for i in 0..600u32 {
            tx.send(CanFrame::new(i, false, &[]).unwrap()).unwrap();
        }
        drop(tx);
        enregistrer(chemin.clone(), "bus", rx).await.unwrap();
        let ids: Vec<u32> = Journal::ouvrir_lecture(du_jour(&chemin))
            .unwrap()
            .lire("bus")
            .unwrap()
            .iter()
            .map(|e| e.trame.id())
            .collect();
        assert_eq!(ids, (0..600).collect::<Vec<u32>>());
        effacer(&du_jour(&chemin));
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_plafonne_un_saut_d_horloge() {
        let chemin = chemin_test("saut");
        effacer(&chemin);
        {
            let mut j = Journal::ouvrir(du_jour(&chemin)).unwrap();
            // Une heure de saut d'horloge entre deux trames : le rejeu n'attend que 10 s.
            j.ecrire_lot("bus", &[(1_000_000, trame(1)), (3_601_000_000, trame(2))])
                .unwrap();
        }
        let (sortie, _lecteur) = canal::<CanFrame>(16);
        let debut = tokio::time::Instant::now();
        rejouer(chemin.clone(), "bus", sortie, 1.0).await.unwrap();
        assert_eq!(debut.elapsed(), ECART_MAX);
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_refuse_un_facteur_nul() {
        let (tx, _) = canal::<CanFrame>(1);
        let r = rejouer(chemin_test("inutile"), "bus", tx, 0.0).await;
        assert!(r.is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn handshake_recoit_la_reponse_attendue() {
        let (tx, mut rx) = canal::<CanFrame>(16);
        let mut repondeur = tx.subscribe();
        tokio::spawn({
            let tx = tx.clone();
            async move {
                // Le pair répond à la demande (0x10) par un ack (0x11).
                while let Some(t) = suivant(&mut repondeur).await {
                    if t.id() == 0x10 {
                        let _ = tx.send(CanFrame::new(0x11, false, &[]).unwrap());
                        break;
                    }
                }
            }
        });
        let demande = CanFrame::new(0x10, false, &[]).unwrap();
        let r = handshake(
            &tx,
            &mut rx,
            demande,
            |t| t.id() == 0x11,
            Duration::from_secs(1),
        )
        .await;
        assert_eq!(r.unwrap().id(), 0x11);
    }

    #[tokio::test(start_paused = true)]
    async fn handshake_accepte_un_echo_identique_a_la_demande() {
        let (tx, mut rx) = canal::<CanFrame>(16);
        let mut pair = tx.subscribe();
        tokio::spawn({
            let tx = tx.clone();
            async move {
                // Le pair renvoie la trame telle quelle : c'est une seconde copie, pas la nôtre.
                while let Some(t) = suivant(&mut pair).await {
                    if t.id() == 0x10 {
                        let _ = tx.send(t);
                        break;
                    }
                }
            }
        });
        let demande = CanFrame::new(0x10, false, &[7]).unwrap();
        let r = handshake(
            &tx,
            &mut rx,
            demande,
            |t| t.id() == 0x10,
            Duration::from_secs(1),
        )
        .await;
        assert_eq!(r, Ok(demande));
    }

    #[tokio::test(start_paused = true)]
    async fn handshake_expire_sans_reponse() {
        let (tx, mut rx) = canal::<CanFrame>(16);
        let demande = CanFrame::new(0x10, false, &[]).unwrap();
        let r = handshake(&tx, &mut rx, demande, |_| true, Duration::from_millis(50)).await;
        assert_eq!(r, Err(ErreurHandshake::Delai));
    }

    #[test]
    fn ecrire_lot_refuse_une_trame_fd_ou_distante() {
        let fd = CanFrame::new_fd(0x1, false, &[1], false, false).unwrap();
        let distante = CanFrame::new_remote(0x1, false, 2).unwrap();
        for refusee in [fd, distante] {
            let mut j = Journal::ouvrir(":memory:").unwrap();
            let lot = [(1, trame(1)), (2, refusee)];
            assert!(matches!(
                j.ecrire_lot("bus", &lot),
                Err(ErreurJournal::NonRepresentable)
            ));
            assert!(j.lire("bus").unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn enregistrer_ecarte_les_trames_fd_et_distantes() {
        let chemin = chemin_test("fd-distante");
        effacer(&chemin);
        let (tx, rx) = canal::<CanFrame>(16);
        let avant = trames_perdues();
        tx.send(trame(1)).unwrap();
        tx.send(CanFrame::new_fd(0x1, false, &[2], true, false).unwrap())
            .unwrap();
        tx.send(CanFrame::new_remote(0x1, false, 1).unwrap())
            .unwrap();
        tx.send(trame(4)).unwrap();
        drop(tx);
        enregistrer(chemin.clone(), "bus", rx).await.unwrap();
        // `>=` : le compteur est global au processus.
        assert!(trames_perdues() >= avant + 2);
        let relues: Vec<CanFrame> = Journal::ouvrir(du_jour(&chemin))
            .unwrap()
            .lire("bus")
            .unwrap()
            .into_iter()
            .map(|e| e.trame)
            .collect();
        assert_eq!(relues, vec![trame(1), trame(4)]);
        let (sortie, mut lecteur) = canal::<CanFrame>(16);
        rejouer(chemin.clone(), "bus", sortie, 1.0).await.unwrap();
        assert_eq!(suivant(&mut lecteur).await, Some(trame(1)));
        assert_eq!(suivant(&mut lecteur).await, Some(trame(4)));
        effacer(&chemin);
    }

    /// Version brute d'un fichier, lue sans passer par `Journal`.
    fn version_brute(chemin: &Path) -> i64 {
        Connection::open(chemin)
            .unwrap()
            .query_row("PRAGMA user_version", [], |l| l.get(0))
            .unwrap()
    }

    fn mode_brut(chemin: &Path) -> String {
        Connection::open(chemin)
            .unwrap()
            .query_row("PRAGMA journal_mode", [], |l| l.get(0))
            .unwrap()
    }

    /// Fichier v0 fait à la main : table `trames` seule, une ligne, version 0.
    fn fichier_v0(chemin: &Path) {
        let c = Connection::open(chemin).unwrap();
        c.execute_batch(
            "CREATE TABLE trames (
                 id INTEGER PRIMARY KEY, flux TEXT NOT NULL, horodatage_us INTEGER NOT NULL,
                 can_id INTEGER NOT NULL, etendu INTEGER NOT NULL, donnees BLOB NOT NULL
             );
             INSERT INTO trames (flux, horodatage_us, can_id, etendu, donnees)
             VALUES ('bus', 42, 291, 0, x'01');",
        )
        .unwrap();
    }

    #[test]
    fn fichier_neuf_est_en_version_1() {
        let chemin = chemin_test("v1");
        effacer(&chemin);
        let j = Journal::ouvrir(&chemin).unwrap();
        assert_eq!(j.version().unwrap(), 1);
        assert!(j.sessions("bus").unwrap().is_empty());
        drop(j);
        assert_eq!(version_brute(&chemin), 1);
        effacer(&chemin);
    }

    #[test]
    fn fichier_v0_est_migre_a_l_ouverture_en_ecriture() {
        let chemin = chemin_test("v0-ecriture");
        effacer(&chemin);
        fichier_v0(&chemin);
        let j = Journal::ouvrir(&chemin).unwrap();
        assert_eq!(j.version().unwrap(), 1);
        let lues = j.lire("bus").unwrap();
        assert_eq!(lues.len(), 1);
        assert_eq!(lues[0].horodatage_us, 42);
        assert_eq!(lues[0].trame, CanFrame::new(291, false, &[1]).unwrap());
        assert!(j.sessions("bus").unwrap().is_empty());
        effacer(&chemin);
    }

    #[test]
    fn fichier_v0_se_lit_en_lecture_seule_sans_migration() {
        let chemin = chemin_test("v0-lecture");
        effacer(&chemin);
        fichier_v0(&chemin);
        let j = Journal::ouvrir_lecture(&chemin).unwrap();
        assert_eq!(j.version().unwrap(), 0);
        assert_eq!(j.lire("bus").unwrap().len(), 1);
        assert!(j.sessions("bus").unwrap().is_empty());
        assert_eq!(j.derniere_session("bus").unwrap(), None);
        j.trous_par("bus", |_| panic!("aucun trou attendu"))
            .unwrap();
        drop(j);
        assert_eq!(version_brute(&chemin), 0);
        effacer(&chemin);
    }

    #[test]
    fn version_future_est_refusee_sans_ecriture() {
        let chemin = chemin_test("v-future");
        effacer(&chemin);
        Connection::open(&chemin)
            .unwrap()
            .execute_batch("PRAGMA user_version = 2;")
            .unwrap();
        assert!(matches!(
            Journal::ouvrir(&chemin),
            Err(ErreurJournal::Version(2))
        ));
        assert!(matches!(
            Journal::ouvrir_lecture(&chemin),
            Err(ErreurJournal::Version(2))
        ));
        assert_eq!(mode_brut(&chemin), "delete");
        assert_eq!(version_brute(&chemin), 2);
        effacer(&chemin);
    }

    #[test]
    fn table_trames_inattendue_est_refusee() {
        let chemin = chemin_test("trames-inattendue");
        effacer(&chemin);
        Connection::open(&chemin)
            .unwrap()
            .execute_batch("CREATE TABLE trames (id INTEGER PRIMARY KEY, autre TEXT);")
            .unwrap();
        assert!(matches!(
            Journal::ouvrir(&chemin),
            Err(ErreurJournal::Schema(_))
        ));
        assert!(matches!(
            Journal::ouvrir_lecture(&chemin),
            Err(ErreurJournal::Schema(_))
        ));
        assert_eq!(mode_brut(&chemin), "delete");
        effacer(&chemin);
    }

    #[test]
    fn session_s_ouvre_et_se_clot() {
        let mut j = Journal::ouvrir(":memory:").unwrap();
        let id = j.ouvrir_session("bus", Niveau::Strict, 100).unwrap();
        let s = j.derniere_session("bus").unwrap().unwrap();
        assert_eq!(
            s,
            Session {
                id,
                flux: "bus".into(),
                niveau: Niveau::Strict,
                debut_us: 100,
                fin_us: None,
                etat: EtatSession::Ouverte,
                compteurs: None,
            }
        );
        let c = Compteurs {
            observees: 10,
            commitees: 8,
            perdues: 2,
        };
        assert!(j.clore_session(id, EtatSession::Ouverte, 200, c).is_err());
        j.clore_session(id, EtatSession::Close, 200, c).unwrap();
        let s = j.derniere_session("bus").unwrap().unwrap();
        assert_eq!(s.etat, EtatSession::Close);
        assert_eq!(s.fin_us, Some(200));
        assert_eq!(s.compteurs, Some(c));
        // Déjà close, ou inconnue : refusée, la ligne ne change pas.
        for cible in [id, id + 99] {
            assert!(matches!(
                j.clore_session(cible, EtatSession::Echouee, 300, c),
                Err(ErreurJournal::Base(_))
            ));
        }
        assert_eq!(
            j.derniere_session("bus").unwrap().unwrap().etat,
            EtatSession::Close
        );
    }

    #[test]
    fn trou_s_ecrit_et_se_relit() {
        let mut j = Journal::ouvrir(":memory:").unwrap();
        let id = j.ouvrir_session("bus", Niveau::Telemetrie, 1).unwrap();
        let causes = [
            Cause::AbonneLent,
            Cause::EcritureEchec,
            Cause::BaseOccupee,
            Cause::DisquePlein,
            Cause::PaniqueEcriture,
            Cause::Relance,
            Cause::ArretDelai,
            Cause::ArretNonPropre,
            Cause::Corruption,
            Cause::NonRepresentable,
        ];
        let attendus: Vec<Trou> = causes
            .iter()
            .enumerate()
            .map(|(i, cause)| Trou {
                session: id,
                flux: "bus".into(),
                apres_trame: (i % 2 == 0).then_some(i as i64 + 5),
                debut_us: 10 + i as i64,
                fin_us: 20 + i as i64,
                nombre: (i % 3 != 0).then_some(i as u64 * 7),
                cause: *cause,
            })
            .collect();
        for t in &attendus {
            j.ecrire_trou(t).unwrap();
        }
        // Un trou d'un autre flux ne sort pas.
        j.ecrire_trou(&Trou {
            flux: "autre".into(),
            ..attendus[0].clone()
        })
        .unwrap();
        let mut relus = Vec::new();
        j.trous_par("bus", |t| {
            relus.push(t);
            true
        })
        .unwrap();
        assert_eq!(relus, attendus);
        // `voir` rend false : la lecture s'arrête.
        let mut n = 0;
        j.trous_par("bus", |_| {
            n += 1;
            false
        })
        .unwrap();
        assert_eq!(n, 1);
    }

    #[test]
    fn textes_des_causes_et_etats_sont_ceux_de_la_spec() {
        let causes = [
            (Cause::AbonneLent, "abonne_lent"),
            (Cause::EcritureEchec, "ecriture_echec"),
            (Cause::BaseOccupee, "base_occupee"),
            (Cause::DisquePlein, "disque_plein"),
            (Cause::PaniqueEcriture, "panique_ecriture"),
            (Cause::Relance, "relance"),
            (Cause::ArretDelai, "arret_delai"),
            (Cause::ArretNonPropre, "arret_non_propre"),
            (Cause::Corruption, "corruption"),
            (Cause::NonRepresentable, "non_representable"),
        ];
        for (c, t) in causes {
            assert_eq!(c.texte(), t);
            assert_eq!(Cause::depuis_texte(t).unwrap(), c);
        }
        let etats = [
            (EtatSession::Ouverte, "ouverte"),
            (EtatSession::Close, "close"),
            (EtatSession::Echouee, "echouee"),
            (EtatSession::Interrompue, "interrompue"),
        ];
        for (e, t) in etats {
            assert_eq!(e.texte(), t);
            assert_eq!(EtatSession::depuis_texte(t).unwrap(), e);
        }
        for (n, t) in [
            (Niveau::Strict, "strict"),
            (Niveau::Telemetrie, "telemetrie"),
        ] {
            assert_eq!(n.texte(), t);
            assert_eq!(Niveau::depuis_texte(t).unwrap(), n);
        }
        // Un texte inconnu relu est une erreur de schéma, pas une panique.
        assert!(matches!(
            Cause::depuis_texte("?"),
            Err(ErreurJournal::Schema(_))
        ));
        let mut j = Journal::ouvrir(":memory:").unwrap();
        j.conn
            .execute_batch(
                "INSERT INTO sessions (flux, niveau, debut_us, etat) VALUES ('bus', 'strict', 1, 'rouge');",
            )
            .unwrap();
        assert!(matches!(j.sessions("bus"), Err(ErreurJournal::Schema(_))));
        j.conn.execute_batch("DELETE FROM sessions;").unwrap();
        let id = j.ouvrir_session("bus", Niveau::Strict, 1).unwrap();
        j.conn
            .execute(
                "INSERT INTO trous (session, flux, debut_us, fin_us, cause) VALUES (?1, 'bus', 1, 2, 'inconnue')",
                params![id],
            )
            .unwrap();
        assert!(matches!(
            j.trous_par("bus", |_| true),
            Err(ErreurJournal::Schema(_))
        ));
    }

    #[test]
    fn session_ouverte_devient_interrompue_avec_un_trou() {
        let mut j = Journal::ouvrir(":memory:").unwrap();
        // Sans trame : trou à `debut_us` de la session, `apres_trame` vide.
        let a = j.ouvrir_session("bus", Niveau::Strict, 50).unwrap();
        j.interrompre_session(a, 60).unwrap();
        // Avec trames : trou après la plus récente.
        let b = j.ouvrir_session("bus", Niveau::Strict, 70).unwrap();
        j.ecrire_lot("bus", &[(75, trame(1)), (80, trame(2))])
            .unwrap();
        j.ecrire_lot("autre", &[(99, trame(3))]).unwrap();
        j.interrompre_session(b, 90).unwrap();

        let sessions = j.sessions("bus").unwrap();
        assert!(sessions.iter().all(|s| s.etat == EtatSession::Interrompue));
        assert_eq!(sessions.len(), 2);
        assert_eq!(
            sessions.iter().map(|s| s.fin_us).collect::<Vec<_>>(),
            vec![Some(60), Some(90)]
        );
        let mut trous = Vec::new();
        j.trous_par("bus", |t| {
            trous.push(t);
            true
        })
        .unwrap();
        assert_eq!(
            trous,
            vec![
                Trou {
                    session: a,
                    flux: "bus".into(),
                    apres_trame: None,
                    debut_us: 50,
                    fin_us: 60,
                    nombre: None,
                    cause: Cause::ArretNonPropre,
                },
                Trou {
                    session: b,
                    flux: "bus".into(),
                    apres_trame: Some(2),
                    debut_us: 80,
                    fin_us: 90,
                    nombre: None,
                    cause: Cause::ArretNonPropre,
                },
            ]
        );
        // Une session qui n'est plus ouverte ne s'interrompt pas, et n'ajoute aucun trou.
        assert!(j.interrompre_session(a, 100).is_err());
        let mut n = 0;
        j.trous_par("bus", |_| {
            n += 1;
            true
        })
        .unwrap();
        assert_eq!(n, 2);
    }

    #[test]
    fn derniere_session_rend_la_plus_recente_du_flux() {
        let mut j = Journal::ouvrir(":memory:").unwrap();
        assert_eq!(j.derniere_session("bus").unwrap(), None);
        j.ouvrir_session("bus", Niveau::Strict, 1).unwrap();
        let b2 = j.ouvrir_session("bus", Niveau::Telemetrie, 2).unwrap();
        j.ouvrir_session("autre", Niveau::Strict, 3).unwrap();
        let derniere = j.derniere_session("bus").unwrap().unwrap();
        assert_eq!((derniere.id, derniere.flux.as_str()), (b2, "bus"));
        assert_eq!(derniere.niveau, Niveau::Telemetrie);
        assert_eq!(j.sessions("bus").unwrap().len(), 2);
        assert_eq!(j.sessions("autre").unwrap().len(), 1);
    }

    #[test]
    fn base_occupee_est_distinguee() {
        let chemin = chemin_test("occupee");
        effacer(&chemin);
        let mut j = Journal::ouvrir_avec(&chemin, Duration::from_millis(10)).unwrap();
        let autre = Connection::open(&chemin).unwrap();
        autre.execute_batch("BEGIN IMMEDIATE;").unwrap();
        let debut = std::time::Instant::now();
        assert!(matches!(
            j.ecrire_lot("bus", &[(1, trame(1))]),
            Err(ErreurJournal::Occupee)
        ));
        assert!(debut.elapsed() < Duration::from_secs(2));
        drop(autre);
        drop(j);
        effacer(&chemin);
    }

    #[test]
    fn ouvrir_un_fichier_v1_n_ecrit_rien() {
        let chemin = chemin_test("v1-occupe");
        effacer(&chemin);
        let j = Journal::ouvrir(&chemin).unwrap();
        let autre = Connection::open(&chemin).unwrap();
        autre.execute_batch("BEGIN IMMEDIATE;").unwrap();
        let rouvert = Journal::ouvrir_avec(&chemin, Duration::from_millis(10));
        assert!(rouvert.is_ok(), "{:?}", rouvert.err());
        drop(rouvert);
        drop(autre);
        drop(j);
        effacer(&chemin);
    }

    #[test]
    fn base_pleine_est_distinguee() {
        let chemin = chemin_test("pleine");
        effacer(&chemin);
        let mut j = Journal::ouvrir(&chemin).unwrap();
        j.ecrire_lot("bus", &[(1, trame(1))]).unwrap();
        j.conn.execute_batch("PRAGMA max_page_count = 8;").unwrap();
        let lot: Vec<(i64, CanFrame)> = (0..256i64).map(|i| (i, trame(1))).collect();
        let resultat = (0..200)
            .map(|_| j.ecrire_lot("bus", &lot))
            .find(|r| r.is_err());
        assert!(
            matches!(resultat, Some(Err(ErreurJournal::Plein))),
            "{resultat:?}"
        );
        drop(j);
        effacer(&chemin);
    }

    /// Reproduit un fichier du jour laissé avec son `-wal` par un arrêt brutal : copie d'une base vivante.
    fn fichier_avec_wal(source: &Path, destination: &Path, octet: u8) {
        let mut j = Journal::ouvrir(source).unwrap();
        j.ecrire_lot("bus", &[(1, trame(octet))]).unwrap();
        std::fs::copy(source, destination).unwrap();
        std::fs::copy(
            source.with_extension("db-wal"),
            destination.with_extension("db-wal"),
        )
        .unwrap();
        drop(j);
        effacer(source);
    }

    #[test]
    fn fusion_wal_traite_tous_les_jours() {
        let base = chemin_test("fusion");
        let source = chemin_test("fusion-src");
        let jours = [fichier_du_jour(&base, 0), fichier_du_jour(&base, 1)];
        for (i, f) in jours.iter().enumerate() {
            effacer(f);
            fichier_avec_wal(&source, f, i as u8 + 1);
            assert!(f.with_extension("db-wal").exists());
        }
        assert!(fusionner_wal(&base).is_empty());
        for (i, f) in jours.iter().enumerate() {
            assert!(!f.with_extension("db-wal").exists());
            let lues = Journal::ouvrir_lecture(f).unwrap().lire("bus").unwrap();
            assert_eq!(lues.len(), 1);
            assert_eq!(lues[0].trame, trame(i as u8 + 1));
            effacer(f);
        }
        // Aucun fichier : liste vide.
        assert!(fusionner_wal(&chemin_test("fusion-absent")).is_empty());
    }

    #[test]
    fn fusion_wal_signale_un_echec_et_continue() {
        let base = chemin_test("fusion-echec");
        let source = chemin_test("fusion-echec-src");
        let (mauvais, bon) = (fichier_du_jour(&base, 0), fichier_du_jour(&base, 1));
        effacer(&mauvais);
        effacer(&bon);
        std::fs::write(&mauvais, vec![b'x'; 4096]).unwrap();
        std::fs::write(mauvais.with_extension("db-wal"), vec![b'y'; 4096]).unwrap();
        fichier_avec_wal(&source, &bon, 7);
        let echecs = fusionner_wal(&base);
        assert_eq!(echecs.len(), 1);
        assert_eq!(echecs[0].0, mauvais);
        assert!(!bon.with_extension("db-wal").exists());
        assert_eq!(
            Journal::ouvrir_lecture(&bon)
                .unwrap()
                .lire("bus")
                .unwrap()
                .len(),
            1
        );
        effacer(&mauvais);
        effacer(&bon);
    }
}
