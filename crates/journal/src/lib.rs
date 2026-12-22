//! Aide pour les modules d'enregistrement, de rejeu et de handshake.
//! Tout est local : un fichier SQLite, aucun serveur, aucun réseau.

use fluxrust_core::{
    nom_valide, suivant, Besoin, Budgets, CanFrame, DriverError, Manifeste, Version,
};
use fluxrust_runtime::{
    point_entree, AbonnementCan, AbonnementModule, Bilan, EmetteurCan, EmetteurModule,
    ErreurEmission, ErreurModule, FinAbonnement, Horloge, Livraison, PointEntree, Politique, API,
};
use rusqlite::ffi::ErrorCode;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{broadcast, mpsc};
use tokio::task::JoinHandle;

/// Trames écrites en une seule transaction.
const LOT: usize = 256;

/// Attente maximale quand un autre processus tient la base.
const ATTENTE_BASE: Duration = Duration::from_secs(5);
/// Pause maximale entre deux trames au rejeu : un saut d'horloge ne bloque pas le rejeu.
pub const ECART_MAX: Duration = Duration::from_secs(10);

/// Version du format de fichier écrite par cette version (JRN-39).
const VERSION_SCHEMA: i64 = 2;
/// Colonnes de la table `trames` en v0 et v1, dans l'ordre.
const COLONNES_V1: [&str; 6] = ["id", "flux", "horodatage_us", "can_id", "etendu", "donnees"];
/// Colonnes de la table `trames` en v2, dans l'ordre (ADR-0008 D1).
const COLONNES_V2: [&str; 10] = [
    "id",
    "flux",
    "horodatage_us",
    "can_id",
    "etendu",
    "donnees",
    "drapeaux",
    "dlc_rtr",
    "seq",
    "session",
];
/// Colonnes ajoutées par la migration v1 vers v2, dans l'ordre.
const AJOUTS_V2: [(&str, &str); 4] = [
    ("drapeaux", "INTEGER NOT NULL DEFAULT 0"),
    ("dlc_rtr", "INTEGER"),
    ("seq", "INTEGER"),
    ("session", "INTEGER"),
];
/// Bits de `drapeaux` (ADR-0008 D1).
const DRAPEAU_FD: i64 = 1;
const DRAPEAU_BRS: i64 = 2;
const DRAPEAU_ESI: i64 = 4;
const DRAPEAU_RTR: i64 = 8;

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
    /// Le dossier ou le fichier de données n'a pas pu être créé, ouvert ou lu.
    Dossier(std::io::Error),
    /// Nom de module refusé par `nom_valide` (caractère interdit, nom vide ou date `-AAAA-MM-JJ` finale).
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
    /// Démarrage qui suit une session `echouee`. Avant le format v2, désignait aussi la panne du bus.
    Relance,
    ArretDelai,
    ArretNonPropre,
    Corruption,
    /// Fichiers v1 seulement : plus jamais écrite depuis le format v2 (ADR-0008 D3).
    NonRepresentable,
    /// Panne du bus pendant une capture (format v2, ADR-0008 D4).
    BusEnPanne,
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
            Self::BusEnPanne => "bus_en_panne",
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
            "bus_en_panne" => Ok(Self::BusEnPanne),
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

/// Une trame enregistrée, avec le flux d'origine et l'heure où l'enregistreur l'a sortie du flux (`enregistrer` ; pour `enregistrer_bus`, celle de l'enveloppe du bus) (JRN-27).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Enregistrement {
    pub flux: String,
    /// Microsecondes depuis l'époque Unix.
    pub horodatage_us: i64,
    pub trame: CanFrame,
    /// Séquence de l'enveloppe du bus (FAB-16) ; `None` si inconnue (flux sans enveloppe, ligne écrite avant la v2, `ecrire_lot`).
    pub seq: Option<u64>,
    /// `id` de la session de capture qui a écrit la ligne ; `None` si inconnue (ligne écrite avant la v2, `ecrire_lot`).
    pub session: Option<i64>,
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
    /// Règle de `nom_valide` : lettres, chiffres, `-` et `_` (pas de `/` ni de `..`), sans date `-AAAA-MM-JJ` finale.
    pub fn fichier(&self, module: &str) -> Result<PathBuf, ErreurJournal> {
        if !nom_valide(module) {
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
    /// Ouvre (ou crée) le fichier, et le migre au format v2 si besoin (v0 ou v1 vers v2, en place, sans toucher aux lignes). `":memory:"` donne une base temporaire.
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
        // Le passage en WAL rend « occupé » tout de suite quand une autre ouverture le fait au même instant
        // (le délai d'attente n'est pas appliqué) : on réessaie jusqu'à la fin de l'attente (R5).
        let fin = Instant::now() + attente;
        loop {
            match conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;") {
                Err(ref e)
                    if matches!(
                        e.sqlite_error_code(),
                        Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
                    ) && Instant::now() < fin =>
                {
                    std::thread::sleep(Duration::from_millis(2));
                }
                r => break r.map_err(base)?,
            }
        }
        // Un fichier déjà en v2 n'écrit rien (pas d'attente d'un autre écrivain).
        if version >= VERSION_SCHEMA && table_presente(&conn, "trames")? {
            return Ok(Self { conn });
        }
        // Migration additive (JRN-40) : tout ou rien, rien n'est supprimé.
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(base)?;
        migrer(&tx)?;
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
    /// Toute `CanFrame` s'écrit (classique, FD, distante) ; `seq` et `session` restent NULL.
    pub fn ecrire_lot(&mut self, flux: &str, lot: &[(i64, CanFrame)]) -> Result<(), ErreurJournal> {
        let lignes: Vec<_> = lot.iter().map(|(h, t)| (*h, None, *t)).collect();
        self.ecrire_lignes(flux, None, &lignes)
    }

    /// Seule requête `INSERT` sur `trames` : porte la séquence de l'enveloppe et la session de la capture.
    fn ecrire_lignes(
        &mut self,
        flux: &str,
        session: Option<i64>,
        lot: &[(i64, Option<u64>, CanFrame)],
    ) -> Result<(), ErreurJournal> {
        let tx = self.conn.transaction().map_err(base)?;
        {
            let mut insertion = tx
                .prepare_cached(
                    "INSERT INTO trames (flux, horodatage_us, can_id, etendu, donnees, drapeaux, dlc_rtr, seq, session)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                )
                .map_err(base)?;
            for (horodatage_us, seq, trame) in lot {
                insertion
                    .execute(params![
                        flux,
                        horodatage_us,
                        trame.id(),
                        trame.is_extended(),
                        trame.data(),
                        drapeaux_de(trame),
                        trame.is_remote().then(|| trame.dlc()),
                        seq.map(vers_i64),
                        session
                    ])
                    .map_err(base)?;
            }
        }
        tx.commit().map_err(base)?;
        Ok(())
    }

    /// `id` et horodatage de la dernière trame du flux, s'il y en a une.
    pub fn derniere_trame(&self, flux: &str) -> Result<Option<(i64, i64)>, ErreurJournal> {
        derniere_trame_de(&self.conn, flux)
    }

    /// Passe les trames du flux une à une, dans l'ordre d'écriture, sans tout charger.
    /// `voir` renvoie `false` pour arrêter la lecture.
    /// La lecture tient une transaction sur la connexion : un appel imbriqué à `lire_par` depuis `voir`,
    /// sur le même `Journal`, rend `Err(ErreurJournal::Base(..))`.
    pub fn lire_par(
        &self,
        flux: &str,
        mut voir: impl FnMut(Enregistrement) -> bool,
    ) -> Result<(), ErreurJournal> {
        // Version et lignes dans une même transaction de lecture : une migration concurrente ne change pas le sens des lignes.
        let tx = self.conn.unchecked_transaction().map_err(base)?;
        let colonnes = if version_de(&tx)? >= 2 {
            "drapeaux, dlc_rtr, seq, session"
        } else {
            "0, NULL, NULL, NULL"
        };
        let mut requete = tx
            .prepare_cached(&format!(
                "SELECT horodatage_us, can_id, etendu, donnees, {colonnes} FROM trames
             WHERE flux = ?1 ORDER BY id"
            ))
            .map_err(base)?;
        let lignes = requete
            .query_map(params![flux], |l| {
                Ok((
                    l.get::<_, i64>(0)?,
                    l.get::<_, u32>(1)?,
                    l.get::<_, bool>(2)?,
                    l.get::<_, Vec<u8>>(3)?,
                    l.get::<_, i64>(4)?,
                    l.get::<_, Option<i64>>(5)?,
                    l.get::<_, Option<i64>>(6)?,
                    l.get::<_, Option<i64>>(7)?,
                ))
            })
            .map_err(base)?;
        for ligne in lignes {
            let (horodatage_us, id, etendu, donnees, drapeaux, dlc_rtr, seq, session) =
                ligne.map_err(base)?;
            let enregistrement = Enregistrement {
                flux: flux.to_string(),
                horodatage_us,
                trame: trame_de_ligne(id, etendu, &donnees, drapeaux, dlc_rtr)?,
                // R8 : une séquence négative est une ligne abîmée (`Trame`), pas un défaut de schéma.
                seq: seq
                    .map(|n| {
                        u64::try_from(n)
                            .map_err(|_| ErreurJournal::Trame(DriverError::Invalid("seq négative")))
                    })
                    .transpose()?,
                session,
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
        let derniere = derniere_trame_de(&tx, &flux)?;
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

fn derniere_trame_de(conn: &Connection, flux: &str) -> Result<Option<(i64, i64)>, ErreurJournal> {
    conn.query_row(
        "SELECT id, horodatage_us FROM trames WHERE flux = ?1 ORDER BY id DESC LIMIT 1",
        params![flux],
        |l| Ok((l.get(0)?, l.get(1)?)),
    )
    .optional()
    .map_err(base)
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

/// Bits de `drapeaux` d'une trame (R8, ADR-0008 D1).
fn drapeaux_de(t: &CanFrame) -> i64 {
    [
        (t.is_fd(), DRAPEAU_FD),
        (t.brs(), DRAPEAU_BRS),
        (t.esi(), DRAPEAU_ESI),
        (t.is_remote(), DRAPEAU_RTR),
    ]
    .iter()
    .filter(|(vrai, _)| *vrai)
    .fold(0, |acc, (_, bit)| acc | bit)
}

/// Reconstruit une trame depuis une ligne ; tout champ incohérent est refusé, rien n'est corrigé (R8, R9).
fn trame_de_ligne(
    id: u32,
    etendu: bool,
    donnees: &[u8],
    drapeaux: i64,
    dlc_rtr: Option<i64>,
) -> Result<CanFrame, ErreurJournal> {
    let refus = |m: &'static str| ErreurJournal::Trame(DriverError::Invalid(m));
    if !(0..=15).contains(&drapeaux) {
        return Err(refus("drapeaux hors de 0 à 15"));
    }
    let (fd, brs, esi, rtr) = (
        drapeaux & DRAPEAU_FD != 0,
        drapeaux & DRAPEAU_BRS != 0,
        drapeaux & DRAPEAU_ESI != 0,
        drapeaux & DRAPEAU_RTR != 0,
    );
    if rtr {
        if fd || brs || esi || !donnees.is_empty() {
            return Err(refus("trame distante avec FD, BRS, ESI ou des données"));
        }
        let dlc = dlc_rtr
            .and_then(|d| u8::try_from(d).ok())
            .filter(|d| *d <= 8)
            .ok_or_else(|| refus("dlc_rtr absent ou hors de 0 à 8"))?;
        return CanFrame::new_remote(id, etendu, dlc).map_err(ErreurJournal::Trame);
    }
    if dlc_rtr.is_some() {
        return Err(refus("dlc_rtr sur une trame non distante"));
    }
    if fd {
        return CanFrame::new_fd(id, etendu, donnees, brs, esi).map_err(ErreurJournal::Trame);
    }
    if brs || esi {
        return Err(refus("BRS ou ESI sans FD"));
    }
    CanFrame::new(id, etendu, donnees).map_err(ErreurJournal::Trame)
}

fn colonnes_de(conn: &Connection) -> Result<Vec<String>, ErreurJournal> {
    let mut requete = conn.prepare("PRAGMA table_info(trames)").map_err(base)?;
    let colonnes = requete
        .query_map([], |l| l.get::<_, String>(1))
        .map_err(base)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(base)?;
    Ok(colonnes)
}

/// Migration v0 ou v1 vers v2 (JRN-40, ADR-0008 D2) dans la transaction de l'appelant, qui la valide.
/// Version et colonnes sont relues ici : un autre processus a pu migrer entre-temps. Rien n'est supprimé ni réécrit.
fn migrer(tx: &Connection) -> Result<(), ErreurJournal> {
    let version = controler_dans(tx)?;
    let colonnes = colonnes_de(tx)?;
    if colonnes.is_empty() {
        tx.execute_batch(
            "CREATE TABLE trames (
                 id INTEGER PRIMARY KEY,
                 flux TEXT NOT NULL,
                 horodatage_us INTEGER NOT NULL,
                 can_id INTEGER NOT NULL,
                 etendu INTEGER NOT NULL,
                 donnees BLOB NOT NULL,
                 drapeaux INTEGER NOT NULL DEFAULT 0,
                 dlc_rtr INTEGER,
                 seq INTEGER,
                 session INTEGER
             );",
        )
        .map_err(base)?;
    } else {
        for (nom, definition) in AJOUTS_V2 {
            if !colonnes.iter().any(|c| c == nom) {
                tx.execute_batch(&format!(
                    "ALTER TABLE trames ADD COLUMN {nom} {definition};"
                ))
                .map_err(base)?;
            }
        }
    }
    tx.execute_batch(
        "CREATE INDEX IF NOT EXISTS trames_flux ON trames(flux, id);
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
         );",
    )
    .map_err(base)?;
    // Déjà en v2 dans la transaction (un autre processus a migré) : rien n'est réécrit.
    if version < VERSION_SCHEMA {
        tx.execute_batch(&format!("PRAGMA user_version = {VERSION_SCHEMA};"))
            .map_err(base)?;
    }
    Ok(())
}

fn version_de(conn: &Connection) -> Result<i64, ErreurJournal> {
    conn.query_row("PRAGMA user_version", [], |l| l.get(0))
        .map_err(base)
}

/// Contrôles d'ouverture, sans rien écrire : version connue, colonnes de `trames` (JRN-40). Rend la version.
/// Version et colonnes sont lues dans une même transaction de lecture : une migration concurrente ne les sépare pas.
fn controler(conn: &Connection) -> Result<i64, ErreurJournal> {
    let tx = conn.unchecked_transaction().map_err(base)?;
    controler_dans(&tx)
}

/// `controler` dans la transaction de l'appelant.
fn controler_dans(conn: &Connection) -> Result<i64, ErreurJournal> {
    let version = version_de(conn)?;
    if version > VERSION_SCHEMA {
        return Err(ErreurJournal::Version(version));
    }
    let colonnes = colonnes_de(conn)?;
    let attendues: &[&str] = if version >= 2 {
        &COLONNES_V2
    } else {
        &COLONNES_V1
    };
    if !colonnes.is_empty() && colonnes != attendues {
        return Err(ErreurJournal::Schema(format!(
            "colonnes de trames : {colonnes:?}"
        )));
    }
    Ok(version)
}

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

/// Réglages d'une capture. Aucune valeur par défaut.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReglagesCapture {
    pub niveau: Niveau,
    /// En strict : nombre total d'essais d'écriture d'un lot avant l'échec (au moins 1 ; 1 = aucun nouvel essai).
    /// Ignoré en télémétrie.
    pub tentatives: u32,
    /// Rétention des fichiers du jour de ce flux. `None` : rien n'est jamais supprimé (JRN-30).
    /// `Some(d)` (non nul) : au démarrage et à chaque changement de jour, les fichiers du jour échus sont
    /// supprimés. Un fichier du jour `J` couvre `[J 00:00, J+1 00:00[` UTC ; il est échu quand
    /// `(J + 1) × 86 400 s + d <= instant` (l'égalité supprime), où `instant` est l'heure système, bornée au
    /// début du jour ouvert (heure des trames). Chaque trame est donc gardée au moins `d`, même si l'heure
    /// des trames retarde sur l'heure système pendant la capture.
    /// Jamais supprimés : le fichier ouvert, tout nom qui n'est pas exactement `<nom>-AAAA-MM-JJ.db` d'une
    /// date réelle, tout ce qui n'est pas un fichier ordinaire (lien symbolique, dossier), tout fichier d'un
    /// autre dossier, un fichier qui a encore un `-wal` ou un `-shm`, un jour futur. Un échec de suppression
    /// est tracé et n'arrête pas la capture.
    ///
    /// Limites : avec 24 h, le disque porte jusqu'à environ 48 heures de trames ; la purge n'a lieu qu'au
    /// démarrage et à la rotation (un flux sans trafic garde ses fichiers jusqu'au prochain démarrage) ;
    /// au démarrage, l'heure système fait foi (une heure fausse en avant supprime trop tôt) ; une `Fabric`
    /// dont l'époque n'est pas le jour courant écrit dans des fichiers de jours anciens, jugés pendant la
    /// capture à l'heure des trames, puis à l'heure système au démarrage suivant ; un vieux fichier copié
    /// à la main au nom du flux est supprimé comme les autres ; un rejeu en cours sur un fichier supprimé
    /// continue sur POSIX ; un fichier gardé pour cause d'annexe reste jusqu'à la réussite de la fusion ou
    /// son retrait par le propriétaire ; ni quota ni seuil d'espace libre (JRN-31).
    pub retention: Option<Duration>,
}

/// Ce qu'une capture a fait. Compteurs sur toute la capture, tous fichiers du jour confondus.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BilanCapture {
    /// `id` de la dernière session ouverte (dans le dernier fichier du jour écrit).
    pub session: i64,
    /// État de cette session à la fin.
    pub etat: EtatSession,
    pub compteurs: Compteurs,
    /// Nombre de lignes écrites dans `trous` par cette capture.
    pub trous: u64,
    /// Vrai si la fin n'a pas pu être écrite en entier : trou resté non écrit, session non close,
    /// ou sortie du mode WAL en échec.
    pub fin_incomplete: bool,
    /// Fichiers dont la fusion du `-wal` a échoué au démarrage.
    pub fusions_en_echec: u64,
}

impl BilanCapture {
    /// Aucune perte dans cette capture et fin écrite en entier.
    /// Un trou `relance` écrit au démarrage ne la rend pas incomplète.
    pub fn complet(&self) -> bool {
        self.compteurs.perdues == 0 && !self.fin_incomplete
    }
}

/// Échec d'une capture.
#[derive(Debug)]
pub enum ErreurCapture {
    /// Réglage refusé (`tentatives` nul).
    Reglage(&'static str),
    /// Le fichier du jour n'a pas pu être ouvert, ou la session n'a pas pu être ouverte.
    Ouverture(ErreurJournal),
    /// Perte en niveau strict, ou panique de la tâche d'écriture (les deux niveaux).
    Perte { cause: Cause, bilan: BilanCapture },
}

impl std::fmt::Display for ErreurCapture {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Reglage(m) => write!(f, "réglage de capture refusé : {m}"),
            Self::Ouverture(e) => write!(f, "ouverture de la capture impossible : {e}"),
            Self::Perte { cause, bilan } => write!(
                f,
                "capture arrêtée sur une perte ({}) : {} trames observées, {} perdues",
                cause.texte(),
                bilan.compteurs.observees,
                bilan.compteurs.perdues
            ),
        }
    }
}

impl std::error::Error for ErreurCapture {}

const ZERO: Compteurs = Compteurs {
    observees: 0,
    commitees: 0,
    perdues: 0,
};

fn plus(a: Compteurs, b: Compteurs) -> Compteurs {
    Compteurs {
        observees: a.observees.saturating_add(b.observees),
        commitees: a.commitees.saturating_add(b.commitees),
        perdues: a.perdues.saturating_add(b.perdues),
    }
}

/// Cause du trou écrit après l'échec d'une écriture.
fn cause_de(e: &ErreurJournal) -> Cause {
    match e {
        ErreurJournal::Occupee => Cause::BaseOccupee,
        ErreurJournal::Plein => Cause::DisquePlein,
        _ => Cause::EcritureEchec,
    }
}

/// Une perte à écrire dans `trous`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Marque {
    cause: Cause,
    /// Nombre de trames perdues ; si `inconnu`, le nombre compté au bilan (1 pour un abonnement mort).
    nombre: u64,
    /// Le trou s'écrit avec `nombre` NULL (FAB-11).
    inconnu: bool,
    debut_us: i64,
    fin_us: i64,
}

impl Marque {
    /// Ajoute `autre` (même cause) à cette marque.
    fn absorber(&mut self, autre: &Marque) {
        self.nombre = self.nombre.saturating_add(autre.nombre);
        self.inconnu |= autre.inconnu;
        self.debut_us = self.debut_us.min(autre.debut_us);
        self.fin_us = self.fin_us.max(autre.fin_us);
    }
}

/// Un élément du lot, dans l'ordre d'arrivée.
#[derive(Debug, Clone, Copy)]
enum Element {
    /// Heure, séquence de l'enveloppe (`None` : flux sans enveloppe), trame.
    Trame(i64, Option<u64>, CanFrame),
    Perte(Marque),
}

impl Element {
    fn instant(&self) -> i64 {
        match self {
            Self::Trame(h, ..) => *h,
            Self::Perte(m) => m.debut_us,
        }
    }

    fn nombre(&self) -> u64 {
        match self {
            Self::Trame(..) => 1,
            Self::Perte(m) => m.nombre,
        }
    }
}

/// Ajoute une perte au lot ; deux pertes de même cause qui se suivent fusionnent.
fn noter_perte(lot: &mut Vec<Element>, cause: Cause, nombre: u64, instant: i64) {
    let marque = Marque {
        cause,
        nombre,
        inconnu: false,
        debut_us: instant,
        fin_us: instant,
    };
    match lot.last_mut() {
        Some(Element::Perte(m)) if m.cause == cause => m.absorber(&marque),
        _ => lot.push(Element::Perte(marque)),
    }
}

/// État d'une capture côté écriture. Copiable sans la connexion : si la tâche d'écriture panique,
/// la dernière copie connue sert à finir la capture.
#[derive(Debug, Clone)]
struct Suivi {
    /// Jour UTC du fichier courant ; `None` : aucun fichier ouvert.
    jour: Option<i64>,
    /// Session courante ; 0 : aucune.
    session: i64,
    etat: EtatSession,
    /// Compteurs décidés depuis la dernière session close.
    compteurs: Compteurs,
    /// Compteurs des sessions déjà closes de la capture.
    total: Compteurs,
    trous: u64,
    /// Trous non écrits, au plus un par cause (JRN-11).
    attente: Vec<Marque>,
    fin_incomplete: bool,
    fusions_en_echec: u64,
    /// Une série d'échecs d'écriture est en cours (un seul log à l'entrée, un à la sortie, JRN-12).
    en_panne: bool,
    perdues_serie: u64,
}

impl Suivi {
    fn neuf() -> Self {
        Self {
            jour: None,
            session: 0,
            etat: EtatSession::Ouverte,
            compteurs: ZERO,
            total: ZERO,
            trous: 0,
            attente: Vec::new(),
            fin_incomplete: false,
            fusions_en_echec: 0,
            en_panne: false,
            perdues_serie: 0,
        }
    }

    fn bilan(&self) -> BilanCapture {
        BilanCapture {
            session: self.session,
            etat: self.etat,
            compteurs: plus(self.total, self.compteurs),
            trous: self.trous,
            fin_incomplete: self.fin_incomplete,
            fusions_en_echec: self.fusions_en_echec,
        }
    }

    /// Échec d'écriture de `n` trames. Vrai au premier échec d'une série : c'est lui qu'on logue.
    fn entrer_en_panne(&mut self, n: u64) -> bool {
        self.perdues_serie = self.perdues_serie.saturating_add(n);
        let premier = !self.en_panne;
        self.en_panne = true;
        premier
    }

    /// Écriture réussie. Rend le nombre de trames perdues pendant la série qui se termine, s'il y en avait une.
    fn sortir_de_panne(&mut self) -> Option<u64> {
        if !self.en_panne {
            return None;
        }
        self.en_panne = false;
        Some(std::mem::take(&mut self.perdues_serie))
    }

    /// Garde un trou non écrit, fusionné avec celui de même cause.
    fn mettre_en_attente(&mut self, marque: Marque) {
        match self.attente.iter_mut().find(|m| m.cause == marque.cause) {
            Some(m) => m.absorber(&marque),
            None => self.attente.push(marque),
        }
    }
}

/// La partie bloquante d'une capture : fichier du jour, session, écriture, trous.
struct Ecrivain {
    base: PathBuf,
    flux: &'static str,
    reglages: ReglagesCapture,
    journal: Option<Journal>,
    suivi: Suivi,
    /// Levé par la capture quand le délai d'arrêt est passé : les groupes restants ne sont plus
    /// tentés, ils sont comptés perdus (`arret_delai`). Partagé avec la seule capture qui l'a créé.
    delai_depasse: Arc<AtomicBool>,
    /// Essais d'écriture de groupe faits (tests : prouve l'absence de nouvel essai après le délai).
    #[cfg(test)]
    essais_faits: u32,
}

impl Ecrivain {
    fn nouveau(base: PathBuf, flux: &'static str, reglages: ReglagesCapture) -> Self {
        Self {
            base,
            flux,
            reglages,
            journal: None,
            suivi: Suivi::neuf(),
            delai_depasse: Arc::new(AtomicBool::new(false)),
            #[cfg(test)]
            essais_faits: 0,
        }
    }

    /// Connexion du fichier courant, rouverte si elle a été abandonnée (JRN-20).
    fn connexion(&mut self) -> Result<&mut Journal, ErreurJournal> {
        if self.journal.is_none() {
            let jour = self
                .suivi
                .jour
                .ok_or_else(|| ErreurJournal::Base("aucun fichier du jour ouvert".into()))?;
            self.journal = Some(Journal::ouvrir(fichier_du_jour(&self.base, jour))?);
        }
        self.journal
            .as_mut()
            .ok_or_else(|| ErreurJournal::Base("connexion absente".into()))
    }

    /// Passe au fichier de `jour` : close la session du fichier quitté, ouvre une session dans le nouveau.
    fn changer_de_jour(&mut self, jour: i64) -> Result<(), ErreurJournal> {
        if self.suivi.jour == Some(jour) {
            return Ok(());
        }
        if self.suivi.jour.is_some() {
            self.quitter_le_jour();
        }
        let mut j = Journal::ouvrir(fichier_du_jour(&self.base, jour))?;
        let id = j.ouvrir_session(self.flux, self.reglages.niveau, maintenant_us())?;
        self.journal = Some(j);
        self.suivi.jour = Some(jour);
        self.suivi.session = id;
        self.suivi.etat = EtatSession::Ouverte;
        if let Some(d) = self.reglages.retention {
            // L'instant de purge ne dépasse jamais le début du jour ouvert. Les jours des fichiers viennent
            // de l'heure des trames (pour un bus : `Horloge`, lue une fois puis monotone), qui peut retarder
            // sur l'heure système (mise en veille, heure corrigée) : sans cette borne, le fichier quitté à
            // l'instant serait jugé à l'heure système et supprimé avec des trames de quelques secondes.
            let debut_du_jour = jour.saturating_mul(86_400_000_000);
            let instant = maintenant_us().min(debut_du_jour);
            purger(&self.base, self.flux, Some(jour), d, instant);
        }
        Ok(())
    }

    fn quitter_le_jour(&mut self) {
        if self.suivi.session != 0 {
            if let Err(e) = self.clore(EtatSession::Close) {
                eprintln!("[enregistrement] {} : session non close : {e}", self.flux);
                self.suivi.fin_incomplete = true;
            }
        }
        self.suivi.total = plus(self.suivi.total, self.suivi.compteurs);
        self.suivi.compteurs = ZERO;
        self.sortir_du_wal();
        self.suivi.jour = None;
        self.suivi.session = 0;
    }

    /// Referme le fichier courant hors du mode WAL ; un échec est loggé et marque la fin incomplète.
    fn sortir_du_wal(&mut self) {
        #[cfg(test)]
        let echec_simule = self.flux == "sortie-wal-echec";
        #[cfg(not(test))]
        let echec_simule = false;
        let resultat = match self.connexion() {
            _ if echec_simule => Err(ErreurJournal::Base("échec simulé".into())),
            Ok(_) => match self.journal.take() {
                Some(j) => finir(j),
                None => Ok(()),
            },
            Err(e) => Err(e),
        };
        self.journal = None;
        if let Err(e) = resultat {
            eprintln!("[enregistrement] {} : sortie du mode WAL : {e}", self.flux);
            self.suivi.fin_incomplete = true;
        }
    }

    fn clore(&mut self, etat: EtatSession) -> Result<(), ErreurJournal> {
        let (session, compteurs) = (self.suivi.session, self.suivi.compteurs);
        let resultat = self
            .connexion()
            .and_then(|j| j.clore_session(session, etat, maintenant_us(), compteurs));
        match resultat {
            Ok(()) => {
                self.suivi.etat = etat;
                Ok(())
            }
            Err(e) => {
                self.journal = None;
                Err(e)
            }
        }
    }

    /// Écrit un groupe de trames, avec les essais du niveau strict. La connexion est rouverte à chaque essai.
    fn ecrire_groupe(
        &mut self,
        groupe: &[(i64, Option<u64>, CanFrame)],
    ) -> Result<(), ErreurJournal> {
        let (flux, session) = (self.flux, self.suivi.session);
        let essais = match self.reglages.niveau {
            Niveau::Strict => self.reglages.tentatives.max(1),
            Niveau::Telemetrie => 1,
        };
        let mut resultat = Err(ErreurJournal::Base("aucun essai d'écriture".into()));
        for essai in 0..essais {
            // Délai d'arrêt passé : pas de nouvel essai (le premier a déjà eu lieu).
            if essai > 0 && self.delai_depasse.load(Relaxed) {
                break;
            }
            #[cfg(test)]
            {
                self.essais_faits += 1;
            }
            resultat = self
                .connexion()
                .and_then(|j| j.ecrire_lignes(flux, Some(session), groupe));
            if resultat.is_ok() {
                break;
            }
            self.journal = None;
        }
        resultat
    }

    /// Écrit un trou à sa place : `apres_trame` = dernière trame du flux dans le fichier courant.
    fn ecrire_marque(&mut self, m: &Marque) -> Result<(), ErreurJournal> {
        let (flux, session) = (self.flux, self.suivi.session);
        let resultat = self.connexion().and_then(|j| {
            let apres = j.derniere_trame(flux)?.map(|(id, _)| id);
            j.ecrire_trou(&Trou {
                session,
                flux: flux.to_string(),
                apres_trame: apres,
                debut_us: m.debut_us,
                fin_us: m.fin_us,
                nombre: if m.inconnu { None } else { Some(m.nombre) },
                cause: m.cause,
            })
        });
        match resultat {
            Ok(()) => {
                self.suivi.trous += 1;
                Ok(())
            }
            Err(e) => {
                self.journal = None;
                Err(e)
            }
        }
    }

    /// Écrit un trou, ou le garde en attente s'il ne peut pas l'être.
    fn ecrire_ou_attendre(&mut self, m: Marque) {
        if let Err(e) = self.ecrire_marque(&m) {
            let premier = self.suivi.attente.is_empty();
            if premier {
                eprintln!(
                    "[enregistrement] {} : trou {} non écrit, gardé en attente : {e}",
                    self.flux,
                    m.cause.texte()
                );
            }
            self.suivi.mettre_en_attente(m);
        }
    }

    /// Écrit les trous en attente ; au premier échec, le reste attend encore.
    fn vider_attente(&mut self) {
        let en_attente = std::mem::take(&mut self.suivi.attente);
        let mut reste = en_attente.into_iter();
        while let Some(m) = reste.next() {
            if self.ecrire_marque(&m).is_err() {
                self.suivi.mettre_en_attente(m);
                for autre in reste {
                    self.suivi.mettre_en_attente(autre);
                }
                return;
            }
        }
    }

    /// Écrit les éléments dans l'ordre : trames par groupes, trous à leur place.
    /// Rend la cause de la première trame que l'écriture n'a pas pu enregistrer.
    fn ecrire(&mut self, elements: &[Element]) -> Option<Cause> {
        self.vider_attente();
        let mut premiere = None;
        let mut i = 0;
        while i < elements.len() {
            match elements[i] {
                Element::Trame(h, ..) => {
                    let jour = jour_de(h);
                    let groupe: Vec<(i64, Option<u64>, CanFrame)> = elements[i..]
                        .iter()
                        .map_while(|e| match e {
                            Element::Trame(h, s, t) if jour_de(*h) == jour => Some((*h, *s, *t)),
                            _ => None,
                        })
                        .collect();
                    i += groupe.len();
                    let n = groupe.len() as u64;
                    let debut = groupe.first().map_or(0, |(h, ..)| *h);
                    let fin = groupe.last().map_or(0, |(h, ..)| *h);
                    if self.delai_depasse.load(Relaxed) {
                        // Délai d'arrêt passé : groupe non tenté, compté une fois, sans log par groupe (JRN-12).
                        // Limite : le délai n'interrompt pas un essai SQLite en cours (borné par
                        // `ATTENTE_BASE`) ; il décide si d'autres essais ou groupes sont tentés. Les trous
                        // qui suivent sont encore tentés un par un (non fait : les mettre en attente).
                        // Borne ultime : le `delai_arret` du superviseur, plafonné à 60 s.
                        self.suivi.compteurs.observees += n;
                        self.suivi.compteurs.perdues += n;
                        premiere.get_or_insert(Cause::ArretDelai);
                        self.ecrire_ou_attendre(Marque {
                            cause: Cause::ArretDelai,
                            nombre: n,
                            inconnu: false,
                            debut_us: debut,
                            fin_us: fin,
                        });
                        continue;
                    }
                    let resultat = self
                        .changer_de_jour(jour)
                        .and_then(|()| self.ecrire_groupe(&groupe));
                    self.suivi.compteurs.observees += n;
                    match resultat {
                        Ok(()) => {
                            self.suivi.compteurs.commitees += n;
                            if let Some(p) = self.suivi.sortir_de_panne() {
                                eprintln!(
                                    "[enregistrement] {} : écriture rétablie, {p} trames perdues pendant la panne",
                                    self.flux
                                );
                            }
                        }
                        Err(e) => {
                            let cause = cause_de(&e);
                            self.suivi.compteurs.perdues += n;
                            if self.suivi.entrer_en_panne(n) {
                                eprintln!(
                                    "[enregistrement] {} : écriture en panne : {e}",
                                    self.flux
                                );
                            }
                            premiere.get_or_insert(cause);
                            self.ecrire_ou_attendre(Marque {
                                cause,
                                nombre: n,
                                inconnu: false,
                                debut_us: debut,
                                fin_us: fin,
                            });
                        }
                    }
                }
                Element::Perte(m) => {
                    i += 1;
                    if let Err(e) = self.changer_de_jour(jour_de(m.debut_us)) {
                        eprintln!("[enregistrement] {} : fichier du jour : {e}", self.flux);
                    }
                    self.suivi.compteurs.observees += m.nombre;
                    self.suivi.compteurs.perdues += m.nombre;
                    self.ecrire_ou_attendre(m);
                }
            }
        }
        premiere
    }

    /// Fin de capture : trous restants, session, sortie du mode WAL (§4.5, §4.8).
    /// `echec` : la session finit `echouee` ; sinon `close`, sauf s'il reste un trou non écrit.
    fn terminer(&mut self, echec: bool) {
        self.vider_attente();
        let reste = !self.suivi.attente.is_empty();
        if reste {
            self.suivi.fin_incomplete = true;
        }
        // JRN-11 : avec un trou non écrit, la session reste `ouverte` (le démarrage suivant la marque `interrompue`).
        if !reste && self.suivi.session != 0 {
            let etat = if echec {
                EtatSession::Echouee
            } else {
                EtatSession::Close
            };
            if let Err(e) = self.clore(etat) {
                eprintln!("[enregistrement] {} : session non close : {e}", self.flux);
                self.suivi.fin_incomplete = true;
            }
        }
        self.sortir_du_wal();
    }
}

/// Nom du fichier sans son dossier : une trace ne porte jamais de chemin.
fn nom_seul(fichier: &Path) -> std::borrow::Cow<'_, str> {
    fichier.file_name().unwrap_or_default().to_string_lossy()
}

/// Démarrage (§4.1), dans une tâche bloquante : fusion des `-wal`, reprise des sessions
/// laissées par la capture précédente, ouverture du fichier d'aujourd'hui et de sa session.
fn demarrer(
    base: &Path,
    flux: &'static str,
    reglages: ReglagesCapture,
) -> Result<Ecrivain, ErreurCapture> {
    let mut ecrivain = Ecrivain::nouveau(base.to_path_buf(), flux, reglages);
    for (fichier, e) in fusionner_wal(base) {
        eprintln!(
            "[enregistrement] {flux} : fusion du -wal de {} en échec : {e}",
            nom_seul(&fichier)
        );
        ecrivain.suivi.fusions_en_echec += 1;
    }
    let aujourdhui = jour_de(maintenant_us());
    let fichier_d_aujourdhui = fichier_du_jour(base, aujourdhui);
    let mut relance_depuis = None;
    match fichiers_du_flux(base) {
        Ok(fichiers) => {
            if let Some(dernier) = fichiers.last() {
                match reprendre(dernier, &fichier_d_aujourdhui, flux) {
                    Ok(echouee) => relance_depuis = echouee,
                    Err(e) => eprintln!(
                        "[enregistrement] {flux} : reprise de {} impossible : {e}",
                        nom_seul(dernier)
                    ),
                }
            }
        }
        Err(ErreurJournal::Dossier(e)) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => eprintln!("[enregistrement] {flux} : fichiers existants illisibles : {e}"),
    }
    ecrivain
        .changer_de_jour(aujourdhui)
        .map_err(ErreurCapture::Ouverture)?;
    if let Some(debut_us) = relance_depuis {
        let (session, flux_nom) = (ecrivain.suivi.session, ecrivain.flux);
        let j = ecrivain.connexion().map_err(ErreurCapture::Ouverture)?;
        let apres = j
            .derniere_trame(flux_nom)
            .map_err(ErreurCapture::Ouverture)?
            .map(|(id, _)| id);
        j.ecrire_trou(&Trou {
            session,
            flux: flux_nom.to_string(),
            apres_trame: apres,
            debut_us,
            fin_us: maintenant_us(),
            nombre: None,
            cause: Cause::Relance,
        })
        .map_err(ErreurCapture::Ouverture)?;
        ecrivain.suivi.trous += 1;
    }
    Ok(ecrivain)
}

/// Reprise dans le dernier fichier du jour : une session `ouverte` devient `interrompue` ;
/// pour une session `echouee`, rend sa fin (un trou `relance` sera écrit). Hors d'aujourd'hui,
/// le fichier est refermé hors du mode WAL.
fn reprendre(fichier: &Path, aujourdhui: &Path, flux: &str) -> Result<Option<i64>, ErreurJournal> {
    let mut j = Journal::ouvrir(fichier)?;
    let mut echouee = None;
    match j.derniere_session(flux)? {
        Some(s) if s.etat == EtatSession::Ouverte => {
            j.interrompre_session(s.id, maintenant_us())?
        }
        Some(s) if s.etat == EtatSession::Echouee => echouee = Some(s.fin_us.unwrap_or(s.debut_us)),
        _ => {}
    }
    if fichier.file_name() != aujourdhui.file_name() {
        finir(j)?;
    }
    Ok(echouee)
}

/// Fin d'une capture dont la tâche d'écriture a paniqué (§4.6) : le lot en cours est perdu
/// (`n` éléments, depuis `debut_us`), le trou est écrit, la session finit `echouee`.
fn apres_panique(
    base: PathBuf,
    flux: &'static str,
    reglages: ReglagesCapture,
    mut suivi: Suivi,
    n: u64,
    debut_us: i64,
) -> BilanCapture {
    suivi.compteurs.observees += n;
    suivi.compteurs.perdues += n;
    let mut ecrivain = Ecrivain::nouveau(base, flux, reglages);
    ecrivain.suivi = suivi;
    ecrivain.ecrire_ou_attendre(Marque {
        cause: Cause::PaniqueEcriture,
        nombre: n,
        inconnu: false,
        debut_us,
        fin_us: maintenant_us(),
    });
    ecrivain.terminer(true);
    ecrivain.suivi.bilan()
}

/// Ce que la source a donné à l'instant, avec l'instant à écrire (la source date, `accueillir` ne lit aucune horloge).
enum Recu {
    /// Heure à écrire, séquence de l'enveloppe (`None` : flux `broadcast`), trame.
    Trame(i64, Option<u64>, CanFrame),
    /// Nombre exact de trames sautées, instant où la perte est apprise.
    Retard(u64, i64),
    /// Abonnement strict fermé par débordement : nombre inconnu ; instant où il est appris.
    Deborde(i64),
    /// Tâche du bus terminée sans arrêt demandé : nombre inconnu ; instant où la panne est apprise.
    Panne(i64),
    Ferme,
    /// Rien de disponible (lecture sans attente seulement).
    Vide,
}

/// D'où viennent les trames d'une capture.
///
/// Chaîne du frein (FAB-09) : lot plein pendant une écriture, la capture cesse de lire
/// (`lot.len() < LOT`) ; sur un abonnement strict, la file de l'abonnement se remplit, puis le frein du
/// bus ou `Debordement`. L'enregistreur n'ajoute aucune attente à lui. Bus `Deconnecte` : l'abonnement
/// reste ouvert, rien n'arrive, aucun trou n'est inventé ; l'enregistreur ne lit pas l'état du bus.
enum Source {
    /// Flux `canal` : trame datée à la sortie du flux, par l'heure système.
    Flux(broadcast::Receiver<CanFrame>),
    /// Abonnement du bus logiciel : trame datée par son enveloppe ; pertes datées par l'horloge du bus.
    Bus(AbonnementCan, Horloge),
    /// Abonnement d'un module (`ctx.can_lire`) : mêmes règles que `Bus`.
    Module(AbonnementModule, Horloge),
}

impl Source {
    /// Ce qui est disponible à l'instant ; `Recu::Vide` sinon.
    fn sans_attente(&mut self) -> Recu {
        match self {
            Self::Flux(rx) => match rx.try_recv() {
                Ok(t) => Recu::Trame(maintenant_us(), None, t),
                Err(broadcast::error::TryRecvError::Lagged(n)) => Recu::Retard(n, maintenant_us()),
                Err(broadcast::error::TryRecvError::Closed) => Recu::Ferme,
                Err(broadcast::error::TryRecvError::Empty) => Recu::Vide,
            },
            Self::Bus(abo, horloge) => match abo.suivante_sans_attente() {
                Ok(Some(l)) => recu_du_bus(l, horloge),
                Ok(None) => Recu::Vide,
                Err(f) => fin_du_bus(f, horloge),
            },
            Self::Module(abo, horloge) => match abo.suivante_sans_attente() {
                Ok(Some(l)) => recu_du_bus(l, horloge),
                Ok(None) => Recu::Vide,
                Err(f) => fin_du_bus(f, horloge),
            },
        }
    }

    /// Fin déjà constatée de l'abonnement du bus, sans rien lire (flux : jamais).
    fn fin_constatee(&self) -> Option<Recu> {
        match self {
            Self::Flux(_) => None,
            Self::Bus(abo, horloge) => abo.fin_constatee().map(|f| fin_du_bus(f, horloge)),
            Self::Module(abo, horloge) => abo.fin_constatee().map(|f| fin_du_bus(f, horloge)),
        }
    }

    /// Attend le prochain élément. Sûr à l'annulation : rien n'est consommé si le futur est lâché
    /// (`recv` des flux et `AbonnementCan::suivante` le sont ; l'heure n'est lue qu'après leur retour).
    async fn suivante(&mut self) -> Recu {
        match self {
            Self::Flux(rx) => match rx.recv().await {
                Ok(t) => Recu::Trame(maintenant_us(), None, t),
                Err(broadcast::error::RecvError::Lagged(n)) => Recu::Retard(n, maintenant_us()),
                Err(broadcast::error::RecvError::Closed) => Recu::Ferme,
            },
            Self::Bus(abo, horloge) => match abo.suivante().await {
                Ok(l) => recu_du_bus(l, horloge),
                Err(f) => fin_du_bus(f, horloge),
            },
            Self::Module(abo, horloge) => match abo.suivante().await {
                Ok(l) => recu_du_bus(l, horloge),
                Err(f) => fin_du_bus(f, horloge),
            },
        }
    }
}

/// Livraison du bus : l'heure d'une trame est celle de son enveloppe, sa séquence est recopiée telle quelle ;
/// `bus` et `sens` ne sont pas lus (un saut de séquence n'est pas une perte : filtres, écho).
fn recu_du_bus(l: Livraison, horloge: &Horloge) -> Recu {
    match l {
        Livraison::Trame(tb) => Recu::Trame(tb.horodatage_us, Some(tb.seq), tb.trame),
        Livraison::Perte(n) => Recu::Retard(n, horloge.maintenant_us()),
    }
}

fn fin_du_bus(f: FinAbonnement, horloge: &Horloge) -> Recu {
    match f {
        FinAbonnement::Debordement => Recu::Deborde(horloge.maintenant_us()),
        FinAbonnement::Panne => Recu::Panne(horloge.maintenant_us()),
        FinAbonnement::Ferme => Recu::Ferme,
    }
}

/// Abonnement mort (débordement ou panne du bus) : une perte comptée, nombre inconnu, et fin de la
/// lecture aux deux niveaux. Le bilan reste `observees = commitees + perdues`.
fn fin_inconnue(
    lot: &mut Vec<Element>,
    cause: Cause,
    instant: i64,
    lecture: &mut bool,
    premiere_perte: &mut Option<Cause>,
) {
    lot.push(Element::Perte(Marque {
        cause,
        nombre: 1,
        inconnu: true,
        debut_us: instant,
        fin_us: instant,
    }));
    premiere_perte.get_or_insert(cause);
    *lecture = false;
}

/// Range ce que la source a donné dans le lot : trame (classique, FD ou distante), ou perte (retard,
/// débordement, panne du bus). L'instant vient de la source. En strict, la première perte arrête la lecture ;
/// un débordement ou une panne du bus l'arrête aux deux niveaux (l'abonnement est mort).
fn accueillir(
    recu: Recu,
    lot: &mut Vec<Element>,
    strict: bool,
    lecture: &mut bool,
    premiere_perte: &mut Option<Cause>,
) {
    let perte = match recu {
        Recu::Trame(h, s, t) => {
            lot.push(Element::Trame(h, s, t));
            None
        }
        Recu::Retard(n, i) => Some((Cause::AbonneLent, n, i)),
        Recu::Deborde(i) => {
            fin_inconnue(lot, Cause::AbonneLent, i, lecture, premiere_perte);
            None
        }
        // Le « 1 » n'est pas un minimum connu : le bus a pu ne rien perdre. Il garde
        // `observees = commitees + perdues` et rend `complet()` faux (ADR-0007, N6).
        Recu::Panne(i) => {
            fin_inconnue(lot, Cause::BusEnPanne, i, lecture, premiere_perte);
            None
        }
        Recu::Ferme => {
            *lecture = false;
            None
        }
        Recu::Vide => None,
    };
    if let Some((cause, n, instant)) = perte {
        noter_perte(lot, cause, n, instant);
        if strict {
            premiere_perte.get_or_insert(cause);
            *lecture = false;
        }
    }
}

/// Module supervisé : écrit chaque trame du flux dans la base, par lots, et chaque perte connue dans `trous`.
/// Un fichier par jour UTC : `<nom>-AAAA-MM-JJ.db`, à côté de `chemin` ; chaque fichier a sa session.
/// Télémétrie : la capture continue après une perte. Strict : elle s'arrête à la première perte
/// (`Err(ErreurCapture::Perte)`, session `echouee`). Un flux fermé se termine par `Ok(bilan)`.
/// La lecture continue pendant qu'un lot s'écrit : l'heure d'une trame est celle où l'enregistreur la sort du flux (pas la réception sur le bus), comprimée sous charge.
/// Flux `canal` ; pour le bus logiciel, voir `enregistrer_bus`. Cette entrée ne s'arrête pas sur signal.
/// `observees = commitees + perdues` à la fin, et chaque perte est une ligne de `trous`
/// (ou, si elle n'a pas pu être écrite, `fin_incomplete`).
pub async fn enregistrer(
    chemin: PathBuf,
    flux: &'static str,
    reglages: ReglagesCapture,
    rx: broadcast::Receiver<CanFrame>,
) -> Result<BilanCapture, ErreurCapture> {
    capturer(
        chemin,
        flux,
        reglages,
        Source::Flux(rx),
        std::future::pending(),
        Duration::ZERO,
        || {},
    )
    .await
}

/// Comme `enregistrer`, sur un abonnement du bus logiciel (FAB-25).
/// L'heure écrite pour une trame est `TrameBus.horodatage_us` (prise à la source par le bus, JRN-27),
/// jamais l'heure de lecture. Les trames reçues et émises (`Sens`) sont enregistrées de la même façon ;
/// les trames FD et distantes sont écrites (format v2), avec la séquence de l'enveloppe (FAB-16) et la
/// session de la capture ; le sens n'est pas écrit.
/// `Livraison::Perte(n)` : trou `abonne_lent` de nombre exact `n`. `FinAbonnement::Debordement` : trou
/// `abonne_lent` de nombre inconnu, session `echouee`, `Err(ErreurCapture::Perte)`, quel que soit le niveau.
/// `FinAbonnement::Panne` (la tâche du bus est tombée, ADR-0007) : même chemin, avec la cause `bus_en_panne` ;
/// la perte compte 1 au bilan, ce qui n'est pas un minimum connu (le bus a pu ne rien perdre). L'`Err`
/// fait relancer l'enregistreur par le superviseur ; la capture relancée écrit le trou `relance` du démarrage.
/// `FinAbonnement::Ferme` (arrêt demandé du bus) : fin normale, `Ok(bilan)`.
/// `horloge` : celle de la `Fabric` qui a donné `abonnement` ; elle date les pertes.
/// L'appelant choisit la politique de l'abonnement selon `reglages.niveau` (strict avec strict).
///
/// Arrêt sur signal (JRN-23 à JRN-25) : la capture s'arrête quand `arret` se termine
/// (`std::future::pending()` = jamais). Tout ce qui a été lu avant que la capture voie le signal est
/// écrit ou compté ; rien n'est lu après. Les trames encore dans la file de l'abonnement à ce moment
/// ne sont ni lues ni comptées (elles ne sont pas « observées »). Le signal n'est regardé qu'une fois
/// la capture ouverte. Puis : écriture du lot, trous en attente, clôture de la session, sortie du mode
/// WAL ; le bus n'est pas fermé. `delai_arret` : temps laissé pour écrire ce qui a été lu ; passé ce
/// délai, les groupes restants ne sont plus tentés mais comptés perdus (trou `arret_delai` ; strict :
/// `Err(Perte)`, télémétrie : `Ok` non complet). Le délai n'interrompt pas un essai SQLite en cours
/// (borné par `ATTENTE_BASE`) et plus aucun nouvel essai n'est fait après lui ; il reste l'essai en cours,
/// plus l'écriture des trous qui suivent (un par un). La borne ultime est le `delai_arret` du module
/// (superviseur), plafonné à 60 s : s'il coupe la capture, la session reste
/// `ouverte` et le démarrage suivant la marque `interrompue` (JRN-16). Échec de la sortie du WAL :
/// loggé, `fin_incomplete`, résultat `Ok` (JRN-25).
///
/// Bornes : aucune file nouvelle ; lot plein pendant une écriture, la capture cesse de lire, la file de
/// l'abonnement se remplit, puis le frein du bus ou `Debordement` (FAB-09). Bus `Deconnecte` : rien
/// n'arrive, aucun trou inventé.
///
/// Limites connues :
/// - début et fin de session (`ouvrir_session`, `clore_session`), choix du fichier du jour au démarrage
///   et borne de fin d'un trou `panique_ecriture` restent à l'heure système (`maintenant_us()`) ; seuls
///   les trames et les trous de lecture suivent l'horloge du bus. Les deux horloges partent de la même
///   heure murale et peuvent s'écarter si l'heure système est corrigée ;
/// - une `Fabric` dont l'époque n'est pas le jour courant fait écrire dans le fichier du jour de
///   l'enveloppe (rotation existante, par `jour_de(h)`), en plus du fichier ouvert au démarrage ;
///   avec `retention`, ces fichiers anciens sont jugés à l'heure des trames pendant la capture, puis à
///   l'heure système au démarrage suivant ;
/// - `arret` n'a pas de borne `Send` : le futur rendu est `Send` si celui de l'appelant l'est.
pub async fn enregistrer_bus(
    chemin: PathBuf,
    flux: &'static str,
    reglages: ReglagesCapture,
    horloge: Horloge,
    abonnement: AbonnementCan,
    arret: impl std::future::Future<Output = ()>,
    delai_arret: Duration,
) -> Result<BilanCapture, ErreurCapture> {
    capturer(
        chemin,
        flux,
        reglages,
        Source::Bus(abonnement, horloge),
        arret,
        delai_arret,
        || {},
    )
    .await
}

/// Boucle de capture commune à `enregistrer`, `enregistrer_bus` et `module_enregistreur`.
/// `ouverte` : appelée une fois, juste après l'ouverture réussie du fichier et de la session, avant la boucle.
async fn capturer(
    chemin: PathBuf,
    flux: &'static str,
    reglages: ReglagesCapture,
    mut source: Source,
    arret: impl std::future::Future<Output = ()>,
    delai_arret: Duration,
    ouverte: impl FnOnce(),
) -> Result<BilanCapture, ErreurCapture> {
    if reglages.tentatives == 0 {
        return Err(ErreurCapture::Reglage("tentatives : au moins 1"));
    }
    if matches!(reglages.retention, Some(d) if d.is_zero()) {
        return Err(ErreurCapture::Reglage("retention : non nulle"));
    }
    let strict = reglages.niveau == Niveau::Strict;
    // Ouverture hors du thread async : SQLite peut attendre 5 s un autre processus.
    let base = chemin.clone();
    let demarre = tokio::task::spawn_blocking(move || demarrer(&base, flux, reglages))
        .await
        .map_err(|e| ErreurCapture::Ouverture(ErreurJournal::Base(e.to_string())))??;
    ouverte();
    let mut connu = demarre.suivi.clone();
    let delai_depasse = demarre.delai_depasse.clone();
    let mut ecrivain = Some(demarre);
    tokio::pin!(arret);
    let mut arret_recu = false;
    let mut delai_leve = false;
    // Le délai d'arrêt démarre au signal (jamais d'`Instant::now() + delai` : débordement possible).
    let mut limite: Option<std::pin::Pin<Box<tokio::time::Sleep>>> = None;
    let mut lot: Vec<Element> = Vec::new();
    // Une écriture en cours, et ce qu'elle porte (nombre d'éléments, premier instant) si elle panique.
    type Ecriture = JoinHandle<(Ecrivain, Option<Cause>)>;
    let mut ecriture: Option<Ecriture> = None;
    let mut en_cours = (0u64, 0i64);
    let mut lecture = true;
    let mut premiere_perte: Option<Cause> = None;
    loop {
        // Ce qui est déjà disponible entre dans le lot sans attendre : les pertes qui se suivent fusionnent.
        while lecture && lot.len() < LOT {
            let recu = source.sans_attente();
            if matches!(recu, Recu::Vide) {
                break;
            }
            accueillir(recu, &mut lot, strict, &mut lecture, &mut premiere_perte);
        }
        // Une seule écriture à la fois (SQLite est bloquant, elle tourne hors de l'async).
        if ecriture.is_none() {
            if let Some(mut ec) = ecrivain.take() {
                if !lot.is_empty() {
                    let a_ecrire = std::mem::take(&mut lot);
                    connu = ec.suivi.clone();
                    en_cours = (
                        a_ecrire.iter().map(Element::nombre).sum(),
                        a_ecrire.first().map_or(0, Element::instant),
                    );
                    ecriture = Some(tokio::task::spawn_blocking(move || {
                        #[cfg(test)]
                        if ec.flux == "panique-ecriture" {
                            panic!("panique simulée");
                        }
                        #[cfg(test)]
                        if ec.flux == "ecriture-retenue" {
                            // Sort aussi quand la capture a disparu (test en échec) : pas de fil bloqué.
                            while !ec.delai_depasse.load(Relaxed)
                                && Arc::strong_count(&ec.delai_depasse) > 1
                            {
                                std::thread::yield_now();
                            }
                        }
                        let cause = ec.ecrire(&a_ecrire);
                        (ec, cause)
                    }));
                } else if !lecture {
                    // Fin : plus rien à lire ni à écrire.
                    let echec = premiere_perte.is_some();
                    connu = ec.suivi.clone();
                    en_cours = (0, maintenant_us());
                    let fini = tokio::task::spawn_blocking(move || {
                        ec.terminer(echec);
                        ec.suivi.bilan()
                    })
                    .await;
                    let bilan = match fini {
                        Ok(b) => b,
                        Err(_) => {
                            apres_panique_async(&chemin, flux, reglages, &connu, en_cours).await
                        }
                    };
                    return match premiere_perte {
                        Some(cause) => Err(ErreurCapture::Perte { cause, bilan }),
                        None => Ok(bilan),
                    };
                } else {
                    ecrivain = Some(ec);
                }
            }
        }
        tokio::select! {
            biased;
            () = &mut arret, if !arret_recu => {
                arret_recu = true;
                // Un lot plein cache la fin de l'abonnement : on la lit sans consommer (ADR-0007).
                // Les trames encore en file ne sont ni lues ni comptées. Lecture déjà finie : fin déjà vue.
                if lecture {
                    if let Some(fin) = source.fin_constatee() {
                        accueillir(fin, &mut lot, strict, &mut lecture, &mut premiere_perte);
                    }
                }
                lecture = false;
                limite = Some(Box::pin(tokio::time::sleep(delai_arret)));
            }
            () = async {
                match limite.as_mut() {
                    Some(l) => l.await,
                    None => std::future::pending().await,
                }
            }, if limite.is_some() && !delai_leve => {
                delai_leve = true;
                delai_depasse.store(true, Relaxed);
                eprintln!(
                    "[enregistrement] {flux} : délai d'arrêt dépassé, le reste est compté perdu"
                );
            }
            // La branche est désactivée sans écriture : `pending` ne sert jamais.
            fini = async {
                match ecriture.as_mut() {
                    Some(h) => h.await,
                    None => std::future::pending().await,
                }
            },
                if ecriture.is_some() => {
                ecriture = None;
                match fini {
                    Ok((ec, cause)) => {
                        connu = ec.suivi.clone();
                        ecrivain = Some(ec);
                        if let (true, Some(c)) = (strict, cause) {
                            premiere_perte.get_or_insert(c);
                            lecture = false;
                        }
                    }
                    Err(_) => {
                        let bilan =
                            apres_panique_async(&chemin, flux, reglages, &connu, en_cours).await;
                        return Err(ErreurCapture::Perte { cause: Cause::PaniqueEcriture, bilan });
                    }
                }
            }
            recu = source.suivante(), if lecture && lot.len() < LOT => {
                accueillir(recu, &mut lot, strict, &mut lecture, &mut premiere_perte);
            }
        }
    }
}

async fn apres_panique_async(
    chemin: &Path,
    flux: &'static str,
    reglages: ReglagesCapture,
    connu: &Suivi,
    (n, debut_us): (u64, i64),
) -> BilanCapture {
    let (base, suivi) = (chemin.to_path_buf(), connu.clone());
    match tokio::task::spawn_blocking(move || {
        apres_panique(base, flux, reglages, suivi, n, debut_us)
    })
    .await
    {
        Ok(bilan) => bilan,
        Err(_) => {
            // Même la reprise a paniqué : bilan de ce qui était connu, fin non écrite.
            let mut suivi = connu.clone();
            suivi.compteurs.observees += n;
            suivi.compteurs.perdues += n;
            suivi.fin_incomplete = true;
            suivi.bilan()
        }
    }
}

/// Jour UTC que porte le nom de `fichier`, s'il est exactement un fichier du jour de `base`.
/// Le nom relu est comparé octet pour octet à celui de `fichier_du_jour` : c'est cette comparaison qui décide.
fn jour_exact_du_fichier(base: &Path, fichier: &Path) -> Option<i64> {
    let nom = fichier.file_name()?;
    let prefixe = format!("{}-", base.file_stem()?.to_str()?);
    let date = nom
        .to_str()?
        .strip_prefix(prefixe.as_str())?
        .strip_suffix(".db")?;
    let o = date.as_bytes();
    if o.len() != 10 || o[4] != b'-' || o[7] != b'-' {
        return None;
    }
    let chiffres = |a: usize, b: usize| -> Option<i64> {
        let t = &o[a..b];
        t.iter().all(u8::is_ascii_digit).then(|| {
            t.iter()
                .fold(0_i64, |acc, c| acc * 10 + i64::from(c - b'0'))
        })
    };
    let (annee, mois, jour_du_mois) = (chiffres(0, 4)?, chiffres(5, 7)?, chiffres(8, 10)?);
    if !(1..=12).contains(&mois) {
        return None;
    }
    // Les dates impossibles (30 février) sont écartées par l'aller-retour ci-dessous.
    let jour = numero_du_jour(annee, mois as u32, jour_du_mois as u32);
    (fichier_du_jour(base, jour).file_name()? == nom).then_some(jour)
}

/// Vrai si le fichier du jour `jour` est échu à `maintenant_us` : `(jour + 1) × 86 400 s + retention <= maintenant`.
/// Calcul saturant : au moindre dépassement, rien n'est échu.
fn echu(jour: i64, maintenant_us: i64, retention: Duration) -> bool {
    let fin_du_jour = jour
        .checked_add(1)
        .and_then(|j| j.checked_mul(86_400_000_000));
    let retention_us = i64::try_from(retention.as_micros()).ok();
    match (fin_du_jour, retention_us) {
        (Some(f), Some(r)) => f
            .checked_add(r)
            .is_some_and(|limite| limite <= maintenant_us),
        _ => false,
    }
}

/// Ce qu'une passe de purge a fait. Sert à la trace et aux essais.
struct Purge {
    supprimes: u64,
    echecs: u64,
}

/// Supprime les fichiers du jour échus de `base`, sauf `jour_ouvert`. Ne rend jamais d'erreur : un échec est
/// tracé (nom seul) et compté. Seul code du dépôt qui supprime un fichier.
fn purger(
    base: &Path,
    flux: &str,
    jour_ouvert: Option<i64>,
    retention: Duration,
    maintenant_us: i64,
) -> Purge {
    let mut purge = Purge {
        supprimes: 0,
        echecs: 0,
    };
    let fichiers = match fichiers_du_flux(base) {
        Ok(f) => f,
        Err(ErreurJournal::Dossier(e)) if e.kind() == std::io::ErrorKind::NotFound => return purge,
        Err(e) => {
            eprintln!("[enregistrement] {flux} : rétention : dossier illisible : {e}");
            purge.echecs += 1;
            return purge;
        }
    };
    for fichier in fichiers {
        let Some(jour) = jour_exact_du_fichier(base, &fichier) else {
            continue;
        };
        if Some(jour) == jour_ouvert || !echu(jour, maintenant_us, retention) {
            continue;
        }
        let nom = nom_seul(&fichier);
        match std::fs::symlink_metadata(&fichier) {
            Err(e) => {
                eprintln!("[enregistrement] {flux} : rétention : {nom} illisible : {e}");
                purge.echecs += 1;
                continue;
            }
            Ok(m) if !m.file_type().is_file() => {
                eprintln!(
                    "[enregistrement] {flux} : rétention : {nom} ignoré : pas un fichier ordinaire"
                );
                continue;
            }
            Ok(_) => {}
        }
        let annexe_presente = ["-wal", "-shm"].iter().any(|suffixe| {
            let mut a = fichier.as_os_str().to_os_string();
            a.push(suffixe);
            // Une annexe illisible compte comme présente : dans le doute, on garde.
            !matches!(std::fs::symlink_metadata(&a), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
        });
        if annexe_presente {
            eprintln!("[enregistrement] {flux} : rétention : {nom} gardé : encore ouvert ou fusion en échec");
            purge.echecs += 1;
            continue;
        }
        // Une seule ligne de suppression, la même en essai et en production (D12B-03).
        let resultat = if cfg!(test) && flux == "purge-echec" {
            Err(std::io::Error::other("échec simulé"))
        } else {
            std::fs::remove_file(&fichier)
        };
        match resultat {
            Ok(()) => {
                eprintln!("[enregistrement] {flux} : rétention : {nom} supprimé (rétention)");
                purge.supprimes += 1;
            }
            Err(e) => {
                eprintln!("[enregistrement] {flux} : rétention : {nom} non supprimé : {e}");
                purge.echecs += 1;
            }
        }
    }
    purge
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

/// Réglages d'un rejeu. Aucune valeur par défaut.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ReglagesRejeu {
    /// 1.0 = temps réel, 2.0 = deux fois plus vite. Doit être > 0.
    pub facteur: f64,
    /// Pause maximale entre deux trames, appliquée après division par `facteur`.
    pub ecart_max: Duration,
}

/// Ce qu'un rejeu a fait et ce qui manquait dans les fichiers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BilanRejeu {
    pub rejouees: u64,
    pub fichiers_lus: u64,
    /// Lignes de `trous` du flux dans les fichiers lus.
    pub trous: u64,
    /// Somme de leurs `nombre` quand il est connu.
    pub perdues_connues: u64,
    /// Trous dont le nombre est inconnu.
    pub trous_de_nombre_inconnu: u64,
    /// Fichiers d'avant le format v1 : leurs pertes ne sont pas connues.
    pub fichiers_v0: u64,
    /// Fichiers dont la lecture est incomplète (ouverture, lecture des trous ou ligne abîmée en échec).
    /// Un fichier dont seule la lecture des trous a échoué y figure, alors que ses trames ont été rejouées.
    pub fichiers_abimes: Vec<PathBuf>,
    /// Fichiers qui avaient encore un `-wal` à côté d'eux au moment de la lecture.
    pub fichiers_en_wal: Vec<PathBuf>,
    /// Jours sans fichier entre le premier et le dernier fichier.
    pub jours_manquants: u64,
    /// Vrai si le rejeu s'est arrêté parce que plus personne n'écoutait `tx`, ou parce que le bus est arrêté.
    pub interrompu: bool,
    /// Trames lues dont `emettre` a rendu une erreur (`rejouer_bus` ; toujours 0 pour `rejouer`).
    /// Pour une `Echeance` survenue après la remise au pilote, la trame a pu partir (FAB-13).
    pub non_emises: u64,
}

impl BilanRejeu {
    /// Rien ne manque : aucun trou, aucun fichier v0, abîmé ou en WAL, aucun jour manquant, non interrompu.
    pub fn complet(&self) -> bool {
        self.trous == 0
            && self.fichiers_v0 == 0
            && self.fichiers_abimes.is_empty()
            && self.fichiers_en_wal.is_empty()
            && self.jours_manquants == 0
            && !self.interrompu
            && self.non_emises == 0
    }
}

/// Échec d'un rejeu : seuls les défauts qui empêchent de rejouer. Une corruption n'en est pas un.
#[derive(Debug)]
pub enum ErreurRejeu {
    /// `facteur` nul, négatif ou non numérique.
    Facteur,
    /// Aucun fichier du jour, ou dossier illisible.
    Fichiers(ErreurJournal),
    /// Défaut interne (tâche de lecture).
    Interne(String),
}

impl std::fmt::Display for ErreurRejeu {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Facteur => write!(f, "facteur de rejeu : doit être > 0"),
            Self::Fichiers(e) => write!(f, "fichiers du rejeu : {e}"),
            Self::Interne(m) => write!(f, "défaut interne du rejeu : {m}"),
        }
    }
}

impl std::error::Error for ErreurRejeu {}

/// Numéro de jour UTC d'une date civile : inverse de `date_du_jour` (H. Hinnant).
fn numero_du_jour(annee: i64, mois: u32, jour: u32) -> i64 {
    let a = annee - i64::from(mois <= 2);
    let ere = a.div_euclid(400);
    let annee_ere = a.rem_euclid(400);
    let mois_decale = i64::from(if mois > 2 { mois - 3 } else { mois + 9 }); // 0 = mars
    let jour_annee = (153 * mois_decale + 2) / 5 + i64::from(jour) - 1;
    let doe = annee_ere * 365 + annee_ere / 4 - annee_ere / 100 + jour_annee;
    ere * 146_097 + doe - 719_468
}

/// Jour UTC lu dans le nom `<nom>-AAAA-MM-JJ.db`.
fn jour_du_fichier(fichier: &Path) -> Option<i64> {
    let nom = fichier.file_name()?.to_str()?.strip_suffix(".db")?;
    let date = nom.get(nom.len().checked_sub(10)?..)?;
    let mut champs = date.split('-');
    let a = champs.next()?.parse::<i64>().ok()?;
    let m = champs.next()?.parse::<u32>().ok()?;
    let j = champs.next()?.parse::<u32>().ok()?;
    ((1..=12).contains(&m) && (1..=31).contains(&j)).then(|| numero_du_jour(a, m, j))
}

/// Jours sans fichier entre deux fichiers consécutifs (liste triée).
fn jours_manquants(fichiers: &[PathBuf]) -> u64 {
    let jours: Vec<i64> = fichiers.iter().filter_map(|f| jour_du_fichier(f)).collect();
    jours
        .windows(2)
        .map(|p| (p[1] - p[0] - 1).max(0) as u64)
        .fold(0, u64::saturating_add)
}

/// Lit les fichiers un par un et envoie leurs trames. Compte tout ce qui manque.
/// Ne s'arrête que si `envoi` est fermé. `rejouees`, `jours_manquants` et `interrompu` sont laissés à 0.
fn lire_les_fichiers(
    fichiers: &[PathBuf],
    flux: &str,
    envoi: &mpsc::Sender<Enregistrement>,
) -> BilanRejeu {
    let mut bilan = BilanRejeu {
        rejouees: 0,
        fichiers_lus: 0,
        trous: 0,
        perdues_connues: 0,
        trous_de_nombre_inconnu: 0,
        fichiers_v0: 0,
        fichiers_abimes: Vec::new(),
        fichiers_en_wal: Vec::new(),
        jours_manquants: 0,
        interrompu: false,
        non_emises: 0,
    };
    for fichier in fichiers {
        let mut annexe = fichier.clone().into_os_string();
        annexe.push("-wal");
        if Path::new(&annexe).exists() {
            bilan.fichiers_en_wal.push(fichier.clone());
        }
        let Ok(journal) = Journal::ouvrir_lecture(fichier) else {
            bilan.fichiers_abimes.push(fichier.clone());
            continue;
        };
        bilan.fichiers_lus += 1;
        let mut abime = false;
        match journal.version() {
            Ok(0) => bilan.fichiers_v0 += 1,
            Ok(_) => {
                let lu = journal.trous_par(flux, |t| {
                    bilan.trous += 1;
                    match t.nombre {
                        Some(n) => {
                            bilan.perdues_connues = bilan.perdues_connues.saturating_add(n);
                        }
                        None => bilan.trous_de_nombre_inconnu += 1,
                    }
                    true
                });
                abime |= lu.is_err();
            }
            Err(_) => abime = true,
        }
        let mut ferme = false;
        abime |= journal
            .lire_par(flux, |e| {
                ferme = envoi.blocking_send(e).is_err();
                !ferme
            })
            .is_err();
        if abime {
            bilan.fichiers_abimes.push(fichier.clone());
        }
        if ferme {
            break;
        }
    }
    bilan
}

/// Module supervisé : rejoue le flux enregistré sur `tx`, avec les mêmes écarts de temps.
/// `chemin` est la base sans date (`donnees/enregistreur.db`) : tous ses fichiers du jour sont lus
/// dans l'ordre (par date, puis par `id`), un jour sans fichier entre deux jours compris.
/// Les pauses suivent des échéances absolues depuis la première trame : un retard est rattrapé.
/// Aucun fichier : `Err(Fichiers)`, rien n'est créé. Le rejeu ne modifie aucun fichier.
/// Une corruption (fichier ou ligne abîmés) n'arrête pas le rejeu : elle est dite dans le bilan,
/// rendu en `Ok` (une erreur ferait recommencer le rejeu depuis le début).
/// Termine après la dernière trame, ou tout de suite si plus personne n'écoute `tx`.
pub async fn rejouer(
    chemin: PathBuf,
    flux: &'static str,
    reglages: ReglagesRejeu,
    tx: broadcast::Sender<CanFrame>,
) -> Result<BilanRejeu, ErreurRejeu> {
    rejouer_vers(chemin, flux, reglages, Cible::Flux(tx)).await
}

/// Comme `rejouer`, mais émet sur le bus logiciel par un `EmetteurCan`. `echeance` : celle de chaque
/// `emettre`. Une émission refusée est comptée dans `BilanRejeu::non_emises` et le rejeu continue, sans
/// nouvel essai (une `Echeance` après la remise au pilote a pu partir : un second envoi la doublerait) ;
/// `BusArrete` arrête le rejeu (`interrompu`). `Ok` d'`emettre` ne prouve pas la remise à un pair
/// (FAB-14) ; ne pas rejouer sur le bus qu'on enregistre (FAB-25). Les compteurs par type d'erreur se
/// lisent sur `Fabric::instantane` (`rejetees`, `echeances`, `emissions_coupees`, `invalides`).
/// Lâcher le futur arrête proprement le rejeu (lecture seule) ; le bilan est alors perdu.
pub async fn rejouer_bus(
    chemin: PathBuf,
    flux: &'static str,
    reglages: ReglagesRejeu,
    emetteur: EmetteurCan,
    echeance: Duration,
) -> Result<BilanRejeu, ErreurRejeu> {
    rejouer_vers(chemin, flux, reglages, Cible::Bus(emetteur, echeance)).await
}

/// Où va un rejeu.
enum Cible {
    Flux(broadcast::Sender<CanFrame>),
    /// Émetteur du bus logiciel et échéance de chaque émission.
    Bus(EmetteurCan, Duration),
    /// Émetteur d'un module (`ctx.can_emettre`) et échéance de chaque émission.
    Module(EmetteurModule, Duration),
}

/// Range le résultat d'une émission ; rend faux si le rejeu doit s'arrêter (`BusArrete`, et `DroitRefuse`
/// (rendu par la poignée d'un module) : sa poignée ne servira plus).
fn compter_emission(
    r: Result<(), ErreurEmission>,
    rejouees: &mut u64,
    non_emises: &mut u64,
) -> bool {
    match r {
        Ok(()) => *rejouees += 1,
        Err(ErreurEmission::BusArrete | ErreurEmission::DroitRefuse) => {
            *non_emises += 1;
            return false;
        }
        Err(_) => *non_emises += 1,
    }
    true
}

/// Boucle commune à `rejouer`, `rejouer_bus` et `module_rejeu`.
async fn rejouer_vers(
    chemin: PathBuf,
    flux: &'static str,
    reglages: ReglagesRejeu,
    cible: Cible,
) -> Result<BilanRejeu, ErreurRejeu> {
    let ReglagesRejeu { facteur, ecart_max } = reglages;
    if facteur.is_nan() || facteur <= 0.0 {
        return Err(ErreurRejeu::Facteur);
    }
    // La lecture se fait trame par trame dans une tâche bloquante : rien n'est chargé en entier.
    let (envoi, mut recues) = mpsc::channel::<Enregistrement>(LOT);
    let lecture = tokio::task::spawn_blocking(move || {
        // La lecture du dossier est bloquante : elle se fait ici, pas dans la tâche async.
        let fichiers = fichiers_du_flux(&chemin)?;
        let manquants = jours_manquants(&fichiers);
        Ok::<_, ErreurJournal>((lire_les_fichiers(&fichiers, flux, &envoi), manquants))
    });
    let mut rejouees = 0u64;
    let mut non_emises = 0u64;
    let mut interrompu = false;
    // Échéance absolue : `depart` pris à la première trame, `cumul` = somme des écarts.
    let mut depart: Option<tokio::time::Instant> = None;
    let mut cumul = Duration::ZERO;
    // Heure de la trame précédente, même refusée : l'écart ne dépend pas de `rejouees`.
    let mut precedent: Option<i64> = None;
    while let Some(e) = recues.recv().await {
        let origine = *depart.get_or_insert_with(tokio::time::Instant::now);
        if let Some(p) = precedent {
            let ecart = Duration::from_micros(
                (e.horodatage_us.saturating_sub(p).max(0) as f64 / facteur) as u64,
            )
            .min(ecart_max);
            cumul = cumul.saturating_add(ecart);
            if let Some(echeance) = origine.checked_add(cumul) {
                tokio::time::sleep_until(echeance).await;
            }
        }
        precedent = Some(e.horodatage_us);
        match &cible {
            Cible::Flux(tx) => {
                if tx.send(e.trame).is_err() {
                    interrompu = true;
                    break;
                }
                rejouees += 1;
            }
            Cible::Bus(emetteur, echeance) => {
                let r = emetteur.emettre(e.trame, *echeance).await;
                if !compter_emission(r, &mut rejouees, &mut non_emises) {
                    interrompu = true;
                    break;
                }
            }
            Cible::Module(emetteur, echeance) => {
                let r = emetteur.emettre(e.trame, *echeance).await;
                if !compter_emission(r, &mut rejouees, &mut non_emises) {
                    interrompu = true;
                    break;
                }
            }
        }
    }
    // Fermer la file avant d'attendre la lecture : sinon elle reste bloquée sur `blocking_send`.
    drop(recues);
    let (mut bilan, manquants) = lecture
        .await
        .map_err(|e| ErreurRejeu::Interne(e.to_string()))?
        .map_err(ErreurRejeu::Fichiers)?;
    bilan.rejouees = rejouees;
    bilan.non_emises = non_emises;
    bilan.jours_manquants = manquants;
    bilan.interrompu = interrompu;
    Ok(bilan)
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

/// Rôle du bus dans les deux manifestes du journal.
pub const ROLE_BUS: &str = "bus";
/// Rôle de l'espace de stockage dans les deux manifestes du journal.
pub const ROLE_ESPACE: &str = "espace";

const BESOINS_ENREGISTREUR: &[Besoin] = &[
    Besoin {
        capacite: "can.lire",
        role: ROLE_BUS,
    },
    Besoin {
        capacite: "stockage.ecrire",
        role: ROLE_ESPACE,
    },
];

const BESOINS_REJEU: &[Besoin] = &[
    Besoin {
        capacite: "can.emettre",
        role: ROLE_BUS,
    },
    Besoin {
        capacite: "stockage.lire",
        role: ROLE_ESPACE,
    },
];

/// Manifeste de l'enregistreur : `can.lire` sur `ROLE_BUS`, `stockage.ecrire` sur `ROLE_ESPACE` (Q-23).
/// `id` = "journal-enregistreur". Aucune dépendance, aucun lien fourni, `battement_max: None`.
/// Budgets attendus : `sessions` au moins 2 (un abonnement, un espace), `file_entree` au moins la capacité
/// demandée, `disque_octets` non nul (exigé par le registre ; non suivi, voir `module_enregistreur`).
/// À poser dans un `static` de l'assemblage ; un seul `static` pour toutes les instances.
pub const fn manifeste_enregistreur(
    budgets: Budgets,
    delai_arret: Duration,
    delai_demarrage: Duration,
) -> Manifeste {
    Manifeste {
        id: "journal-enregistreur",
        version: Version::new(0, 1, 0),
        api: API,
        besoins: BESOINS_ENREGISTREUR,
        dependances: &[],
        fournit: &[],
        budgets,
        delai_arret,
        delai_demarrage,
        battement_max: None,
    }
}

/// Manifeste du rejeu : `can.emettre` sur `ROLE_BUS`, `stockage.lire` sur `ROLE_ESPACE` (Q-23).
/// `id` = "journal-rejeu". Budgets attendus : `sessions` au moins 1, `travaux` au moins 1.
pub const fn manifeste_rejeu(
    budgets: Budgets,
    delai_arret: Duration,
    delai_demarrage: Duration,
) -> Manifeste {
    Manifeste {
        id: "journal-rejeu",
        version: Version::new(0, 1, 0),
        api: API,
        besoins: BESOINS_REJEU,
        dependances: &[],
        fournit: &[],
        budgets,
        delai_arret,
        delai_demarrage,
        battement_max: None,
    }
}

/// Réglages du module enregistreur. Aucune valeur par défaut.
#[derive(Debug, Clone, Copy)]
pub struct ReglagesEnregistreur {
    /// Nom de la base dans l'espace : `<dossier de l'espace>/<fichier>-AAAA-MM-JJ.db`. Règle de `nom_valide` (sans date finale).
    pub fichier: &'static str,
    pub flux: &'static str,
    pub capture: ReglagesCapture,
    /// Capacité de la file de l'abonnement ; prise sur le budget `file_entree`.
    pub capacite: usize,
    /// Horloge de la `Fabric` qui porte le bus lié : elle date les pertes.
    pub horloge: Horloge,
    /// Temps laissé à l'écriture après la demande d'arrêt (JRN-24). À choisir plus court que le
    /// `delai_arret` du manifeste, sinon le superviseur coupe la capture avant sa clôture.
    pub delai_arret: Duration,
}

/// Réglages du module de rejeu. Aucune valeur par défaut.
#[derive(Debug, Clone, Copy)]
pub struct ReglagesModuleRejeu {
    pub fichier: &'static str,
    pub flux: &'static str,
    pub rejeu: ReglagesRejeu,
    /// Échéance de chaque émission.
    pub echeance: Duration,
}

/// Politique de l'abonnement d'un niveau de capture : strict avec strict, télémétrie avec télémétrie.
fn politique_de(niveau: Niveau) -> Politique {
    match niveau {
        Niveau::Strict => Politique::Strict,
        Niveau::Telemetrie => Politique::Telemetrie,
    }
}

/// Point d'entrée de l'enregistreur, à inscrire avec `manifeste_enregistreur`.
///
/// Droits de Q-23 : `can.lire` sur `ROLE_BUS`, `stockage.ecrire` sur `ROLE_ESPACE`. Les ressources
/// viennent du seul contexte. L'arrêt passe par `ctx.arret()` (JRN-23, JRN-24). Le module n'est prêt
/// qu'après l'ouverture du fichier et de la session (JRN-42) ; l'abonnement est pris avant, donc les
/// trames arrivées pendant l'ouverture attendent dans sa file. Après une `Panne` du bus, la capture
/// échoue (`Transitoire`) et la relance refait l'abonnement (Q-36) ; la panne laisse un trou `bus_en_panne`, la relance un trou `relance`.
/// Le budget disque n'est pas déclaré (`declarer_occupation` jamais appelé : quota après les mesures,
/// Q-41 ; `disque_octets.courant` reste 0). Un enregistreur n'émet pas : il voit les émissions de tous
/// les modules. Une `capacite` au-dessus du budget `file_entree` rend `BudgetEpuise`, relancé jusqu'à
/// la quarantaine (erreur d'assemblage). Au signal d'arrêt, une panne ou un débordement déjà survenus
/// sont constatés sans lire la file (ADR-0007 D6), comme dans `enregistrer_bus`. Aucune trame ni aucun
/// chemin de dossier dans un `Bilan`, une erreur ou une trace (les traces gardent le nom du fichier).
/// `capture.retention` : voir `ReglagesCapture` ; `Some` de durée nulle est une erreur de configuration.
pub fn module_enregistreur(reglages: ReglagesEnregistreur) -> PointEntree {
    point_entree(move |ctx| async move {
        if !nom_valide(reglages.fichier) {
            return Err(ErreurModule::Configuration(
                "nom de fichier invalide".to_string(),
            ));
        }
        // Tenue jusqu'à la fin de la capture : la poignée porte la session.
        let stockage = ctx.stockage(ROLE_ESPACE)?;
        if !stockage.ecriture() {
            return Err(ErreurModule::Configuration(
                "espace du journal sans droit d'écrire".to_string(),
            ));
        }
        let politique = politique_de(reglages.capture.niveau);
        // `can_lire` n'a pas d'échéance propre : l'arrêt la borne.
        let abonnement = tokio::select! {
            biased;
            () = ctx.arret() => {
                return Ok(Bilan {
                    complet: true,
                    resume: "arrêté avant l'ouverture".to_string(),
                });
            }
            r = ctx.can_lire(ROLE_BUS, &[], politique, reglages.capacite) => r?,
        };
        let chemin = stockage.dossier().join(format!("{}.db", reglages.fichier));
        let r = capturer(
            chemin,
            reglages.flux,
            reglages.capture,
            Source::Module(abonnement, reglages.horloge),
            ctx.arret(),
            reglages.delai_arret,
            || ctx.pret(),
        )
        .await;
        match r {
            Ok(b) => Ok(Bilan {
                complet: b.complet(),
                resume: format!(
                    "{} observées, {} écrites, {} perdues, {} trous",
                    b.compteurs.observees, b.compteurs.commitees, b.compteurs.perdues, b.trous
                ),
            }),
            Err(ErreurCapture::Reglage(m)) => Err(ErreurModule::Configuration(m.to_string())),
            Err(ErreurCapture::Ouverture(_)) => Err(ErreurModule::Ressource(
                "ouverture de la capture impossible".to_string(),
            )),
            Err(ErreurCapture::Perte { cause, .. }) => {
                Err(ErreurModule::Transitoire(cause.texte().to_string()))
            }
        }
    })
}

/// Point d'entrée du rejeu, à inscrire avec `manifeste_rejeu`, sur un bus qui n'est pas celui enregistré.
///
/// Ne jamais le lier au bus enregistré (FAB-25, Q-23) : rien ne le contrôle. Un `Ok` incomplet est une
/// fin définitive (une erreur ferait recommencer le rejeu). Après une `Echeance`, la trame suivante peut
/// être refusée `FilePleine` si `travaux` vaut 1 (Q-44). Aucun fichier : `Permanente`, sans relance.
pub fn module_rejeu(reglages: ReglagesModuleRejeu) -> PointEntree {
    point_entree(move |ctx| async move {
        if !nom_valide(reglages.fichier) {
            return Err(ErreurModule::Configuration(
                "nom de fichier invalide".to_string(),
            ));
        }
        // Tenue jusqu'à la fin du rejeu : la poignée porte la session.
        let stockage = ctx.stockage(ROLE_ESPACE)?;
        let emetteur = ctx.can_emettre(ROLE_BUS)?;
        ctx.pret();
        let chemin = stockage.dossier().join(format!("{}.db", reglages.fichier));
        let r = tokio::select! {
            biased;
            // Le futur du rejeu est lâché : lecture seule, rien à nettoyer.
            () = ctx.arret() => {
                return Ok(Bilan {
                    complet: false,
                    resume: "rejeu interrompu par l'arrêt".to_string(),
                });
            }
            r = rejouer_vers(
                chemin,
                reglages.flux,
                reglages.rejeu,
                Cible::Module(emetteur, reglages.echeance),
            ) => r,
        };
        match r {
            Ok(b) => Ok(Bilan {
                complet: b.complet(),
                resume: format!(
                    "{} rejouées, {} non émises, {} trous",
                    b.rejouees, b.non_emises, b.trous
                ),
            }),
            Err(ErreurRejeu::Facteur) => Err(ErreurModule::Configuration(
                "facteur de rejeu : doit être > 0".to_string(),
            )),
            Err(ErreurRejeu::Fichiers(_)) => Err(ErreurModule::Permanente(
                "aucun fichier à rejouer".to_string(),
            )),
            Err(ErreurRejeu::Interne(_)) => Err(ErreurModule::Transitoire(
                "défaut interne du rejeu".to_string(),
            )),
        }
    })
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

    fn reglages_rejeu(facteur: f64) -> ReglagesRejeu {
        ReglagesRejeu {
            facteur,
            ecart_max: ECART_MAX,
        }
    }

    fn telemetrie() -> ReglagesCapture {
        ReglagesCapture {
            niveau: Niveau::Telemetrie,
            tentatives: 1,
            retention: None,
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
    fn dossier_refuse_un_nom_finissant_par_une_date() {
        let racine =
            std::env::temp_dir().join(format!("journal-dossier-date-{}", std::process::id()));
        let d = Dossier::ouvrir(&racine).unwrap();
        assert!(matches!(
            d.fichier("bus-2026-12-01"),
            Err(ErreurJournal::Nom(_))
        ));
        // La raison : c'est le nom du fichier du 1er décembre 2026 du flux `bus`.
        let jour = 20_788; // 2026-12-01 en jours depuis 1970-01-01
        assert_eq!(
            fichier_du_jour(&racine.join("bus.db"), jour),
            racine.join("bus-2026-12-01.db")
        );
        assert_eq!(
            d.fichier("bus-2026-12").unwrap(),
            racine.join("bus-2026-12.db")
        );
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
        enregistrer(chemin.clone(), "bus", telemetrie(), rx)
            .await
            .unwrap();

        let (sortie, mut lecteur) = canal::<CanFrame>(16);
        rejouer(chemin.clone(), "bus", reglages_rejeu(1.0), sortie)
            .await
            .unwrap();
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
        rejouer(chemin.clone(), "bus", reglages_rejeu(2.0), sortie)
            .await
            .unwrap();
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
        let r = rejouer(chemin.clone(), "bus", reglages_rejeu(1.0), tx).await;
        assert!(matches!(r, Err(ErreurRejeu::Fichiers(_))));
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
        // Les erreurs sont signalées, mais le module ne tombe pas : il s'arrête à la fermeture.
        let bilan = enregistrer(chemin.clone(), "bus", telemetrie(), rx)
            .await
            .unwrap();
        // Les deux trames perdues sont comptées, exactement.
        assert_eq!((bilan.compteurs.observees, bilan.compteurs.perdues), (2, 2));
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
        for i in 1..=5 {
            tx.send(trame(i)).unwrap();
        }
        drop(tx);
        let bilan = enregistrer(chemin.clone(), "bus", telemetrie(), rx)
            .await
            .unwrap();
        assert_eq!(bilan.compteurs.perdues, 3);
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
        rejouer(chemin.clone(), "bus", reglages_rejeu(1.0), sortie)
            .await
            .unwrap();
        assert_eq!(suivant(&mut lecteur).await, Some(trame(1)));
        assert_eq!(suivant(&mut lecteur).await, Some(trame(2)));
        effacer(&chemin);
        effacer(&fichier_du_jour(&chemin, 0));
        effacer(&fichier_du_jour(&chemin, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_continue_apres_une_ligne_invalide() {
        let chemin = chemin_test("ligne-invalide");
        effacer(&chemin);
        // Valide, invalide, valide : la troisième trame ne part pas, le rejeu continue sans erreur.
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
        let bilan = rejouer(chemin.clone(), "bus", reglages_rejeu(1.0), sortie)
            .await
            .unwrap();
        assert_eq!(bilan.fichiers_abimes, vec![du_jour(&chemin)]);
        assert!(!bilan.complet());
        assert_eq!(suivant(&mut lecteur).await, Some(trame(1)));
        assert_eq!(suivant(&mut lecteur).await, None);
        effacer(&chemin);
    }

    /// Écrivain de test sur `base`, sans fichier ouvert.
    fn ecrivain(base: &Path) -> Ecrivain {
        Ecrivain::nouveau(base.to_path_buf(), "bus", telemetrie())
    }

    #[test]
    fn ecriture_compte_seulement_les_trames_non_ecrites() {
        let base = chemin_test("compte-minuit");
        for jour in [0, 1] {
            effacer(&fichier_du_jour(&base, jour));
        }
        // Le fichier du lendemain est un dossier : son ouverture échoue après l'écriture de la veille.
        std::fs::create_dir_all(fichier_du_jour(&base, 1)).unwrap();
        let lot = [
            Element::Trame(1_000, None, trame(1)),
            Element::Trame(86_400_000_000, None, trame(2)),
        ];
        let mut ec = ecrivain(&base);
        assert_eq!(ec.ecrire(&lot), Some(Cause::EcritureEchec));
        let bilan = ec.suivi.bilan();
        assert_eq!(
            (
                bilan.compteurs.observees,
                bilan.compteurs.commitees,
                bilan.compteurs.perdues
            ),
            (2, 1, 1)
        );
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

    // ---- Rétention des fichiers du jour (D-12b, JRN-30) ----

    const JOUR_J: i64 = 20_000;
    const US_PAR_JOUR: i64 = 86_400_000_000;
    const VINGT_QUATRE_H: Duration = Duration::from_secs(24 * 3600);

    /// Un dossier neuf, propre à l'essai ; l'essai le retire.
    fn dossier_purge(nom: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("journal-test-{}-{nom}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn fabriquer(base: &Path, jour: i64) -> PathBuf {
        let f = fichier_du_jour(base, jour);
        std::fs::write(&f, b"x").unwrap();
        f
    }

    /// Midi du jour `JOUR_J`.
    fn midi_de_j() -> i64 {
        JOUR_J * US_PAR_JOUR + US_PAR_JOUR / 2
    }

    /// Date `AAAA-MM-JJ` d'un jour, pour fabriquer des noms à la main.
    fn date_de(jour: i64) -> String {
        let (a, m, d) = date_du_jour(jour);
        format!("{a:04}-{m:02}-{d:02}")
    }

    #[test]
    fn echu_garde_au_moins_la_retention() {
        let r = VINGT_QUATRE_H;
        let m = midi_de_j();
        assert!(!echu(JOUR_J, m, r));
        assert!(!echu(JOUR_J - 1, m, r));
        assert!(echu(JOUR_J - 2, m, r));
        // Minuit exactement : l'égalité supprime J-2, J-1 reste.
        let minuit = JOUR_J * US_PAR_JOUR;
        assert!(echu(JOUR_J - 2, minuit, r));
        assert!(!echu(JOUR_J - 1, minuit, r));
        assert!(!echu(JOUR_J - 2, minuit - 1, r));
        assert!(!echu(JOUR_J + 3, m, r));
    }

    #[test]
    fn echu_ne_deborde_pas() {
        assert!(!echu(0, i64::MAX, Duration::MAX));
        assert!(!echu(JOUR_J, i64::MAX, Duration::MAX));
        assert!(!echu(i64::MAX, i64::MAX, VINGT_QUATRE_H));
        assert!(!echu(i64::MIN, i64::MIN, Duration::ZERO));
        assert!(!echu(
            i64::MAX / US_PAR_JOUR,
            i64::MAX,
            Duration::from_secs(1 << 40)
        ));
        assert!(!echu(0, i64::MIN, VINGT_QUATRE_H));
        // La fin du jour tient dans un i64, la somme avec la rétention non : pas de retour à zéro.
        assert!(!echu(
            JOUR_J,
            midi_de_j(),
            Duration::from_micros(i64::MAX as u64)
        ));
        assert!(echu(0, i64::MAX, Duration::from_secs(1)));
    }

    #[test]
    fn jour_exact_du_fichier_exige_le_nom_exact() {
        let base = Path::new("/d/bus.db");
        for j in [0, 11_016, 11_017, -1, -700_000, -719_528, JOUR_J] {
            assert_eq!(
                jour_exact_du_fichier(base, &fichier_du_jour(base, j)),
                Some(j)
            );
        }
        for nom in [
            "bus-2026-02-30.db",
            "bus-2026-13-01.db",
            "bus-9999-99-99.db",
            "bus-2026-12-0.db",
            "bus-2026-12-011.db",
            "bus-2026-12-01.db-wal",
            "bus-2026-12-01.db-shm",
            "bus-2026-12-01.db.bak",
            "autre-2026-12-01.db",
            "bus-b-2026-12-01.db",
            "BUS-2026-12-01.db",
            "bus-2026-12-01.DB",
            "bus-+026-12-01.db",
            "bus.db",
        ] {
            assert_eq!(jour_exact_du_fichier(base, Path::new(nom)), None, "{nom}");
        }
        assert_eq!(
            jour_exact_du_fichier(base, Path::new("/d/bus-2026-12-01.db")),
            Some(20_788)
        );
        // Un préfixe voisin : la base `bus` ne revendique pas le fichier de `bus-b`.
        let voisin = Path::new("/d/bus-b.db");
        assert_eq!(
            jour_exact_du_fichier(voisin, Path::new("bus-b-2026-12-01.db")),
            Some(20_788)
        );
        assert_eq!(
            jour_exact_du_fichier(base, Path::new("bus-b-2026-12-01.db")),
            None
        );
    }

    #[test]
    fn purge_supprime_les_seuls_fichiers_echus() {
        let d = dossier_purge("purge-echus");
        let base = d.join("bus.db");
        for j in [JOUR_J, JOUR_J - 1, JOUR_J - 2, JOUR_J - 5] {
            fabriquer(&base, j);
        }
        let p = purger(&base, "bus", None, VINGT_QUATRE_H, midi_de_j());
        assert_eq!((p.supprimes, p.echecs), (2, 0));
        assert!(fichier_du_jour(&base, JOUR_J).exists());
        assert!(fichier_du_jour(&base, JOUR_J - 1).exists());
        assert!(!fichier_du_jour(&base, JOUR_J - 2).exists());
        assert!(!fichier_du_jour(&base, JOUR_J - 5).exists());
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn purge_ne_touche_pas_le_jour_ouvert() {
        let d = dossier_purge("purge-ouvert");
        let base = d.join("bus.db");
        fabriquer(&base, JOUR_J - 5);
        let p = purger(&base, "bus", Some(JOUR_J - 5), VINGT_QUATRE_H, midi_de_j());
        assert_eq!((p.supprimes, p.echecs), (0, 0));
        assert!(fichier_du_jour(&base, JOUR_J - 5).exists());
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn purge_ne_touche_pas_les_autres_noms() {
        let d = dossier_purge("purge-noms");
        let base = d.join("bus.db");
        let vieux = date_de(JOUR_J - 5);
        let noms = [
            format!("autre-{vieux}.db"),
            format!("bus-b-{vieux}.db"),
            "bus-2026-02-30.db".to_string(),
            format!("bus-{vieux}.db.bak"),
            "bus-sans-date.db".to_string(),
            format!("BUS-{vieux}.db"),
            "bus.db".to_string(),
        ];
        for n in &noms {
            std::fs::write(d.join(n), b"x").unwrap();
        }
        let p = purger(&base, "bus", None, VINGT_QUATRE_H, midi_de_j());
        assert_eq!((p.supprimes, p.echecs), (0, 0));
        for n in &noms {
            assert!(d.join(n).exists(), "{n}");
        }
        let _ = std::fs::remove_dir_all(&d);
    }

    #[cfg(unix)]
    #[test]
    fn purge_ne_suit_pas_un_lien_symbolique() {
        let d = dossier_purge("purge-lien");
        let autre = dossier_purge("purge-lien-cible");
        let base = d.join("bus.db");
        let cible = autre.join("cible.txt");
        std::fs::write(&cible, b"precieux").unwrap();
        let lien = fichier_du_jour(&base, JOUR_J - 5);
        std::os::unix::fs::symlink(&cible, &lien).unwrap();
        let p = purger(&base, "bus", None, VINGT_QUATRE_H, midi_de_j());
        assert_eq!((p.supprimes, p.echecs), (0, 0));
        assert!(std::fs::symlink_metadata(&lien)
            .unwrap()
            .file_type()
            .is_symlink());
        assert_eq!(std::fs::read(&cible).unwrap(), b"precieux");
        let _ = std::fs::remove_dir_all(&d);
        let _ = std::fs::remove_dir_all(&autre);
    }

    #[test]
    fn purge_ne_sort_pas_du_dossier() {
        let d = dossier_purge("purge-sortie");
        let voisin = dossier_purge("purge-sortie-voisin");
        let base = d.join("bus.db");
        let sous = d.join("sous");
        std::fs::create_dir_all(&sous).unwrap();
        let dans_sous = fabriquer(&sous.join("bus.db"), JOUR_J - 5);
        let dans_voisin = fabriquer(&voisin.join("bus.db"), JOUR_J - 5);
        let dossier_nomme = fichier_du_jour(&base, JOUR_J - 6);
        std::fs::create_dir_all(&dossier_nomme).unwrap();
        let p = purger(&base, "bus", None, VINGT_QUATRE_H, midi_de_j());
        assert_eq!((p.supprimes, p.echecs), (0, 0));
        assert!(dans_sous.exists() && dans_voisin.exists() && dossier_nomme.is_dir());
        let _ = std::fs::remove_dir_all(&d);
        let _ = std::fs::remove_dir_all(&voisin);
    }

    #[test]
    fn purge_garde_un_fichier_avec_annexe() {
        for (i, suffixe) in ["-wal", "-shm"].into_iter().enumerate() {
            let d = dossier_purge(&format!("purge-annexe{i}"));
            let base = d.join("bus.db");
            let f = fabriquer(&base, JOUR_J - 5);
            let mut annexe = f.as_os_str().to_os_string();
            annexe.push(suffixe);
            let annexe = PathBuf::from(annexe);
            std::fs::write(&annexe, b"x").unwrap();
            let p = purger(&base, "bus", None, VINGT_QUATRE_H, midi_de_j());
            assert_eq!((p.supprimes, p.echecs), (0, 1), "{suffixe}");
            assert!(f.exists() && annexe.exists(), "{suffixe}");
            let _ = std::fs::remove_dir_all(&d);
        }
    }

    #[test]
    fn echec_de_suppression_compte_et_continue() {
        let d = dossier_purge("purge-echec");
        let base = d.join("bus.db");
        let a = fabriquer(&base, JOUR_J - 5);
        let b = fabriquer(&base, JOUR_J - 6);
        let p = purger(&base, "purge-echec", None, VINGT_QUATRE_H, midi_de_j());
        assert_eq!((p.supprimes, p.echecs), (0, 2));
        assert!(a.exists() && b.exists());
        let _ = std::fs::remove_dir_all(&d);
    }

    fn avec_retention(retention: Option<Duration>) -> ReglagesCapture {
        ReglagesCapture {
            retention,
            ..telemetrie()
        }
    }

    /// Fichier d'un vieux jour (aujourd'hui − 3), refermé hors WAL : sans annexe.
    fn vieux_fichier(chemin: &Path) -> PathBuf {
        let f = fichier_du_jour(chemin, jour_de(maintenant_us()) - 3);
        finir(Journal::ouvrir(&f).unwrap()).unwrap();
        f
    }

    #[tokio::test]
    async fn capture_sans_retention_ne_supprime_rien() {
        let chemin = chemin_test("ret-aucune");
        effacer(&chemin);
        let vieux = vieux_fichier(&chemin);
        for _ in 0..3 {
            capture_vide(&chemin, avec_retention(None)).await;
        }
        assert!(vieux.exists());
        effacer(&chemin);
        let _ = std::fs::remove_file(&vieux);
    }

    #[tokio::test]
    async fn capture_avec_retention_supprime_au_demarrage() {
        let chemin = chemin_test("ret-demarrage");
        effacer(&chemin);
        let vieux = vieux_fichier(&chemin);
        let bilan = capture_vide(&chemin, avec_retention(Some(VINGT_QUATRE_H))).await;
        assert!(bilan.complet(), "{bilan:?}");
        assert!(!vieux.exists());
        assert!(du_jour(&chemin).exists());
        effacer(&chemin);
        let _ = std::fs::remove_file(&vieux);
    }

    /// `changer_de_jour` sur un `Ecrivain` d'essai : les heures réelles passent trop vite pour dater des trames.
    #[test]
    fn capture_avec_retention_supprime_a_la_rotation() {
        let d = dossier_purge("ret-rotation");
        let base = d.join("bus.db");
        let mut ec = Ecrivain::nouveau(base.clone(), "bus", avec_retention(Some(VINGT_QUATRE_H)));
        ec.changer_de_jour(10).unwrap();
        // Créé après le démarrage : seule la rotation peut le retirer.
        let tardif = fabriquer(&base, 2);
        assert!(tardif.exists());
        ec.changer_de_jour(11).unwrap();
        assert!(!tardif.exists());
        // L'heure système est loin devant le jour 11 : le jour quitté est jugé au début du jour ouvert.
        assert!(fichier_du_jour(&base, 10).exists(), "jour quitté : gardé");
        assert!(fichier_du_jour(&base, 11).exists(), "jour ouvert");
        ec.changer_de_jour(12).unwrap();
        assert!(!fichier_du_jour(&base, 10).exists(), "24 h après sa fin");
        assert!(fichier_du_jour(&base, 11).exists(), "jour quitté : gardé");
        ec.terminer(false);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[tokio::test]
    async fn echec_de_purge_n_arrete_pas_la_capture() {
        let chemin = chemin_test("ret-echec");
        effacer(&chemin);
        let vieux = vieux_fichier(&chemin);
        let (tx, rx) = canal::<CanFrame>(4);
        drop(tx);
        let bilan = enregistrer(
            chemin.clone(),
            "purge-echec",
            avec_retention(Some(VINGT_QUATRE_H)),
            rx,
        )
        .await
        .unwrap();
        assert!(bilan.complet() && !bilan.fin_incomplete, "{bilan:?}");
        assert!(vieux.exists());
        effacer(&chemin);
        let _ = std::fs::remove_file(&vieux);
    }

    #[tokio::test]
    async fn retention_nulle_est_refusee() {
        let chemin = chemin_test("ret-nulle");
        effacer(&chemin);
        let vieux = vieux_fichier(&chemin);
        // Source fermée : si le contrôle saute, l'essai échoue au lieu d'attendre sans fin.
        let (tx, rx) = canal::<CanFrame>(4);
        drop(tx);
        let r = enregistrer(
            chemin.clone(),
            "bus",
            avec_retention(Some(Duration::ZERO)),
            rx,
        )
        .await;
        assert!(matches!(r, Err(ErreurCapture::Reglage(_))));
        assert!(!du_jour(&chemin).exists());
        assert!(vieux.exists());
        let _ = std::fs::remove_file(&vieux);
    }

    #[tokio::test(start_paused = true)]
    async fn module_enregistreur_applique_la_retention() {
        for (retention, attendu_present) in [(Some(VINGT_QUATRE_H), false), (None, true)] {
            let m = montage(
                if attendu_present {
                    "ret-non"
                } else {
                    "ret-oui"
                },
                &["capture"],
                false,
            )
            .await;
            let vieux = vieux_fichier(&m.chemin());
            let o = lancer(
                &m,
                vec![a_lancer(
                    "enreg",
                    &M_ENREG,
                    "capture",
                    module_enregistreur(ReglagesEnregistreur {
                        capture: avec_retention(retention),
                        ..reglages_enreg(&m)
                    }),
                )],
            );
            en_marche(&o, "enreg").await;
            assert_eq!(vieux.exists(), attendu_present);
            o.arreter().await;
            fin_montage(m);
        }
    }

    #[test]
    fn lot_a_cheval_sur_minuit_va_dans_deux_fichiers() {
        let base = chemin_test("minuit");
        for jour in [0, 1] {
            effacer(&fichier_du_jour(&base, jour));
        }
        // 1 µs avant minuit UTC, puis minuit : deux jours différents.
        let lot = [
            Element::Trame(86_399_999_999, None, trame(1)),
            Element::Trame(86_400_000_000, None, trame(2)),
        ];
        let mut ec = ecrivain(&base);
        assert_eq!(ec.ecrire(&lot), None);
        ec.terminer(false);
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
        enregistrer(chemin.clone(), "bus", telemetrie(), rx)
            .await
            .unwrap();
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
        rejouer(chemin.clone(), "bus", reglages_rejeu(1.0), sortie)
            .await
            .unwrap();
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
            rejouer(chemin.clone(), "bus", reglages_rejeu(1.0), sortie),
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
        enregistrer(chemin.clone(), "bus", telemetrie(), rx)
            .await
            .unwrap();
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
        rejouer(chemin.clone(), "bus", reglages_rejeu(1.0), sortie)
            .await
            .unwrap();
        assert_eq!(debut.elapsed(), ECART_MAX);
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_refuse_un_facteur_nul() {
        let (tx, _) = canal::<CanFrame>(1);
        let r = rejouer(chemin_test("inutile"), "bus", reglages_rejeu(0.0), tx).await;
        assert!(matches!(r, Err(ErreurRejeu::Facteur)));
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
    fn ecrire_lot_accepte_un_lot_mixte() {
        let fd = CanFrame::new_fd(0x1, false, &[1; 12], true, true).unwrap();
        let distante = CanFrame::new_remote(0x1, true, 2).unwrap();
        let lot = [(1, trame(1)), (2, fd), (3, distante), (4, trame(4))];
        let mut j = Journal::ouvrir(":memory:").unwrap();
        j.ecrire_lot("bus", &lot).unwrap();
        let ids: Vec<i64> = j
            .conn
            .prepare("SELECT id FROM trames ORDER BY id")
            .unwrap()
            .query_map([], |l| l.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(ids.len(), 4);
        assert!(ids.windows(2).all(|p| p[0] < p[1]));
        let relues: Vec<CanFrame> = j
            .lire("bus")
            .unwrap()
            .into_iter()
            .map(|e| e.trame)
            .collect();
        assert_eq!(relues, vec![trame(1), fd, distante, trame(4)]);
    }

    #[tokio::test]
    async fn enregistrer_garde_les_trames_fd_et_distantes() {
        let chemin = chemin_test("fd-distante");
        effacer(&chemin);
        let (tx, rx) = canal::<CanFrame>(16);
        let lot = [
            trame(1),
            CanFrame::new_fd(0x1, false, &[2], true, false).unwrap(),
            CanFrame::new_remote(0x1, false, 1).unwrap(),
            trame(4),
        ];
        for t in lot {
            tx.send(t).unwrap();
        }
        drop(tx);
        let bilan = enregistrer(chemin.clone(), "bus", telemetrie(), rx)
            .await
            .unwrap();
        assert!(bilan.complet());
        assert_eq!(compteurs_de(&bilan), (4, 4, 0));
        assert!(trous_de(&du_jour(&chemin), "bus").is_empty());
        let relues: Vec<CanFrame> = Journal::ouvrir(du_jour(&chemin))
            .unwrap()
            .lire("bus")
            .unwrap()
            .into_iter()
            .map(|e| e.trame)
            .collect();
        assert_eq!(relues, lot.to_vec());
        let (sortie, mut lecteur) = canal::<CanFrame>(16);
        rejouer(chemin.clone(), "bus", reglages_rejeu(1.0), sortie)
            .await
            .unwrap();
        for t in lot {
            assert_eq!(suivant(&mut lecteur).await, Some(t));
        }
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

    /// Fichier v1 fait à la main (schéma v1 recopié en dur) : trois trames, deux sessions dont une `echouee`, trois trous.
    fn fichier_v1(chemin: &Path) {
        let c = Connection::open(chemin).unwrap();
        c.execute_batch(
            "CREATE TABLE trames (
                 id INTEGER PRIMARY KEY, flux TEXT NOT NULL, horodatage_us INTEGER NOT NULL,
                 can_id INTEGER NOT NULL, etendu INTEGER NOT NULL, donnees BLOB NOT NULL
             );
             CREATE INDEX trames_flux ON trames(flux, id);
             CREATE TABLE sessions (
                 id INTEGER PRIMARY KEY, flux TEXT NOT NULL, niveau TEXT NOT NULL,
                 debut_us INTEGER NOT NULL, fin_us INTEGER, etat TEXT NOT NULL,
                 observees INTEGER, commitees INTEGER, perdues INTEGER
             );
             CREATE TABLE trous (
                 id INTEGER PRIMARY KEY, session INTEGER NOT NULL, flux TEXT NOT NULL,
                 apres_trame INTEGER, debut_us INTEGER NOT NULL, fin_us INTEGER NOT NULL,
                 nombre INTEGER, cause TEXT NOT NULL
             );
             INSERT INTO trames (flux, horodatage_us, can_id, etendu, donnees) VALUES
                 ('bus', 10, 291, 0, x'01'),
                 ('bus', 20, 292, 0, x'0203'),
                 ('bus', 30, 536870911, 1, x'');
             INSERT INTO sessions (flux, niveau, debut_us, fin_us, etat, observees, commitees, perdues) VALUES
                 ('bus', 'telemetrie', 5, 25, 'close', 3, 3, 0),
                 ('bus', 'strict', 26, 40, 'echouee', 3, 3, 0);
             INSERT INTO trous (session, flux, apres_trame, debut_us, fin_us, nombre, cause) VALUES
                 (1, 'bus', 1, 12, 13, 1, 'non_representable'),
                 (2, 'bus', 2, 27, 28, 5, 'relance'),
                 (2, 'bus', 3, 29, 30, NULL, 'abonne_lent');
             PRAGMA user_version = 1;",
        )
        .unwrap();
    }

    fn trames_v1() -> Vec<CanFrame> {
        vec![
            CanFrame::new(291, false, &[1]).unwrap(),
            CanFrame::new(292, false, &[2, 3]).unwrap(),
            CanFrame::new(0x1FFF_FFFF, true, &[]).unwrap(),
        ]
    }

    type Lignes = Vec<Vec<rusqlite::types::Value>>;

    fn lignes(c: &Connection, sql: &str) -> Lignes {
        let mut r = c.prepare(sql).unwrap();
        let n = r.column_count();
        r.query_map([], |l| {
            (0..n)
                .map(|i| l.get::<_, rusqlite::types::Value>(i))
                .collect::<Result<Vec<_>, _>>()
        })
        .unwrap()
        .map(Result::unwrap)
        .collect()
    }

    /// Toutes les lignes de `trames` (six colonnes d'origine), `sessions` et `trous`, lues par une connexion brute.
    fn contenu(chemin: &Path) -> (Lignes, Lignes, Lignes) {
        let c = Connection::open(chemin).unwrap();
        let autre = |nom: &str| {
            if table_presente(&c, nom).unwrap() {
                lignes(&c, &format!("SELECT * FROM {nom} ORDER BY id"))
            } else {
                Vec::new()
            }
        };
        (
            lignes(
                &c,
                "SELECT id, flux, horodatage_us, can_id, etendu, donnees FROM trames ORDER BY id",
            ),
            autre("sessions"),
            autre("trous"),
        )
    }

    fn colonnes_brutes(chemin: &Path) -> Vec<String> {
        colonnes_de(&Connection::open(chemin).unwrap()).unwrap()
    }

    const DIX_COLONNES: [&str; 10] = [
        "id",
        "flux",
        "horodatage_us",
        "can_id",
        "etendu",
        "donnees",
        "drapeaux",
        "dlc_rtr",
        "seq",
        "session",
    ];

    fn sessions_et_trous(chemin: &Path) -> (Vec<Session>, Vec<Trou>) {
        let j = Journal::ouvrir_lecture(chemin).unwrap();
        let mut trous = Vec::new();
        j.trous_par("bus", |t| {
            trous.push(t);
            true
        })
        .unwrap();
        (j.sessions("bus").unwrap(), trous)
    }

    #[test]
    fn fichier_neuf_est_en_version_2() {
        let chemin = chemin_test("v2");
        effacer(&chemin);
        let j = Journal::ouvrir(&chemin).unwrap();
        assert_eq!(j.version().unwrap(), 2);
        assert!(j.sessions("bus").unwrap().is_empty());
        drop(j);
        assert_eq!(version_brute(&chemin), 2);
        assert_eq!(colonnes_brutes(&chemin), DIX_COLONNES);
        effacer(&chemin);
    }

    #[test]
    fn aller_retour_fd_de_chaque_longueur() {
        let mut trames = Vec::new();
        for n in (0..=8).chain([12, 16, 20, 24, 32, 48, 64]) {
            let octets: Vec<u8> = (0..n as u8)
                .map(|i| i.wrapping_mul(3).wrapping_add(n as u8))
                .collect();
            trames.push(CanFrame::new_fd(0x100 + n as u32, false, &octets, false, false).unwrap());
        }
        let octets: Vec<u8> = (0..64u8)
            .map(|i| i.wrapping_mul(5).wrapping_add(1))
            .collect();
        for (brs, esi) in [(false, false), (true, false), (false, true), (true, true)] {
            trames.push(CanFrame::new_fd(0x200, false, &octets, brs, esi).unwrap());
        }
        trames.push(CanFrame::new_fd(0x01AB_CDEF, true, &octets, true, true).unwrap());
        let mut j = Journal::ouvrir(":memory:").unwrap();
        let lot: Vec<(i64, CanFrame)> = trames.iter().map(|t| (1, *t)).collect();
        j.ecrire_lot("bus", &lot).unwrap();
        let relues = j.lire("bus").unwrap();
        assert_eq!(relues.len(), trames.len());
        for (e, t) in relues.iter().zip(&trames) {
            assert_eq!(&e.trame, t);
            assert!(e.trame.is_fd());
            assert!(!e.trame.is_remote());
            assert_eq!(e.trame.brs(), t.brs());
            assert_eq!(e.trame.esi(), t.esi());
            assert_eq!(e.trame.data(), t.data());
            assert_eq!(e.trame.is_extended(), t.is_extended());
        }
        let drapeaux: Vec<i64> = j
            .conn
            .prepare("SELECT drapeaux FROM trames ORDER BY id")
            .unwrap()
            .query_map([], |l| l.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(&drapeaux[16..20], &[1, 3, 5, 7]);
    }

    #[test]
    fn aller_retour_trame_distante() {
        let mut trames = Vec::new();
        for dlc in [0u8, 3, 8] {
            for etendu in [false, true] {
                trames.push(CanFrame::new_remote(0x55, etendu, dlc).unwrap());
            }
        }
        let mut j = Journal::ouvrir(":memory:").unwrap();
        let lot: Vec<(i64, CanFrame)> = trames.iter().map(|t| (1, *t)).collect();
        j.ecrire_lot("bus", &lot).unwrap();
        let relues = j.lire("bus").unwrap();
        for (e, t) in relues.iter().zip(&trames) {
            assert!(e.trame.is_remote());
            assert_eq!(e.trame.dlc(), t.dlc());
            assert!(e.trame.data().is_empty());
            assert_eq!(&e.trame, t);
        }
        let brut = lignes(
            &j.conn,
            "SELECT length(donnees), dlc_rtr, drapeaux FROM trames ORDER BY id",
        );
        use rusqlite::types::Value::Integer;
        for (ligne, t) in brut.iter().zip(&trames) {
            assert_eq!(
                ligne,
                &vec![Integer(0), Integer(i64::from(t.dlc())), Integer(8)]
            );
        }
        assert_eq!(brut.len(), 6);
    }

    #[test]
    fn trame_classique_s_ecrit_avec_les_valeurs_par_defaut() {
        let mut j = Journal::ouvrir(":memory:").unwrap();
        j.ecrire("bus", &trame(7)).unwrap();
        j.ecrire(
            "bus",
            &CanFrame::new_fd(0x1, false, &[0; 8], false, false).unwrap(),
        )
        .unwrap();
        use rusqlite::types::Value::{Integer, Null};
        let brut = lignes(
            &j.conn,
            "SELECT drapeaux, dlc_rtr, seq, session FROM trames ORDER BY id",
        );
        assert_eq!(brut[0], vec![Integer(0), Null, Null, Null]);
        assert_eq!(brut[1], vec![Integer(1), Null, Null, Null]);
        let relues = j.lire("bus").unwrap();
        assert!(relues
            .iter()
            .all(|e| e.seq.is_none() && e.session.is_none()));
        assert!(!relues[0].trame.is_fd() && relues[1].trame.is_fd());
    }

    #[test]
    fn fichier_v1_est_migre_sans_perte() {
        let chemin = chemin_test("migre-v1");
        effacer(&chemin);
        fichier_v1(&chemin);
        let avant = contenu(&chemin);
        let (sessions_avant, trous_avant) = sessions_et_trous(&chemin);
        assert_eq!((sessions_avant.len(), trous_avant.len()), (2, 3));
        let mut j = Journal::ouvrir(&chemin).unwrap();
        assert_eq!(j.version().unwrap(), 2);
        assert_eq!(contenu(&chemin), avant);
        assert_eq!(colonnes_brutes(&chemin), DIX_COLONNES);
        use rusqlite::types::Value::{Integer, Null};
        let nouvelles = lignes(
            &j.conn,
            "SELECT drapeaux, dlc_rtr, seq, session FROM trames",
        );
        assert_eq!(nouvelles.len(), 3);
        assert!(nouvelles
            .iter()
            .all(|l| l == &vec![Integer(0), Null, Null, Null]));
        assert_eq!(sessions_et_trous(&chemin), (sessions_avant, trous_avant));
        let fd = CanFrame::new_fd(0x7FF, false, &[9; 64], true, true).unwrap();
        j.ecrire_lot("bus", &[(99, fd)]).unwrap();
        let mut attendues = trames_v1();
        attendues.push(fd);
        let relues: Vec<CanFrame> = j
            .lire("bus")
            .unwrap()
            .into_iter()
            .map(|e| e.trame)
            .collect();
        assert_eq!(relues, attendues);
        drop(j);
        effacer(&chemin);
    }

    #[test]
    fn fichier_v0_est_migre_en_v2() {
        let chemin = chemin_test("v0-ecriture");
        effacer(&chemin);
        fichier_v0(&chemin);
        let avant = contenu(&chemin);
        assert!(avant.1.is_empty() && avant.2.is_empty());
        let j = Journal::ouvrir(&chemin).unwrap();
        assert_eq!(j.version().unwrap(), 2);
        let lues = j.lire("bus").unwrap();
        assert_eq!(lues.len(), 1);
        assert_eq!(lues[0].horodatage_us, 42);
        assert_eq!(lues[0].trame, CanFrame::new(291, false, &[1]).unwrap());
        assert!((lues[0].seq, lues[0].session) == (None, None));
        assert!(j.sessions("bus").unwrap().is_empty());
        drop(j);
        assert_eq!(contenu(&chemin), avant);
        assert_eq!(colonnes_brutes(&chemin), DIX_COLONNES);
        let c = Connection::open(&chemin).unwrap();
        assert!(table_presente(&c, "sessions").unwrap() && table_presente(&c, "trous").unwrap());
        effacer(&chemin);
    }

    #[test]
    fn fichiers_v0_et_v1_se_lisent_sans_migration() {
        for (nom, version, fabriquer) in [
            ("lecture-v0", 0, fichier_v0 as fn(&Path)),
            ("lecture-v1", 1, fichier_v1 as fn(&Path)),
        ] {
            let chemin = chemin_test(nom);
            effacer(&chemin);
            fabriquer(&chemin);
            let avant = std::fs::read(&chemin).unwrap();
            let j = Journal::ouvrir_lecture(&chemin).unwrap();
            assert_eq!(j.version().unwrap(), version);
            let lues = j.lire("bus").unwrap();
            assert_eq!(lues.len(), if version == 0 { 1 } else { 3 });
            assert!(lues.iter().all(|e| e.seq.is_none() && e.session.is_none()));
            assert!(lues
                .iter()
                .all(|e| !e.trame.is_fd() && !e.trame.is_remote()));
            assert_eq!(j.derniere_session("bus").unwrap().is_some(), version == 1);
            j.trous_par("bus", |_| true).unwrap();
            drop(j);
            assert_eq!(std::fs::read(&chemin).unwrap(), avant, "{nom}");
            assert_eq!(version_brute(&chemin), version);
            for ext in ["db-wal", "db-shm", "db-journal"] {
                assert!(!chemin.with_extension(ext).exists(), "{nom} : {ext}");
            }
            effacer(&chemin);
        }
    }

    #[test]
    fn migration_abandonnee_ne_change_rien() {
        for (nom, version, fabriquer) in [
            ("abandon-v0", 0, fichier_v0 as fn(&Path)),
            ("abandon-v1", 1, fichier_v1 as fn(&Path)),
        ] {
            let chemin = chemin_test(nom);
            effacer(&chemin);
            fabriquer(&chemin);
            let (colonnes, avant) = (colonnes_brutes(&chemin), contenu(&chemin));
            {
                let mut c = Connection::open(&chemin).unwrap();
                let tx = c
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .unwrap();
                migrer(&tx).unwrap();
                assert_eq!(version_de(&tx).unwrap(), 2);
            } // transaction lâchée sans COMMIT
            assert_eq!(version_brute(&chemin), version, "{nom}");
            assert_eq!(colonnes_brutes(&chemin), colonnes, "{nom}");
            assert_eq!(contenu(&chemin), avant, "{nom}");
            let j = Journal::ouvrir(&chemin).unwrap();
            assert_eq!(j.version().unwrap(), 2);
            drop(j);
            assert_eq!(colonnes_brutes(&chemin), DIX_COLONNES);
            effacer(&chemin);
        }
    }

    /// ADR-0008 D2 : `migrer` relit version et colonnes dans sa transaction (un autre a pu migrer, ou écrire une version future, depuis le contrôle d'ouverture).
    #[test]
    fn migrer_relit_version_et_colonnes_dans_sa_transaction() {
        let chemin = chemin_test("migrer-relit");
        effacer(&chemin);
        fichier_v1(&chemin);
        drop(Journal::ouvrir(&chemin).unwrap());
        let avant = contenu(&chemin);
        let dans_une_transaction = || {
            let mut c = Connection::open(&chemin).unwrap();
            let tx = c
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .unwrap();
            migrer(&tx).and_then(|()| tx.commit().map_err(base))
        };
        // Déjà en v2 : rien n'est refait, aucune colonne en double.
        dans_une_transaction().unwrap();
        assert_eq!(version_brute(&chemin), 2);
        assert_eq!(colonnes_brutes(&chemin), DIX_COLONNES);
        assert_eq!(contenu(&chemin), avant);
        // Version future : refus, la version n'est pas ramenée à 2.
        Connection::open(&chemin)
            .unwrap()
            .execute_batch("PRAGMA user_version = 3;")
            .unwrap();
        assert!(matches!(
            dans_une_transaction(),
            Err(ErreurJournal::Version(3))
        ));
        assert_eq!(version_brute(&chemin), 3);
        assert_eq!(contenu(&chemin), avant);
        effacer(&chemin);
    }

    #[test]
    fn migration_refusee_par_un_autre_ecrivain_ne_change_rien() {
        let chemin = chemin_test("migration-occupee");
        effacer(&chemin);
        fichier_v1(&chemin);
        let avant = contenu(&chemin);
        let autre = Connection::open(&chemin).unwrap();
        autre.execute_batch("BEGIN IMMEDIATE;").unwrap();
        let r = Journal::ouvrir_avec(&chemin, Duration::from_millis(50));
        assert!(matches!(r, Err(ErreurJournal::Occupee)), "{:?}", r.err());
        assert_eq!(version_brute(&chemin), 1);
        assert_eq!(contenu(&chemin), avant);
        assert_eq!(colonnes_brutes(&chemin).len(), 6);
        autre.execute_batch("ROLLBACK;").unwrap();
        drop(autre);
        let j = Journal::ouvrir(&chemin).unwrap();
        assert_eq!(j.version().unwrap(), 2);
        drop(j);
        assert_eq!(contenu(&chemin), avant);
        effacer(&chemin);
    }

    #[test]
    fn deux_ouvertures_migrent_une_seule_fois() {
        let chemin = chemin_test("migration-double");
        effacer(&chemin);
        fichier_v1(&chemin);
        let avant = contenu(&chemin);
        let depart = Arc::new(std::sync::Barrier::new(2));
        let fils: Vec<_> = (0..2)
            .map(|_| {
                let (chemin, depart) = (chemin.clone(), depart.clone());
                std::thread::spawn(move || {
                    depart.wait();
                    Journal::ouvrir(&chemin).map(drop)
                })
            })
            .collect();
        for f in fils {
            let r = f.join().unwrap();
            assert!(r.is_ok(), "{:?}", r.err());
        }
        assert_eq!(version_brute(&chemin), 2);
        assert_eq!(colonnes_brutes(&chemin), DIX_COLONNES);
        assert_eq!(contenu(&chemin), avant);
        effacer(&chemin);
    }

    #[test]
    fn version_future_est_refusee_sans_ecriture() {
        for version in [3, 99] {
            let chemin = chemin_test(&format!("v-future-{version}"));
            effacer(&chemin);
            Connection::open(&chemin)
                .unwrap()
                .execute_batch(&format!("PRAGMA user_version = {version};"))
                .unwrap();
            let avant = std::fs::read(&chemin).unwrap();
            assert!(matches!(
                Journal::ouvrir(&chemin),
                Err(ErreurJournal::Version(v)) if v == version
            ));
            assert!(matches!(
                Journal::ouvrir_lecture(&chemin),
                Err(ErreurJournal::Version(v)) if v == version
            ));
            assert_eq!(mode_brut(&chemin), "delete");
            assert_eq!(version_brute(&chemin), version);
            assert_eq!(std::fs::read(&chemin).unwrap(), avant);
            effacer(&chemin);
        }
    }

    #[test]
    fn version_et_colonnes_incoherentes_sont_refusees() {
        let mut autre_ordre = DIX_COLONNES;
        autre_ordre.swap(6, 7);
        let mut onze = DIX_COLONNES.to_vec();
        onze.push("en_trop");
        let cas: Vec<(i64, Vec<&str>)> = vec![
            (1, DIX_COLONNES.to_vec()),
            (2, DIX_COLONNES[..6].to_vec()),
            (2, onze),
            (2, autre_ordre.to_vec()),
        ];
        for (i, (version, colonnes)) in cas.into_iter().enumerate() {
            let chemin = chemin_test(&format!("incoherent-{i}"));
            effacer(&chemin);
            Connection::open(&chemin)
                .unwrap()
                .execute_batch(&format!(
                    "CREATE TABLE trames ({}); PRAGMA user_version = {version};",
                    colonnes.join(", ")
                ))
                .unwrap();
            let avant = std::fs::read(&chemin).unwrap();
            assert!(matches!(
                Journal::ouvrir(&chemin),
                Err(ErreurJournal::Schema(_))
            ));
            assert!(matches!(
                Journal::ouvrir_lecture(&chemin),
                Err(ErreurJournal::Schema(_))
            ));
            assert_eq!(std::fs::read(&chemin).unwrap(), avant, "cas {i}");
            effacer(&chemin);
        }
    }

    #[test]
    fn ligne_v2_invalide_est_refusee_a_la_lecture() {
        // (données, drapeaux, dlc_rtr, seq)
        type Cas = (Vec<u8>, i64, Option<i64>, Option<i64>);
        let cas: Vec<Cas> = vec![
            (vec![], 16, None, None),
            (vec![], -1, None, None),
            (vec![1], -16, None, None),
            (vec![], 9, Some(3), None),
            (vec![], 10, Some(3), None),
            (vec![], 12, Some(3), None),
            (vec![1], 2, None, None),
            (vec![1], 4, None, None),
            (vec![], 8, None, None),
            (vec![1], 8, Some(1), None),
            (vec![1], 0, Some(3), None),
            (vec![], 8, Some(9), None),
            (vec![], 8, Some(259), None),
            (vec![], 8, Some(-1), None),
            (vec![1], 0, None, Some(-1)),
            (vec![0; 9], 1, None, None),
            (vec![0; 12], 0, None, None),
        ];
        for (i, (donnees, drapeaux, dlc_rtr, seq)) in cas.into_iter().enumerate() {
            let mut j = Journal::ouvrir(":memory:").unwrap();
            j.ecrire("bus", &trame(1)).unwrap();
            j.conn
                .execute(
                    "INSERT INTO trames (flux, horodatage_us, can_id, etendu, donnees, drapeaux, dlc_rtr, seq)
                     VALUES ('bus', 2, 5, 0, ?1, ?2, ?3, ?4)",
                    params![donnees, drapeaux, dlc_rtr, seq],
                )
                .unwrap();
            let mut remises = Vec::new();
            let r = j.lire_par("bus", |e| {
                remises.push(e);
                true
            });
            assert!(matches!(r, Err(ErreurJournal::Trame(_))), "cas {i} : {r:?}");
            assert_eq!(remises.len(), 1, "cas {i}");
            assert_eq!(remises[0].trame, trame(1));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_mixte_v0_v1_v2() {
        let chemin = chemin_test("rejeu-mixte");
        effacer_jours(&chemin, &[0, 1, 2]);
        fichier_v0(&fichier_du_jour(&chemin, 0));
        let v1 = fichier_du_jour(&chemin, 1);
        fichier_v1(&v1);
        Connection::open(&v1)
            .unwrap()
            .execute_batch("DELETE FROM trous WHERE id > 1;")
            .unwrap();
        let v2 = [
            trame(7),
            CanFrame::new_fd(0x300, true, &[0xAB; 64], true, true).unwrap(),
            CanFrame::new_remote(0x44, false, 5).unwrap(),
        ];
        {
            let mut j = Journal::ouvrir(fichier_du_jour(&chemin, 2)).unwrap();
            let lot: Vec<(i64, CanFrame)> = v2
                .iter()
                .enumerate()
                .map(|(i, t)| (2 * JOUR_US + i as i64 * 1_000, *t))
                .collect();
            j.ecrire_lot("bus", &lot).unwrap();
            finir(j).unwrap();
        }
        let (bilan, recues) = rejouer_et_lire(&chemin, 1.0).await;
        let versions: Vec<i64> = (0..3)
            .map(|j| version_brute(&fichier_du_jour(&chemin, j)))
            .collect();
        effacer_jours(&chemin, &[0, 1, 2]);
        let mut attendues = vec![CanFrame::new(291, false, &[1]).unwrap()];
        attendues.extend(trames_v1());
        attendues.extend(v2);
        assert_eq!(recues, attendues);
        assert_eq!(
            (bilan.fichiers_lus, bilan.fichiers_v0, bilan.trous),
            (3, 1, 1)
        );
        assert!(bilan.fichiers_abimes.is_empty(), "{bilan:?}");
        assert_eq!(versions, vec![0, 1, 2]);
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_signale_un_fichier_futur_et_continue() {
        let chemin = chemin_test("rejeu-futur");
        effacer_jours(&chemin, &[0, 1, 2]);
        ecrire_jour(&chemin, 0, &[(1_000, 1)]);
        let futur = fichier_du_jour(&chemin, 1);
        fichier_v1(&futur);
        Connection::open(&futur)
            .unwrap()
            .execute_batch("PRAGMA user_version = 3;")
            .unwrap();
        let avant = std::fs::read(&futur).unwrap();
        ecrire_jour(&chemin, 2, &[(1_000, 3)]);
        let (bilan, recues) = rejouer_et_lire(&chemin, 1.0).await;
        let apres = std::fs::read(&futur).unwrap();
        effacer_jours(&chemin, &[0, 1, 2]);
        assert_eq!(recues, vec![trame(1), trame(3)]);
        assert_eq!(bilan.fichiers_abimes, vec![futur]);
        assert_eq!(bilan.fichiers_lus, 2);
        assert!(!bilan.complet());
        assert_eq!(apres, avant);
    }

    #[tokio::test]
    async fn capture_demarre_sur_un_fichier_du_jour_v1() {
        let chemin = chemin_test("cap-v1");
        effacer(&chemin);
        let fichier = du_jour(&chemin);
        fichier_v1(&fichier);
        let avant = contenu(&fichier);
        let (tx, rx) = canal::<CanFrame>(16);
        tx.send(trame(9)).unwrap();
        drop(tx);
        let bilan = enregistrer(chemin.clone(), "bus", telemetrie(), rx)
            .await
            .unwrap();
        assert_eq!(version_brute(&fichier), 2);
        let apres = contenu(&fichier);
        assert_eq!(apres.0[..3], avant.0[..]);
        assert_eq!(apres.1[..2], avant.1[..]);
        assert_eq!(apres.2[..3], avant.2[..]);
        let trous = trous_de(&fichier, "bus");
        assert_eq!(trous.len(), 4);
        assert_eq!(trous[3].cause, Cause::Relance);
        assert_eq!(trous[3].session, bilan.session);
        let relues: Vec<CanFrame> = Journal::ouvrir(&fichier)
            .unwrap()
            .lire("bus")
            .unwrap()
            .into_iter()
            .map(|e| e.trame)
            .collect();
        let mut attendues = trames_v1();
        attendues.push(trame(9));
        assert_eq!(relues, attendues);
        effacer(&chemin);
    }

    #[tokio::test]
    async fn capture_refuse_un_fichier_du_jour_futur() {
        let chemin = chemin_test("cap-futur");
        effacer(&chemin);
        let fichier = du_jour(&chemin);
        fichier_v1(&fichier);
        Connection::open(&fichier)
            .unwrap()
            .execute_batch("PRAGMA user_version = 3;")
            .unwrap();
        let avant = std::fs::read(&fichier).unwrap();
        let (tx, rx) = canal::<CanFrame>(16);
        drop(tx);
        let r = enregistrer(chemin.clone(), "bus", telemetrie(), rx).await;
        assert!(
            matches!(r, Err(ErreurCapture::Ouverture(ErreurJournal::Version(3)))),
            "{r:?}"
        );
        assert_eq!(std::fs::read(&fichier).unwrap(), avant);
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
            (Cause::BusEnPanne, "bus_en_panne"),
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
    fn fichier_v2_n_ecrit_rien_a_l_ouverture() {
        let chemin = chemin_test("v2-occupe");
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

    // ---- Capture : niveaux, trous, compteurs, bilan (D-07a2) ----

    fn strict(tentatives: u32) -> ReglagesCapture {
        ReglagesCapture {
            niveau: Niveau::Strict,
            tentatives,
            retention: None,
        }
    }

    /// Fait échouer chaque insertion dans `table` du fichier.
    fn piege(fichier: &Path, table: &str) {
        Connection::open(fichier)
            .unwrap()
            .execute_batch(&format!(
                "CREATE TRIGGER panne BEFORE INSERT ON {table}
                 BEGIN SELECT RAISE(ABORT, 'panne simulée'); END;"
            ))
            .unwrap();
    }

    fn trous_de(fichier: &Path, flux: &str) -> Vec<Trou> {
        let mut trous = Vec::new();
        Journal::ouvrir_lecture(fichier)
            .unwrap()
            .trous_par(flux, |t| {
                trous.push(t);
                true
            })
            .unwrap();
        trous
    }

    fn sessions_de(fichier: &Path, flux: &str) -> Vec<Session> {
        Journal::ouvrir_lecture(fichier)
            .unwrap()
            .sessions(flux)
            .unwrap()
    }

    fn fd(id: u32) -> CanFrame {
        CanFrame::new_fd(id, false, &[1], false, false).unwrap()
    }

    #[tokio::test]
    async fn capture_sans_perte_rend_un_bilan_complet() {
        let chemin = chemin_test("cap-complete");
        effacer(&chemin);
        let (tx, rx) = canal::<CanFrame>(16);
        for i in 1..=3 {
            tx.send(trame(i)).unwrap();
        }
        drop(tx);
        let bilan = enregistrer(chemin.clone(), "bus", telemetrie(), rx)
            .await
            .unwrap();
        assert_eq!(bilan.etat, EtatSession::Close);
        assert_eq!(
            (
                bilan.compteurs.observees,
                bilan.compteurs.commitees,
                bilan.compteurs.perdues
            ),
            (3, 3, 0)
        );
        assert_eq!(bilan.trous, 0);
        assert!(bilan.complet());
        let sessions = sessions_de(&du_jour(&chemin), "bus");
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].id, bilan.session);
        assert_eq!(sessions[0].etat, EtatSession::Close);
        assert_eq!(sessions[0].compteurs, Some(bilan.compteurs));
        effacer(&chemin);
    }

    #[tokio::test]
    async fn reglage_sans_tentative_est_refuse() {
        let chemin = chemin_test("cap-reglage");
        effacer(&chemin);
        let (_tx, rx) = canal::<CanFrame>(4);
        let reglages = ReglagesCapture {
            niveau: Niveau::Strict,
            tentatives: 0,
            retention: None,
        };
        let r = enregistrer(chemin.clone(), "bus", reglages, rx).await;
        assert!(matches!(r, Err(ErreurCapture::Reglage(_))));
        assert!(!du_jour(&chemin).exists());
    }

    /// File de 2 et 5 trames d'un coup : 3 sautées avant la lecture.
    fn flux_en_retard() -> broadcast::Receiver<CanFrame> {
        let (tx, rx) = canal::<CanFrame>(2);
        for i in 1..=5 {
            tx.send(trame(i)).unwrap();
        }
        rx
    }

    #[tokio::test]
    async fn telemetrie_ecrit_un_trou_pour_un_abonne_lent() {
        let chemin = chemin_test("cap-lent");
        effacer(&chemin);
        let bilan = enregistrer(chemin.clone(), "bus", telemetrie(), flux_en_retard())
            .await
            .unwrap();
        assert_eq!(
            (
                bilan.compteurs.observees,
                bilan.compteurs.commitees,
                bilan.compteurs.perdues
            ),
            (5, 2, 3)
        );
        assert_eq!((bilan.etat, bilan.trous), (EtatSession::Close, 1));
        assert!(!bilan.complet());
        let trous = trous_de(&du_jour(&chemin), "bus");
        assert_eq!(trous.len(), 1);
        assert_eq!(
            (trous[0].cause, trous[0].nombre),
            (Cause::AbonneLent, Some(3))
        );
        effacer(&chemin);
    }

    #[tokio::test]
    async fn strict_echoue_a_la_premiere_perte() {
        let chemin = chemin_test("cap-strict");
        effacer(&chemin);
        let r = enregistrer(chemin.clone(), "bus", strict(1), flux_en_retard()).await;
        let Err(ErreurCapture::Perte { cause, bilan }) = r else {
            panic!("une perte stricte doit échouer : {r:?}");
        };
        assert_eq!(cause, Cause::AbonneLent);
        assert_eq!(bilan.etat, EtatSession::Echouee);
        assert!(!bilan.fin_incomplete);
        let sessions = sessions_de(&du_jour(&chemin), "bus");
        assert_eq!(sessions[0].etat, EtatSession::Echouee);
        let trous = trous_de(&du_jour(&chemin), "bus");
        assert_eq!((trous.len(), trous[0].cause), (1, Cause::AbonneLent));
        effacer(&chemin);
    }

    /// Range des réceptions dans un lot, comme la capture, puis l'écrit par un `Ecrivain` d'essai.
    fn ecrire_receptions(ec: &mut Ecrivain, recus: Vec<Recu>) {
        let (mut lot, mut lecture, mut premiere) = (Vec::new(), true, None);
        for r in recus {
            accueillir(r, &mut lot, false, &mut lecture, &mut premiere);
        }
        assert_eq!(ec.ecrire(&lot), None);
    }

    #[test]
    fn trou_est_place_apres_la_bonne_trame() {
        let base = chemin_test("cap-place");
        let mut ec = ecrivain_ouvert(&base);
        let h = maintenant_us();
        // Une perte `abonne_lent` (retard) entre la deuxième et la troisième trame.
        ecrire_receptions(
            &mut ec,
            vec![
                Recu::Trame(h + 1, None, trame(1)),
                Recu::Trame(h + 2, None, trame(2)),
                Recu::Retard(1, h + 3),
                Recu::Trame(h + 4, None, trame(3)),
            ],
        );
        ec.terminer(false);
        let j = Journal::ouvrir_lecture(du_jour(&base)).unwrap();
        let octets: Vec<u8> = j
            .lire("bus")
            .unwrap()
            .iter()
            .map(|e| e.trame.data()[0])
            .collect();
        assert_eq!(octets, vec![1, 2, 3]);
        let ids: Vec<i64> = j
            .conn
            .prepare("SELECT id FROM trames ORDER BY id")
            .unwrap()
            .query_map([], |l| l.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        let trous = trous_de(&du_jour(&base), "bus");
        assert_eq!(trous.len(), 1);
        assert_eq!(trous[0].cause, Cause::AbonneLent);
        assert_eq!(trous[0].apres_trame, Some(ids[1]));
        effacer(&base);
    }

    #[test]
    fn pertes_consecutives_de_meme_cause_fusionnent() {
        let base = chemin_test("cap-fusion");
        let mut ec = ecrivain_ouvert(&base);
        let h = maintenant_us();
        ecrire_receptions(
            &mut ec,
            vec![Recu::Retard(1, h + 1), Recu::Retard(1, h + 2)],
        );
        ec.terminer(false);
        let trous = trous_de(&du_jour(&base), "bus");
        assert_eq!(trous.len(), 1);
        assert_eq!(trous[0].nombre, Some(2));
        // Même règle sur le lot lui-même ; une autre cause ne fusionne pas.
        let mut lot = Vec::new();
        noter_perte(&mut lot, Cause::AbonneLent, 2, 10);
        noter_perte(&mut lot, Cause::AbonneLent, 3, 20);
        noter_perte(&mut lot, Cause::EcritureEchec, 1, 30);
        assert_eq!(lot.len(), 2);
        assert!(
            matches!(lot[0], Element::Perte(m) if m.nombre == 5 && m.debut_us == 10 && m.fin_us == 20)
        );
        effacer(&base);
    }

    /// Prépare le fichier du jour avec un déclencheur sur `table`.
    fn jour_piege(chemin: &Path, table: &str) {
        effacer(chemin);
        drop(Journal::ouvrir(du_jour(chemin)).unwrap());
        piege(&du_jour(chemin), table);
    }

    #[tokio::test]
    async fn telemetrie_continue_apres_une_ecriture_en_echec() {
        let chemin = chemin_test("cap-echec");
        jour_piege(&chemin, "trames");
        let (tx, rx) = canal::<CanFrame>(16);
        tx.send(trame(1)).unwrap();
        tx.send(trame(2)).unwrap();
        drop(tx);
        let bilan = enregistrer(chemin.clone(), "bus", telemetrie(), rx)
            .await
            .unwrap();
        assert_eq!(bilan.etat, EtatSession::Close);
        assert!(!bilan.complet());
        assert_eq!(bilan.compteurs.perdues, 2);
        let trous = trous_de(&du_jour(&chemin), "bus");
        assert!(trous.iter().all(|t| t.cause == Cause::EcritureEchec));
        assert_eq!(trous.iter().filter_map(|t| t.nombre).sum::<u64>(), 2);
        assert_eq!(bilan.trous, trous.len() as u64);
        effacer(&chemin);
    }

    #[tokio::test]
    async fn strict_reessaie_puis_echoue() {
        let chemin = chemin_test("cap-essais");
        jour_piege(&chemin, "trames");
        let (tx, rx) = canal::<CanFrame>(16);
        tx.send(trame(1)).unwrap();
        drop(tx);
        let r = enregistrer(chemin.clone(), "bus", strict(3), rx).await;
        let Err(ErreurCapture::Perte { cause, bilan }) = r else {
            panic!("l'échec d'écriture strict doit échouer : {r:?}");
        };
        assert_eq!(cause, Cause::EcritureEchec);
        assert_eq!(bilan.etat, EtatSession::Echouee);
        assert_eq!(
            sessions_de(&du_jour(&chemin), "bus")[0].etat,
            EtatSession::Echouee
        );
        effacer(&chemin);
    }

    /// Repli prévu par le cahier : une base occupée ou pleine ne s'injecte pas sans attendre 5 s,
    /// on teste donc la conversion d'erreur en cause, que `enregistrer` applique à chaque échec.
    #[test]
    fn base_occupee_et_disque_plein_ont_leur_cause() {
        assert_eq!(cause_de(&ErreurJournal::Occupee), Cause::BaseOccupee);
        assert_eq!(cause_de(&ErreurJournal::Plein), Cause::DisquePlein);
        assert_eq!(
            cause_de(&ErreurJournal::Base("x".into())),
            Cause::EcritureEchec
        );
    }

    #[tokio::test]
    async fn trou_non_ecrivable_laisse_la_session_ouverte() {
        let chemin = chemin_test("cap-trou-perdu");
        jour_piege(&chemin, "trous");
        // File de 1, deux envois : une trame sautée (`abonne_lent`), une écrite.
        let (tx, rx) = canal::<CanFrame>(1);
        tx.send(trame(1)).unwrap();
        tx.send(trame(2)).unwrap();
        drop(tx);
        let bilan = enregistrer(chemin.clone(), "bus", telemetrie(), rx)
            .await
            .unwrap();
        assert!(bilan.fin_incomplete);
        assert_eq!(bilan.etat, EtatSession::Ouverte);
        assert_eq!(bilan.trous, 0);
        assert_eq!(bilan.compteurs.perdues, 1);
        assert_eq!(
            sessions_de(&du_jour(&chemin), "bus")[0].etat,
            EtatSession::Ouverte
        );
        effacer(&chemin);
    }

    #[tokio::test]
    async fn strict_avec_trou_non_ecrivable_laisse_la_session_ouverte() {
        let chemin = chemin_test("cap-strict-trou");
        jour_piege(&chemin, "trous");
        let r = enregistrer(chemin.clone(), "bus", strict(1), flux_en_retard()).await;
        let Err(ErreurCapture::Perte { cause, bilan }) = r else {
            panic!("une perte stricte doit échouer : {r:?}");
        };
        assert_eq!(cause, Cause::AbonneLent);
        assert!(bilan.fin_incomplete);
        assert_eq!(bilan.etat, EtatSession::Ouverte);
        assert_eq!(
            sessions_de(&du_jour(&chemin), "bus")[0].etat,
            EtatSession::Ouverte
        );
        effacer(&chemin);
    }

    #[test]
    fn trou_en_attente_s_ecrit_quand_la_panne_cesse() {
        let chemin = chemin_test("cap-attente");
        effacer(&chemin);
        let mut ec = demarrer(&chemin, "bus", telemetrie()).unwrap();
        piege(&du_jour(&chemin), "trous");
        let maintenant = maintenant_us();
        let perte = Element::Perte(Marque {
            cause: Cause::AbonneLent,
            nombre: 4,
            inconnu: false,
            debut_us: maintenant,
            fin_us: maintenant,
        });
        ec.ecrire(&[perte, perte]);
        // Une seule entrée par cause, fusionnée.
        assert_eq!(ec.suivi.attente.len(), 1);
        assert_eq!(ec.suivi.attente[0].nombre, 8);
        assert_eq!(ec.suivi.trous, 0);
        Connection::open(du_jour(&chemin))
            .unwrap()
            .execute_batch("DROP TRIGGER panne;")
            .unwrap();
        ec.ecrire(&[]);
        assert!(ec.suivi.attente.is_empty());
        assert_eq!(ec.suivi.trous, 1);
        ec.terminer(false);
        let trous = trous_de(&du_jour(&chemin), "bus");
        assert_eq!((trous.len(), trous[0].nombre), (1, Some(8)));
        effacer(&chemin);
    }

    #[tokio::test]
    async fn panique_d_ecriture_est_comptee_et_marquee() {
        let chemin = chemin_test("cap-panique");
        effacer(&chemin);
        let (tx, rx) = canal::<CanFrame>(16);
        tx.send(trame(1)).unwrap();
        tx.send(trame(2)).unwrap();
        drop(tx);
        let r = enregistrer(chemin.clone(), "panique-ecriture", telemetrie(), rx).await;
        let Err(ErreurCapture::Perte { cause, bilan }) = r else {
            panic!("une panique d'écriture doit échouer : {r:?}");
        };
        assert_eq!(cause, Cause::PaniqueEcriture);
        assert_eq!(bilan.etat, EtatSession::Echouee);
        assert_eq!(
            (
                bilan.compteurs.observees,
                bilan.compteurs.commitees,
                bilan.compteurs.perdues
            ),
            (2, 0, 2)
        );
        let trous = trous_de(&du_jour(&chemin), "panique-ecriture");
        assert_eq!(trous.len(), 1);
        assert_eq!(
            (trous[0].cause, trous[0].nombre),
            (Cause::PaniqueEcriture, Some(2))
        );
        let sessions = sessions_de(&du_jour(&chemin), "panique-ecriture");
        assert_eq!(sessions[0].etat, EtatSession::Echouee);
        effacer(&chemin);
    }

    /// Capture vide sur un flux déjà fermé.
    async fn capture_vide(chemin: &Path, reglages: ReglagesCapture) -> BilanCapture {
        let (tx, rx) = canal::<CanFrame>(4);
        drop(tx);
        enregistrer(chemin.to_path_buf(), "bus", reglages, rx)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn session_restee_ouverte_devient_interrompue_au_demarrage() {
        let chemin = chemin_test("cap-reprise");
        effacer(&chemin);
        let ancienne = {
            let mut j = Journal::ouvrir(du_jour(&chemin)).unwrap();
            j.ouvrir_session("bus", Niveau::Telemetrie, 1_000).unwrap()
        };
        let bilan = capture_vide(&chemin, telemetrie()).await;
        let sessions = sessions_de(&du_jour(&chemin), "bus");
        assert_eq!(sessions.len(), 2);
        assert_eq!(
            (sessions[0].id, sessions[0].etat),
            (ancienne, EtatSession::Interrompue)
        );
        assert_eq!(
            (sessions[1].id, sessions[1].etat),
            (bilan.session, EtatSession::Close)
        );
        let trous = trous_de(&du_jour(&chemin), "bus");
        assert_eq!((trous.len(), trous[0].cause), (1, Cause::ArretNonPropre));
        assert_eq!(trous[0].session, ancienne);
        effacer(&chemin);
    }

    #[tokio::test]
    async fn session_echouee_donne_un_trou_relance() {
        let chemin = chemin_test("cap-relance");
        effacer(&chemin);
        let r = enregistrer(chemin.clone(), "bus", strict(1), flux_en_retard()).await;
        assert!(matches!(r, Err(ErreurCapture::Perte { .. })));
        let bilan = capture_vide(&chemin, strict(1)).await;
        assert_eq!(bilan.trous, 1);
        let trous = trous_de(&du_jour(&chemin), "bus");
        let relance = trous.iter().find(|t| t.cause == Cause::Relance).unwrap();
        assert_eq!((relance.session, relance.nombre), (bilan.session, None));
        assert!(bilan.complet());
        effacer(&chemin);
    }

    #[tokio::test]
    async fn reprise_dans_un_fichier_d_un_jour_passe() {
        let chemin = chemin_test("cap-jour-passe");
        effacer(&chemin);
        let passe = fichier_du_jour(&chemin, jour_de(maintenant_us()) - 3);
        effacer(&passe);
        let ancienne = {
            let mut j = Journal::ouvrir(&passe).unwrap();
            j.ouvrir_session("bus", Niveau::Strict, 1_000).unwrap()
        };
        capture_vide(&chemin, telemetrie()).await;
        let sessions = sessions_de(&passe, "bus");
        assert_eq!(
            (sessions[0].id, sessions[0].etat),
            (ancienne, EtatSession::Interrompue)
        );
        assert_eq!(mode_brut(&passe), "delete");
        effacer(&passe);
        effacer(&chemin);
    }

    #[tokio::test]
    async fn demarrage_fusionne_les_wal_des_jours_passes() {
        let chemin = chemin_test("cap-wal");
        let source = chemin_test("cap-wal-src");
        effacer(&chemin);
        let passe = fichier_du_jour(&chemin, 0);
        effacer(&passe);
        fichier_avec_wal(&source, &passe, 1);
        assert!(passe.with_extension("db-wal").exists());
        let bilan = capture_vide(&chemin, telemetrie()).await;
        assert_eq!(bilan.fusions_en_echec, 0);
        assert!(!passe.with_extension("db-wal").exists());
        effacer(&passe);
        effacer(&chemin);
    }

    #[test]
    fn changement_de_jour_clot_et_rouvre_une_session() {
        let base = chemin_test("cap-jours");
        let jours = [fichier_du_jour(&base, 0), fichier_du_jour(&base, 1)];
        for f in &jours {
            effacer(f);
        }
        let mut ec = ecrivain(&base);
        let lot = [
            Element::Trame(1_000, None, trame(1)),
            Element::Trame(86_400_000_005, None, trame(2)),
            Element::Perte(Marque {
                cause: Cause::AbonneLent,
                nombre: 2,
                inconnu: false,
                debut_us: 86_400_000_010,
                fin_us: 86_400_000_010,
            }),
        ];
        assert_eq!(ec.ecrire(&lot), None);
        ec.terminer(false);
        let bilan = ec.suivi.bilan();
        assert_eq!(
            (
                bilan.compteurs.observees,
                bilan.compteurs.commitees,
                bilan.compteurs.perdues
            ),
            (4, 2, 2)
        );
        let (s0, s1) = (sessions_de(&jours[0], "bus"), sessions_de(&jours[1], "bus"));
        assert_eq!((s0.len(), s1.len()), (1, 1));
        assert_eq!(
            (s0[0].etat, s1[0].etat),
            (EtatSession::Close, EtatSession::Close)
        );
        assert_eq!(
            s0[0]
                .compteurs
                .map(|c| (c.observees, c.commitees, c.perdues)),
            Some((1, 1, 0))
        );
        assert_eq!(
            s1[0]
                .compteurs
                .map(|c| (c.observees, c.commitees, c.perdues)),
            Some((3, 1, 2))
        );
        assert_eq!(bilan.session, s1[0].id);
        for f in &jours {
            effacer(f);
        }
    }

    #[tokio::test]
    async fn invariant_des_compteurs() {
        let chemin = chemin_test("cap-invariant");
        effacer(&chemin);
        let (tx, rx) = canal::<CanFrame>(4);
        // 8 envois dans une file de 4 : 4 sautés, 4 écrites (la dernière est une FD, écrite aussi).
        for i in 1..=7 {
            tx.send(trame(i)).unwrap();
        }
        tx.send(fd(9)).unwrap();
        drop(tx);
        let bilan = enregistrer(chemin.clone(), "bus", telemetrie(), rx)
            .await
            .unwrap();
        let c = bilan.compteurs;
        assert_eq!(c.observees, 8);
        assert_eq!(c.observees, c.commitees + c.perdues);
        assert_eq!((c.commitees, c.perdues), (4, 4));
        effacer(&chemin);
    }

    /// Repli prévu par le cahier : la sortie d'erreur n'est pas capturable simplement, on teste
    /// les transitions de panne que `enregistrer` utilise pour décider de loguer.
    #[test]
    fn un_log_par_panne() {
        let mut suivi = Suivi::neuf();
        let entrees = (0..5).filter(|_| suivi.entrer_en_panne(3)).count();
        assert_eq!(entrees, 1);
        assert_eq!(suivi.sortir_de_panne(), Some(15));
        assert_eq!(suivi.sortir_de_panne(), None);
        // Une nouvelle série logue de nouveau à son entrée.
        assert!(suivi.entrer_en_panne(1));
    }

    // ---- Rejeu : bilan, corruption, jours manquants, échéances absolues ----

    const JOUR_US: i64 = 86_400_000_000;

    /// Écrit un fichier du jour numéro `jour` : `(décalage en µs dans le jour, octet)`.
    fn ecrire_jour(chemin: &Path, jour: i64, trames: &[(i64, u8)]) {
        let lot: Vec<(i64, CanFrame)> = trames
            .iter()
            .map(|&(dec, o)| (jour * JOUR_US + dec, trame(o)))
            .collect();
        let mut j = Journal::ouvrir(fichier_du_jour(chemin, jour)).unwrap();
        j.ecrire_lot("bus", &lot).unwrap();
        // Hors WAL, comme `enregistrer` le laisse : une lecture seule ne crée alors aucun annexe.
        finir(j).unwrap();
    }

    /// Efface les fichiers des jours donnés, avec leurs annexes.
    fn effacer_jours(chemin: &Path, jours: &[i64]) {
        for &j in jours {
            let f = fichier_du_jour(chemin, j);
            for ext in ["db", "db-wal", "db-shm"] {
                let _ = std::fs::remove_file(f.with_extension(ext));
            }
        }
    }

    /// Rejoue avec le facteur donné et rend le bilan et les trames reçues.
    async fn rejouer_et_lire(chemin: &Path, facteur: f64) -> (BilanRejeu, Vec<CanFrame>) {
        let (sortie, mut lecteur) = canal::<CanFrame>(64);
        let bilan = rejouer(chemin.to_path_buf(), "bus", reglages_rejeu(facteur), sortie)
            .await
            .unwrap();
        let mut recues = Vec::new();
        while let Some(t) = suivant(&mut lecteur).await {
            recues.push(t);
        }
        (bilan, recues)
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_complet_rend_un_bilan_complet() {
        let chemin = chemin_test("bilan-complet");
        effacer_jours(&chemin, &[0, 1]);
        ecrire_jour(&chemin, 0, &[(1_000, 1), (2_000, 2)]);
        ecrire_jour(&chemin, 1, &[(1_000, 3)]);
        let (bilan, recues) = rejouer_et_lire(&chemin, 1.0).await;
        effacer_jours(&chemin, &[0, 1]);
        assert_eq!(recues, vec![trame(1), trame(2), trame(3)]);
        assert_eq!(bilan.rejouees, 3);
        assert_eq!(bilan.fichiers_lus, 2);
        assert!(bilan.complet(), "{bilan:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_passe_au_fichier_suivant_apres_un_fichier_abime() {
        let chemin = chemin_test("fichier-abime");
        effacer_jours(&chemin, &[0, 1, 2]);
        ecrire_jour(&chemin, 0, &[(1_000, 1)]);
        std::fs::write(fichier_du_jour(&chemin, 1), vec![0xABu8; 4096]).unwrap();
        ecrire_jour(&chemin, 2, &[(1_000, 3)]);
        let (bilan, recues) = rejouer_et_lire(&chemin, 1.0).await;
        effacer_jours(&chemin, &[0, 1, 2]);
        assert_eq!(recues, vec![trame(1), trame(3)]);
        assert_eq!(bilan.fichiers_abimes, vec![fichier_du_jour(&chemin, 1)]);
        assert!(!bilan.complet());
    }

    #[tokio::test(start_paused = true)]
    async fn ligne_abimee_au_milieu_garde_le_debut_du_fichier() {
        let chemin = chemin_test("ligne-milieu");
        effacer_jours(&chemin, &[0, 1]);
        {
            let mut j = Journal::ouvrir(fichier_du_jour(&chemin, 0)).unwrap();
            j.ecrire_lot("bus", &[(1_000, trame(1))]).unwrap();
            j.conn
                .execute(
                    "INSERT INTO trames (flux, horodatage_us, can_id, etendu, donnees)
                     VALUES ('bus', 2000, 2048, 0, x'')",
                    [],
                )
                .unwrap();
            j.ecrire_lot("bus", &[(3_000, trame(3))]).unwrap();
        }
        ecrire_jour(&chemin, 1, &[(1_000, 4)]);
        let (bilan, recues) = rejouer_et_lire(&chemin, 1.0).await;
        effacer_jours(&chemin, &[0, 1]);
        assert_eq!(recues, vec![trame(1), trame(4)]);
        assert_eq!(bilan.fichiers_abimes, vec![fichier_du_jour(&chemin, 0)]);
        assert_eq!(bilan.fichiers_lus, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn bilan_compte_les_trous() {
        let chemin = chemin_test("trous");
        effacer_jours(&chemin, &[0]);
        {
            let mut j = Journal::ouvrir(fichier_du_jour(&chemin, 0)).unwrap();
            j.ecrire_lot("bus", &[(1_000, trame(1))]).unwrap();
            let session = j.ouvrir_session("bus", Niveau::Telemetrie, 1).unwrap();
            for nombre in [Some(7), None] {
                j.ecrire_trou(&Trou {
                    session,
                    flux: "bus".into(),
                    apres_trame: Some(1),
                    debut_us: 10,
                    fin_us: 20,
                    nombre,
                    cause: Cause::AbonneLent,
                })
                .unwrap();
            }
        }
        let (bilan, recues) = rejouer_et_lire(&chemin, 1.0).await;
        effacer_jours(&chemin, &[0]);
        assert_eq!(recues.len(), 1);
        assert_eq!(bilan.trous, 2);
        assert_eq!(bilan.perdues_connues, 7);
        assert_eq!(bilan.trous_de_nombre_inconnu, 1);
        assert!(!bilan.complet());
    }

    #[tokio::test(start_paused = true)]
    async fn fichier_v0_est_signale() {
        let chemin = chemin_test("signale-v0");
        effacer_jours(&chemin, &[0]);
        let fichier = fichier_du_jour(&chemin, 0);
        fichier_v0(&fichier);
        let (bilan, recues) = rejouer_et_lire(&chemin, 1.0).await;
        let version = version_brute(&fichier);
        effacer_jours(&chemin, &[0]);
        assert_eq!(recues.len(), 1);
        assert_eq!(bilan.fichiers_v0, 1);
        assert!(!bilan.complet());
        assert_eq!(version, 0, "le rejeu ne migre pas");
    }

    #[tokio::test(start_paused = true)]
    async fn jour_manquant_est_compte() {
        for (nom, jours, attendu) in [("manque-1-3", [1, 3], 1), ("manque-1-2", [1, 2], 0)] {
            let chemin = chemin_test(nom);
            effacer_jours(&chemin, &jours);
            for j in jours {
                ecrire_jour(&chemin, j, &[(1_000, 1)]);
            }
            let (bilan, _) = rejouer_et_lire(&chemin, 1.0).await;
            effacer_jours(&chemin, &jours);
            assert_eq!(bilan.jours_manquants, attendu, "{nom}");
            assert_eq!(bilan.complet(), attendu == 0, "{nom}");
        }
    }

    #[test]
    fn numero_de_jour_est_l_inverse_de_la_date() {
        for jour in -100_000..100_000i64 {
            let (a, m, d) = date_du_jour(jour);
            assert_eq!(numero_du_jour(a, m, d), jour, "{a}-{m}-{d}");
        }
        // 29 février d'une année bissextile, et un jour avant 1970.
        assert_eq!(numero_du_jour(2000, 2, 29), 11_016);
        assert_eq!(numero_du_jour(2024, 2, 29) + 1, numero_du_jour(2024, 3, 1));
        assert_eq!(numero_du_jour(1969, 12, 31), -1);
        // Le jour se lit dans le nom du fichier.
        let fichier = fichier_du_jour(Path::new("x/bus.db"), 11_016);
        assert_eq!(jour_du_fichier(&fichier), Some(11_016));
    }

    #[tokio::test(start_paused = true)]
    async fn fichier_avec_wal_est_signale() {
        let chemin = chemin_test("signale-wal");
        let source = chemin_test("signale-wal-src");
        effacer_jours(&chemin, &[0]);
        let fichier = fichier_du_jour(&chemin, 0);
        fichier_avec_wal(&source, &fichier, 9);
        let (bilan, _) = rejouer_et_lire(&chemin, 1.0).await;
        effacer_jours(&chemin, &[0]);
        assert_eq!(bilan.fichiers_en_wal, vec![fichier]);
        assert!(!bilan.complet());
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_ne_cree_ni_ne_modifie_rien() {
        let dossier =
            std::env::temp_dir().join(format!("journal-test-{}-lecture", std::process::id()));
        let _ = std::fs::remove_dir_all(&dossier);
        std::fs::create_dir_all(&dossier).unwrap();
        let chemin = dossier.join("bus.db");
        ecrire_jour(&chemin, 0, &[(1_000, 1), (2_000, 2)]);
        ecrire_jour(&chemin, 1, &[(1_000, 3)]);
        let etat = |d: &Path| {
            let mut v: Vec<_> = std::fs::read_dir(d)
                .unwrap()
                .map(|e| {
                    let e = e.unwrap();
                    let m = e.metadata().unwrap();
                    (e.file_name(), m.len(), m.modified().unwrap())
                })
                .collect();
            v.sort();
            v
        };
        let avant = etat(&dossier);
        let (bilan, _) = rejouer_et_lire(&chemin, 1.0).await;
        let apres = etat(&dossier);
        let _ = std::fs::remove_dir_all(&dossier);
        assert_eq!(bilan.rejouees, 3);
        assert_eq!(avant, apres);
    }

    /// Reçoit les trames dans une tâche et note l'instant de chaque réception.
    fn noter_les_instants(
        mut lecteur: broadcast::Receiver<CanFrame>,
    ) -> JoinHandle<Vec<tokio::time::Instant>> {
        tokio::spawn(async move {
            let mut instants = Vec::new();
            while suivant(&mut lecteur).await.is_some() {
                instants.push(tokio::time::Instant::now());
            }
            instants
        })
    }

    #[tokio::test(start_paused = true)]
    async fn delais_sans_derive_cumulee() {
        let chemin = chemin_test("sans-derive");
        effacer_jours(&chemin, &[0]);
        let ecarts_ms = [100u64, 250, 50, 700, 1];
        let mut dec = 1_000i64;
        let mut trames = vec![(dec, 0u8)];
        for (i, e) in ecarts_ms.iter().enumerate() {
            dec += *e as i64 * 1_000;
            trames.push((dec, i as u8 + 1));
        }
        ecrire_jour(&chemin, 0, &trames);
        let (sortie, lecteur) = canal::<CanFrame>(64);
        let suivi = noter_les_instants(lecteur);
        let depart = tokio::time::Instant::now();
        rejouer(chemin.clone(), "bus", reglages_rejeu(1.0), sortie)
            .await
            .unwrap();
        let instants = suivi.await.unwrap();
        effacer_jours(&chemin, &[0]);
        assert_eq!(instants.len(), 6);
        let mut cumul = Duration::ZERO;
        assert_eq!(instants[0], depart);
        for (i, e) in ecarts_ms.iter().enumerate() {
            cumul += Duration::from_millis(*e);
            assert_eq!(instants[i + 1], depart + cumul, "trame {}", i + 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn ecart_plafonne_par_le_reglage() {
        let chemin = chemin_test("plafond-reglage");
        effacer_jours(&chemin, &[0]);
        ecrire_jour(&chemin, 0, &[(1_000, 1), (3_601_000_000, 2)]);
        let (sortie, _lecteur) = canal::<CanFrame>(16);
        let reglages = ReglagesRejeu {
            facteur: 1.0,
            ecart_max: Duration::from_secs(1),
        };
        let debut = tokio::time::Instant::now();
        rejouer(chemin.clone(), "bus", reglages, sortie)
            .await
            .unwrap();
        effacer_jours(&chemin, &[0]);
        assert_eq!(debut.elapsed(), Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn facteur_accelere() {
        let chemin = chemin_test("facteur-2");
        effacer_jours(&chemin, &[0]);
        ecrire_jour(&chemin, 0, &[(0, 1), (1_000_000, 2), (4_000_000, 3)]);
        let (sortie, _lecteur) = canal::<CanFrame>(16);
        let debut = tokio::time::Instant::now();
        rejouer(chemin.clone(), "bus", reglages_rejeu(2.0), sortie)
            .await
            .unwrap();
        effacer_jours(&chemin, &[0]);
        assert_eq!(debut.elapsed(), Duration::from_millis(2_000));
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_interrompu_si_personne_n_ecoute() {
        let chemin = chemin_test("interrompu");
        effacer_jours(&chemin, &[0]);
        ecrire_jour(&chemin, 0, &[(1_000_000, 1), (3_000_000, 2)]);
        let (sortie, lecteur) = canal::<CanFrame>(16);
        drop(lecteur);
        let debut = tokio::time::Instant::now();
        let bilan = rejouer(chemin.clone(), "bus", reglages_rejeu(1.0), sortie)
            .await
            .unwrap();
        effacer_jours(&chemin, &[0]);
        assert!(bilan.interrompu);
        assert_eq!(bilan.rejouees, 0);
        assert!(!bilan.complet());
        assert_eq!(debut.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn ordre_suit_l_id_pas_l_horodatage() {
        let chemin = chemin_test("ordre-id");
        effacer_jours(&chemin, &[0]);
        ecrire_jour(&chemin, 0, &[(5_000, 1), (3_000, 2), (1_000, 3)]);
        let (_, recues) = rejouer_et_lire(&chemin, 1.0).await;
        effacer_jours(&chemin, &[0]);
        assert_eq!(recues, vec![trame(1), trame(2), trame(3)]);
    }

    // ---- Capture sur le bus logiciel (D-07b1) ----

    use fluxrust_core::{CanDriver, IdBus, Sens, TrameBus};
    use fluxrust_runtime::{
        ConfigBus, Fabric, NoeudVirtuel, Politique, ReglagesVirtuels, ReseauVirtuel,
    };

    use tokio::time::sleep;

    const MS: Duration = Duration::from_millis(1);
    const UNE_HEURE: Duration = Duration::from_secs(3600);

    /// Un bus sur un réseau virtuel ; `pair` y émet. L'époque est celle d'aujourd'hui : le fichier écrit est `du_jour`.
    struct BancBus {
        fabric: Fabric,
        bus: IdBus,
        horloge: Horloge,
        pair: NoeudVirtuel,
        _reseau: ReseauVirtuel,
    }

    async fn banc_bus(fd: bool, frein: Duration, capacite_reseau: usize) -> BancBus {
        banc_bus_a(maintenant_us(), fd, frein, capacite_reseau).await
    }

    async fn banc_bus_a(epoque: i64, fd: bool, frein: Duration, capacite_reseau: usize) -> BancBus {
        let horloge = Horloge::avec_epoque(epoque);
        let mut fabric = Fabric::new(horloge);
        let reseau =
            ReseauVirtuel::new("essai", 1, ReglagesVirtuels::neutres(capacite_reseau, fd)).unwrap();
        let config = ConfigBus {
            nom: "essai".to_string(),
            backend_id: "x".to_string(),
            fd_autorise: fd,
            capacite_emission: 4,
            delai_frein: frein,
            attente_reconnexion: 10 * MS,
            seuil_degrade: 3,
        };
        let bus = fabric.ajouter_bus(config, reseau.noeud()).await.unwrap();
        BancBus {
            fabric,
            bus,
            horloge,
            pair: reseau.noeud(),
            _reseau: reseau,
        }
    }

    async fn abonner_bus(b: &BancBus, qui: u64, politique: Politique, cap: usize) -> AbonnementCan {
        b.fabric
            .abonner(b.bus, qui, &[], &[], politique, cap, false)
            .await
            .unwrap()
    }

    fn trame_id(id: u32) -> CanFrame {
        CanFrame::new(id, false, &[id as u8]).unwrap()
    }

    /// Les `n` trames déjà là, sans attendre.
    fn releves(abo: &mut AbonnementCan, n: usize) -> Vec<TrameBus> {
        (0..n)
            .map(|_| match abo.suivante_sans_attente() {
                Ok(Some(Livraison::Trame(t))) => t,
                autre => panic!("trame attendue, reçu {autre:?}"),
            })
            .collect()
    }

    fn relu(chemin: &Path) -> Vec<Enregistrement> {
        Journal::ouvrir_lecture(du_jour(chemin))
            .unwrap()
            .lire("bus")
            .unwrap()
    }

    fn compteurs_de(b: &BilanCapture) -> (u64, u64, u64) {
        let c = b.compteurs;
        (c.observees, c.commitees, c.perdues)
    }

    #[tokio::test(start_paused = true)]
    async fn bus_garde_l_horodatage_de_l_enveloppe() {
        let chemin = chemin_test("bus-horodatage");
        effacer(&chemin);
        let mut b = banc_bus(false, Duration::ZERO, 16).await;
        let abo = abonner_bus(&b, 1, Politique::Telemetrie, 16).await;
        let mut temoin = abonner_bus(&b, 2, Politique::Telemetrie, 64).await;
        for i in 1..=3 {
            b.pair.send(trame_id(i)).await.unwrap();
            sleep(10 * MS).await;
        }
        let ref_ = releves(&mut temoin, 3);
        let horloge = b.horloge;
        b.fabric.arreter().await;
        let bilan = enregistrer_bus(
            chemin.clone(),
            "bus",
            telemetrie(),
            horloge,
            abo,
            std::future::pending(),
            UNE_HEURE,
        )
        .await
        .unwrap();
        assert!(bilan.complet());
        assert_eq!(compteurs_de(&bilan), (3, 3, 0));
        assert_eq!(bilan.etat, EtatSession::Close);
        let lues = relu(&chemin);
        let attendues: Vec<i64> = ref_.iter().map(|t| t.horodatage_us).collect();
        assert_eq!(
            lues.iter().map(|e| e.horodatage_us).collect::<Vec<_>>(),
            attendues
        );
        assert_eq!(attendues[1] - attendues[0], 10_000);
        assert_eq!(attendues[2] - attendues[1], 10_000);
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn bus_enregistre_les_trames_recues_et_emises() {
        let chemin = chemin_test("bus-sens");
        effacer(&chemin);
        let mut b = banc_bus(false, Duration::ZERO, 16).await;
        let abo = abonner_bus(&b, 1, Politique::Telemetrie, 16).await;
        let mut temoin = abonner_bus(&b, 2, Politique::Telemetrie, 64).await;
        let em = b.fabric.emetteur(b.bus, 7).unwrap();
        b.pair.send(trame_id(1)).await.unwrap();
        sleep(MS).await;
        em.emettre(trame_id(2), Duration::from_secs(1))
            .await
            .unwrap();
        sleep(MS).await;
        let ref_ = releves(&mut temoin, 2);
        assert_eq!((ref_[0].sens, ref_[1].sens), (Sens::Recue, Sens::Emise));
        let horloge = b.horloge;
        b.fabric.arreter().await;
        let bilan = enregistrer_bus(
            chemin.clone(),
            "bus",
            telemetrie(),
            horloge,
            abo,
            std::future::pending(),
            UNE_HEURE,
        )
        .await
        .unwrap();
        assert_eq!(compteurs_de(&bilan), (2, 2, 0));
        let lues = relu(&chemin);
        assert_eq!(
            lues.iter().map(|e| e.trame).collect::<Vec<_>>(),
            ref_.iter().map(|t| t.trame).collect::<Vec<_>>()
        );
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn bus_perte_en_telemetrie_donne_un_trou_exact() {
        let chemin = chemin_test("bus-perte");
        effacer(&chemin);
        let mut b = banc_bus(false, Duration::ZERO, 16).await;
        let abo = abonner_bus(&b, 1, Politique::Telemetrie, 2).await;
        for i in 1..=5 {
            b.pair.send(trame_id(i)).await.unwrap();
        }
        sleep(MS).await;
        let horloge = b.horloge;
        let epoque = horloge.maintenant_us() - 1_000;
        // Le bus ne compte une perte de télémétrie qu'à la lecture : la capture tourne pendant qu'on relève.
        let capture = tokio::spawn(enregistrer_bus(
            chemin.clone(),
            "bus",
            telemetrie(),
            horloge,
            abo,
            std::future::pending(),
            UNE_HEURE,
        ));
        // Temps simulé : l'horloge en pause n'avance pas tant qu'une tâche bloquante tourne ; ce sommeil
        // ne finit donc qu'une fois la capture au repos, la marque de perte lue.
        sleep(MS).await;
        let du_bus = b.fabric.instantane(b.bus).unwrap().perdues;
        b.fabric.arreter().await;
        let bilan = capture.await.unwrap().unwrap();
        assert_eq!(compteurs_de(&bilan), (5, 2, 3));
        assert_eq!((bilan.trous, bilan.etat), (1, EtatSession::Close));
        assert!(!bilan.complet());
        let trous = trous_de(&du_jour(&chemin), "bus");
        assert_eq!(trous.len(), 1);
        let t = &trous[0];
        assert_eq!(t.cause, Cause::AbonneLent);
        assert_eq!((t.nombre, t.apres_trame), (Some(du_bus), None));
        assert_eq!(du_bus, 3);
        assert_eq!(t.debut_us, t.fin_us);
        assert!(t.debut_us >= epoque && t.debut_us <= horloge.maintenant_us());
        let seqs: Vec<u8> = relu(&chemin).iter().map(|e| e.trame.data()[0]).collect();
        assert_eq!(seqs, vec![4, 5]);
        assert_eq!(
            sessions_de(&du_jour(&chemin), "bus")[0].etat,
            EtatSession::Close
        );
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn bus_niveau_strict_echoue_a_la_perte_signalee() {
        let chemin = chemin_test("bus-strict-perte");
        effacer(&chemin);
        let mut b = banc_bus(false, Duration::ZERO, 16).await;
        let abo = abonner_bus(&b, 1, Politique::Telemetrie, 2).await;
        for i in 1..=5 {
            b.pair.send(trame_id(i)).await.unwrap();
        }
        sleep(MS).await;
        let horloge = b.horloge;
        b.fabric.arreter().await;
        let r = enregistrer_bus(
            chemin.clone(),
            "bus",
            strict(1),
            horloge,
            abo,
            std::future::pending(),
            UNE_HEURE,
        )
        .await;
        let Err(ErreurCapture::Perte { cause, bilan }) = r else {
            panic!("une perte signalée doit échouer en strict : {r:?}");
        };
        assert_eq!(cause, Cause::AbonneLent);
        assert_eq!(compteurs_de(&bilan), (3, 0, 3));
        let trous = trous_de(&du_jour(&chemin), "bus");
        assert_eq!((trous.len(), trous[0].nombre), (1, Some(3)));
        assert_eq!(
            sessions_de(&du_jour(&chemin), "bus")[0].etat,
            EtatSession::Echouee
        );
        effacer(&chemin);
    }

    /// Bus strict sans frein, capacité 2, 3 trames : l'abonnement rend 2 trames puis `Debordement`.
    async fn debordement(
        chemin: &Path,
        reglages: ReglagesCapture,
    ) -> (Vec<TrameBus>, BilanCapture) {
        let mut b = banc_bus(false, Duration::ZERO, 16).await;
        let abo = abonner_bus(&b, 1, Politique::Strict, 2).await;
        let mut temoin = abonner_bus(&b, 2, Politique::Telemetrie, 64).await;
        for i in 1..=3 {
            b.pair.send(trame_id(i)).await.unwrap();
        }
        sleep(MS).await;
        let ref_ = releves(&mut temoin, 3);
        assert_eq!(b.fabric.instantane(b.bus).unwrap().perdues, 1);
        let horloge = b.horloge;
        b.fabric.arreter().await;
        let r = enregistrer_bus(
            chemin.to_path_buf(),
            "bus",
            reglages,
            horloge,
            abo,
            std::future::pending(),
            UNE_HEURE,
        )
        .await;
        let Err(ErreurCapture::Perte { cause, bilan }) = r else {
            panic!("le débordement doit échouer : {r:?}");
        };
        assert_eq!(cause, Cause::AbonneLent);
        (ref_, bilan)
    }

    #[tokio::test(start_paused = true)]
    async fn bus_debordement_echoue_avec_un_trou_de_nombre_inconnu() {
        let chemin = chemin_test("bus-debordement");
        effacer(&chemin);
        let (_, bilan) = debordement(&chemin, strict(1)).await;
        assert_eq!(bilan.etat, EtatSession::Echouee);
        assert_eq!(compteurs_de(&bilan), (3, 2, 1));
        assert_eq!(bilan.trous, 1);
        assert!(!bilan.fin_incomplete);
        let fichier = du_jour(&chemin);
        let trous = trous_de(&fichier, "bus");
        assert_eq!(trous.len(), 1);
        assert_eq!(trous[0].cause, Cause::AbonneLent);
        assert_eq!(trous[0].nombre, None);
        let ids: Vec<i64> = Journal::ouvrir_lecture(&fichier)
            .unwrap()
            .conn
            .prepare("SELECT id FROM trames ORDER BY id")
            .unwrap()
            .query_map([], |l| l.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(ids.len(), 2);
        assert_eq!(trous[0].apres_trame, Some(ids[1]));
        assert_eq!(relu(&chemin).len(), 2);
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn bus_debordement_echoue_aussi_au_niveau_telemetrie() {
        let chemin = chemin_test("bus-debordement-tele");
        effacer(&chemin);
        let (_, bilan) = debordement(&chemin, telemetrie()).await;
        assert_eq!(bilan.etat, EtatSession::Echouee);
        assert_eq!(compteurs_de(&bilan), (3, 2, 1));
        assert_eq!(trous_de(&du_jour(&chemin), "bus")[0].nombre, None);
        assert_eq!(
            sessions_de(&du_jour(&chemin), "bus")[0].etat,
            EtatSession::Echouee
        );
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn bus_strict_avec_frein_ne_perd_rien() {
        let chemin = chemin_test("bus-frein");
        effacer(&chemin);
        let mut b = banc_bus(false, 50 * MS, 64).await;
        let abo = abonner_bus(&b, 1, Politique::Strict, 1).await;
        // Second abonné créé après : il ne reçoit une trame qu'une fois la file stricte servie.
        let mut temoin = abonner_bus(&b, 2, Politique::Telemetrie, 64).await;
        let capture = tokio::spawn(enregistrer_bus(
            chemin.clone(),
            "bus",
            strict(1),
            b.horloge,
            abo,
            std::future::pending(),
            UNE_HEURE,
        ));
        for i in 1..=20 {
            b.pair.send(trame_id(i)).await.unwrap();
        }
        for _ in 0..20 {
            assert!(matches!(temoin.suivante().await, Ok(Livraison::Trame(_))));
        }
        let i = b.fabric.instantane(b.bus).unwrap();
        assert!(i.retardees >= 1, "le frein n'a jamais servi");
        assert_eq!(i.perdues, 0);
        b.fabric.arreter().await;
        let bilan = capture.await.unwrap().unwrap();
        assert!(bilan.complet());
        assert_eq!(compteurs_de(&bilan), (20, 20, 0));
        let ids: Vec<u32> = relu(&chemin).iter().map(|e| e.trame.id()).collect();
        assert_eq!(ids, (1..=20).collect::<Vec<u32>>());
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn bus_enregistre_les_trames_fd_et_distantes() {
        let chemin = chemin_test("bus-fd");
        effacer(&chemin);
        let mut b = banc_bus(true, Duration::ZERO, 16).await;
        let abo = abonner_bus(&b, 1, Politique::Strict, 16).await;
        let lot = [
            trame_id(1),
            CanFrame::new_fd(2, false, &[7; 64], true, true).unwrap(),
            CanFrame::new_remote(3, false, 2).unwrap(),
        ];
        for t in lot {
            b.pair.send(t).await.unwrap();
            sleep(10 * MS).await;
        }
        let horloge = b.horloge;
        b.fabric.arreter().await;
        let bilan = enregistrer_bus(
            chemin.clone(),
            "bus",
            strict(1),
            horloge,
            abo,
            std::future::pending(),
            UNE_HEURE,
        )
        .await
        .unwrap();
        assert!(bilan.complet());
        assert_eq!(compteurs_de(&bilan), (3, 3, 0));
        assert!(trous_de(&du_jour(&chemin), "bus").is_empty());
        let relues: Vec<CanFrame> = relu(&chemin).iter().map(|e| e.trame).collect();
        assert_eq!(relues, lot.to_vec());
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn bus_reglage_sans_tentative_est_refuse() {
        let chemin = chemin_test("bus-reglage");
        effacer(&chemin);
        let b = banc_bus(false, Duration::ZERO, 16).await;
        let abo = abonner_bus(&b, 1, Politique::Telemetrie, 4).await;
        let reglages = ReglagesCapture {
            niveau: Niveau::Telemetrie,
            tentatives: 0,
            retention: None,
        };
        let r = enregistrer_bus(
            chemin.clone(),
            "bus",
            reglages,
            b.horloge,
            abo,
            std::future::pending(),
            UNE_HEURE,
        )
        .await;
        assert!(matches!(r, Err(ErreurCapture::Reglage(_))), "{r:?}");
        assert!(!chemin.exists() && !du_jour(&chemin).exists());
        b.fabric.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn bus_capture_de_plus_d_un_lot_garde_l_ordre() {
        let chemin = chemin_test("bus-gros");
        effacer(&chemin);
        let mut b = banc_bus(false, Duration::ZERO, 1024).await;
        let abo = abonner_bus(&b, 1, Politique::Telemetrie, 1024).await;
        for i in 1..=600 {
            b.pair.send(trame_id(i)).await.unwrap();
        }
        sleep(MS).await;
        assert_eq!(b.fabric.instantane(b.bus).unwrap().recues, 600);
        let horloge = b.horloge;
        b.fabric.arreter().await;
        let bilan = enregistrer_bus(
            chemin.clone(),
            "bus",
            telemetrie(),
            horloge,
            abo,
            std::future::pending(),
            UNE_HEURE,
        )
        .await
        .unwrap();
        assert_eq!(compteurs_de(&bilan), (600, 600, 0));
        let ids: Vec<u32> = relu(&chemin).iter().map(|e| e.trame.id()).collect();
        assert_eq!(ids, (1..=600).collect::<Vec<u32>>());
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn bus_deconnecte_n_invente_aucun_trou() {
        let chemin = chemin_test("bus-coupure");
        effacer(&chemin);
        let mut b = banc_bus(false, Duration::ZERO, 16).await;
        let abo = abonner_bus(&b, 1, Politique::Telemetrie, 16).await;
        let capture = tokio::spawn(enregistrer_bus(
            chemin.clone(),
            "bus",
            telemetrie(),
            b.horloge,
            abo,
            std::future::pending(),
            UNE_HEURE,
        ));
        b.pair.send(trame_id(1)).await.unwrap();
        sleep(MS).await;
        b._reseau.deconnecter();
        sleep(5 * MS).await;
        assert_eq!(
            b.fabric.etat(b.bus),
            Some(fluxrust_runtime::EtatBus::Deconnecte)
        );
        b._reseau.reconnecter();
        sleep(50 * MS).await;
        assert_eq!(b.fabric.etat(b.bus), Some(fluxrust_runtime::EtatBus::Actif));
        b.pair.send(trame_id(2)).await.unwrap();
        sleep(MS).await;
        b.fabric.arreter().await;
        let bilan = capture.await.unwrap().unwrap();
        assert!(bilan.complet());
        assert_eq!(compteurs_de(&bilan), (2, 2, 0));
        assert_eq!(bilan.trous, 0);
        assert!(trous_de(&du_jour(&chemin), "bus").is_empty());
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn bus_trou_de_debordement_est_date_par_l_horloge_du_bus() {
        let chemin = chemin_test("bus-date-debordement");
        effacer(&chemin);
        // Horloge du bus en avance de 5 s sur l'heure système : une date système serait reconnaissable.
        let epoque = maintenant_us() + 5_000_000;
        let mut b = banc_bus_a(epoque, false, Duration::ZERO, 16).await;
        let abo = abonner_bus(&b, 1, Politique::Strict, 2).await;
        for i in 1..=3 {
            b.pair.send(trame_id(i)).await.unwrap();
        }
        sleep(MS).await;
        let horloge = b.horloge;
        b.fabric.arreter().await;
        let r = enregistrer_bus(
            chemin.clone(),
            "bus",
            strict(1),
            horloge,
            abo,
            std::future::pending(),
            UNE_HEURE,
        )
        .await;
        assert!(matches!(r, Err(ErreurCapture::Perte { .. })), "{r:?}");
        let trous = trous_de(&du_jour(&chemin), "bus");
        assert_eq!(trous.len(), 1);
        assert_eq!(trous[0].debut_us, trous[0].fin_us);
        assert!(trous[0].debut_us >= epoque && trous[0].debut_us <= horloge.maintenant_us());
        assert!(trous[0].debut_us > maintenant_us());
        effacer(&chemin);
    }

    #[test]
    fn marque_de_debordement_en_attente_garde_le_nombre_inconnu() {
        let chemin = chemin_test("bus-attente-inconnu");
        effacer(&chemin);
        let mut ec = demarrer(&chemin, "bus", telemetrie()).unwrap();
        piege(&du_jour(&chemin), "trous");
        let maintenant = maintenant_us();
        let perte = |inconnu| {
            Element::Perte(Marque {
                cause: Cause::AbonneLent,
                nombre: 1,
                inconnu,
                debut_us: maintenant,
                fin_us: maintenant,
            })
        };
        // Une marque exacte, puis une de débordement : la fusion en attente garde « inconnu ».
        ec.ecrire(&[perte(false), perte(true)]);
        assert_eq!(ec.suivi.attente.len(), 1);
        assert_eq!(ec.suivi.attente[0].nombre, 2);
        assert!(ec.suivi.attente[0].inconnu);
        Connection::open(du_jour(&chemin))
            .unwrap()
            .execute_batch("DROP TRIGGER panne;")
            .unwrap();
        ec.ecrire(&[]);
        assert_eq!(ec.suivi.trous, 1);
        ec.terminer(true);
        let trous = trous_de(&du_jour(&chemin), "bus");
        assert_eq!((trous.len(), trous[0].nombre), (1, None));
        effacer(&chemin);
    }

    // ---- Panne du bus, arrêt sur signal, rejeu sur le bus (D-07b2) ----

    const POISON: u32 = 0x7FF;

    /// Backend dont `recv` panique sur la trame d'identifiant `POISON` (la tâche du bus tombe).
    struct Fragile(NoeudVirtuel);

    impl CanDriver for Fragile {
        async fn open(&mut self, id: &str) -> Result<(), DriverError> {
            self.0.open(id).await
        }
        async fn send(&mut self, t: CanFrame) -> Result<(), DriverError> {
            self.0.send(t).await
        }
        async fn recv(&mut self) -> Result<CanFrame, DriverError> {
            let t = self.0.recv().await?;
            assert!(t.id() != POISON, "défaut simulé (poison)");
            Ok(t)
        }
        async fn close(&mut self) {
            self.0.close().await;
        }
    }

    /// Bus non relançable dont le backend panique sur `POISON`.
    async fn banc_fragile() -> BancBus {
        let horloge = Horloge::avec_epoque(maintenant_us());
        let mut fabric = Fabric::new(horloge);
        let reseau = ReseauVirtuel::new("essai", 1, ReglagesVirtuels::neutres(16, false)).unwrap();
        let config = ConfigBus {
            nom: "essai".to_string(),
            backend_id: "x".to_string(),
            fd_autorise: false,
            capacite_emission: 4,
            delai_frein: Duration::ZERO,
            attente_reconnexion: 10 * MS,
            seuil_degrade: 3,
        };
        let bus = fabric
            .ajouter_bus(config, Fragile(reseau.noeud()))
            .await
            .unwrap();
        BancBus {
            fabric,
            bus,
            horloge,
            pair: reseau.noeud(),
            _reseau: reseau,
        }
    }

    /// Trames 1 et 2, puis poison : l'abonnement lit les deux trames, puis `Panne`.
    async fn panne(chemin: &Path, reglages: ReglagesCapture, politique: Politique) {
        let mut b = banc_fragile().await;
        let abo = abonner_bus(&b, 1, politique, 16).await;
        for i in [1, 2, POISON] {
            b.pair.send(trame_id(i)).await.unwrap();
            sleep(MS).await;
        }
        assert_eq!(
            b.fabric.etat(b.bus),
            Some(fluxrust_runtime::EtatBus::Arrete)
        );
        let horloge = b.horloge;
        let debut = horloge.maintenant_us();
        let r = enregistrer_bus(
            chemin.to_path_buf(),
            "bus",
            reglages,
            horloge,
            abo,
            std::future::pending(),
            UNE_HEURE,
        )
        .await;
        let Err(ErreurCapture::Perte { cause, bilan }) = r else {
            panic!("la panne du bus doit échouer : {r:?}");
        };
        assert_eq!(cause, Cause::BusEnPanne);
        assert_eq!(compteurs_de(&bilan), (3, 2, 1));
        assert_eq!((bilan.etat, bilan.trous), (EtatSession::Echouee, 1));
        assert!(!bilan.complet());
        let fichier = du_jour(chemin);
        let trous = trous_de(&fichier, "bus");
        assert_eq!(trous.len(), 1);
        let t = &trous[0];
        assert_eq!((t.cause, t.nombre), (Cause::BusEnPanne, None));
        let derniere = Journal::ouvrir_lecture(&fichier)
            .unwrap()
            .derniere_trame("bus")
            .unwrap()
            .map(|(id, _)| id);
        assert!(derniere.is_some());
        assert_eq!(t.apres_trame, derniere);
        assert_eq!(t.debut_us, t.fin_us);
        assert!(t.debut_us >= debut && t.debut_us <= horloge.maintenant_us());
        assert_eq!(relu(chemin).len(), 2);
        assert_eq!(sessions_de(&fichier, "bus")[0].etat, EtatSession::Echouee);
        b.fabric.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn bus_panne_echoue_avec_un_trou_de_nombre_inconnu() {
        let chemin = chemin_test("bus-panne");
        effacer(&chemin);
        panne(&chemin, strict(1), Politique::Strict).await;
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn bus_panne_echoue_aussi_au_niveau_telemetrie() {
        let chemin = chemin_test("bus-panne-tele");
        effacer(&chemin);
        panne(&chemin, telemetrie(), Politique::Telemetrie).await;
        effacer(&chemin);
    }

    /// Lance une capture sur `flux`, laisse passer les trames déjà là, envoie le signal, rend le résultat.
    async fn capture_puis_signal(
        chemin: &Path,
        flux: &'static str,
        reglages: ReglagesCapture,
        n: u32,
    ) -> (BancBus, Result<BilanCapture, ErreurCapture>) {
        let mut b = banc_bus(false, Duration::ZERO, 16).await;
        let politique = match reglages.niveau {
            Niveau::Strict => Politique::Strict,
            Niveau::Telemetrie => Politique::Telemetrie,
        };
        let abo = abonner_bus(&b, 1, politique, 16).await;
        let (signal, recu) = tokio::sync::oneshot::channel::<()>();
        let capture = tokio::spawn(enregistrer_bus(
            chemin.to_path_buf(),
            flux,
            reglages,
            b.horloge,
            abo,
            async move {
                let _ = recu.await;
            },
            UNE_HEURE,
        ));
        for i in 1..=n {
            b.pair.send(trame_id(i)).await.unwrap();
        }
        sleep(MS).await;
        signal.send(()).unwrap();
        // Temps simulé : une capture qui ne finit pas échoue ici au lieu de bloquer.
        let r = tokio::time::timeout(2 * UNE_HEURE, capture)
            .await
            .expect("la capture doit finir sur le signal")
            .unwrap();
        (b, r)
    }

    #[tokio::test(start_paused = true)]
    async fn bus_arret_sur_signal_sort_sans_fermeture_du_bus() {
        let chemin = chemin_test("bus-signal");
        effacer(&chemin);
        let (b, r) = capture_puis_signal(&chemin, "bus", telemetrie(), 3).await;
        let bilan = r.unwrap();
        assert!(bilan.complet());
        assert_eq!(compteurs_de(&bilan), (3, 3, 0));
        assert_eq!(bilan.etat, EtatSession::Close);
        let fichier = du_jour(&chemin);
        assert_eq!(mode_brut(&fichier), "delete");
        assert!(!fichier.with_extension("db-wal").exists());
        assert_eq!(b.fabric.etat(b.bus), Some(fluxrust_runtime::EtatBus::Actif));
        assert_eq!(relu(&chemin).len(), 3);
        b.fabric.arreter().await;
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn bus_arret_sans_trame_clot_une_session_vide() {
        let chemin = chemin_test("bus-signal-vide");
        effacer(&chemin);
        let (b, r) = capture_puis_signal(&chemin, "bus", telemetrie(), 0).await;
        let bilan = r.unwrap();
        assert!(bilan.complet());
        assert_eq!(compteurs_de(&bilan), (0, 0, 0));
        assert_eq!(bilan.etat, EtatSession::Close);
        b.fabric.arreter().await;
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn bus_arret_deja_demande_ecrit_ce_qui_etait_lu() {
        let chemin = chemin_test("bus-signal-deja");
        effacer(&chemin);
        let mut b = banc_bus(false, Duration::ZERO, 16).await;
        let abo = abonner_bus(&b, 1, Politique::Telemetrie, 16).await;
        for i in 1..=3 {
            b.pair.send(trame_id(i)).await.unwrap();
        }
        sleep(MS).await;
        let bilan = tokio::time::timeout(
            2 * UNE_HEURE,
            enregistrer_bus(
                chemin.clone(),
                "bus",
                telemetrie(),
                b.horloge,
                abo,
                std::future::ready(()),
                UNE_HEURE,
            ),
        )
        .await
        .expect("la capture doit finir sur le signal")
        .unwrap();
        assert_eq!(compteurs_de(&bilan), (3, 3, 0));
        assert!(bilan.complet());
        b.fabric.arreter().await;
        effacer(&chemin);
    }

    /// Écrivain prêt à écrire dans `base` (session ouverte) ; les heures sont celles d'aujourd'hui.
    fn ecrivain_ouvert(base: &Path) -> Ecrivain {
        effacer(base);
        match demarrer(base, "bus", telemetrie()) {
            Ok(e) => e,
            Err(e) => panic!("démarrage impossible : {e}"),
        }
    }

    #[test]
    fn ecrivain_apres_le_delai_compte_le_reste() {
        let base = chemin_test("delai-compte");
        let mut ec = ecrivain_ouvert(&base);
        let h = maintenant_us();
        ec.delai_depasse.store(true, Relaxed);
        let lot: Vec<Element> = (1..=3)
            .map(|i| Element::Trame(h + i64::from(i), None, trame_id(i)))
            .collect();
        assert_eq!(ec.ecrire(&lot), Some(Cause::ArretDelai));
        assert_eq!(
            (
                ec.suivi.compteurs.observees,
                ec.suivi.compteurs.commitees,
                ec.suivi.compteurs.perdues
            ),
            (3, 0, 3)
        );
        ec.terminer(false);
        let fichier = du_jour(&base);
        let trous = trous_de(&fichier, "bus");
        assert_eq!(trous.len(), 1);
        let t = &trous[0];
        assert_eq!((t.cause, t.nombre), (Cause::ArretDelai, Some(3)));
        assert_eq!((t.debut_us, t.fin_us), (h + 1, h + 3));
        assert_eq!(sessions_de(&fichier, "bus")[0].etat, EtatSession::Close);
        assert!(Journal::ouvrir_lecture(&fichier)
            .unwrap()
            .lire("bus")
            .unwrap()
            .is_empty());
        effacer(&base);
    }

    #[test]
    fn ecrivain_apres_le_delai_garde_les_autres_trous() {
        let base = chemin_test("delai-trous");
        let mut ec = ecrivain_ouvert(&base);
        let h = maintenant_us();
        ec.delai_depasse.store(true, Relaxed);
        let lot = [
            Element::Trame(h + 1, None, trame_id(1)),
            Element::Perte(Marque {
                cause: Cause::AbonneLent,
                nombre: 2,
                inconnu: false,
                debut_us: h + 2,
                fin_us: h + 2,
            }),
            Element::Trame(h + 3, None, trame_id(3)),
        ];
        assert_eq!(ec.ecrire(&lot), Some(Cause::ArretDelai));
        assert_eq!(
            (
                ec.suivi.compteurs.observees,
                ec.suivi.compteurs.commitees,
                ec.suivi.compteurs.perdues
            ),
            (4, 0, 4)
        );
        ec.terminer(false);
        let causes: Vec<_> = trous_de(&du_jour(&base), "bus")
            .iter()
            .map(|t| (t.cause, t.nombre))
            .collect();
        assert_eq!(
            causes,
            vec![
                (Cause::ArretDelai, Some(1)),
                (Cause::AbonneLent, Some(2)),
                (Cause::ArretDelai, Some(1)),
            ]
        );
        effacer(&base);
    }

    #[test]
    fn ecrivain_sans_delai_depasse_ecrit_tout() {
        let base = chemin_test("delai-baisse");
        let mut ec = ecrivain_ouvert(&base);
        let h = maintenant_us();
        let lot: Vec<Element> = (1..=3)
            .map(|i| Element::Trame(h + i64::from(i), None, trame_id(i)))
            .collect();
        assert_eq!(ec.ecrire(&lot), None);
        assert_eq!(
            (
                ec.suivi.compteurs.observees,
                ec.suivi.compteurs.commitees,
                ec.suivi.compteurs.perdues
            ),
            (3, 3, 0)
        );
        ec.terminer(false);
        assert!(trous_de(&du_jour(&base), "bus").is_empty());
        effacer(&base);
    }

    /// Écriture retenue, délai de 10 ms, 3 trames lues avant le signal (déjà prêt).
    async fn delai_depasse(chemin: &Path, reglages: ReglagesCapture, politique: Politique) {
        let mut b = banc_bus(false, Duration::ZERO, 16).await;
        let abo = abonner_bus(&b, 1, politique, 16).await;
        for i in 1..=3 {
            b.pair.send(trame_id(i)).await.unwrap();
        }
        sleep(MS).await;
        let capture = tokio::spawn(enregistrer_bus(
            chemin.to_path_buf(),
            "ecriture-retenue",
            reglages,
            b.horloge,
            abo,
            std::future::ready(()),
            10 * MS,
        ));
        // L'écriture est bloquée tant que le délai n'est pas levé : l'horloge avance par pas.
        // Borne en temps réel, atteinte seulement si le test échoue (la capture ne finit pas).
        let debut = std::time::Instant::now();
        while debut.elapsed() < Duration::from_secs(20) {
            if capture.is_finished() {
                break;
            }
            tokio::time::advance(10 * MS).await;
            tokio::task::yield_now().await;
        }
        assert!(
            capture.is_finished(),
            "le délai d'arrêt doit lever le drapeau"
        );
        let r = capture.await.unwrap();
        let fichier = du_jour(chemin);
        let trous = trous_de(&fichier, "ecriture-retenue");
        assert_eq!(trous.len(), 1);
        assert_eq!(
            (trous[0].cause, trous[0].nombre),
            (Cause::ArretDelai, Some(3))
        );
        match (reglages.niveau, r) {
            (Niveau::Telemetrie, Ok(bilan)) => {
                assert_eq!(compteurs_de(&bilan), (3, 0, 3));
                assert!(!bilan.complet());
                assert_eq!(bilan.etat, EtatSession::Close);
            }
            (Niveau::Strict, Err(ErreurCapture::Perte { cause, bilan })) => {
                assert_eq!(cause, Cause::ArretDelai);
                assert_eq!(compteurs_de(&bilan), (3, 0, 3));
                assert_eq!(bilan.etat, EtatSession::Echouee);
            }
            (_, r) => panic!("résultat inattendu : {r:?}"),
        }
        let etat = sessions_de(&fichier, "ecriture-retenue")[0].etat;
        assert_eq!(
            etat,
            match reglages.niveau {
                Niveau::Telemetrie => EtatSession::Close,
                Niveau::Strict => EtatSession::Echouee,
            }
        );
        b.fabric.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn bus_delai_d_arret_depasse_donne_un_trou_arret_delai() {
        let chemin = chemin_test("bus-delai");
        effacer(&chemin);
        delai_depasse(&chemin, telemetrie(), Politique::Telemetrie).await;
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn bus_delai_d_arret_depasse_en_strict_echoue() {
        let chemin = chemin_test("bus-delai-strict");
        effacer(&chemin);
        delai_depasse(&chemin, strict(1), Politique::Strict).await;
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn echec_de_la_sortie_du_wal_va_au_bilan_sans_erreur() {
        for reglages in [telemetrie(), strict(1)] {
            let chemin = chemin_test("bus-wal-echec");
            effacer(&chemin);
            let (b, r) = capture_puis_signal(&chemin, "sortie-wal-echec", reglages, 1).await;
            let bilan = r.unwrap();
            assert!(bilan.fin_incomplete);
            assert!(!bilan.complet());
            assert_eq!(bilan.etat, EtatSession::Close);
            assert_eq!(
                sessions_de(&du_jour(&chemin), "sortie-wal-echec")[0].etat,
                EtatSession::Close
            );
            b.fabric.arreter().await;
            effacer(&chemin);
        }
    }

    /// Fichier du jour avec des trames aux heures données (microsecondes).
    fn fichier_de_rejeu(chemin: &Path, heures: &[i64]) {
        let mut j = Journal::ouvrir(du_jour(chemin)).unwrap();
        let lot: Vec<(i64, CanFrame)> = heures
            .iter()
            .enumerate()
            .map(|(i, h)| (*h, trame_id(i as u32 + 1)))
            .collect();
        j.ecrire_lot("bus", &lot).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_bus_emet_dans_l_ordre_avec_les_ecarts() {
        let chemin = chemin_test("rejeu-bus");
        effacer(&chemin);
        fichier_de_rejeu(&chemin, &[1_000_000, 1_100_000, 1_300_000]);
        let mut b = banc_bus(false, Duration::ZERO, 16).await;
        let mut autre = abonner_bus(&b, 2, Politique::Telemetrie, 16).await;
        let emetteur = b.fabric.emetteur(b.bus, 9).unwrap();
        let debut = tokio::time::Instant::now();
        let rejeu = tokio::spawn(rejouer_bus(
            chemin.clone(),
            "bus",
            reglages_rejeu(2.0),
            emetteur,
            UNE_HEURE,
        ));
        let mut recus = Vec::new();
        for _ in 0..3 {
            let t = tokio::time::timeout(UNE_HEURE, b.pair.recv())
                .await
                .expect("trame attendue")
                .unwrap();
            recus.push((t.id(), debut.elapsed()));
        }
        assert_eq!(
            recus,
            vec![(1, Duration::ZERO), (2, 50 * MS), (3, 150 * MS)]
        );
        let bilan = rejeu.await.unwrap().unwrap();
        assert!(bilan.complet());
        assert_eq!((bilan.rejouees, bilan.non_emises), (3, 0));
        let vues = releves(&mut autre, 3);
        assert!(vues.iter().all(|t| t.sens == Sens::Emise));
        b.fabric.arreter().await;
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_bus_compte_les_emissions_refusees_et_continue() {
        let chemin = chemin_test("rejeu-bus-refus");
        effacer(&chemin);
        fichier_de_rejeu(&chemin, &[1_000_000, 1_100_000, 1_200_000]);
        let mut b = banc_bus(false, Duration::ZERO, 16).await;
        let emetteur = b.fabric.emetteur(b.bus, 9).unwrap();
        let bilan = rejouer_bus(
            chemin.clone(),
            "bus",
            reglages_rejeu(1.0),
            emetteur,
            Duration::ZERO,
        )
        .await
        .unwrap();
        assert_eq!((bilan.non_emises, bilan.rejouees), (3, 0));
        assert!(!bilan.complet());
        assert!(!bilan.interrompu);
        assert!(tokio::time::timeout(MS, b.pair.recv()).await.is_err());
        assert_eq!(b.fabric.instantane(b.bus).unwrap().echeances, 3);
        b.fabric.arreter().await;
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_bus_garde_les_ecarts_apres_un_refus() {
        let chemin = chemin_test("rejeu-bus-ecarts");
        effacer(&chemin);
        fichier_de_rejeu(&chemin, &[1_000_000, 1_100_000, 1_200_000]);
        let mut b = banc_bus(false, Duration::ZERO, 16).await;
        b._reseau.deconnecter();
        sleep(MS).await;
        assert_eq!(
            b.fabric.etat(b.bus),
            Some(fluxrust_runtime::EtatBus::Deconnecte)
        );
        let emetteur = b.fabric.emetteur(b.bus, 9).unwrap();
        let debut = tokio::time::Instant::now();
        let rejeu = tokio::spawn(rejouer_bus(
            chemin.clone(),
            "bus",
            reglages_rejeu(1.0),
            emetteur,
            UNE_HEURE,
        ));
        sleep(50 * MS).await;
        b._reseau.reconnecter();
        let mut recus = Vec::new();
        for _ in 0..2 {
            let t = tokio::time::timeout(UNE_HEURE, b.pair.recv())
                .await
                .expect("trame attendue")
                .unwrap();
            recus.push((t.id(), debut.elapsed()));
        }
        assert_eq!(recus, vec![(2, 100 * MS), (3, 200 * MS)]);
        let bilan = rejeu.await.unwrap().unwrap();
        assert_eq!((bilan.rejouees, bilan.non_emises), (2, 1));
        b.fabric.arreter().await;
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_bus_s_arrete_quand_le_bus_est_arrete() {
        let chemin = chemin_test("rejeu-bus-arret");
        effacer(&chemin);
        fichier_de_rejeu(&chemin, &[1_000_000, 2_000_000, 3_000_000]);
        let b = banc_bus(false, Duration::ZERO, 16).await;
        let emetteur = b.fabric.emetteur(b.bus, 9).unwrap();
        b.fabric.arreter().await;
        let debut = tokio::time::Instant::now();
        let bilan = rejouer_bus(
            chemin.clone(),
            "bus",
            reglages_rejeu(1.0),
            emetteur,
            UNE_HEURE,
        )
        .await
        .unwrap();
        assert!(bilan.interrompu);
        assert_eq!((bilan.non_emises, bilan.rejouees), (1, 0));
        assert_eq!(debut.elapsed(), Duration::ZERO);
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_flux_garde_non_emises_a_zero() {
        let chemin = chemin_test("rejeu-flux-zero");
        effacer(&chemin);
        fichier_de_rejeu(&chemin, &[1_000_000, 1_100_000]);
        let (sortie, mut lecteur) = canal::<CanFrame>(16);
        let bilan = rejouer(chemin.clone(), "bus", reglages_rejeu(1.0), sortie)
            .await
            .unwrap();
        assert_eq!((bilan.rejouees, bilan.non_emises), (2, 0));
        assert!(bilan.complet());
        assert_eq!(suivant(&mut lecteur).await, Some(trame_id(1)));
        effacer(&chemin);
    }

    #[test]
    fn ecrivain_ne_refait_aucun_essai_apres_le_delai() {
        let base = chemin_test("delai-sans-essai");
        let mut ec = ecrivain_ouvert(&base);
        ec.reglages = strict(3);
        piege(&du_jour(&base), "trames");
        let groupe = [(maintenant_us(), None, trame_id(1))];
        // Sans délai : les trois essais sont faits.
        assert!(ec.ecrire_groupe(&groupe).is_err());
        assert_eq!(ec.essais_faits, 3);
        // Délai passé : un seul essai, pas de nouvel essai.
        ec.delai_depasse.store(true, Relaxed);
        assert!(ec.ecrire_groupe(&groupe).is_err());
        assert_eq!(ec.essais_faits, 4);
        effacer(&base);
    }

    #[tokio::test(start_paused = true)]
    async fn j1_panne_avant_le_signal_cachee_par_un_lot_plein() {
        let chemin = chemin_test("bus-j1");
        effacer(&chemin);
        let mut b = banc_fragile().await;
        let abo = abonner_bus(&b, 1, Politique::Telemetrie, 1024).await;
        // Plus de trames qu'un lot (LOT = 256), puis le poison : la panne est connue avant le signal.
        for lot in 0..30u32 {
            for i in 1..=10 {
                b.pair.send(trame_id(lot * 10 + i)).await.unwrap();
            }
            sleep(MS).await;
        }
        b.pair.send(trame_id(POISON)).await.unwrap();
        sleep(MS).await;
        let r = enregistrer_bus(
            chemin.clone(),
            "bus",
            telemetrie(),
            b.horloge,
            abo,
            std::future::ready(()),
            UNE_HEURE,
        )
        .await;
        let Err(ErreurCapture::Perte { cause, bilan }) = r else {
            panic!("la panne du bus doit être vue au signal : {r:?}");
        };
        assert_eq!(cause, Cause::BusEnPanne);
        assert_eq!(bilan.etat, EtatSession::Echouee);
        let trous = trous_de(&du_jour(&chemin), "bus");
        assert_eq!(trous.len(), 1, "{trous:?}");
        assert_eq!((trous[0].cause, trous[0].nombre), (Cause::BusEnPanne, None));
        b.fabric.arreter().await;
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_ne_deborde_pas_sur_des_heures_extremes() {
        let chemin = chemin_test("rejeu-extreme");
        effacer(&chemin);
        fichier_de_rejeu(&chemin, &[i64::MIN, i64::MAX]);
        let (sortie, _lecteur) = canal::<CanFrame>(16);
        let bilan = rejouer(chemin.clone(), "bus", reglages_rejeu(1.0), sortie)
            .await
            .unwrap();
        assert_eq!(bilan.rejouees, 2);
        effacer(&chemin);
    }

    // ---- Modules du journal (D-07b3) ----

    use fluxrust_runtime::{
        verifier, Assemblage, Espace, EtatLancement, EtatModule, Inscription, Liaison,
        ModuleALancer, Orchestre, ReglagesRelance, Ressources,
    };
    use std::sync::Mutex;
    use tokio::sync::Notify;

    /// Données d'essai, pas des cibles. `delai_demarrage` et `delai_arret` sont larges : le temps est simulé.
    const B_MOD: Budgets = Budgets {
        file_entree: 64,
        sessions: 2,
        travaux: 4,
        relances: 3,
        fenetre_relances: UNE_HEURE,
        disque_octets: 1 << 20,
    };
    const CAPACITE_MOD: usize = 16;
    static M_ENREG: Manifeste = manifeste_enregistreur(B_MOD, Duration::from_secs(60), UNE_HEURE);
    static M_REJEU: Manifeste = manifeste_rejeu(B_MOD, Duration::from_secs(60), UNE_HEURE);

    /// Le manifeste sans le besoin de capacité `capacite`.
    fn sans(m: &Manifeste, capacite: &str) -> &'static Manifeste {
        let besoins: Vec<Besoin> = m
            .besoins
            .iter()
            .filter(|b| b.capacite != capacite)
            .copied()
            .collect();
        Box::leak(Box::new(Manifeste {
            besoins: Box::leak(besoins.into_boxed_slice()),
            ..*m
        }))
    }

    /// Un module d'essai : manifeste à besoins donnés, budgets de `B_MOD`.
    fn man_essai(id: &'static str, besoins: &'static [Besoin]) -> &'static Manifeste {
        Box::leak(Box::new(Manifeste {
            id,
            besoins,
            ..manifeste_rejeu(B_MOD, Duration::from_secs(60), UNE_HEURE)
        }))
    }

    struct Montage {
        fabric: Arc<Fabric>,
        horloge: Horloge,
        pairs: Vec<NoeudVirtuel>,
        _reseaux: Vec<ReseauVirtuel>,
        dossier: PathBuf,
    }

    impl Montage {
        fn chemin(&self) -> PathBuf {
            self.dossier.join("enregistreur.db")
        }
        fn id(&self, bus: &str) -> IdBus {
            self.fabric.id(bus).unwrap()
        }
    }

    fn config_mod(nom: &str) -> ConfigBus {
        ConfigBus {
            nom: nom.to_string(),
            backend_id: "x".to_string(),
            fd_autorise: false,
            capacite_emission: 4,
            delai_frein: Duration::ZERO,
            attente_reconnexion: 10 * MS,
            seuil_degrade: 3,
        }
    }

    /// Un dossier d'espace neuf et un réseau virtuel par nom de bus. `fragile` : le premier bus est
    /// relançable et son backend panique sur `POISON`.
    async fn montage(nom: &str, bus: &[&str], fragile: bool) -> Montage {
        montage_fd(nom, bus, fragile, false).await
    }

    /// `montage` avec des bus qui acceptent (ou non) les trames FD.
    async fn montage_fd(nom: &str, bus: &[&str], fragile: bool, fd: bool) -> Montage {
        let dossier =
            std::env::temp_dir().join(format!("journal-mod-{}-{nom}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dossier);
        std::fs::create_dir_all(&dossier).unwrap();
        let horloge = Horloge::avec_epoque(maintenant_us());
        let mut fabric = Fabric::new(horloge);
        let (mut pairs, mut reseaux) = (Vec::new(), Vec::new());
        for (i, nom) in bus.iter().enumerate() {
            let reseau = ReseauVirtuel::new(nom, 1, ReglagesVirtuels::neutres(16, fd)).unwrap();
            let mut config = config_mod(nom);
            config.fd_autorise = fd;
            if fragile && i == 0 {
                let r = reseau.clone();
                fabric
                    .ajouter_bus_relancable(
                        config,
                        ReglagesRelance {
                            relances: 5,
                            fenetre_relances: UNE_HEURE,
                        },
                        move || Fragile(r.noeud()),
                    )
                    .await
                    .unwrap();
            } else {
                fabric.ajouter_bus(config, reseau.noeud()).await.unwrap();
            }
            pairs.push(reseau.noeud());
            reseaux.push(reseau);
        }
        Montage {
            fabric: Arc::new(fabric),
            horloge,
            pairs,
            _reseaux: reseaux,
            dossier,
        }
    }

    fn fin_montage(m: Montage) {
        let _ = std::fs::remove_dir_all(&m.dossier);
    }

    fn reglages_enreg(m: &Montage) -> ReglagesEnregistreur {
        ReglagesEnregistreur {
            fichier: "enregistreur",
            flux: "bus",
            capture: telemetrie(),
            capacite: CAPACITE_MOD,
            horloge: m.horloge,
            delai_arret: Duration::from_secs(30),
        }
    }

    fn reglages_mod_rejeu(fichier: &'static str) -> ReglagesModuleRejeu {
        ReglagesModuleRejeu {
            fichier,
            flux: "bus",
            rejeu: reglages_rejeu(1.0),
            echeance: Duration::from_secs(1),
        }
    }

    /// Une instance : `ROLE_BUS` lié à `bus`, `ROLE_ESPACE` à l'espace `journal`, selon ses besoins.
    fn a_lancer(
        instance: &str,
        manifeste: &'static Manifeste,
        bus: &str,
        entree: PointEntree,
    ) -> ModuleALancer {
        ModuleALancer {
            inscription: Inscription {
                instance: instance.to_string(),
                manifeste,
                liaisons: liaisons_de(manifeste, bus),
            },
            entree,
            config: vec![],
        }
    }

    fn liaisons_de(manifeste: &Manifeste, bus: &str) -> Vec<Liaison> {
        manifeste
            .besoins
            .iter()
            .map(|b| Liaison {
                role: b.role,
                ressource: if b.role == ROLE_BUS { bus } else { "journal" }.to_string(),
            })
            .collect()
    }

    fn lancer(m: &Montage, modules: Vec<ModuleALancer>) -> Orchestre {
        Orchestre::demarrer(
            Ressources {
                fabric: Some(m.fabric.clone()),
                espaces: vec![Espace {
                    nom: "journal".to_string(),
                    dossier: m.dossier.clone(),
                }],
                liens: vec![],
            },
            modules,
        )
        .unwrap()
    }

    /// Poignée d'un module, une fois lancé (le lancement est asynchrone).
    async fn suivi_de(o: &Orchestre, instance: &str) -> fluxrust_runtime::Suivi {
        loop {
            if let Some(s) = o.suivi(instance) {
                return s;
            }
            sleep(MS).await;
        }
    }

    async fn en_marche(o: &Orchestre, instance: &str) {
        assert!(
            suivi_de(o, instance)
                .await
                .attendre(EtatModule::EnMarche)
                .await
        );
    }

    fn etat_de<'a>(etats: &'a [EtatLancement], instance: &str) -> &'a EtatLancement {
        etats.iter().find(|e| e.instance == instance).unwrap()
    }

    fn bilan_de(etats: &[EtatLancement], instance: &str) -> Bilan {
        etat_de(etats, instance)
            .sante
            .as_ref()
            .unwrap()
            .bilan
            .clone()
            .unwrap()
    }

    fn pas_de_wal(chemin: &Path) {
        assert!(!du_jour(chemin).with_extension("db-wal").exists());
    }

    async fn emettre_ids(pair: &mut NoeudVirtuel, ids: &[u32]) {
        for id in ids {
            pair.send(trame_id(*id)).await.unwrap();
            sleep(10 * MS).await;
        }
    }

    fn ids_de(chemin: &Path) -> Vec<u32> {
        relu(chemin).iter().map(|e| e.trame.id()).collect()
    }

    #[test]
    fn manifestes_du_journal_sont_acceptes() {
        let inscription = |instance: &str, m: &'static Manifeste, bus: &str| Inscription {
            instance: instance.to_string(),
            manifeste: m,
            liaisons: liaisons_de(m, bus),
        };
        let assemblage = |inscriptions| Assemblage {
            bus: vec!["capture".to_string(), "rejeu".to_string()],
            espaces: vec!["journal".to_string()],
            inscriptions,
        };
        assert!(verifier(&assemblage(vec![
            inscription("enreg", &M_ENREG, "capture"),
            inscription("rejeu", &M_REJEU, "rejeu"),
        ]))
        .is_ok());
        assert_eq!(
            verifier(&assemblage(vec![
                inscription("enreg-a", &M_ENREG, "capture"),
                inscription("enreg-b", &M_ENREG, "capture"),
            ]))
            .err(),
            Some(fluxrust_runtime::ErreurRegistre::RessourceExclusive {
                ressource: "journal".to_string()
            })
        );
    }

    #[tokio::test(start_paused = true)]
    async fn module_enregistreur_ecrit_les_trames_du_bus() {
        let mut m = montage("trames", &["capture"], false).await;
        let mut temoin = m
            .fabric
            .abonner(
                m.id("capture"),
                0,
                &[],
                &[],
                Politique::Telemetrie,
                16,
                false,
            )
            .await
            .unwrap();
        let o = lancer(
            &m,
            vec![a_lancer(
                "enreg",
                &M_ENREG,
                "capture",
                module_enregistreur(reglages_enreg(&m)),
            )],
        );
        en_marche(&o, "enreg").await;
        emettre_ids(&mut m.pairs[0], &[1, 2, 3]).await;
        let vues = releves(&mut temoin, 3);
        let etats = o.arreter().await;
        assert_eq!(
            etat_de(&etats, "enreg").sante.as_ref().unwrap().etat,
            EtatModule::Arrete
        );
        let bilan = bilan_de(&etats, "enreg");
        assert!(bilan.complet, "{bilan:?}");
        assert_eq!(bilan.resume, "3 observées, 3 écrites, 0 perdues, 0 trous");
        let lues = relu(&m.chemin());
        assert_eq!(
            lues.iter()
                .map(|e| (e.trame.id(), e.horodatage_us))
                .collect::<Vec<_>>(),
            vues.iter()
                .map(|t| (t.trame.id(), t.horodatage_us))
                .collect::<Vec<_>>()
        );
        let sessions = sessions_de(&du_jour(&m.chemin()), "bus");
        assert_eq!(sessions[0].etat, EtatSession::Close);
        pas_de_wal(&m.chemin());
        fin_montage(m);
    }

    #[tokio::test(start_paused = true)]
    async fn module_enregistreur_voit_les_emissions_d_un_module() {
        let m = montage("emissions", &["capture"], false).await;
        let go = Arc::new(Notify::new());
        let go_module = go.clone();
        let besoins: &'static [Besoin] = Box::leak(Box::new([Besoin {
            capacite: "can.emettre",
            role: ROLE_BUS,
        }]));
        let emetteur = point_entree(move |ctx| {
            let go = go_module.clone();
            async move {
                let e = ctx.can_emettre(ROLE_BUS)?;
                ctx.pret();
                go.notified().await;
                for id in [7, 8] {
                    e.emettre(trame_id(id), Duration::from_secs(1))
                        .await
                        .unwrap();
                }
                ctx.arret().await;
                Ok(Bilan {
                    complet: true,
                    resume: String::new(),
                })
            }
        });
        let o = lancer(
            &m,
            vec![
                a_lancer(
                    "enreg",
                    &M_ENREG,
                    "capture",
                    module_enregistreur(reglages_enreg(&m)),
                ),
                a_lancer(
                    "emet",
                    man_essai("essai-emet", besoins),
                    "capture",
                    emetteur,
                ),
            ],
        );
        en_marche(&o, "enreg").await;
        en_marche(&o, "emet").await;
        go.notify_one();
        sleep(100 * MS).await;
        o.arreter().await;
        assert_eq!(ids_de(&m.chemin()), vec![7, 8]);
        fin_montage(m);
    }

    #[tokio::test(start_paused = true)]
    async fn module_enregistreur_s_arrete_sur_demande() {
        let m = montage("arret", &["capture"], false).await;
        let o = lancer(
            &m,
            vec![a_lancer(
                "enreg",
                &M_ENREG,
                "capture",
                module_enregistreur(reglages_enreg(&m)),
            )],
        );
        en_marche(&o, "enreg").await;
        let etats = o.arreter().await;
        let sante = etat_de(&etats, "enreg").sante.as_ref().unwrap();
        assert_eq!(sante.etat, EtatModule::Arrete);
        assert_eq!(sante.lancements, 1);
        assert!(sante.bilan.as_ref().unwrap().complet);
        // Le bus reste ouvert : l'arrêt ne l'a pas attendu (JRN-23).
        assert_eq!(
            m.fabric.etat(m.id("capture")),
            Some(fluxrust_runtime::EtatBus::Actif)
        );
        assert_eq!(
            sessions_de(&du_jour(&m.chemin()), "bus")[0].etat,
            EtatSession::Close
        );
        pas_de_wal(&m.chemin());
        fin_montage(m);
    }

    #[tokio::test(start_paused = true)]
    async fn module_enregistreur_est_pret_apres_l_ouverture() {
        let m = montage("pret", &["capture"], false).await;
        // Dossier de l'espace inexistant : l'ouverture échoue.
        std::fs::remove_dir_all(&m.dossier).unwrap();
        let o = lancer(
            &m,
            vec![a_lancer(
                "enreg",
                &M_ENREG,
                "capture",
                module_enregistreur(reglages_enreg(&m)),
            )],
        );
        let suivi = suivi_de(&o, "enreg").await;
        suivi
            .attendre_un(&[EtatModule::Relance, EtatModule::Quarantaine])
            .await;
        let sante = suivi.sante();
        assert!(sante
            .historique
            .iter()
            .all(|t| t.vers != EtatModule::EnMarche));
        let Some(ErreurModule::Ressource(_)) = sante.derniere_erreur else {
            panic!("erreur relançable attendue : {:?}", sante.derniere_erreur);
        };
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn module_enregistreur_prend_et_rend_ses_budgets() {
        let m = montage("budgets", &["capture"], false).await;
        let o = lancer(
            &m,
            vec![a_lancer(
                "enreg",
                &M_ENREG,
                "capture",
                module_enregistreur(reglages_enreg(&m)),
            )],
        );
        en_marche(&o, "enreg").await;
        let c = o.compteurs("enreg").unwrap();
        assert_eq!(c.sessions.courant, 2);
        assert_eq!(c.file_entree.courant, CAPACITE_MOD as u64);
        assert_eq!((c.sessions.refus, c.file_entree.refus), (0, 0));
        let suivi = suivi_de(&o, "enreg").await;
        suivi.demander_arret();
        suivi.attendre_la_fin().await;
        let c = o.compteurs("enreg").unwrap();
        assert_eq!((c.sessions.courant, c.file_entree.courant), (0, 0));
        o.arreter().await;
        fin_montage(m);
    }

    #[tokio::test(start_paused = true)]
    async fn module_enregistreur_sans_droit_de_stockage_est_refuse() {
        let m = montage("sans-stockage", &["capture"], false).await;
        let o = lancer(
            &m,
            vec![a_lancer(
                "enreg",
                sans(&M_ENREG, "stockage.ecrire"),
                "capture",
                module_enregistreur(reglages_enreg(&m)),
            )],
        );
        let suivi = suivi_de(&o, "enreg").await;
        suivi.attendre_la_fin().await;
        let sante = suivi.sante();
        assert_eq!(sante.lancements, 1);
        assert!(matches!(
            sante.derniere_erreur,
            Some(ErreurModule::Configuration(_))
        ));
        assert_eq!(o.compteurs("enreg").unwrap().refus_droits, 1);
        assert!(!du_jour(&m.chemin()).exists());
        o.arreter().await;
        fin_montage(m);
    }

    #[tokio::test(start_paused = true)]
    async fn module_enregistreur_sans_droit_de_lecture_est_refuse() {
        let m = montage("sans-lecture", &["capture"], false).await;
        let o = lancer(
            &m,
            vec![a_lancer(
                "enreg",
                sans(&M_ENREG, "can.lire"),
                "capture",
                module_enregistreur(reglages_enreg(&m)),
            )],
        );
        let suivi = suivi_de(&o, "enreg").await;
        suivi.attendre_la_fin().await;
        let sante = suivi.sante();
        assert_eq!(sante.lancements, 1);
        assert!(matches!(
            sante.derniere_erreur,
            Some(ErreurModule::Configuration(_))
        ));
        assert_eq!(o.compteurs("enreg").unwrap().refus_droits, 1);
        assert_eq!(m.fabric.instantane(m.id("capture")).unwrap().abonnements, 0);
        assert!(!du_jour(&m.chemin()).exists());
        o.arreter().await;
        fin_montage(m);
    }

    #[tokio::test(start_paused = true)]
    async fn module_enregistreur_revient_apres_une_panne_du_bus() {
        let mut m = montage("panne", &["capture"], true).await;
        let o = lancer(
            &m,
            vec![a_lancer(
                "enreg",
                &M_ENREG,
                "capture",
                module_enregistreur(reglages_enreg(&m)),
            )],
        );
        en_marche(&o, "enreg").await;
        emettre_ids(&mut m.pairs[0], &[1, POISON]).await;
        let suivi = suivi_de(&o, "enreg").await;
        suivi.attendre(EtatModule::Relance).await;
        en_marche(&o, "enreg").await;
        emettre_ids(&mut m.pairs[0], &[5]).await;
        let etats = o.arreter().await;
        let sante = etat_de(&etats, "enreg").sante.as_ref().unwrap();
        assert!(sante.lancements >= 2);
        assert!(sante
            .historique
            .iter()
            .any(|t| t.vers == EtatModule::EnEchec));
        assert_eq!(ids_de(&m.chemin()), vec![1, 5]);
        let trous = trous_de(&du_jour(&m.chemin()), "bus");
        // La panne, puis le redémarrage qui la suit : deux causes distinctes (ADR-0008 D4).
        let causes: Vec<Cause> = trous.iter().map(|t| t.cause).collect();
        assert_eq!(causes, vec![Cause::BusEnPanne, Cause::Relance], "{trous:?}");
        fin_montage(m);
    }

    /// J1 de D-07b2, par la poignée d'un module : la capture est appelée telle que `module_enregistreur`
    /// l'appelle, mais après que la file a reçu plus d'un lot puis la panne, signal déjà levé.
    #[tokio::test(start_paused = true)]
    async fn module_panne_avant_le_signal_cachee_par_un_lot_plein() {
        let mut m = montage("j1-module", &["capture"], true).await;
        let go = Arc::new(Notify::new());
        let resultat = Arc::new(Mutex::new(None));
        let (go_module, resultat_module) = (go.clone(), resultat.clone());
        let (chemin, horloge) = (m.chemin(), m.horloge);
        let besoins: &'static [Besoin] = Box::leak(Box::new([Besoin {
            capacite: "can.lire",
            role: ROLE_BUS,
        }]));
        let manifeste: &'static Manifeste = Box::leak(Box::new(Manifeste {
            budgets: Budgets {
                file_entree: 1024,
                ..B_MOD
            },
            ..*man_essai("essai-j1", besoins)
        }));
        let capture = point_entree(move |ctx| {
            let (go, resultat, chemin) =
                (go_module.clone(), resultat_module.clone(), chemin.clone());
            async move {
                let abo = ctx
                    .can_lire(ROLE_BUS, &[], Politique::Telemetrie, 1024)
                    .await?;
                ctx.pret();
                go.notified().await;
                let r = capturer(
                    chemin,
                    "bus",
                    telemetrie(),
                    Source::Module(abo, horloge),
                    std::future::ready(()),
                    UNE_HEURE,
                    || {},
                )
                .await;
                *resultat.lock().unwrap() = Some(r);
                Ok(Bilan {
                    complet: true,
                    resume: String::new(),
                })
            }
        });
        let o = lancer(&m, vec![a_lancer("capt", manifeste, "capture", capture)]);
        en_marche(&o, "capt").await;
        // Plus de trames qu'un lot (LOT = 256), puis le poison : la panne est connue avant le signal.
        for lot in 0..30u32 {
            for i in 1..=10 {
                m.pairs[0].send(trame_id(lot * 10 + i)).await.unwrap();
            }
            sleep(MS).await;
        }
        m.pairs[0].send(trame_id(POISON)).await.unwrap();
        sleep(MS).await;
        go.notify_one();
        suivi_de(&o, "capt").await.attendre_la_fin().await;
        let r = resultat.lock().unwrap().take().unwrap();
        let Err(ErreurCapture::Perte { cause, bilan }) = r else {
            panic!("la panne du bus doit être vue au signal : {r:?}");
        };
        assert_eq!(cause, Cause::BusEnPanne);
        assert_eq!(bilan.etat, EtatSession::Echouee);
        let trous = trous_de(&du_jour(&m.chemin()), "bus");
        assert_eq!(trous.len(), 1, "{trous:?}");
        assert_eq!((trous[0].cause, trous[0].nombre), (Cause::BusEnPanne, None));
        o.arreter().await;
        fin_montage(m);
    }

    #[tokio::test(start_paused = true)]
    async fn module_rejeu_emet_sur_son_bus() {
        let m = montage("rejeu", &["rejeu"], false).await;
        fichier_de_rejeu(&m.chemin(), &[1_000_000, 1_100_000, 1_300_000]);
        let mut temoin = m
            .fabric
            .abonner(m.id("rejeu"), 0, &[], &[], Politique::Telemetrie, 16, false)
            .await
            .unwrap();
        let o = lancer(
            &m,
            vec![a_lancer(
                "rejeu",
                &M_REJEU,
                "rejeu",
                module_rejeu(reglages_mod_rejeu("enregistreur")),
            )],
        );
        let suivi = suivi_de(&o, "rejeu").await;
        suivi.attendre_la_fin().await;
        let vues = releves(&mut temoin, 3);
        assert_eq!(
            vues.iter()
                .map(|t| (t.trame.id(), t.sens))
                .collect::<Vec<_>>(),
            vec![(1, Sens::Emise), (2, Sens::Emise), (3, Sens::Emise)]
        );
        let etats = o.arreter().await;
        assert_eq!(
            etat_de(&etats, "rejeu").sante.as_ref().unwrap().etat,
            EtatModule::Arrete
        );
        let bilan = bilan_de(&etats, "rejeu");
        assert!(bilan.complet, "{bilan:?}");
        assert_eq!(bilan.resume, "3 rejouées, 0 non émises, 0 trous");
        fin_montage(m);
    }

    #[tokio::test(start_paused = true)]
    async fn module_rejeu_s_arrete_sur_demande() {
        let m = montage("rejeu-arret", &["rejeu"], false).await;
        // Écarts de 100 s, ramenés à `ECART_MAX` : le rejeu attend longtemps entre deux trames.
        fichier_de_rejeu(&m.chemin(), &[0, 100_000_000, 200_000_000]);
        let mut temoin = m
            .fabric
            .abonner(m.id("rejeu"), 0, &[], &[], Politique::Telemetrie, 16, false)
            .await
            .unwrap();
        let o = lancer(
            &m,
            vec![a_lancer(
                "rejeu",
                &M_REJEU,
                "rejeu",
                module_rejeu(reglages_mod_rejeu("enregistreur")),
            )],
        );
        let premiere = temoin.suivante().await;
        assert!(matches!(premiere, Ok(Livraison::Trame(t)) if t.trame.id() == 1));
        let suivi = suivi_de(&o, "rejeu").await;
        suivi.demander_arret();
        suivi.attendre_la_fin().await;
        sleep(UNE_HEURE).await;
        assert!(matches!(temoin.suivante_sans_attente(), Ok(None)));
        let etats = o.arreter().await;
        let bilan = bilan_de(&etats, "rejeu");
        assert!(!bilan.complet);
        assert_eq!(bilan.resume, "rejeu interrompu par l'arrêt");
        fin_montage(m);
    }

    #[tokio::test(start_paused = true)]
    async fn module_rejeu_sans_fichier_finit_sans_relance() {
        let m = montage("rejeu-vide", &["rejeu"], false).await;
        let o = lancer(
            &m,
            vec![a_lancer(
                "rejeu",
                &M_REJEU,
                "rejeu",
                module_rejeu(reglages_mod_rejeu("enregistreur")),
            )],
        );
        let suivi = suivi_de(&o, "rejeu").await;
        suivi.attendre_la_fin().await;
        let sante = suivi.sante();
        assert_eq!(sante.lancements, 1);
        assert!(matches!(
            sante.derniere_erreur,
            Some(ErreurModule::Permanente(_))
        ));
        o.arreter().await;
        fin_montage(m);
    }

    #[tokio::test(start_paused = true)]
    async fn module_rejeu_sans_droit_d_emettre_est_refuse() {
        let m = montage("rejeu-sans-droit", &["rejeu"], false).await;
        fichier_de_rejeu(&m.chemin(), &[1_000_000]);
        let o = lancer(
            &m,
            vec![a_lancer(
                "rejeu",
                sans(&M_REJEU, "can.emettre"),
                "rejeu",
                module_rejeu(reglages_mod_rejeu("enregistreur")),
            )],
        );
        let suivi = suivi_de(&o, "rejeu").await;
        suivi.attendre_la_fin().await;
        let sante = suivi.sante();
        assert_eq!(sante.lancements, 1);
        assert!(matches!(
            sante.derniere_erreur,
            Some(ErreurModule::Configuration(_))
        ));
        assert_eq!(o.compteurs("rejeu").unwrap().refus_droits, 1);
        assert_eq!(m.fabric.instantane(m.id("rejeu")).unwrap().emises, 0);
        o.arreter().await;
        fin_montage(m);
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_et_enregistreur_sur_deux_bus_ne_se_melangent_pas() {
        let m = montage("deux-bus", &["capture", "rejeu"], false).await;
        // Le rejeu lit un autre fichier de l'espace que celui de l'enregistreur.
        fichier_de_rejeu(
            &m.dossier.join("autre.db"),
            &[1_000_000, 1_100_000, 1_200_000],
        );
        let mut temoin = m
            .fabric
            .abonner(m.id("rejeu"), 0, &[], &[], Politique::Telemetrie, 16, false)
            .await
            .unwrap();
        let o = lancer(
            &m,
            vec![
                a_lancer(
                    "enreg",
                    &M_ENREG,
                    "capture",
                    module_enregistreur(reglages_enreg(&m)),
                ),
                a_lancer(
                    "rejeu",
                    &M_REJEU,
                    "rejeu",
                    module_rejeu(reglages_mod_rejeu("autre")),
                ),
            ],
        );
        suivi_de(&o, "rejeu").await.attendre_la_fin().await;
        sleep(100 * MS).await;
        assert_eq!(releves(&mut temoin, 3).len(), 3);
        assert_eq!(m.fabric.instantane(m.id("capture")).unwrap().emises, 0);
        o.arreter().await;
        assert!(ids_de(&m.chemin()).is_empty());
        fin_montage(m);
    }

    #[tokio::test(start_paused = true)]
    async fn panne_de_l_enregistreur_ne_touche_pas_un_autre_module() {
        let mut m = montage("panne-isolee", &["capture"], false).await;
        // Dossier de l'espace inexistant : l'enregistreur échoue à chaque lancement.
        std::fs::remove_dir_all(&m.dossier).unwrap();
        let recu = Arc::new(Mutex::new(Vec::<u32>::new()));
        let recu_module = recu.clone();
        let besoins: &'static [Besoin] = Box::leak(Box::new([Besoin {
            capacite: "can.lire",
            role: ROLE_BUS,
        }]));
        let collecteur = point_entree(move |ctx| {
            let recu = recu_module.clone();
            async move {
                let mut abo = ctx
                    .can_lire(ROLE_BUS, &[], Politique::Telemetrie, 16)
                    .await?;
                ctx.pret();
                loop {
                    tokio::select! {
                        biased;
                        () = ctx.arret() => break,
                        l = abo.suivante() => match l {
                            Ok(Livraison::Trame(t)) => recu.lock().unwrap().push(t.trame.id()),
                            Ok(_) => {}
                            Err(_) => {
                                ctx.arret().await;
                                break;
                            }
                        },
                    }
                }
                Ok(Bilan {
                    complet: true,
                    resume: String::new(),
                })
            }
        });
        let o = lancer(
            &m,
            vec![
                a_lancer(
                    "enreg",
                    &M_ENREG,
                    "capture",
                    module_enregistreur(reglages_enreg(&m)),
                ),
                a_lancer(
                    "lecteur",
                    man_essai("essai-lecteur", besoins),
                    "capture",
                    collecteur,
                ),
            ],
        );
        en_marche(&o, "lecteur").await;
        suivi_de(&o, "enreg")
            .await
            .attendre_un(&[EtatModule::Relance, EtatModule::Quarantaine])
            .await;
        emettre_ids(&mut m.pairs[0], &[1, 2, 3]).await;
        let etats = o.arreter().await;
        assert_eq!(*recu.lock().unwrap(), vec![1, 2, 3]);
        let lecteur = etat_de(&etats, "lecteur").sante.as_ref().unwrap();
        assert_eq!((lecteur.lancements, lecteur.etat), (1, EtatModule::Arrete));
        assert!(etat_de(&etats, "enreg").sante.as_ref().unwrap().lancements >= 1);
        fin_montage(m);
    }

    #[tokio::test(start_paused = true)]
    async fn module_rejeu_incomplet_n_est_pas_relance() {
        let m = montage("rejeu-incomplet", &["rejeu"], false).await;
        fichier_de_rejeu(&m.chemin(), &[1_000_000, 1_100_000]);
        let mut j = Journal::ouvrir(du_jour(&m.chemin())).unwrap();
        let session = j.ouvrir_session("bus", Niveau::Telemetrie, 1).unwrap();
        j.ecrire_trou(&Trou {
            session,
            flux: "bus".to_string(),
            apres_trame: None,
            debut_us: 10,
            fin_us: 20,
            nombre: Some(2),
            cause: Cause::AbonneLent,
        })
        .unwrap();
        drop(j);
        let o = lancer(
            &m,
            vec![a_lancer(
                "rejeu",
                &M_REJEU,
                "rejeu",
                module_rejeu(reglages_mod_rejeu("enregistreur")),
            )],
        );
        let suivi = suivi_de(&o, "rejeu").await;
        suivi.attendre_la_fin().await;
        let sante = suivi.sante();
        assert_eq!((sante.lancements, sante.etat), (1, EtatModule::Arrete));
        assert!(sante.derniere_erreur.is_none());
        let bilan = sante.bilan.unwrap();
        assert!(!bilan.complet);
        assert_eq!(bilan.resume, "2 rejouées, 0 non émises, 1 trous");
        o.arreter().await;
        fin_montage(m);
    }

    #[tokio::test(start_paused = true)]
    async fn module_enregistreur_sur_un_espace_en_lecture_est_refuse() {
        let m = montage("lecture-seule", &["capture"], false).await;
        let besoins: &'static [Besoin] = Box::leak(Box::new([
            Besoin {
                capacite: "can.lire",
                role: ROLE_BUS,
            },
            Besoin {
                capacite: "stockage.lire",
                role: ROLE_ESPACE,
            },
        ]));
        let manifeste = Box::leak(Box::new(Manifeste { besoins, ..M_ENREG }));
        let o = lancer(
            &m,
            vec![a_lancer(
                "enreg",
                manifeste,
                "capture",
                module_enregistreur(reglages_enreg(&m)),
            )],
        );
        let suivi = suivi_de(&o, "enreg").await;
        suivi.attendre_la_fin().await;
        let sante = suivi.sante();
        assert_eq!(sante.lancements, 1);
        assert!(matches!(
            sante.derniere_erreur,
            Some(ErreurModule::Configuration(_))
        ));
        assert_eq!(m.fabric.instantane(m.id("capture")).unwrap().abonnements, 0);
        assert!(!du_jour(&m.chemin()).exists());
        o.arreter().await;
        fin_montage(m);
    }

    // ---- Tests de relecture (D-07b3) ----

    #[test]
    fn politique_suit_le_niveau() {
        assert_eq!(politique_de(Niveau::Strict), Politique::Strict);
        assert_eq!(politique_de(Niveau::Telemetrie), Politique::Telemetrie);
    }

    /// Fin d'un module refusé pour sa configuration : un seul lancement.
    async fn refus_de_configuration(o: &Orchestre, instance: &str) {
        let suivi = suivi_de(o, instance).await;
        // Borne en temps simulé : un module qui tournerait quand même échoue ici, sans bloquer l'essai.
        let fini = tokio::time::timeout(UNE_HEURE, suivi.attendre_la_fin()).await;
        assert!(fini.is_ok(), "le module ne s'est pas arrêté");
        let sante = suivi.sante();
        assert_eq!(sante.lancements, 1);
        assert!(
            matches!(sante.derniere_erreur, Some(ErreurModule::Configuration(_))),
            "{:?}",
            sante.derniere_erreur
        );
    }

    #[tokio::test(start_paused = true)]
    async fn module_enregistreur_refuse_un_nom_de_fichier_invalide() {
        let m = montage("nom-enreg", &["capture"], false).await;
        // Un nom qui sortirait de l'espace.
        let dehors: &'static str =
            Box::leak(format!("../journal-mod-{}-dehors", std::process::id()).into_boxed_str());
        let o = lancer(
            &m,
            vec![a_lancer(
                "enreg",
                &M_ENREG,
                "capture",
                module_enregistreur(ReglagesEnregistreur {
                    fichier: dehors,
                    ..reglages_enreg(&m)
                }),
            )],
        );
        refus_de_configuration(&o, "enreg").await;
        let c = o.compteurs("enreg").unwrap();
        assert_eq!((c.sessions.maximum, c.file_entree.maximum), (0, 0));
        let cree = du_jour(&m.dossier.join(format!("{dehors}.db")));
        let existe = cree.exists();
        effacer(&m.dossier.join(format!("{dehors}.db")));
        assert!(!existe, "rien n'est ouvert hors de l'espace");
        o.arreter().await;
        fin_montage(m);
    }

    #[tokio::test(start_paused = true)]
    async fn module_rejeu_refuse_un_nom_de_fichier_invalide() {
        let m = montage("nom-rejeu", &["rejeu"], false).await;
        let o = lancer(
            &m,
            vec![a_lancer(
                "rejeu",
                &M_REJEU,
                "rejeu",
                module_rejeu(reglages_mod_rejeu("../dehors")),
            )],
        );
        refus_de_configuration(&o, "rejeu").await;
        assert_eq!(o.compteurs("rejeu").unwrap().sessions.maximum, 0);
        o.arreter().await;
        fin_montage(m);
    }

    #[tokio::test(start_paused = true)]
    async fn module_enregistreur_refuse_un_nom_finissant_par_une_date() {
        let m = montage("nom-enreg-date", &["capture"], false).await;
        let o = lancer(
            &m,
            vec![a_lancer(
                "enreg",
                &M_ENREG,
                "capture",
                module_enregistreur(ReglagesEnregistreur {
                    fichier: "bus-2026-12-01",
                    ..reglages_enreg(&m)
                }),
            )],
        );
        refus_de_configuration(&o, "enreg").await;
        assert_eq!(o.compteurs("enreg").unwrap().sessions.maximum, 0);
        o.arreter().await;
        fin_montage(m);
    }

    #[tokio::test(start_paused = true)]
    async fn module_rejeu_refuse_un_nom_finissant_par_une_date() {
        let m = montage("nom-rejeu-date", &["rejeu"], false).await;
        let o = lancer(
            &m,
            vec![a_lancer(
                "rejeu",
                &M_REJEU,
                "rejeu",
                module_rejeu(reglages_mod_rejeu("bus-2026-12-01")),
            )],
        );
        refus_de_configuration(&o, "rejeu").await;
        assert_eq!(o.compteurs("rejeu").unwrap().sessions.maximum, 0);
        o.arreter().await;
        fin_montage(m);
    }

    #[tokio::test(start_paused = true)]
    async fn module_enregistreur_sans_tentative_est_une_erreur_de_configuration() {
        let m = montage("tentatives", &["capture"], false).await;
        let o = lancer(
            &m,
            vec![a_lancer(
                "enreg",
                &M_ENREG,
                "capture",
                module_enregistreur(ReglagesEnregistreur {
                    capture: ReglagesCapture {
                        niveau: Niveau::Telemetrie,
                        tentatives: 0,
                        retention: None,
                    },
                    ..reglages_enreg(&m)
                }),
            )],
        );
        refus_de_configuration(&o, "enreg").await;
        assert!(!du_jour(&m.chemin()).exists());
        o.arreter().await;
        fin_montage(m);
    }

    #[tokio::test(start_paused = true)]
    async fn module_rejeu_au_facteur_nul_est_une_erreur_de_configuration() {
        let m = montage("facteur", &["rejeu"], false).await;
        fichier_de_rejeu(&m.chemin(), &[1_000_000]);
        let o = lancer(
            &m,
            vec![a_lancer(
                "rejeu",
                &M_REJEU,
                "rejeu",
                module_rejeu(ReglagesModuleRejeu {
                    rejeu: reglages_rejeu(0.0),
                    ..reglages_mod_rejeu("enregistreur")
                }),
            )],
        );
        refus_de_configuration(&o, "rejeu").await;
        assert_eq!(m.fabric.instantane(m.id("rejeu")).unwrap().emises, 0);
        o.arreter().await;
        fin_montage(m);
    }

    /// Table du §4.1 : `BusArrete` rendu à la poignée d'un module arrête le rejeu, bilan incomplet, sans relance.
    #[tokio::test(start_paused = true)]
    async fn module_rejeu_s_interrompt_quand_le_bus_est_arrete() {
        let dossier = std::env::temp_dir().join(format!(
            "journal-mod-{}-rejeu-bus-arrete",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dossier);
        std::fs::create_dir_all(&dossier).unwrap();
        let horloge = Horloge::avec_epoque(maintenant_us());
        let mut fabric = Fabric::new(horloge);
        let reseau = ReseauVirtuel::new("rejeu", 1, ReglagesVirtuels::neutres(16, false)).unwrap();
        // Bus non relançable : après la panique, `emettre` rend `BusArrete` pour toujours.
        fabric
            .ajouter_bus(config_mod("rejeu"), Fragile(reseau.noeud()))
            .await
            .unwrap();
        let mut m = Montage {
            fabric: Arc::new(fabric),
            horloge,
            pairs: vec![reseau.noeud()],
            _reseaux: vec![reseau],
            dossier,
        };
        fichier_de_rejeu(&m.chemin(), &[0, 1_000_000, 2_000_000]);
        let mut temoin = m
            .fabric
            .abonner(m.id("rejeu"), 0, &[], &[], Politique::Telemetrie, 16, false)
            .await
            .unwrap();
        let o = lancer(
            &m,
            vec![a_lancer(
                "rejeu",
                &M_REJEU,
                "rejeu",
                module_rejeu(reglages_mod_rejeu("enregistreur")),
            )],
        );
        let premiere = temoin.suivante().await;
        assert!(matches!(premiere, Ok(Livraison::Trame(t)) if t.trame.id() == 1));
        m.pairs[0].send(trame_id(POISON)).await.unwrap();
        let suivi = suivi_de(&o, "rejeu").await;
        suivi.attendre_la_fin().await;
        let sante = suivi.sante();
        assert_eq!((sante.lancements, sante.etat), (1, EtatModule::Arrete));
        // Le rejeu s'est déclaré prêt avant d'émettre.
        assert!(sante
            .historique
            .iter()
            .any(|t| t.vers == EtatModule::EnMarche));
        let bilan = sante.bilan.unwrap();
        assert!(!bilan.complet);
        assert_eq!(bilan.resume, "1 rejouées, 1 non émises, 0 trous");
        o.arreter().await;
        fin_montage(m);
    }

    /// JRN-22 : une perte de la capture rend un `Bilan` non complet, jamais un succès nu.
    #[tokio::test(start_paused = true)]
    async fn module_enregistreur_avec_une_perte_rend_un_bilan_incomplet() {
        let mut m = montage("perte", &["capture"], false).await;
        // File d'abonnement de 2 : une rafale sans pause fait sauter des trames (`abonne_lent`).
        let reglages = ReglagesEnregistreur {
            capacite: 2,
            ..reglages_enreg(&m)
        };
        let o = lancer(
            &m,
            vec![a_lancer(
                "enreg",
                &M_ENREG,
                "capture",
                module_enregistreur(reglages),
            )],
        );
        en_marche(&o, "enreg").await;
        for i in 1..=8 {
            m.pairs[0].send(trame_id(i)).await.unwrap();
        }
        sleep(10 * MS).await;
        let etats = o.arreter().await;
        let bilan = bilan_de(&etats, "enreg");
        assert!(!bilan.complet, "{bilan:?}");
        assert_eq!(bilan.resume, "8 observées, 2 écrites, 6 perdues, 1 trous");
        assert_eq!(
            etat_de(&etats, "enreg").sante.as_ref().unwrap().etat,
            EtatModule::Arrete
        );
        fin_montage(m);
    }

    // ---- D-13b : séquence, session, FD et distantes enregistrées, panne du bus ----

    /// `(seq, session)` de chaque ligne de `trames`, dans l'ordre, lus par une connexion brute.
    fn seq_et_session(fichier: &Path) -> Vec<(Option<i64>, Option<i64>)> {
        let c = Connection::open(fichier).unwrap();
        let mut r = c
            .prepare("SELECT seq, session FROM trames ORDER BY id")
            .unwrap();
        r.query_map([], |l| Ok((l.get(0)?, l.get(1)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }

    #[tokio::test(start_paused = true)]
    async fn bus_ecrit_la_sequence_de_l_enveloppe() {
        let chemin = chemin_test("bus-seq");
        effacer(&chemin);
        let mut b = banc_bus(true, Duration::ZERO, 16).await;
        let abo = abonner_bus(&b, 1, Politique::Telemetrie, 16).await;
        let mut temoin = abonner_bus(&b, 2, Politique::Telemetrie, 16).await;
        for i in 1..=4 {
            b.pair.send(trame_id(i)).await.unwrap();
            sleep(10 * MS).await;
        }
        let vues = releves(&mut temoin, 4);
        let horloge = b.horloge;
        b.fabric.arreter().await;
        enregistrer_bus(
            chemin.clone(),
            "bus",
            telemetrie(),
            horloge,
            abo,
            std::future::pending(),
            UNE_HEURE,
        )
        .await
        .unwrap();
        let attendues: Vec<u64> = vues.iter().map(|t| t.seq).collect();
        let lues = relu(&chemin);
        assert_eq!(
            lues.iter().filter_map(|e| e.seq).collect::<Vec<_>>(),
            attendues
        );
        assert_eq!(lues.len(), 4);
        let brut = seq_et_session(&du_jour(&chemin));
        assert!(brut.iter().all(|(seq, _)| seq.is_some()));
        effacer(&chemin);
    }

    #[tokio::test]
    async fn flux_broadcast_ecrit_une_sequence_nulle() {
        let chemin = chemin_test("flux-seq");
        effacer(&chemin);
        let (tx, rx) = canal::<CanFrame>(16);
        tx.send(trame(1)).unwrap();
        tx.send(trame(2)).unwrap();
        drop(tx);
        enregistrer(chemin.clone(), "bus", telemetrie(), rx)
            .await
            .unwrap();
        let session = sessions_de(&du_jour(&chemin), "bus")[0].id;
        assert_eq!(
            seq_et_session(&du_jour(&chemin)),
            vec![(None, Some(session)); 2]
        );
        assert!(relu(&chemin).iter().all(|e| e.seq.is_none()));
        // Les deux lectures du flux (`suivante`, `sans_attente`) rendent une séquence nulle.
        let (tx, rx) = canal::<CanFrame>(4);
        tx.send(trame(1)).unwrap();
        tx.send(trame(2)).unwrap();
        let mut source = Source::Flux(rx);
        assert!(matches!(source.suivante().await, Recu::Trame(_, None, _)));
        assert!(matches!(source.sans_attente(), Recu::Trame(_, None, _)));
        effacer(&chemin);
    }

    #[tokio::test]
    async fn chaque_ligne_porte_sa_session() {
        let chemin = chemin_test("cap-sessions");
        effacer(&chemin);
        for i in 1..=2 {
            let (tx, rx) = canal::<CanFrame>(16);
            tx.send(trame(i)).unwrap();
            tx.send(trame(i + 10)).unwrap();
            drop(tx);
            enregistrer(chemin.clone(), "bus", telemetrie(), rx)
                .await
                .unwrap();
        }
        let sessions = sessions_de(&du_jour(&chemin), "bus");
        assert_eq!(sessions.len(), 2);
        let (a, b) = (sessions[0].id, sessions[1].id);
        assert_ne!(a, b);
        let attendu = [a, a, b, b].map(|s| (None, Some(s))).to_vec();
        assert_eq!(seq_et_session(&du_jour(&chemin)), attendu);
        effacer(&chemin);
    }

    #[test]
    fn rotation_ecrit_la_session_du_nouveau_fichier() {
        let base = chemin_test("cap-rotation-session");
        let jours = [fichier_du_jour(&base, 0), fichier_du_jour(&base, 1)];
        for f in &jours {
            effacer(f);
        }
        let lot = [
            Element::Trame(86_399_999_999, Some(7), trame(1)),
            Element::Trame(86_400_000_000, Some(8), trame(2)),
        ];
        // Une session déjà close dans le fichier du lendemain : la session neuve y vaut 2, celle de la
        // veille 1. Sans cela les deux `id` sont égaux et une session gardée du fichier quitté passerait.
        {
            let mut j = Journal::ouvrir(&jours[1]).unwrap();
            let s = j.ouvrir_session("bus", Niveau::Telemetrie, 1).unwrap();
            j.clore_session(s, EtatSession::Close, 2, ZERO).unwrap();
        }
        let mut ec = ecrivain(&base);
        assert_eq!(ec.ecrire(&lot), None);
        ec.terminer(false);
        let mut vues = Vec::new();
        for (f, seq) in jours.iter().zip([7, 8]) {
            let session = sessions_de(f, "bus").last().unwrap().id;
            assert_eq!(seq_et_session(f), vec![(Some(seq), Some(session))]);
            vues.push(session);
            effacer(f);
        }
        assert_eq!(vues, vec![1, 2]);
    }

    /// D13A-04 : `migrer` sur un fichier déjà en v2 (autre processus passé avant) ne valide aucune écriture.
    #[test]
    fn migrer_sur_un_fichier_v2_n_ecrit_rien() {
        let chemin = chemin_test("migrer-v2");
        effacer(&chemin);
        drop(Journal::ouvrir(&chemin).unwrap());
        let temoin = Connection::open(&chemin).unwrap();
        // `data_version` change dès qu'une autre connexion valide une écriture.
        let ecritures = |c: &Connection| -> i64 {
            c.query_row("PRAGMA data_version", [], |l| l.get(0))
                .unwrap()
        };
        let avant = ecritures(&temoin);
        let mut c = Connection::open(&chemin).unwrap();
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        migrer(&tx).unwrap();
        tx.commit().unwrap();
        assert_eq!(ecritures(&temoin), avant);
        assert_eq!(version_brute(&chemin), 2);
        drop((temoin, c));
        effacer(&chemin);
    }

    #[test]
    fn ecrire_lot_laisse_sequence_et_session_nulles() {
        let chemin = chemin_test("lot-seq-nul");
        effacer(&chemin);
        let mut j = Journal::ouvrir(&chemin).unwrap();
        j.ecrire_lot("bus", &[(1, trame(1)), (2, fd(2))]).unwrap();
        assert_eq!(seq_et_session(&chemin), vec![(None, None); 2]);
        let lues = j.lire("bus").unwrap();
        assert!(lues.iter().all(|e| e.seq.is_none() && e.session.is_none()));
        drop(j);
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn panne_puis_redemarrage_donne_deux_causes() {
        let chemin = chemin_test("panne-redemarrage");
        effacer(&chemin);
        panne(&chemin, telemetrie(), Politique::Telemetrie).await;
        capture_vide(&chemin, telemetrie()).await;
        let causes: Vec<Cause> = trous_de(&du_jour(&chemin), "bus")
            .iter()
            .map(|t| t.cause)
            .collect();
        assert_eq!(causes, vec![Cause::BusEnPanne, Cause::Relance]);
        effacer(&chemin);
    }

    #[tokio::test]
    async fn trous_relance_d_un_fichier_v1_restent_tels_quels() {
        let chemin = chemin_test("relance-v1");
        effacer(&chemin);
        let fichier = du_jour(&chemin);
        fichier_v1(&fichier);
        Connection::open(&fichier)
            .unwrap()
            .execute_batch(
                "INSERT INTO trous (session, flux, apres_trame, debut_us, fin_us, nombre, cause) VALUES
                     (2, 'bus', 3, 31, 32, NULL, 'relance'),
                     (2, 'bus', 3, 33, 34, NULL, 'relance');",
            )
            .unwrap();
        let avant = lignes(
            &Connection::open(&fichier).unwrap(),
            "SELECT * FROM trous ORDER BY id",
        );
        capture_vide(&chemin, telemetrie()).await;
        assert_eq!(version_brute(&fichier), 2);
        let apres = lignes(
            &Connection::open(&fichier).unwrap(),
            "SELECT * FROM trous ORDER BY id",
        );
        assert_eq!(apres[..avant.len()], avant[..]);
        let trous = trous_de(&fichier, "bus");
        assert_eq!(trous[3].cause, Cause::Relance);
        assert_eq!(trous[4].cause, Cause::Relance);
        assert_eq!(
            trous
                .iter()
                .filter(|t| t.cause == Cause::BusEnPanne)
                .count(),
            0
        );
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn module_enregistreur_ecrit_fd_sequence_et_session() {
        let mut m = montage_fd("fd-seq", &["capture"], false, true).await;
        let o = lancer(
            &m,
            vec![a_lancer(
                "enreg",
                &M_ENREG,
                "capture",
                module_enregistreur(reglages_enreg(&m)),
            )],
        );
        en_marche(&o, "enreg").await;
        let fd64 = CanFrame::new_fd(0x123, false, &[0x5A; 64], true, false).unwrap();
        m.pairs[0].send(fd64).await.unwrap();
        sleep(10 * MS).await;
        let etats = o.arreter().await;
        let bilan = bilan_de(&etats, "enreg");
        assert!(bilan.complet, "{bilan:?}");
        let lues = relu(&m.chemin());
        assert_eq!(lues.len(), 1);
        assert_eq!(lues[0].trame, fd64);
        assert!(lues[0].seq.is_some());
        let session = sessions_de(&du_jour(&m.chemin()), "bus")[0].id;
        assert_eq!(lues[0].session, Some(session));
        fin_montage(m);
    }
}
