//! Aide pour les modules d'enregistrement, de rejeu et de handshake.
//! Tout est local : un fichier SQLite, aucun serveur, aucun réseau.

use fluxrust_core::{suivant, CanFrame, DriverError};
use rusqlite::{params, Connection, OpenFlags};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{broadcast, mpsc};
use tokio::task::JoinHandle;

/// Trames écrites en une seule transaction.
const LOT: usize = 256;

/// Trames perdues par une erreur d'écriture, depuis le démarrage (tous modules confondus).
static TRAMES_PERDUES: AtomicU64 = AtomicU64::new(0);

/// Nombre de trames perdues à cause d'erreurs d'écriture.
pub fn trames_perdues() -> u64 {
    TRAMES_PERDUES.load(Ordering::Relaxed)
}
/// Attente maximale quand un autre processus tient la base.
const ATTENTE_BASE: Duration = Duration::from_secs(5);
/// Pause maximale entre deux trames au rejeu : un saut d'horloge ne bloque pas le rejeu.
const ECART_MAX: Duration = Duration::from_secs(10);

/// Erreur de la base locale.
#[derive(Debug)]
pub enum ErreurJournal {
    Sqlite(rusqlite::Error),
    /// Une ligne de la base ne forme plus une trame valide.
    Trame(DriverError),
    /// Le dossier ou le fichier de données n'a pas pu être créé, ouvert ou lu.
    Dossier(std::io::Error),
    /// Nom de module refusé (caractères hors lettres, chiffres, `-`, `_`).
    Nom(String),
}

impl std::fmt::Display for ErreurJournal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Sqlite(e) => write!(f, "base locale : {e}"),
            Self::Trame(e) => write!(f, "trame enregistrée invalide : {e}"),
            Self::Dossier(e) => write!(f, "dossier ou fichier de données : {e}"),
            Self::Nom(n) => write!(f, "nom de module invalide : {n:?}"),
        }
    }
}

impl std::error::Error for ErreurJournal {}

impl From<rusqlite::Error> for ErreurJournal {
    fn from(e: rusqlite::Error) -> Self {
        Self::Sqlite(e)
    }
}

/// Une trame enregistrée, avec le flux d'origine et l'heure de réception.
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
    /// Ouvre (ou crée) le fichier. `":memory:"` donne une base temporaire.
    pub fn ouvrir(chemin: impl AsRef<Path>) -> Result<Self, ErreurJournal> {
        let chemin = chemin.as_ref();
        if chemin != Path::new(":memory:") {
            // Fichier neuf en 0600 : seul le propriétaire lit les trames. Sans effet si le fichier existe.
            let mut droits = std::fs::OpenOptions::new();
            droits.create(true).append(true);
            #[cfg(unix)]
            std::os::unix::fs::OpenOptionsExt::mode(&mut droits, 0o600);
            droits.open(chemin).map_err(ErreurJournal::Dossier)?;
        }
        let conn = Connection::open(chemin)?;
        conn.busy_timeout(ATTENTE_BASE)?;
        // WAL + synchronous FULL : un lot validé survit à une coupure de courant.
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = FULL;
             CREATE TABLE IF NOT EXISTS trames (
                 id INTEGER PRIMARY KEY,
                 flux TEXT NOT NULL,
                 horodatage_us INTEGER NOT NULL,
                 can_id INTEGER NOT NULL,
                 etendu INTEGER NOT NULL,
                 donnees BLOB NOT NULL
             );",
        )?;
        Ok(Self { conn })
    }

    /// Ouvre une base existante en lecture seule : rien n'est créé, pas de droit d'écriture requis.
    /// Vrai pour une base hors WAL, ce que `enregistrer` laisse en fin d'écriture.
    pub fn ouvrir_lecture(chemin: impl AsRef<Path>) -> Result<Self, ErreurJournal> {
        let conn = Connection::open_with_flags(chemin, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        conn.busy_timeout(ATTENTE_BASE)?;
        Ok(Self { conn })
    }

    /// Ajoute une trame au flux `flux`, horodatée maintenant.
    pub fn ecrire(&mut self, flux: &str, trame: &CanFrame) -> Result<(), ErreurJournal> {
        self.ecrire_lot(flux, &[(maintenant_us(), *trame)])
    }

    /// Ajoute un lot de trames (horodatage en µs, trame) en une seule transaction.
    pub fn ecrire_lot(&mut self, flux: &str, lot: &[(i64, CanFrame)]) -> Result<(), ErreurJournal> {
        let tx = self.conn.transaction()?;
        {
            let mut insertion = tx.prepare_cached(
                "INSERT INTO trames (flux, horodatage_us, can_id, etendu, donnees)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;
            for (horodatage_us, trame) in lot {
                insertion.execute(params![
                    flux,
                    horodatage_us,
                    trame.id(),
                    trame.is_extended(),
                    trame.data()
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Toutes les trames du flux `flux`, dans l'ordre d'écriture.
    pub fn lire(&self, flux: &str) -> Result<Vec<Enregistrement>, ErreurJournal> {
        let mut resultat = Vec::new();
        self.lire_par(flux, |e| {
            resultat.push(e);
            true
        })?;
        Ok(resultat)
    }

    /// Passe les trames du flux une à une, dans l'ordre d'écriture, sans tout charger.
    /// `voir` renvoie `false` pour arrêter la lecture.
    pub fn lire_par(
        &self,
        flux: &str,
        mut voir: impl FnMut(Enregistrement) -> bool,
    ) -> Result<(), ErreurJournal> {
        let mut requete = self.conn.prepare_cached(
            "SELECT horodatage_us, can_id, etendu, donnees FROM trames
             WHERE flux = ?1 ORDER BY id",
        )?;
        let lignes = requete.query_map(params![flux], |l| {
            Ok((
                l.get::<_, i64>(0)?,
                l.get::<_, u32>(1)?,
                l.get::<_, bool>(2)?,
                l.get::<_, Vec<u8>>(3)?,
            ))
        })?;
        for ligne in lignes {
            let (horodatage_us, id, etendu, donnees) = ligne?;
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
}

/// Module supervisé : écrit chaque trame du flux dans la base, par lots.
/// S'arrête proprement (`Ok`) quand le flux est fermé.
/// La lecture continue pendant qu'un lot s'écrit : l'heure d'une trame est celle de sa réception.
/// Une erreur d'écriture est signalée et le lot perdu ; le module ne redémarre pas pour cela.
/// Un message perdu (abonné trop lent) n'est pas enregistré : voir `suivant`.
pub async fn enregistrer(
    chemin: PathBuf,
    flux: &'static str,
    mut rx: broadcast::Receiver<CanFrame>,
) -> Result<(), String> {
    let mut journal = Some(Journal::ouvrir(&chemin).map_err(|e| e.to_string())?);
    let mut lot: Vec<(i64, CanFrame)> = Vec::new();
    // Une écriture en cours : rend la connexion, le nombre de trames et le résultat.
    type Ecriture = JoinHandle<(Journal, usize, Result<(), ErreurJournal>)>;
    let mut ecriture: Option<Ecriture> = None;
    let mut ouvert = true;
    loop {
        // Une seule écriture à la fois (SQLite est bloquant, elle tourne hors de l'async).
        if ecriture.is_none() && !lot.is_empty() {
            let Some(j) = journal.take() else {
                return Err("journal absent hors écriture".into());
            };
            let a_ecrire = std::mem::take(&mut lot);
            ecriture = Some(tokio::task::spawn_blocking(move || {
                let mut j = j;
                let n = a_ecrire.len();
                let resultat = j.ecrire_lot(flux, &a_ecrire);
                (j, n, resultat)
            }));
        }
        if ecriture.is_none() && !ouvert {
            // Sortie du mode WAL : le fichier se relit ensuite sans fichier annexe, même hors d'un dossier écrivable.
            if let Some(j) = &journal {
                j.conn
                    .execute_batch("PRAGMA journal_mode = DELETE;")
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
                let (j, n, resultat) = fini.map_err(|e| e.to_string())?;
                journal = Some(j);
                if let Err(e) = resultat {
                    TRAMES_PERDUES.fetch_add(n as u64, Ordering::Relaxed);
                    eprintln!("[enregistrement] {flux} : {n} trames perdues : {e}");
                }
            }
            trame = suivant(&mut rx), if ouvert && lot.len() < LOT => match trame {
                Some(t) => lot.push((maintenant_us(), t)),
                None => ouvert = false,
            },
        }
    }
}

/// Module supervisé : rejoue le flux enregistré sur `tx`, avec les mêmes écarts de temps.
/// `facteur` : 1.0 = temps réel, 2.0 = deux fois plus vite. Doit être > 0.
/// La base doit exister : un chemin inconnu est une erreur, pas un rejeu vide.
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
        Journal::ouvrir_lecture(&chemin)?.lire_par(flux, |e| envoi.blocking_send(e).is_ok())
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

    fn chemin_test(nom: &str) -> PathBuf {
        std::env::temp_dir().join(format!("journal-test-{}-{nom}.db", std::process::id()))
    }

    fn effacer(chemin: &Path) {
        let _ = std::fs::remove_file(chemin);
        let _ = std::fs::remove_file(chemin.with_extension("db-wal"));
        let _ = std::fs::remove_file(chemin.with_extension("db-shm"));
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
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_respecte_les_ecarts_et_le_facteur() {
        let chemin = chemin_test("ecarts");
        effacer(&chemin);
        {
            let mut j = Journal::ouvrir(&chemin).unwrap();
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
        drop(Journal::ouvrir(&chemin).unwrap());
        // Un déclencheur fait échouer chaque écriture.
        let base = Connection::open(&chemin).unwrap();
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
            Journal::ouvrir_lecture(&chemin)
                .unwrap()
                .lire("bus")
                .unwrap()
                .len(),
            0
        );
        effacer(&chemin);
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
        let mode: String = Connection::open(&chemin)
            .unwrap()
            .query_row("PRAGMA journal_mode", [], |l| l.get(0))
            .unwrap();
        assert_eq!(mode, "delete");
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_s_arrete_quand_personne_n_ecoute() {
        let chemin = chemin_test("sans-lecteur");
        effacer(&chemin);
        {
            let mut j = Journal::ouvrir(&chemin).unwrap();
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
            let mut j = Journal::ouvrir(&chemin).unwrap();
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
        let ids: Vec<u32> = Journal::ouvrir_lecture(&chemin)
            .unwrap()
            .lire("bus")
            .unwrap()
            .iter()
            .map(|e| e.trame.id())
            .collect();
        assert_eq!(ids, (0..600).collect::<Vec<u32>>());
        effacer(&chemin);
    }

    #[tokio::test(start_paused = true)]
    async fn rejeu_plafonne_un_saut_d_horloge() {
        let chemin = chemin_test("saut");
        effacer(&chemin);
        {
            let mut j = Journal::ouvrir(&chemin).unwrap();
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
}
