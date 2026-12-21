//! Bus CAN logiciel, côté réception : registre de bus logiques, une tâche par bus qui lit son
//! backend, date et numérote chaque trame, puis la distribue à des abonnés qui ont chacun leur file
//! bornée (télémétrie : perte signalée ; strict : échec ou frein borné).
//!
//! Hors de ce fichier (paquets suivants) : émission, trames `Sens::Emise`, état `Degrade`, droits.
//! Ce que rien ne prouve ici : seul un backend virtuel a servi aux essais.

use fluxrust_core::{nom_valide, CanDriver, CanFrame, DriverError, IdBus, Sens, TrameBus};
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

/// Nom logique d'un bus : non vide, lettres ASCII, chiffres, `-` et `_`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct NomBus(String);

impl NomBus {
    pub fn new(nom: &str) -> Result<Self, ErreurBus> {
        if nom_valide(nom) {
            Ok(Self(nom.to_string()))
        } else {
            Err(ErreurBus::NomInvalide(nom.to_string()))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Horloge du runtime : l'heure murale est relevée une seule fois ; ensuite on y ajoute le temps
/// écoulé de `tokio::time::Instant`. Elle ne recule jamais et se pilote en test (horloge en pause).
#[derive(Debug, Clone, Copy)]
pub struct Horloge {
    epoque_us: i64,
    debut: Instant,
}

impl Horloge {
    pub fn nouvelle() -> Self {
        let us = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX));
        Self::avec_epoque(us)
    }

    pub fn avec_epoque(epoque_us: i64) -> Self {
        Self {
            epoque_us,
            debut: Instant::now(),
        }
    }

    /// Microsecondes Unix.
    pub fn maintenant_us(&self) -> i64 {
        let ecoule = i64::try_from(self.debut.elapsed().as_micros()).unwrap_or(i64::MAX);
        self.epoque_us.saturating_add(ecoule)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Politique {
    Telemetrie,
    Strict,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Livraison {
    Trame(TrameBus),
    /// Nombre de trames perdues (télémétrie seulement).
    Perte(u64),
}

/// Retient une trame si `(trame.id() & masque) == (id & masque)` et, si `etendu` est `Some(b)`,
/// si `trame.is_extended() == b`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Filtre {
    pub id: u32,
    pub masque: u32,
    pub etendu: Option<bool>,
}

impl Filtre {
    fn retient(&self, t: &CanFrame) -> bool {
        (t.id() & self.masque) == (self.id & self.masque)
            && self.etendu.is_none_or(|e| t.is_extended() == e)
    }
}

/// Liste vide : tout passe. Plusieurs filtres : ou.
fn passe(filtres: &[Filtre], t: &CanFrame) -> bool {
    filtres.is_empty() || filtres.iter().any(|f| f.retient(t))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EtatBus {
    Arrete,
    Actif,
    Degrade,
    Deconnecte,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FinAbonnement {
    Debordement,
    Ferme,
}

/// Configuration d'un bus. Aucune valeur par défaut.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigBus {
    pub nom: String,
    /// Identifiant propre au backend, passé tel quel à `CanDriver::open`.
    pub backend_id: String,
    pub fd_autorise: bool,
    /// File d'émission (utilisée au paquet suivant) ; au moins 1.
    pub capacite_emission: usize,
    /// Frein du niveau strict ; nul = échec immédiat.
    pub delai_frein: Duration,
    /// Attente entre deux essais de reconnexion ; non nulle.
    pub attente_reconnexion: Duration,
    /// Nombre de `Timeout` consécutifs avant `Degrade` (utilisé au paquet suivant) ; au moins 1.
    pub seuil_degrade: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErreurBus {
    NomInvalide(String),
    NomDuplique(String),
    /// Champ de configuration refusé.
    Config(&'static str),
    BusInconnu,
    /// Le backend a refusé l'ouverture.
    Ouverture(DriverError),
    /// La tâche du bus est arrêtée.
    Arrete,
    /// Capacité d'abonnement nulle ou trop grande.
    Capacite,
}

impl std::fmt::Display for ErreurBus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NomInvalide(n) => write!(f, "nom de bus invalide : « {n} »"),
            Self::NomDuplique(n) => write!(f, "nom de bus déjà inscrit : « {n} »"),
            Self::Config(c) => write!(f, "configuration de bus refusée : {c}"),
            Self::BusInconnu => write!(f, "bus inconnu"),
            Self::Ouverture(e) => write!(f, "ouverture du backend refusée : {e}"),
            Self::Arrete => write!(f, "bus arrêté"),
            Self::Capacite => write!(f, "capacité d'abonnement invalide"),
        }
    }
}

impl std::error::Error for ErreurBus {}

/// Compteurs d'un bus, copiés à un instant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Instantane {
    pub etat: EtatBus,
    /// Trames distribuables sorties du backend.
    pub recues: u64,
    /// 0 dans ce paquet.
    pub emises: u64,
    /// 0 dans ce paquet.
    pub rejetees: u64,
    /// Somme des pertes des abonnés. Télémétrie : comptée quand l'abonné lit la marque de perte.
    pub perdues: u64,
    /// Somme des trames écartées par un filtre.
    pub filtrees: u64,
    /// Trames FD sur un bus classique, erreurs `Invalid` du backend.
    pub invalides: u64,
    /// Trames dont la distribution a attendu le frein.
    pub retardees: u64,
    /// Essais de reconnexion.
    pub reconnexions: u64,
    /// Abonnements ouverts en ce moment.
    pub abonnements: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompteursAbonnement {
    pub livrees: u64,
    pub perdues: u64,
    pub filtrees: u64,
}

#[derive(Default)]
struct CptBus {
    recues: AtomicU64,
    perdues: AtomicU64,
    filtrees: AtomicU64,
    invalides: AtomicU64,
    retardees: AtomicU64,
    reconnexions: AtomicU64,
    abonnements: AtomicU64,
}

#[derive(Default)]
struct CptAbo {
    livrees: AtomicU64,
    perdues: AtomicU64,
    filtrees: AtomicU64,
}

const RAISON_FERME: u8 = 0;
const RAISON_DEBORDEMENT: u8 = 1;

/// Bus : ce que le registre garde d'une tâche.
struct Bus {
    nom: NomBus,
    delai_frein: Duration,
    commandes: mpsc::Sender<AboTache>,
    arret: watch::Sender<bool>,
    etat: watch::Receiver<EtatBus>,
    compteurs: Arc<CptBus>,
    tache: JoinHandle<()>,
}

pub struct Fabric {
    horloge: Horloge,
    bus: Vec<Bus>,
}

/// Capacités de file de `tokio` : au-delà, `channel` panique.
const CAPACITE_MAX: usize = usize::MAX >> 3;
const FILE_COMMANDES: usize = 8;

impl Fabric {
    pub fn new(horloge: Horloge) -> Self {
        Self {
            horloge,
            bus: Vec::new(),
        }
    }

    /// Ouvre le backend et lance la tâche du bus. En cas d'erreur, rien n'est inscrit.
    pub async fn ajouter_bus<D: CanDriver + 'static>(
        &mut self,
        config: ConfigBus,
        mut backend: D,
    ) -> Result<IdBus, ErreurBus> {
        let nom = NomBus::new(&config.nom)?;
        if self.bus.iter().any(|b| b.nom == nom) {
            return Err(ErreurBus::NomDuplique(config.nom));
        }
        if config.capacite_emission == 0 {
            return Err(ErreurBus::Config("capacite_emission"));
        }
        if config.attente_reconnexion.is_zero() {
            return Err(ErreurBus::Config("attente_reconnexion"));
        }
        if config.seuil_degrade == 0 {
            return Err(ErreurBus::Config("seuil_degrade"));
        }
        let numero = u16::try_from(self.bus.len()).map_err(|_| ErreurBus::Config("bus"))?;
        backend
            .open(&config.backend_id)
            .await
            .map_err(ErreurBus::Ouverture)?;
        let id = IdBus::new(numero);
        let (cmd_tx, cmd_rx) = mpsc::channel(FILE_COMMANDES);
        let (arret_tx, arret_rx) = watch::channel(false);
        let (etat_tx, etat_rx) = watch::channel(EtatBus::Actif);
        let compteurs = Arc::new(CptBus::default());
        let tache = Tache {
            backend,
            backend_id: config.backend_id,
            fd: config.fd_autorise,
            attente: config.attente_reconnexion,
            bus: id,
            horloge: self.horloge,
            cpt: compteurs.clone(),
            etat: GardeEtat(etat_tx),
            arret: arret_rx,
            commandes: cmd_rx,
            abos: Vec::new(),
            seq: 0,
        };
        // Une panique de la tâche est contenue par `tokio::spawn` : `GardeEtat` passe le bus à
        // `Arrete` et les files des abonnés se ferment au déroulement de la pile ; les autres bus
        // ne sont pas touchés. Pas de relance automatique dans ce paquet : elle demande une
        // fabrique de backend (reportée).
        let tache = tokio::spawn(tache.executer());
        self.bus.push(Bus {
            nom,
            delai_frein: config.delai_frein,
            commandes: cmd_tx,
            arret: arret_tx,
            etat: etat_rx,
            compteurs,
            tache,
        });
        Ok(id)
    }

    pub fn id(&self, nom: &str) -> Option<IdBus> {
        let i = self.bus.iter().position(|b| b.nom.as_str() == nom)?;
        u16::try_from(i).ok().map(IdBus::new)
    }

    pub fn nom(&self, bus: IdBus) -> Option<&NomBus> {
        self.entree(bus).map(|b| &b.nom)
    }

    fn entree(&self, bus: IdBus) -> Option<&Bus> {
        self.bus.get(usize::from(bus.numero()))
    }

    /// `qui` : identité de l'abonné (servira à ne pas lui renvoyer ses propres émissions).
    /// `accordes` : filtre imposé par les droits ; `demandes` : filtre voulu par l'abonné.
    #[allow(clippy::too_many_arguments)]
    pub async fn abonner(
        &self,
        bus: IdBus,
        qui: u64,
        accordes: &[Filtre],
        demandes: &[Filtre],
        politique: Politique,
        capacite: usize,
        echo: bool,
    ) -> Result<AbonnementCan, ErreurBus> {
        let b = self.entree(bus).ok_or(ErreurBus::BusInconnu)?;
        if capacite == 0 || capacite > CAPACITE_MAX {
            return Err(ErreurBus::Capacite);
        }
        // Écart au cahier : `qui` et `echo` ne servent qu'à l'émission (paquet suivant) ; ils ne
        // sont pas stockés ici pour ne pas porter de champ jamais lu.
        let _ = (qui, echo);
        let (sortie, entree) = match politique {
            Politique::Telemetrie => {
                let (tx, rx) = broadcast::channel(capacite);
                (Sortie::Tele(tx), Entree::Tele(rx))
            }
            Politique::Strict => {
                let (tx, rx) = mpsc::channel(capacite);
                let frein = b.delai_frein;
                (Sortie::Strict(tx, frein), Entree::Strict(rx))
            }
        };
        let raison = Arc::new(AtomicU8::new(RAISON_FERME));
        let cpt = Arc::new(CptAbo::default());
        let abo = AboTache {
            accordes: accordes.to_vec(),
            demandes: demandes.to_vec(),
            sortie,
            raison: raison.clone(),
            cpt: cpt.clone(),
        };
        // Compté avant l'envoi : la tâche peut retirer l'abonnement avant que `send` ne rende la main.
        b.compteurs.abonnements.fetch_add(1, Relaxed);
        if b.commandes.send(abo).await.is_err() {
            b.compteurs.abonnements.fetch_sub(1, Relaxed);
            return Err(ErreurBus::Arrete);
        }
        Ok(AbonnementCan {
            entree,
            raison,
            cpt,
            bus: b.compteurs.clone(),
        })
    }

    pub fn etat(&self, bus: IdBus) -> Option<EtatBus> {
        self.entree(bus).map(|b| *b.etat.borrow())
    }

    pub fn instantane(&self, bus: IdBus) -> Option<Instantane> {
        let b = self.entree(bus)?;
        let c = &b.compteurs;
        let etat = *b.etat.borrow();
        Some(Instantane {
            etat,
            recues: c.recues.load(Relaxed),
            emises: 0,
            rejetees: 0,
            perdues: c.perdues.load(Relaxed),
            filtrees: c.filtrees.load(Relaxed),
            invalides: c.invalides.load(Relaxed),
            retardees: c.retardees.load(Relaxed),
            reconnexions: c.reconnexions.load(Relaxed),
            // Un bus arrêté n'a plus d'abonnement ouvert (les files sont fermées).
            abonnements: if etat == EtatBus::Arrete {
                0
            } else {
                c.abonnements.load(Relaxed)
            },
        })
    }

    /// Arrête toutes les tâches de bus et attend leur fin.
    pub async fn arreter(self) {
        for b in &self.bus {
            b.arret.send_replace(true);
        }
        for b in self.bus {
            // Une tâche déjà morte par panique rend `Err` : rien d'autre à faire.
            let _ = b.tache.await;
        }
    }
}

enum Sortie {
    /// Diffusion à abonné unique : la tâche du bus n'attend jamais.
    Tele(broadcast::Sender<TrameBus>),
    /// File bornée et frein.
    Strict(mpsc::Sender<TrameBus>, Duration),
}

enum Entree {
    Tele(broadcast::Receiver<TrameBus>),
    Strict(mpsc::Receiver<TrameBus>),
}

pub struct AbonnementCan {
    entree: Entree,
    raison: Arc<AtomicU8>,
    cpt: Arc<CptAbo>,
    bus: Arc<CptBus>,
}

impl AbonnementCan {
    /// Trame suivante, ou marque de perte. Sûr à l'annulation : annulé, rien n'est consommé
    /// (`broadcast::Receiver::recv` et `mpsc::Receiver::recv` le sont ; les compteurs ne bougent
    /// qu'après leur retour).
    pub async fn suivante(&mut self) -> Result<Livraison, FinAbonnement> {
        match &mut self.entree {
            Entree::Tele(rx) => match rx.recv().await {
                Ok(t) => {
                    self.cpt.livrees.fetch_add(1, Relaxed);
                    Ok(Livraison::Trame(t))
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    self.cpt.perdues.fetch_add(n, Relaxed);
                    self.bus.perdues.fetch_add(n, Relaxed);
                    Ok(Livraison::Perte(n))
                }
                Err(broadcast::error::RecvError::Closed) => Err(FinAbonnement::Ferme),
            },
            Entree::Strict(rx) => match rx.recv().await {
                Some(t) => {
                    self.cpt.livrees.fetch_add(1, Relaxed);
                    Ok(Livraison::Trame(t))
                }
                None if self.raison.load(Relaxed) == RAISON_DEBORDEMENT => {
                    Err(FinAbonnement::Debordement)
                }
                None => Err(FinAbonnement::Ferme),
            },
        }
    }

    pub fn compteurs(&self) -> CompteursAbonnement {
        CompteursAbonnement {
            livrees: self.cpt.livrees.load(Relaxed),
            perdues: self.cpt.perdues.load(Relaxed),
            filtrees: self.cpt.filtrees.load(Relaxed),
        }
    }
}

/// Côté tâche d'un abonnement.
struct AboTache {
    accordes: Vec<Filtre>,
    demandes: Vec<Filtre>,
    sortie: Sortie,
    raison: Arc<AtomicU8>,
    cpt: Arc<CptAbo>,
}

enum Issue {
    Garde,
    Retire,
    Arret,
}

impl AboTache {
    fn abandonne(&self) -> bool {
        match &self.sortie {
            Sortie::Tele(tx) => tx.receiver_count() == 0,
            Sortie::Strict(tx, _) => tx.is_closed(),
        }
    }

    async fn livrer(&self, tb: TrameBus, cpt: &CptBus, arret: &mut watch::Receiver<bool>) -> Issue {
        if self.abandonne() {
            return Issue::Retire;
        }
        if !(passe(&self.accordes, &tb.trame) && passe(&self.demandes, &tb.trame)) {
            self.cpt.filtrees.fetch_add(1, Relaxed);
            cpt.filtrees.fetch_add(1, Relaxed);
            return Issue::Garde;
        }
        match &self.sortie {
            // `send` ne bloque jamais ; un abonné en retard perd ses plus anciennes trames.
            Sortie::Tele(tx) => match tx.send(tb) {
                Ok(_) => Issue::Garde,
                Err(_) => Issue::Retire,
            },
            Sortie::Strict(tx, frein) => match tx.try_send(tb) {
                Ok(()) => Issue::Garde,
                Err(mpsc::error::TrySendError::Closed(_)) => Issue::Retire,
                Err(mpsc::error::TrySendError::Full(tb)) => {
                    self.plein(tx, *frein, tb, cpt, arret).await
                }
            },
        }
    }

    /// File stricte pleine. Pendant l'attente du frein, la tâche ne distribue rien à personne sur
    /// CE bus (effet de tête de file, voulu) ; l'attente est bornée par `frein` et interrompue par
    /// l'arrêt ; aucun autre bus n'est touché (une tâche par bus).
    async fn plein(
        &self,
        tx: &mpsc::Sender<TrameBus>,
        frein: Duration,
        tb: TrameBus,
        cpt: &CptBus,
        arret: &mut watch::Receiver<bool>,
    ) -> Issue {
        if !frein.is_zero() {
            cpt.retardees.fetch_add(1, Relaxed);
            tokio::select! {
                biased;
                () = arret_demande(arret) => return Issue::Arret,
                r = tokio::time::timeout(frein, tx.reserve()) => match r {
                    Ok(Ok(place)) => {
                        place.send(tb);
                        return Issue::Garde;
                    }
                    Ok(Err(_)) => return Issue::Retire,
                    Err(_) => {}
                },
            }
        }
        // La trame sans place compte pour une perte ; l'abonné lira d'abord sa file, puis `Debordement`.
        self.cpt.perdues.fetch_add(1, Relaxed);
        cpt.perdues.fetch_add(1, Relaxed);
        self.raison.store(RAISON_DEBORDEMENT, Relaxed);
        Issue::Retire
    }
}

/// Rend la main quand l'arrêt est demandé (ou quand le registre a disparu).
async fn arret_demande(arret: &mut watch::Receiver<bool>) {
    let _ = arret.wait_for(|a| *a).await;
}

/// Passe l'état à `Arrete` quand la tâche se termine, normalement ou par panique.
struct GardeEtat(watch::Sender<EtatBus>);

impl Drop for GardeEtat {
    fn drop(&mut self) {
        self.0.send_replace(EtatBus::Arrete);
    }
}

struct Tache<D> {
    backend: D,
    backend_id: String,
    fd: bool,
    attente: Duration,
    bus: IdBus,
    horloge: Horloge,
    cpt: Arc<CptBus>,
    etat: GardeEtat,
    arret: watch::Receiver<bool>,
    commandes: mpsc::Receiver<AboTache>,
    abos: Vec<AboTache>,
    seq: u64,
}

impl<D: CanDriver> Tache<D> {
    async fn executer(mut self) {
        // `backend.recv()` doit être sûr à l'annulation : une commande ou l'arrêt l'interrompt.
        loop {
            tokio::select! {
                biased;
                () = arret_demande(&mut self.arret) => break,
                Some(abo) = self.commandes.recv() => self.abos.push(abo),
                r = self.backend.recv() => match r {
                    Ok(trame) => {
                        if self.distribuer(trame).await {
                            break;
                        }
                    }
                    Err(DriverError::Invalid(_)) => {
                        self.cpt.invalides.fetch_add(1, Relaxed);
                        tokio::task::yield_now().await;
                    }
                    Err(DriverError::Timeout) => tokio::task::yield_now().await,
                    Err(DriverError::Disconnected) => {
                        if self.reconnecter().await {
                            break;
                        }
                    }
                },
            }
        }
        self.backend.close().await;
        // `self` tombe ici : les files des abonnés se ferment, l'état passe à `Arrete`.
    }

    /// Vrai si l'arrêt a été demandé pendant la distribution.
    async fn distribuer(&mut self, trame: CanFrame) -> bool {
        // Une trame FD écartée ne consomme pas de numéro : la séquence n'a pas de trou.
        if trame.is_fd() && !self.fd {
            self.cpt.invalides.fetch_add(1, Relaxed);
            return false;
        }
        self.seq += 1;
        self.cpt.recues.fetch_add(1, Relaxed);
        let tb = TrameBus {
            bus: self.bus,
            seq: self.seq,
            horodatage_us: self.horloge.maintenant_us(),
            sens: Sens::Recue,
            trame,
        };
        let mut i = 0;
        while i < self.abos.len() {
            match self.abos[i].livrer(tb, &self.cpt, &mut self.arret).await {
                Issue::Garde => i += 1,
                Issue::Retire => {
                    self.abos.remove(i);
                    self.cpt.abonnements.fetch_sub(1, Relaxed);
                }
                Issue::Arret => return true,
            }
        }
        false
    }

    /// Reconnexion après `Disconnected`. Vrai si l'arrêt a été demandé. Les abonnements restent
    /// ouverts : rien n'arrive, aucune perte n'est inventée.
    async fn reconnecter(&mut self) -> bool {
        self.etat.0.send_replace(EtatBus::Deconnecte);
        loop {
            let attente = tokio::time::sleep(self.attente);
            tokio::pin!(attente);
            loop {
                tokio::select! {
                    biased;
                    () = arret_demande(&mut self.arret) => return true,
                    Some(abo) = self.commandes.recv() => self.abos.push(abo),
                    () = &mut attente => break,
                }
            }
            self.cpt.reconnexions.fetch_add(1, Relaxed);
            tokio::select! {
                biased;
                () = arret_demande(&mut self.arret) => return true,
                r = self.backend.open(&self.backend_id) => {
                    if r.is_ok() {
                        self.etat.0.send_replace(EtatBus::Actif);
                        return false;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{NoeudVirtuel, ReglagesVirtuels, ReseauVirtuel};
    use tokio::time::{advance, sleep, timeout};

    const MS: Duration = Duration::from_millis(1);

    fn cfg(nom: &str) -> ConfigBus {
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

    fn trame(id: u32) -> CanFrame {
        CanFrame::new(id, false, &[id as u8]).unwrap()
    }

    fn reseau(nom: &str) -> ReseauVirtuel {
        ReseauVirtuel::new(nom, 1, ReglagesVirtuels::neutres(64, true)).unwrap()
    }

    /// Un bus sur un réseau neuf ; rend l'émetteur du test.
    async fn banc(f: &mut Fabric, c: ConfigBus) -> (IdBus, ReseauVirtuel, NoeudVirtuel) {
        let r = reseau(&c.nom);
        let id = f.ajouter_bus(c, r.noeud()).await.unwrap();
        (id, r.clone(), r.noeud())
    }

    async fn tele(f: &Fabric, id: IdBus, cap: usize) -> AbonnementCan {
        f.abonner(id, 1, &[], &[], Politique::Telemetrie, cap, false)
            .await
            .unwrap()
    }

    async fn strict(f: &Fabric, id: IdBus, cap: usize) -> AbonnementCan {
        f.abonner(id, 1, &[], &[], Politique::Strict, cap, false)
            .await
            .unwrap()
    }

    async fn seq(a: &mut AbonnementCan) -> u64 {
        match a.suivante().await {
            Ok(Livraison::Trame(t)) => t.seq,
            autre => panic!("trame attendue, reçu {autre:?}"),
        }
    }

    async fn ids(a: &mut AbonnementCan, n: usize) -> Vec<u32> {
        let mut v = Vec::new();
        for _ in 0..n {
            match a.suivante().await {
                Ok(Livraison::Trame(t)) => v.push(t.trame.id()),
                autre => panic!("trame attendue, reçu {autre:?}"),
            }
        }
        v
    }

    fn fil(id: u32, masque: u32) -> Filtre {
        Filtre {
            id,
            masque,
            etendu: None,
        }
    }

    /// Backend dont `recv` panique.
    struct Paniquant;
    impl CanDriver for Paniquant {
        async fn open(&mut self, _: &str) -> Result<(), DriverError> {
            Ok(())
        }
        async fn send(&mut self, _: CanFrame) -> Result<(), DriverError> {
            Ok(())
        }
        async fn recv(&mut self) -> Result<CanFrame, DriverError> {
            panic!("défaut simulé du backend")
        }
        async fn close(&mut self) {}
    }

    #[test]
    fn nom_de_bus_suit_la_regle() {
        assert_eq!(NomBus::new("bus_1-a").unwrap().as_str(), "bus_1-a");
        for mauvais in ["", "a/b", "a.b", "é"] {
            assert_eq!(
                NomBus::new(mauvais),
                Err(ErreurBus::NomInvalide(mauvais.to_string()))
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn horloge_avance_avec_le_temps_tokio() {
        let h = Horloge::avec_epoque(1_000);
        assert_eq!(h.maintenant_us(), 1_000);
        advance(5 * MS).await;
        let t = h.maintenant_us();
        assert_eq!(t, 6_000);
        assert!(h.maintenant_us() >= t);
    }

    #[tokio::test(start_paused = true)]
    async fn ajouter_bus_refuse_les_configurations_invalides() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let r = reseau("a");
        let essai = |c: ConfigBus| {
            let n = r.noeud();
            (c, n)
        };
        let (c, n) = essai(ConfigBus {
            nom: "a/b".into(),
            ..cfg("a")
        });
        assert_eq!(
            f.ajouter_bus(c, n).await,
            Err(ErreurBus::NomInvalide("a/b".into()))
        );
        let (c, n) = essai(ConfigBus {
            capacite_emission: 0,
            ..cfg("a")
        });
        assert_eq!(
            f.ajouter_bus(c, n).await,
            Err(ErreurBus::Config("capacite_emission"))
        );
        let (c, n) = essai(ConfigBus {
            attente_reconnexion: Duration::ZERO,
            ..cfg("a")
        });
        assert_eq!(
            f.ajouter_bus(c, n).await,
            Err(ErreurBus::Config("attente_reconnexion"))
        );
        let (c, n) = essai(ConfigBus {
            seuil_degrade: 0,
            ..cfg("a")
        });
        assert_eq!(
            f.ajouter_bus(c, n).await,
            Err(ErreurBus::Config("seuil_degrade"))
        );
        assert_eq!(f.id("a"), None);
        // Doublon : le premier est inscrit, le second refusé.
        let (c, n) = essai(cfg("a"));
        assert_eq!(f.ajouter_bus(c, n).await, Ok(IdBus::new(0)));
        let (c, n) = essai(cfg("a"));
        assert_eq!(
            f.ajouter_bus(c, n).await,
            Err(ErreurBus::NomDuplique("a".into()))
        );
        assert_eq!(f.id("a"), Some(IdBus::new(0)));
        assert_eq!(f.nom(IdBus::new(0)).map(NomBus::as_str), Some("a"));
        assert_eq!(f.nom(IdBus::new(1)), None);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn ouverture_refusee_n_inscrit_rien() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let r = reseau("a");
        r.deconnecter();
        assert_eq!(
            f.ajouter_bus(cfg("a"), r.noeud()).await,
            Err(ErreurBus::Ouverture(DriverError::Disconnected))
        );
        assert_eq!(f.id("a"), None);
    }

    #[tokio::test(start_paused = true)]
    async fn trame_recue_est_datee_et_numerotee() {
        let mut f = Fabric::new(Horloge::avec_epoque(1_000));
        let (id, _r, mut tx) = banc(&mut f, cfg("a")).await;
        let mut abo = tele(&f, id, 8).await;
        advance(2 * MS).await;
        for n in 1..=3 {
            tx.send(trame(n)).await.unwrap();
        }
        for n in 1..=3u64 {
            let Ok(Livraison::Trame(t)) = abo.suivante().await else {
                panic!("trame attendue");
            };
            assert_eq!(t.seq, n);
            assert_eq!(t.bus, id);
            assert_eq!(t.sens, Sens::Recue);
            assert_eq!(t.horodatage_us, 3_000);
            assert_eq!(t.trame, trame(n as u32));
        }
        let i = f.instantane(id).unwrap();
        assert_eq!((i.recues, i.emises, i.rejetees), (3, 0, 0));
        assert_eq!(abo.compteurs().livrees, 3);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn deux_abonnes_voient_la_meme_suite() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut tx) = banc(&mut f, cfg("a")).await;
        let mut a1 = tele(&f, id, 8).await;
        let mut a2 = strict(&f, id, 8).await;
        for n in 1..=3 {
            tx.send(trame(n)).await.unwrap();
            advance(MS).await;
        }
        for _ in 0..3 {
            assert_eq!(a1.suivante().await, a2.suivante().await);
        }
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn deux_bus_ne_se_melangent_pas() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (a, _ra, mut txa) = banc(&mut f, cfg("a")).await;
        let (b, _rb, mut txb) = banc(&mut f, cfg("b")).await;
        assert_eq!((a.numero(), b.numero()), (0, 1));
        let mut aa = tele(&f, a, 8).await;
        let mut ab = tele(&f, b, 8).await;
        for n in 1..=2 {
            txa.send(trame(n)).await.unwrap();
        }
        for n in 11..=13 {
            txb.send(trame(n)).await.unwrap();
        }
        assert_eq!(ids(&mut aa, 2).await, [1, 2]);
        assert_eq!(ids(&mut ab, 3).await, [11, 12, 13]);
        assert!(timeout(5 * MS, aa.suivante()).await.is_err());
        assert!(timeout(5 * MS, ab.suivante()).await.is_err());
        assert_eq!(f.instantane(a).unwrap().recues, 2);
        assert_eq!(f.instantane(b).unwrap().recues, 3);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn filtre_demande_restreint() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut tx) = banc(&mut f, cfg("a")).await;
        let mut abo = f
            .abonner(
                id,
                1,
                &[],
                &[fil(0x100, 0x7FF)],
                Politique::Telemetrie,
                8,
                false,
            )
            .await
            .unwrap();
        for i in [0x100, 0x200, 0x100] {
            tx.send(trame(i)).await.unwrap();
        }
        assert_eq!(ids(&mut abo, 2).await, [0x100, 0x100]);
        assert_eq!(abo.compteurs().filtrees, 1);
        assert_eq!(f.instantane(id).unwrap().filtrees, 1);
        // Une trame filtrée n'est pas une perte.
        assert_eq!(f.instantane(id).unwrap().perdues, 0);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn filtre_accorde_et_demande_se_croisent() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut tx) = banc(&mut f, cfg("a")).await;
        // Accordé : 0x100..=0x10F. Demandé, plus large : 0x100..=0x1FF.
        let mut abo = f
            .abonner(
                id,
                1,
                &[fil(0x100, 0x7F0)],
                &[fil(0x100, 0x700)],
                Politique::Telemetrie,
                8,
                false,
            )
            .await
            .unwrap();
        for i in [0x105, 0x150, 0x200, 0x10F] {
            tx.send(trame(i)).await.unwrap();
        }
        assert_eq!(ids(&mut abo, 2).await, [0x105, 0x10F]);
        assert_eq!(abo.compteurs().filtrees, 2);
        assert_eq!(f.instantane(id).unwrap().filtrees, 2);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn plusieurs_filtres_se_combinent_en_ou() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut tx) = banc(&mut f, cfg("a")).await;
        let ou = [
            fil(1, 0x7FF),
            Filtre {
                id: 2,
                masque: 0x7FF,
                etendu: Some(true),
            },
        ];
        let mut abo = f
            .abonner(id, 1, &[], &ou, Politique::Telemetrie, 8, false)
            .await
            .unwrap();
        tx.send(trame(1)).await.unwrap();
        tx.send(trame(2)).await.unwrap(); // standard : refusée par `etendu`
        tx.send(CanFrame::new(2, true, &[]).unwrap()).await.unwrap();
        tx.send(trame(3)).await.unwrap();
        assert_eq!(ids(&mut abo, 2).await, [1, 2]);
        sleep(MS).await;
        assert_eq!(abo.compteurs().filtrees, 2);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn telemetrie_signale_la_perte_et_continue() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut tx) = banc(&mut f, cfg("a")).await;
        let mut abo = tele(&f, id, 2).await;
        for n in 1..=5 {
            tx.send(trame(n)).await.unwrap();
        }
        sleep(MS).await;
        assert_eq!(abo.suivante().await, Ok(Livraison::Perte(3)));
        assert_eq!(seq(&mut abo).await, 4);
        assert_eq!(seq(&mut abo).await, 5);
        let c = abo.compteurs();
        assert_eq!((c.livrees, c.perdues), (2, 3));
        let i = f.instantane(id).unwrap();
        assert_eq!((i.recues, i.perdues), (5, 3));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn abonne_lent_en_telemetrie_ne_gene_pas_les_autres() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut tx) = banc(&mut f, cfg("a")).await;
        let _lent = tele(&f, id, 1).await;
        let mut vif = tele(&f, id, 32).await;
        let debut = Instant::now();
        for n in 1..=10 {
            tx.send(trame(n)).await.unwrap();
        }
        for n in 1..=10 {
            assert_eq!(seq(&mut vif).await, n);
        }
        assert_eq!(Instant::now(), debut);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn strict_sans_frein_ferme_au_debordement() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut tx) = banc(&mut f, cfg("a")).await;
        let mut abo = strict(&f, id, 2).await;
        for n in 1..=3 {
            tx.send(trame(n)).await.unwrap();
        }
        sleep(MS).await;
        assert_eq!(f.instantane(id).unwrap().abonnements, 0);
        assert_eq!(seq(&mut abo).await, 1);
        assert_eq!(seq(&mut abo).await, 2);
        assert_eq!(abo.suivante().await, Err(FinAbonnement::Debordement));
        assert_eq!(abo.compteurs().perdues, 1);
        assert_eq!(f.instantane(id).unwrap().perdues, 1);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn strict_avec_frein_attend_puis_livre() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let c = ConfigBus {
            delai_frein: 50 * MS,
            ..cfg("a")
        };
        let (id, _r, mut tx) = banc(&mut f, c).await;
        let mut abo = strict(&f, id, 1).await;
        tx.send(trame(1)).await.unwrap();
        tx.send(trame(2)).await.unwrap();
        sleep(10 * MS).await;
        assert_eq!(seq(&mut abo).await, 1);
        assert_eq!(seq(&mut abo).await, 2);
        let i = f.instantane(id).unwrap();
        assert_eq!((i.retardees, i.perdues, i.abonnements), (1, 0, 1));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn strict_avec_frein_ferme_apres_le_delai() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let c = ConfigBus {
            delai_frein: 50 * MS,
            ..cfg("a")
        };
        let (id, _r, mut tx) = banc(&mut f, c).await;
        let mut abo = strict(&f, id, 1).await;
        tx.send(trame(1)).await.unwrap();
        tx.send(trame(2)).await.unwrap();
        sleep(49 * MS).await;
        assert_eq!(f.instantane(id).unwrap().abonnements, 1);
        sleep(MS).await;
        tokio::task::yield_now().await;
        let i = f.instantane(id).unwrap();
        assert_eq!((i.abonnements, i.retardees, i.perdues), (0, 1, 1));
        assert_eq!(seq(&mut abo).await, 1);
        assert_eq!(abo.suivante().await, Err(FinAbonnement::Debordement));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn le_frein_d_un_bus_ne_retarde_pas_un_autre_bus() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let c = ConfigBus {
            delai_frein: 50 * MS,
            ..cfg("a")
        };
        let (a, _ra, mut txa) = banc(&mut f, c).await;
        let (b, _rb, mut txb) = banc(&mut f, cfg("b")).await;
        let _bloque = strict(&f, a, 1).await;
        let mut ab = tele(&f, b, 8).await;
        txa.send(trame(1)).await.unwrap();
        txa.send(trame(2)).await.unwrap();
        sleep(MS).await; // le bus A attend son frein
        let debut = Instant::now();
        txb.send(trame(7)).await.unwrap();
        assert_eq!(seq(&mut ab).await, 1);
        assert_eq!(Instant::now(), debut);
        assert_eq!(f.instantane(a).unwrap().retardees, 1);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn trame_fd_sur_bus_classique_est_ecartee() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut tx) = banc(&mut f, cfg("a")).await;
        let mut abo = tele(&f, id, 8).await;
        tx.send(trame(1)).await.unwrap();
        tx.send(CanFrame::new_fd(2, false, &[0; 12], false, false).unwrap())
            .await
            .unwrap();
        tx.send(trame(3)).await.unwrap();
        assert_eq!(seq(&mut abo).await, 1);
        let Ok(Livraison::Trame(t)) = abo.suivante().await else {
            panic!("trame attendue");
        };
        assert_eq!((t.seq, t.trame.id()), (2, 3));
        let i = f.instantane(id).unwrap();
        assert_eq!((i.invalides, i.recues), (1, 2));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn deconnexion_puis_reconnexion() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, r, mut tx) = banc(&mut f, cfg("a")).await;
        let mut abo = tele(&f, id, 8).await;
        assert_eq!(f.etat(id), Some(EtatBus::Actif));
        r.deconnecter();
        sleep(25 * MS).await; // essais à 10 ms et 20 ms : refusés
        assert_eq!(f.etat(id), Some(EtatBus::Deconnecte));
        assert_eq!(f.instantane(id).unwrap().reconnexions, 2);
        r.reconnecter();
        sleep(10 * MS).await; // essai à 30 ms : accepté
        assert_eq!(f.etat(id), Some(EtatBus::Actif));
        let i = f.instantane(id).unwrap();
        assert_eq!((i.reconnexions, i.perdues, i.abonnements), (3, 0, 1));
        tx.send(trame(5)).await.unwrap();
        assert_eq!(seq(&mut abo).await, 1);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn arret_livre_ce_qui_reste_puis_ferme() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut tx) = banc(&mut f, cfg("a")).await;
        let mut t = tele(&f, id, 8).await;
        let mut s = strict(&f, id, 8).await;
        tx.send(trame(1)).await.unwrap();
        tx.send(trame(2)).await.unwrap();
        sleep(MS).await;
        f.arreter().await;
        for a in [&mut t, &mut s] {
            assert_eq!(seq(a).await, 1);
            assert_eq!(seq(a).await, 2);
            assert_eq!(a.suivante().await, Err(FinAbonnement::Ferme));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn suivante_annulee_ne_perd_rien() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut tx) = banc(&mut f, cfg("a")).await;
        let mut t = tele(&f, id, 4).await;
        let mut s = strict(&f, id, 4).await;
        for a in [&mut t, &mut s] {
            assert!(timeout(5 * MS, a.suivante()).await.is_err());
        }
        tx.send(trame(1)).await.unwrap();
        for a in [&mut t, &mut s] {
            // Annulée pendant que la trame est en route, puis rappelée.
            tokio::select! {
                biased;
                () = sleep(Duration::ZERO) => {}
                _ = a.suivante() => {}
            }
        }
        sleep(MS).await;
        for a in [&mut t, &mut s] {
            assert_eq!(seq(a).await, 1);
            assert_eq!(a.compteurs().perdues, 0);
        }
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn abonnement_abandonne_est_retire() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut tx) = banc(&mut f, cfg("a")).await;
        let t = tele(&f, id, 4).await;
        let s = strict(&f, id, 4).await;
        assert_eq!(f.instantane(id).unwrap().abonnements, 2);
        drop((t, s));
        assert_eq!(f.instantane(id).unwrap().abonnements, 2);
        tx.send(trame(1)).await.unwrap();
        sleep(MS).await;
        assert_eq!(f.instantane(id).unwrap().abonnements, 0);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn panique_de_la_tache_arrete_le_bus_seul() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let p = f.ajouter_bus(cfg("p"), Paniquant).await.unwrap();
        let (b, _r, mut tx) = banc(&mut f, cfg("b")).await;
        let mut abo_b = tele(&f, b, 4).await;
        // La panique peut survenir avant ou après l'abonnement : les deux cas finissent en `Ferme`.
        let abo_p = f
            .abonner(p, 1, &[], &[], Politique::Telemetrie, 4, false)
            .await;
        sleep(MS).await;
        assert_eq!(f.etat(p), Some(EtatBus::Arrete));
        assert_eq!(f.instantane(p).unwrap().abonnements, 0);
        if let Ok(mut a) = abo_p {
            assert_eq!(a.suivante().await, Err(FinAbonnement::Ferme));
        }
        assert_eq!(
            f.abonner(p, 1, &[], &[], Politique::Strict, 4, false)
                .await
                .err(),
            Some(ErreurBus::Arrete)
        );
        assert_eq!(f.etat(b), Some(EtatBus::Actif));
        tx.send(trame(1)).await.unwrap();
        assert_eq!(seq(&mut abo_b).await, 1);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn abonner_refuse_capacite_nulle_bus_inconnu_bus_arrete() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, _tx) = banc(&mut f, cfg("a")).await;
        let p = f.ajouter_bus(cfg("p"), Paniquant).await.unwrap();
        sleep(MS).await;
        let essai = |bus, cap| f.abonner(bus, 1, &[], &[], Politique::Telemetrie, cap, false);
        assert_eq!(essai(id, 0).await.err(), Some(ErreurBus::Capacite));
        assert_eq!(
            essai(IdBus::new(9), 4).await.err(),
            Some(ErreurBus::BusInconnu)
        );
        assert_eq!(essai(p, 4).await.err(), Some(ErreurBus::Arrete));
        f.arreter().await;
    }

    /// Un scénario avec perte et gigue ; rend tout ce que l'abonné a vu.
    async fn scenario() -> Vec<Result<Livraison, FinAbonnement>> {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let reglages = ReglagesVirtuels {
            latence: 2 * MS,
            gigue: 3 * MS,
            perte_pm: 200,
            ..ReglagesVirtuels::neutres(64, true)
        };
        let r = ReseauVirtuel::new("a", 7, reglages).unwrap();
        let id = f.ajouter_bus(cfg("a"), r.noeud()).await.unwrap();
        let mut tx = r.noeud();
        let mut abo = tele(&f, id, 128).await;
        for n in 0..50 {
            tx.send(trame(n)).await.unwrap();
            sleep(MS).await;
        }
        let mut vu = Vec::new();
        while let Ok(l) = timeout(100 * MS, abo.suivante()).await {
            vu.push(l);
        }
        f.arreter().await;
        vu
    }

    #[tokio::test(start_paused = true)]
    async fn meme_scenario_meme_resultat() {
        let (a, b) = (scenario().await, scenario().await);
        assert!(!a.is_empty() && a.len() < 50);
        assert_eq!(a, b);
    }
}
