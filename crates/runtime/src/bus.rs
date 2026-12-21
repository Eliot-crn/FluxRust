//! Bus CAN logiciel : registre de bus logiques, une tâche par bus qui lit son backend, date et
//! numérote chaque trame, puis la distribue à des abonnés qui ont chacun leur file bornée
//! (télémétrie : perte signalée ; strict : échec ou frein borné). Côté émission : une file bornée
//! par bus et une poignée `EmetteurCan` ; la trame émise est redistribuée (`Sens::Emise`) ; les
//! `Timeout` répétés du backend mettent le bus en `Degrade`. Un bus inscrit avec une fabrique de
//! backend (`ajouter_bus_relancable`) est relancé après une panique de sa tâche (FAB-04), dans une
//! limite, puis mis en quarantaine.
//!
//! Hors de ce fichier (paquets suivants) : droits et budgets par module.
//! Ce que rien ne prouve ici : seul un backend virtuel a servi aux essais.

use fluxrust_core::{nom_valide, CanDriver, CanFrame, DriverError, IdBus, Sens, TrameBus};
use std::collections::VecDeque;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{
    broadcast, mpsc, oneshot, watch, OwnedSemaphorePermit, Semaphore, TryAcquireError,
};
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
    /// Abonnement strict fermé parce que sa file était pleine : au moins une trame perdue (FAB-11).
    Debordement,
    /// Arrêt demandé du bus, ou registre lâché : fin normale, rien n'est perdu.
    /// Aussi : abonné retiré parce que son propre `Waker` a paniqué (D-05d) ; pour lui seul, les
    /// trames passées après son retrait ne lui sont pas livrées.
    Ferme,
    /// La tâche du bus s'est terminée sans arrêt demandé (panique). Des trames ont pu passer sans
    /// être vues, en nombre inconnu. Ne dit pas si le bus reviendra (relance ou quarantaine) :
    /// il faut s'abonner de nouveau (ADR-0007).
    Panne,
}

/// Configuration d'un bus. Aucune valeur par défaut.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigBus {
    pub nom: String,
    /// Identifiant propre au backend, passé tel quel à `CanDriver::open`.
    pub backend_id: String,
    pub fd_autorise: bool,
    /// Taille de la file d'émission du bus ; au moins 1.
    pub capacite_emission: usize,
    /// Frein du niveau strict ; nul = échec immédiat.
    pub delai_frein: Duration,
    /// Attente entre deux essais de reconnexion ; non nulle.
    pub attente_reconnexion: Duration,
    /// Nombre de `Timeout` consécutifs du backend avant `Degrade` ; au moins 1.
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

/// Pourquoi une émission a échoué. Un module ne voit jamais `DriverError`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErreurEmission {
    /// La file d'émission du bus est pleine : refus immédiat.
    FilePleine,
    /// L'échéance de l'appelant est passée, ou le pilote a rendu `Timeout`.
    /// Si la trame avait déjà été donnée au pilote, son sort est indéterminé.
    Echeance,
    /// Le bus est `Deconnecte` : rien n'est gardé pour plus tard.
    BusDeconnecte,
    /// La tâche du bus est arrêtée (arrêt demandé ou panique).
    BusArrete,
    /// Trame FD sur un bus classique, ou `DriverError::Invalid` du pilote.
    TrameInvalide,
    /// Droit d'émettre absent. Jamais rendu par ce fichier : réservé au contexte des modules (D-05).
    DroitRefuse,
}

impl std::fmt::Display for ErreurEmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let texte = match self {
            Self::FilePleine => "file d'émission pleine",
            Self::Echeance => "échéance d'émission dépassée",
            Self::BusDeconnecte => "bus déconnecté",
            Self::BusArrete => "bus arrêté",
            Self::TrameInvalide => "trame invalide pour ce bus",
            Self::DroitRefuse => "droit d'émettre refusé",
        };
        f.write_str(texte)
    }
}

impl std::error::Error for ErreurEmission {}

/// États d'une trame émise (FAB-14). Un état ne prouve que ce qu'il dit.
/// Où le lire : `EnFile` = `Instantane.en_file` ; `AccepteeBackend` = `Instantane.emises` et le `Ok`
/// de `emettre` ; `LivreePairVirtuel` = `CompteursVirtuels.livrees` du réseau virtuel (le bus logiciel
/// ne le sait pas) ; `Echec` = l'`Err` de `emettre` et les compteurs d'émission d'`Instantane`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EtatEmission {
    EnFile,
    AccepteeBackend,
    LivreePairVirtuel,
    Echec,
}

/// Compteurs d'un bus, copiés à un instant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Instantane {
    pub etat: EtatBus,
    /// Trames distribuables sorties du backend.
    pub recues: u64,
    /// Trames acceptées par le pilote (`send` a rendu `Ok`).
    pub emises: u64,
    /// Émissions refusées parce que la file d'émission était pleine.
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
    /// Abonnements ouverts en ce moment. Un abonnement lâché reste compté jusqu'à la prochaine purge
    /// (commande reçue, une fois la liste de la tâche assez grande) ou jusqu'à la trame suivante.
    pub abonnements: u64,
    /// Émissions en attente dans la file, en ce moment (0 si le bus est arrêté).
    pub en_file: u64,
    /// Trames écartées de la file sans être envoyées (échéance ou abandon de l'appelant).
    pub echeances: u64,
    /// Appelant parti alors que la trame était chez le pilote.
    pub echeances_apres_remise: u64,
    /// Émissions refusées par `BusDeconnecte`.
    pub emissions_coupees: u64,
    /// `DriverError::Timeout` rendus par le pilote (`recv` et `send`).
    pub timeouts: u64,
    /// Changements d'état du bus.
    pub transitions: u64,
    /// Tâches relancées après une panique ou une ouverture refusée (0 pour un bus sans fabrique).
    pub relances: u64,
    /// Limite de relances dépassée : le bus reste `Arrete`, plus aucune relance.
    pub quarantaine: bool,
    /// Gestes de la tâche du bus (réveiller ou lâcher un abonné ou un appelant) dont la panique a
    /// été attrapée : le code d'un module, un `Waker` écrit à la main, a paniqué dans la tâche du bus
    /// partagé. Le fautif est retiré et le bus continue.
    pub reveils_en_panique: u64,
}

/// Limite de relances de la tâche d'un bus. Aucune valeur par défaut.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReglagesRelance {
    /// Échecs tolérés sur `fenetre_relances` ; un de plus met le bus en quarantaine.
    pub relances: u32,
    /// Fenêtre glissante du compte des échecs ; non nulle.
    pub fenetre_relances: Duration,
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
    emises: AtomicU64,
    rejetees: AtomicU64,
    echeances: AtomicU64,
    echeances_apres_remise: AtomicU64,
    emissions_coupees: AtomicU64,
    timeouts: AtomicU64,
    transitions: AtomicU64,
    /// Dernier numéro pris par une tâche : la séquence survit aux relances (FAB-16).
    seq: AtomicU64,
    relances: AtomicU64,
    quarantaine: AtomicBool,
    reveils_en_panique: AtomicU64,
}

#[derive(Default)]
struct CptAbo {
    livrees: AtomicU64,
    perdues: AtomicU64,
    filtrees: AtomicU64,
}

/// Taille minimale de la liste des abonnés avant une purge (voir `Tache::inscrire`).
const PLANCHER_PURGE: usize = 16;

/// Commandes d'abonnement en file : un abonné au-delà attend une place (voir `Fabric::abonner`).
const FILE_COMMANDES: usize = 8;

const RAISON_FERME: u8 = 0;
const RAISON_DEBORDEMENT: u8 = 1;
/// Abonné retiré parce que son propre `Waker` a paniqué : le bus tourne, ce n'est pas une panne.
const RAISON_REVEIL: u8 = 2;

/// Bus : ce que le registre garde d'une tâche.
struct Bus {
    nom: NomBus,
    delai_frein: Duration,
    acces: watch::Receiver<Acces>,
    fd_autorise: bool,
    arret: watch::Sender<bool>,
    etat: watch::Receiver<EtatBus>,
    compteurs: Arc<CptBus>,
    tache: JoinHandle<()>,
}

/// Les deux files d'une génération de la tâche (chaque génération a les siennes).
/// Sort des poignées après une panique, pour un bus relançable :
/// - un abonnement a son état dans la tâche morte (file, filtres) ; le rattacher cacherait une perte
///   de nombre inconnu (trames du backend entre la panique et la relance), ce que `Strict` interdit
///   (FAB-11) ; l'abonné lit `Panne` (ADR-0007) : il faut s'abonner de nouveau ;
/// - un émetteur n'a aucun état dans la tâche ; ses droits sont portés par la poignée et fixés au
///   démarrage (FAB-23) : il lit les files de la génération courante, rien de ce qui était en file ne
///   survit. Entre la panique et la relance, la file lue est fermée : `BusArrete`.
#[derive(Clone)]
struct Acces {
    commandes: mpsc::UnboundedSender<AboTache>,
    /// `FILE_COMMANDES` places : une par commande en file (le canal lui-même n'attend jamais).
    places: Arc<Semaphore>,
    emissions: mpsc::Sender<Demande>,
    /// Levé par la tâche de cette génération quand elle sort de sa boucle par l'arrêt. File fermée
    /// sans débordement ni retrait du fautif : drapeau levé = `Ferme`, sinon `Panne` (ADR-0007).
    fin_propre: Arc<AtomicBool>,
}

/// Ce qu'il faut pour bâtir une génération de la tâche d'un bus.
#[derive(Clone)]
struct Moule {
    backend_id: String,
    fd: bool,
    attente: Duration,
    seuil: u32,
    capacite_emission: usize,
    bus: IdBus,
    horloge: Horloge,
    cpt: Arc<CptBus>,
    etat: Arc<watch::Sender<EtatBus>>,
    acces: Arc<watch::Sender<Acces>>,
    arret: watch::Receiver<bool>,
}

impl Moule {
    /// Seul endroit où une `Tache` est bâtie : état garde neuve, passée à `Actif`.
    fn tache<D>(
        &self,
        backend: D,
        commandes: mpsc::UnboundedReceiver<AboTache>,
        emissions: mpsc::Receiver<Demande>,
        fin_propre: Arc<AtomicBool>,
    ) -> Tache<D> {
        let etat = GardeEtat {
            tx: self.etat.clone(),
            cpt: self.cpt.clone(),
            bus: self.bus,
        };
        etat.passer(EtatBus::Actif);
        Tache {
            backend,
            backend_id: self.backend_id.clone(),
            fd: self.fd,
            attente: self.attente,
            bus: self.bus,
            horloge: self.horloge,
            cpt: self.cpt.clone(),
            etat,
            arret: self.arret.clone(),
            commandes,
            emissions,
            fin_propre,
            seuil: self.seuil,
            timeouts_suite: 0,
            abos: Vec::new(),
            seuil_purge: PLANCHER_PURGE,
            seq: self.cpt.seq.load(Relaxed),
        }
    }

    /// Génération suivante : files neuves, publiées, puis état `Actif`. Aucun `.await` ici.
    fn renouveler<D>(&self, backend: D) -> Tache<D> {
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (emi_tx, emi_rx) = mpsc::channel(self.capacite_emission);
        let fin_propre = Arc::new(AtomicBool::new(false));
        self.acces.send_replace(Acces {
            commandes: cmd_tx,
            places: Arc::new(Semaphore::new(FILE_COMMANDES)),
            emissions: emi_tx,
            fin_propre: fin_propre.clone(),
        });
        self.tache(backend, cmd_rx, emi_rx, fin_propre)
    }
}

pub struct Fabric {
    horloge: Horloge,
    bus: Vec<Bus>,
}

/// Capacités de file de `tokio` : au-delà, `channel` panique.
const CAPACITE_MAX: usize = usize::MAX >> 3;

impl Fabric {
    pub fn new(horloge: Horloge) -> Self {
        Self {
            horloge,
            bus: Vec::new(),
        }
    }

    /// Contrôles communs aux deux entrées d'inscription : nom, configuration, numéro du bus.
    fn controler(&self, config: &ConfigBus) -> Result<(NomBus, IdBus), ErreurBus> {
        let nom = NomBus::new(&config.nom)?;
        if self.bus.iter().any(|b| b.nom == nom) {
            return Err(ErreurBus::NomDuplique(config.nom.clone()));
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
        Ok((nom, IdBus::new(numero)))
    }

    /// Bâtit la première génération, la fait lancer par `lancer` (qui rend le `JoinHandle` gardé par
    /// le registre) et inscrit le bus. `backend` est déjà ouvert.
    fn inscrire<D>(
        &mut self,
        (nom, id): (NomBus, IdBus),
        config: ConfigBus,
        backend: D,
        lancer: impl FnOnce(Moule, Tache<D>) -> JoinHandle<()>,
    ) {
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (emi_tx, emi_rx) = mpsc::channel(config.capacite_emission);
        let fin_propre = Arc::new(AtomicBool::new(false));
        let (acces_tx, acces_rx) = watch::channel(Acces {
            commandes: cmd_tx,
            places: Arc::new(Semaphore::new(FILE_COMMANDES)),
            emissions: emi_tx,
            fin_propre: fin_propre.clone(),
        });
        let (arret_tx, arret_rx) = watch::channel(false);
        let (etat_tx, etat_rx) = watch::channel(EtatBus::Actif);
        let compteurs = Arc::new(CptBus::default());
        let moule = Moule {
            backend_id: config.backend_id,
            fd: config.fd_autorise,
            attente: config.attente_reconnexion,
            seuil: config.seuil_degrade,
            capacite_emission: config.capacite_emission,
            bus: id,
            horloge: self.horloge,
            cpt: compteurs.clone(),
            etat: Arc::new(etat_tx),
            acces: Arc::new(acces_tx),
            arret: arret_rx,
        };
        let tache = moule.tache(backend, cmd_rx, emi_rx, fin_propre);
        let tache = lancer(moule, tache);
        self.bus.push(Bus {
            nom,
            delai_frein: config.delai_frein,
            acces: acces_rx,
            fd_autorise: config.fd_autorise,
            arret: arret_tx,
            etat: etat_rx,
            compteurs,
            tache,
        });
    }

    /// Ouvre le backend et lance la tâche du bus. En cas d'erreur, rien n'est inscrit.
    /// Un bus inscrit sans fabrique n'est pas relancé : sa panique le laisse `Arrete`.
    pub async fn ajouter_bus<D: CanDriver + 'static>(
        &mut self,
        config: ConfigBus,
        mut backend: D,
    ) -> Result<IdBus, ErreurBus> {
        let c = self.controler(&config)?;
        backend
            .open(&config.backend_id)
            .await
            .map_err(ErreurBus::Ouverture)?;
        // Une panique de la tâche est contenue par `tokio::spawn` : `GardeEtat` passe le bus à
        // `Arrete` et les files des abonnés se ferment au déroulement de la pile ; les autres bus
        // ne sont pas touchés.
        self.inscrire(c.clone(), config, backend, |_, tache| {
            tokio::spawn(tache.executer())
        });
        Ok(c.1)
    }

    /// Comme `ajouter_bus`, mais le backend vient d'une fabrique : après une panique de la tâche du
    /// bus, une tâche neuve est lancée avec un backend neuf (FAB-04), après l'attente de MOD-36 et
    /// dans la limite de `relance`. Au-delà : quarantaine, le bus reste `Arrete`.
    /// La fabrique est appelée une fois ici, puis une fois par relance, dans la tâche relancée : sa
    /// panique compte comme un échec. Après une panique, l'instance précédente est lâchée sans
    /// `close` : le pilote doit libérer ses ressources à son `Drop`.
    /// Erreurs : celles de `ajouter_bus`, plus `Config("fenetre_relances")`. En cas d'erreur, rien
    /// n'est inscrit et rien n'est relancé.
    pub async fn ajouter_bus_relancable<D, F>(
        &mut self,
        config: ConfigBus,
        relance: ReglagesRelance,
        fabrique: F,
    ) -> Result<IdBus, ErreurBus>
    where
        D: CanDriver + 'static,
        F: Fn() -> D + Send + Sync + 'static,
    {
        let c = self.controler(&config)?;
        if relance.fenetre_relances.is_zero() {
            return Err(ErreurBus::Config("fenetre_relances"));
        }
        let mut backend = fabrique();
        backend
            .open(&config.backend_id)
            .await
            .map_err(ErreurBus::Ouverture)?;
        let fabrique = Arc::new(fabrique);
        self.inscrire(c.clone(), config, backend, move |moule, tache| {
            let generation = tokio::spawn(async move {
                tache.executer().await;
                Ok::<(), DriverError>(())
            });
            tokio::spawn(gardien(moule, fabrique, relance, generation))
        });
        Ok(c.1)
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

    /// Attend au plus une place dans la file de commandes (`FILE_COMMANDES`). L'attente se fait sur
    /// une `oneshot` réveillée par une tâche relais (`relayer`), jamais par la tâche du bus : le
    /// `Waker` de l'appelant, écrit par un module, n'est pas réveillé dans le bus partagé (P1). Le
    /// relais dépose la commande lui-même : un appel oublié ne vole aucune place (V1).
    /// À appeler dans le runtime tokio : le chemin d'attente lance une tâche.
    ///
    /// `qui` : identité de l'abonné ; sans `echo`, il ne reçoit pas les trames émises sous la même identité.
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
        // Copiés : le `borrow()` ne dure pas au-delà de cette ligne.
        let (commandes, places, fin_propre) = {
            let a = b.acces.borrow();
            (a.commandes.clone(), a.places.clone(), a.fin_propre.clone())
        };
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
            qui,
            echo,
            accordes: accordes.to_vec(),
            demandes: demandes.to_vec(),
            sortie: Enveloppe::new(sortie, b.compteurs.clone()),
            raison: raison.clone(),
            cpt: cpt.clone(),
            place: None,
        };
        match places.clone().try_acquire_owned() {
            Ok(place) => depot(&b.compteurs, &commandes, abo, place)?,
            Err(TryAcquireError::NoPermits) => {
                // Le relais dépose la commande lui-même : une place ne passe jamais par le futur de
                // l'appelant, qui peut être oublié (V1).
                relayer(places, commandes, abo, b.compteurs.clone())
                    .await
                    .map_err(|_| ErreurBus::Arrete)?;
            }
            Err(TryAcquireError::Closed) => return Err(ErreurBus::Arrete),
        }
        Ok(AbonnementCan {
            entree,
            raison,
            fin_propre,
            cpt,
            bus: b.compteurs.clone(),
        })
    }

    /// Poignée d'émission sur `bus`. `qui` : la même identité que celle donnée à `abonner` pour ne
    /// pas se relire. Erreurs : `BusInconnu`, `Arrete` (tâche du bus terminée).
    pub fn emetteur(&self, bus: IdBus, qui: u64) -> Result<EmetteurCan, ErreurBus> {
        let b = self.entree(bus).ok_or(ErreurBus::BusInconnu)?;
        if *b.etat.borrow() == EtatBus::Arrete || b.acces.borrow().emissions.is_closed() {
            return Err(ErreurBus::Arrete);
        }
        Ok(EmetteurCan {
            acces: b.acces.clone(),
            qui,
            fd_autorise: b.fd_autorise,
            etat: b.etat.clone(),
            cpt: b.compteurs.clone(),
        })
    }

    pub fn etat(&self, bus: IdBus) -> Option<EtatBus> {
        self.entree(bus).map(|b| *b.etat.borrow())
    }

    pub fn instantane(&self, bus: IdBus) -> Option<Instantane> {
        let b = self.entree(bus)?;
        let c = &b.compteurs;
        let etat = *b.etat.borrow();
        let emissions = b.acces.borrow().emissions.clone();
        Some(Instantane {
            etat,
            recues: c.recues.load(Relaxed),
            emises: c.emises.load(Relaxed),
            rejetees: c.rejetees.load(Relaxed),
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
            en_file: if etat == EtatBus::Arrete {
                0
            } else {
                (emissions.max_capacity() - emissions.capacity()) as u64
            },
            echeances: c.echeances.load(Relaxed),
            echeances_apres_remise: c.echeances_apres_remise.load(Relaxed),
            emissions_coupees: c.emissions_coupees.load(Relaxed),
            timeouts: c.timeouts.load(Relaxed),
            transitions: c.transitions.load(Relaxed),
            relances: c.relances.load(Relaxed),
            quarantaine: c.quarantaine.load(Relaxed),
            reveils_en_panique: c.reveils_en_panique.load(Relaxed),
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
    fin_propre: Arc<AtomicBool>,
    cpt: Arc<CptAbo>,
    bus: Arc<CptBus>,
}

impl AbonnementCan {
    /// Fin de l'abonnement si son canal est déjà fermé, sans rien consommer : `None` tant qu'il est
    /// ouvert. Les trames restées en file ne sont pas rendues par cet appel ; la fin est celle que
    /// `suivante` rendrait une fois la file vidée. Sert à voir une panne cachée par une file pleine.
    pub fn fin_constatee(&self) -> Option<FinAbonnement> {
        let ferme = match &self.entree {
            Entree::Tele(rx) => rx.is_closed(),
            Entree::Strict(rx) => rx.is_closed(),
        };
        ferme.then(|| self.fin())
    }

    /// Fin à rendre quand la file est fermée et vide. Invariant : la file d'un abonné encore vivant
    /// n'est fermée que par un débordement (`RAISON_DEBORDEMENT`), par le retrait du fautif dont le
    /// `Waker` a paniqué (`RAISON_REVEIL`) ou par la fin de la tâche (`fin_propre`, levé par un arrêt).
    /// Fin de la tâche sans le drapeau : panique, donc `Panne`. Toute cause nouvelle de fermeture
    /// doit avoir sa propre raison, sinon elle serait lue `Panne`.
    fn fin(&self) -> FinAbonnement {
        match self.raison.load(Relaxed) {
            RAISON_DEBORDEMENT => FinAbonnement::Debordement,
            RAISON_REVEIL => FinAbonnement::Ferme,
            _ if self.fin_propre.load(Relaxed) => FinAbonnement::Ferme,
            _ => FinAbonnement::Panne,
        }
    }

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
                Err(broadcast::error::RecvError::Closed) => Err(self.fin()),
            },
            Entree::Strict(rx) => match rx.recv().await {
                Some(t) => {
                    self.cpt.livrees.fetch_add(1, Relaxed);
                    Ok(Livraison::Trame(t))
                }
                None => Err(self.fin()),
            },
        }
    }

    /// Comme `suivante`, sans attendre : `Ok(None)` si rien n'est disponible à l'instant.
    /// Mêmes compteurs que `suivante`. En strict, la file est rendue en entier avant `Debordement`.
    pub fn suivante_sans_attente(&mut self) -> Result<Option<Livraison>, FinAbonnement> {
        match &mut self.entree {
            Entree::Tele(rx) => match rx.try_recv() {
                Ok(t) => {
                    self.cpt.livrees.fetch_add(1, Relaxed);
                    Ok(Some(Livraison::Trame(t)))
                }
                Err(broadcast::error::TryRecvError::Lagged(n)) => {
                    self.cpt.perdues.fetch_add(n, Relaxed);
                    self.bus.perdues.fetch_add(n, Relaxed);
                    Ok(Some(Livraison::Perte(n)))
                }
                Err(broadcast::error::TryRecvError::Empty) => Ok(None),
                Err(broadcast::error::TryRecvError::Closed) => Err(self.fin()),
            },
            Entree::Strict(rx) => match rx.try_recv() {
                Ok(t) => {
                    self.cpt.livrees.fetch_add(1, Relaxed);
                    Ok(Some(Livraison::Trame(t)))
                }
                Err(mpsc::error::TryRecvError::Empty) => Ok(None),
                Err(mpsc::error::TryRecvError::Disconnected) => Err(self.fin()),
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

/// Poignée d'émission sur un bus, pour une identité `qui`.
pub struct EmetteurCan {
    acces: watch::Receiver<Acces>,
    qui: u64,
    fd_autorise: bool,
    etat: watch::Receiver<EtatBus>,
    cpt: Arc<CptBus>,
}

impl EmetteurCan {
    /// Met la trame en file et attend que le pilote l'accepte (`CanDriver::send` a rendu `Ok`),
    /// au plus `echeance`. `Ok` ne prouve ni la remise à un pair, ni une présence sur un fil.
    /// Sûr à l'annulation : abandonné, la trame encore en file n'est pas envoyée ; déjà donnée au
    /// pilote, son sort est indéterminé.
    pub async fn emettre(&self, trame: CanFrame, echeance: Duration) -> Result<(), ErreurEmission> {
        self.emettre_avec(trame, echeance, None).await
    }

    /// `emettre`, avec la part de budget de l'appelant : elle reste prise tant que la demande est
    /// dans la file du bus, même si l'appelant est parti.
    pub(crate) async fn emettre_avec(
        &self,
        trame: CanFrame,
        echeance: Duration,
        jeton: Option<Jeton>,
    ) -> Result<(), ErreurEmission> {
        // Aucun `.await` avant l'attente de la réponse : refus immédiats, file bornée.
        if trame.is_fd() && !self.fd_autorise {
            self.cpt.invalides.fetch_add(1, Relaxed);
            return Err(ErreurEmission::TrameInvalide);
        }
        let etat = *self.etat.borrow();
        if etat == EtatBus::Deconnecte {
            self.cpt.emissions_coupees.fetch_add(1, Relaxed);
            return Err(ErreurEmission::BusDeconnecte);
        }
        let (reponse, attente) = oneshot::channel();
        let demande = Demande {
            trame,
            qui: self.qui,
            reponse: Enveloppe::new(reponse, self.cpt.clone()),
            jeton,
        };
        // Copié : le `borrow()` ne dure pas au-delà de cette ligne.
        let envoi = self.acces.borrow().emissions.try_send(demande);
        match envoi {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.cpt.rejetees.fetch_add(1, Relaxed);
                return Err(ErreurEmission::FilePleine);
            }
            Err(mpsc::error::TrySendError::Closed(_)) => return Err(ErreurEmission::BusArrete),
        }
        // Lâcher `attente` (échéance ou annulation) est le signal que la tâche lit : `Demande.reponse`.
        match tokio::time::timeout(echeance, attente).await {
            Ok(Ok(r)) => r,
            Ok(Err(_)) => Err(ErreurEmission::BusArrete),
            Err(_) => Err(ErreurEmission::Echeance),
        }
    }
}

/// Part de budget d'une demande d'émission : rendue quand le dernier clone tombe. Le bus n'en sait
/// rien d'autre.
/// shortcut: une allocation par émission de module ; à revoir avec les mesures (D-09).
pub(crate) type Jeton = Arc<dyn Send + Sync>;

/// Exécute un geste de la tâche du bus qui peut réveiller ou lâcher un `Waker` écrit par un module
/// (`send`, `try_send`, réponse d'une émission, abandon d'un abonné ou d'une demande). Une panique
/// est attrapée et comptée (`reveils_en_panique`) ; rend `None`, l'appelant retire le fautif.
/// shortcut: ne protège ni d'un `wake` qui bloque ou qui boucle (classe MOD-22), ni du mode
/// `panic = abort`, ni d'un réveil piégé déclenché hors de la tâche du bus : l'horloge de tokio qui
/// réveille un futur `emettre` à son échéance, un module qui utilise `tokio::time::sleep`. La
/// panique sort alors par le pilote du runtime (D05D-11) : classe à traiter à l'audit des packs,
/// pas dans `bus.rs`. À revoir si un jour un module est isolé hors de la tâche du bus.
fn gardee<T>(cpt: &CptBus, geste: impl FnOnce() -> T) -> Option<T> {
    match catch_unwind(AssertUnwindSafe(geste)) {
        Ok(v) => Some(v),
        Err(charge) => {
            cpt.reveils_en_panique.fetch_add(1, Relaxed);
            // La charge de la panique est choisie par le module : son `Drop` peut paniquer à son tour.
            if let Err(autre) = catch_unwind(AssertUnwindSafe(move || drop(charge))) {
                std::mem::forget(autre);
            }
            None
        }
    }
}

/// Enveloppe d'une valeur qui tient le canal vers un module (`Sender` de réponse, sortie d'un
/// abonné) : son `Drop` peut réveiller un `Waker` écrit par le module. Elle lâche le contenu sous
/// `gardee`, où qu'elle tombe (tâche du bus, déroulement d'une panique du pilote, arrêt, file
/// vidée par tokio) : aucune chute n'est laissée à la main. Elle porte les compteurs du bus pour
/// compter la panique : un `Arc` cloné (un incrément atomique), sans statique ni lien avec la tâche.
struct Enveloppe<T> {
    contenu: Option<T>,
    cpt: Arc<CptBus>,
}

impl<T> Enveloppe<T> {
    fn new(contenu: T, cpt: Arc<CptBus>) -> Self {
        Self {
            contenu: Some(contenu),
            cpt,
        }
    }

    fn voir(&self) -> Option<&T> {
        self.contenu.as_ref()
    }

    /// Sort le contenu : l'appelant le lâche sous sa propre garde.
    fn prendre(mut self) -> Option<T> {
        self.contenu.take()
    }
}

impl<T> Drop for Enveloppe<T> {
    fn drop(&mut self) {
        if let Some(v) = self.contenu.take() {
            let _ = gardee(&self.cpt, move || drop(v));
        }
    }
}

type Reponse = Enveloppe<oneshot::Sender<Result<(), ErreurEmission>>>;

impl Reponse {
    fn is_closed(&self) -> bool {
        self.voir().is_none_or(oneshot::Sender::is_closed)
    }

    async fn closed(&mut self) {
        if let Some(tx) = self.contenu.as_mut() {
            tx.closed().await;
        }
    }
}

/// Répond à l'appelant. Vrai s'il l'a reçue : un réveil qui panique l'a reçue aussi.
fn repondre(cpt: &CptBus, reponse: Reponse, r: Result<(), ErreurEmission>) -> bool {
    let Some(tx) = reponse.prendre() else {
        return false;
    };
    gardee(cpt, move || tx.send(r).is_ok()).unwrap_or(true)
}

/// Une émission demandée, côté tâche.
struct Demande {
    trame: CanFrame,
    qui: u64,
    /// Lâché dès que la demande sort de la file, avant toute réponse. Déclaré avant `reponse` : si la
    /// `Demande` tombe sans passer par la tâche, la part est rendue avant le réveil de l'appelant.
    jeton: Option<Jeton>,
    reponse: Reponse,
}

/// Côté tâche d'un abonnement.
struct AboTache {
    qui: u64,
    echo: bool,
    accordes: Vec<Filtre>,
    demandes: Vec<Filtre>,
    sortie: Enveloppe<Sortie>,
    raison: Arc<AtomicU8>,
    cpt: Arc<CptAbo>,
    /// Place dans la file de commandes : rendue quand la tâche reçoit la commande.
    place: Option<OwnedSemaphorePermit>,
}

enum Issue {
    Garde,
    Retire,
    Arret,
}

impl AboTache {
    fn abandonne(&self) -> bool {
        match self.sortie.voir() {
            Some(Sortie::Tele(tx)) => tx.receiver_count() == 0,
            Some(Sortie::Strict(tx, _)) => tx.is_closed(),
            None => true,
        }
    }

    /// Son propre `Waker` a paniqué : retiré avec sa propre raison, il lit `Ferme` et non `Panne`
    /// (le bus tourne). Les trames passées après son retrait ne lui sont pas livrées.
    fn fautif(&self) -> Issue {
        self.raison.store(RAISON_REVEIL, Relaxed);
        Issue::Retire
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
        match self.sortie.voir() {
            // `send` ne bloque jamais ; un abonné en retard perd ses plus anciennes trames.
            None => Issue::Retire,
            Some(Sortie::Tele(tx)) => match gardee(cpt, || tx.send(tb)) {
                Some(Ok(_)) => Issue::Garde,
                Some(Err(_)) => Issue::Retire,
                None => self.fautif(),
            },
            Some(Sortie::Strict(tx, frein)) => match gardee(cpt, || tx.try_send(tb)) {
                Some(Ok(())) => Issue::Garde,
                Some(Err(mpsc::error::TrySendError::Closed(_))) => Issue::Retire,
                None => self.fautif(),
                Some(Err(mpsc::error::TrySendError::Full(tb))) => {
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
                        return match gardee(cpt, || place.send(tb)) {
                            Some(_) => Issue::Garde,
                            None => self.fautif(),
                        };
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

/// Dépose la commande, avec sa place. Compté avant l'envoi : la tâche peut retirer l'abonnement
/// avant que l'appelant ne reprenne la main ; refusé, il est décompté.
fn depot(
    cpt: &Arc<CptBus>,
    commandes: &mpsc::UnboundedSender<AboTache>,
    mut abo: AboTache,
    place: OwnedSemaphorePermit,
) -> Result<(), ErreurBus> {
    abo.place = Some(place);
    cpt.abonnements.fetch_add(1, Relaxed);
    if commandes.send(abo).is_err() {
        cpt.abonnements.fetch_sub(1, Relaxed);
        return Err(ErreurBus::Arrete);
    }
    Ok(())
}

/// File de commandes pleine : une tâche relais attend une place (son `Waker` est celui de tokio),
/// dépose elle-même la commande, puis ne réveille l'appelant que par une `oneshot`, dans sa propre
/// tâche (une panique d'un `wake` piégé y reste). Aucun réveil de l'appelant n'est exécuté par la
/// tâche du bus (P1), et aucune place ne passe par le futur de l'appelant : oublié
/// (`std::mem::forget`), il ne vole rien (V1) ; la commande est déposée, son abonnement reste
/// ouvert et compté sur le budget `sessions` de ce seul module.
/// Appel abandonné avant d'avoir une place : le relais s'arrête, sans commande ni compte.
/// Doit être appelé dans le runtime tokio (`tokio::spawn`).
/// `Err` : relais mort ou bus arrêté.
async fn relayer(
    places: Arc<Semaphore>,
    commandes: mpsc::UnboundedSender<AboTache>,
    abo: AboTache,
    cpt: Arc<CptBus>,
) -> Result<(), oneshot::error::RecvError> {
    let (tx, rx) = oneshot::channel();
    tokio::spawn(async move {
        let mut tx = tx;
        tokio::select! {
            biased;
            () = tx.closed() => {}
            p = places.acquire_owned() => if let Ok(place) = p {
                if !tx.is_closed() && depot(&cpt, &commandes, abo, place).is_ok() {
                    let _ = tx.send(());
                }
            },
        }
    });
    rx.await
}

/// Rend la main quand l'arrêt est demandé (ou quand le registre a disparu).
async fn arret_demande(arret: &mut watch::Receiver<bool>) {
    let _ = arret.wait_for(|a| *a).await;
}

// shortcut: copie des constantes de MOD-36 de superviseur.rs (même valeurs), à réunir après D-05b.
const ATTENTE_INITIALE: Duration = Duration::from_millis(100);
const ATTENTE_MAX: Duration = Duration::from_secs(30);
const MARCHE_LONGUE: Duration = Duration::from_secs(60);

/// Génération relancée : tout le code étranger (fabrique, `open`, tâche) tourne ici, dans une tâche
/// à part : sa panique est rattrapée à la frontière de tâche par le gardien (FAB-04, MOD-25).
/// Ouverture refusée ou interrompue : le backend est lâché sans `close` (jamais ouvert).
async fn generation_relancee<D, F>(moule: Moule, fabrique: Arc<F>) -> Result<(), DriverError>
where
    D: CanDriver + 'static,
    F: Fn() -> D + Send + Sync + 'static,
{
    let mut arret = moule.arret.clone();
    let mut backend = fabrique();
    tokio::select! {
        biased;
        () = arret_demande(&mut arret) => return Ok(()),
        r = backend.open(&moule.backend_id) => r?,
    }
    // Sans `.await` jusqu'à `Actif` : files publiées et état passés d'un seul tenant.
    let tache = moule.renouveler(backend);
    tache.executer().await;
    Ok(())
}

/// Gardien d'un bus relançable : attend la fin de chaque génération et, après une panique ou une
/// ouverture refusée à la relance, en lance une autre (attente de MOD-36, limite de `reglages`).
/// Une ouverture refusée à la relance compte comme un échec (FAB-03, `Arrete` -> `Arrete`) : un
/// pilote absent assez longtemps mène en quarantaine, alors qu'une coupure en marche est réessayée
/// sans fin. C'est voulu : la limite borne les essais.
/// `open` n'est pas borné (point ouvert, spec §14), mais l'arrêt l'interrompt ; un `open` qui ne
/// rend jamais la main laisse le bus `Arrete`, sans échec compté, jusqu'à l'arrêt. Aucun `close`
/// nouveau : après une panique, l'instance est lâchée sans `close` ; le seul `close` reste celui de
/// la fin normale de `executer`, non borné.
/// Les trames que le backend reçoit entre la panique et la relance sont perdues, ni comptées ni
/// signalées (aucun abonné n'existe alors). La cause d'un échec est tracée, pas stockée.
async fn gardien<D, F>(
    moule: Moule,
    fabrique: Arc<F>,
    reglages: ReglagesRelance,
    mut generation: JoinHandle<Result<(), DriverError>>,
) where
    D: CanDriver + 'static,
    F: Fn() -> D + Send + Sync + 'static,
{
    let numero = moule.bus.numero();
    let mut arret = moule.arret.clone();
    let limite = usize::try_from(reglages.relances).unwrap_or(usize::MAX);
    let mut attente = ATTENTE_INITIALE;
    // Au plus `relances + 1` éléments : la quarantaine part dès qu'il y en a plus de `relances`.
    let mut echecs: VecDeque<Instant> = VecDeque::new();
    let mut debut = Instant::now();
    loop {
        let fin = (&mut generation).await;
        // Fin normale, ou échec alors que l'arrêt est demandé : aucune relance.
        let cause = match fin {
            Ok(Ok(())) => return,
            Err(e) if !e.is_panic() => return,
            _ if *arret.borrow() => return,
            // Jamais le texte de la panique : il vient du pilote et peut porter une trame.
            Err(_) => "panique".to_string(),
            Ok(Err(e)) => format!("ouverture refusée : {e}"),
        };
        let maintenant = Instant::now();
        echecs.push_back(maintenant);
        while echecs
            .front()
            .is_some_and(|t| maintenant.duration_since(*t) > reglages.fenetre_relances)
        {
            echecs.pop_front();
        }
        if echecs.len() > limite {
            moule.cpt.quarantaine.store(true, Relaxed);
            eprintln!("bus {numero} : échec ({cause}), limite de relances dépassée : quarantaine");
            return;
        }
        if debut.elapsed() > MARCHE_LONGUE {
            attente = ATTENTE_INITIALE;
        }
        let rang = moule.cpt.relances.load(Relaxed) + 1;
        eprintln!("bus {numero} : échec ({cause}), relance {rang} dans {attente:?}");
        tokio::select! {
            biased;
            () = arret_demande(&mut arret) => return,
            () = tokio::time::sleep(attente) => {}
        }
        attente = (attente * 2).min(ATTENTE_MAX);
        moule.cpt.relances.fetch_add(1, Relaxed);
        debut = Instant::now();
        generation = tokio::spawn(generation_relancee(moule.clone(), fabrique.clone()));
    }
}

/// Seul point d'écriture de l'état du bus. Passe l'état à `Arrete` quand la tâche se termine,
/// normalement ou par panique.
struct GardeEtat {
    tx: Arc<watch::Sender<EtatBus>>,
    cpt: Arc<CptBus>,
    bus: IdBus,
}

impl GardeEtat {
    fn lire(&self) -> EtatBus {
        *self.tx.borrow()
    }

    /// Écrit le nouvel état ; s'il diffère, compte la transition et la trace (jamais de trame).
    fn passer(&self, nouveau: EtatBus) {
        let mut ancien = nouveau;
        self.tx.send_if_modified(|e| {
            ancien = *e;
            if *e == nouveau {
                false
            } else {
                *e = nouveau;
                true
            }
        });
        if ancien != nouveau {
            self.cpt.transitions.fetch_add(1, Relaxed);
            eprintln!("bus {} : {ancien:?} -> {nouveau:?}", self.bus.numero());
        }
    }
}

impl Drop for GardeEtat {
    fn drop(&mut self) {
        self.passer(EtatBus::Arrete);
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
    commandes: mpsc::UnboundedReceiver<AboTache>,
    emissions: mpsc::Receiver<Demande>,
    /// Levé à la sortie de la boucle par l'arrêt (voir `Acces`).
    fin_propre: Arc<AtomicBool>,
    /// `config.seuil_degrade`.
    seuil: u32,
    timeouts_suite: u32,
    abos: Vec<AboTache>,
    /// Taille de `abos` à partir de laquelle `inscrire` purge.
    seuil_purge: usize,
    seq: u64,
}

/// Fin d'une tâche, normale ou par panique : retire du compte d'abonnements ceux qu'elle emporte.
/// Fenêtre résiduelle : en multi-thread, un `abonner` qui a obtenu sa place juste avant la
/// fermeture et dépose juste après le vidage laisse le compteur à +1 (jamais de valeur négative).
impl<D> Drop for Tache<D> {
    fn drop(&mut self) {
        self.commandes.close();
        // Chaque chute passe par une `Enveloppe` : rien d'autre à garder ici.
        let mut n = std::mem::take(&mut self.abos).len() as u64;
        while self.commandes.try_recv().is_ok() {
            n += 1;
        }
        self.emissions.close();
        while self.emissions.try_recv().is_ok() {}
        // `fetch_update` est déprécié sur la chaîne récente, `try_update` absent de la 1.85 : boucle à la main.
        let mut v = self.cpt.abonnements.load(Relaxed);
        while let Err(vu) =
            self.cpt
                .abonnements
                .compare_exchange_weak(v, v.saturating_sub(n), Relaxed, Relaxed)
        {
            v = vu;
        }
    }
}

impl<D: CanDriver> Tache<D> {
    /// Prend le numéro suivant et le publie : la séquence survit à la tâche (FAB-16). Un numéro pris
    /// juste avant une panique peut n'avoir été livré à personne : un saut n'est pas une perte.
    fn numeroter(&mut self) {
        self.seq += 1;
        self.cpt.seq.store(self.seq, Relaxed);
    }

    async fn executer(mut self) {
        // `backend.recv()` doit être sûr à l'annulation : une commande, une émission ou l'arrêt
        // l'interrompt.
        // Partage réception/émission : après chaque retour de `recv` traité, au plus une demande
        // d'émission est servie par `try_recv` ; sous charge, c'est un pour un (aucune mesure ne
        // le justifie encore, point ouvert de la spec §14).
        // Pendant un `send`, la tâche ne lit pas le backend et ne sert pas les commandes : effet de
        // tête de file, borné par l'échéance de l'appelant.
        // Non fait : la dégradation par « file d'émission saturée de façon durable » (FAB-03) n'a
        // pas de définition mesurée ; seule la répétition des `Timeout` dégrade.
        loop {
            tokio::select! {
                biased;
                () = arret_demande(&mut self.arret) => break,
                Some(abo) = self.commandes.recv() => self.inscrire(abo),
                r = self.backend.recv() => {
                    if self.apres_recv(r).await {
                        break;
                    }
                    if let Ok(d) = self.emissions.try_recv() {
                        if self.servir(d).await {
                            break;
                        }
                    }
                }
                Some(d) = self.emissions.recv() => {
                    if self.servir(d).await {
                        break;
                    }
                }
            }
        }
        // Sortie par l'arrêt : première instruction, avant tout ce qui peut paniquer (`close()`).
        self.fin_propre.store(true, Relaxed);
        // Avant `close()`, qui n'est pas borné : plus d'émission acceptée, celles en file échouent.
        self.emissions.close();
        while let Ok(mut d) = self.emissions.try_recv() {
            d.jeton = None;
            if d.reponse.is_closed() {
                self.cpt.echeances.fetch_add(1, Relaxed);
            } else {
                repondre(&self.cpt, d.reponse, Err(ErreurEmission::BusArrete));
            }
        }
        self.backend.close().await;
        // `self` tombe ici : les files des abonnés se ferment, l'état passe à `Arrete`.
    }

    /// Vrai si l'arrêt a été demandé.
    async fn apres_recv(&mut self, r: Result<CanFrame, DriverError>) -> bool {
        match r {
            Ok(trame) => {
                self.succes();
                self.distribuer(trame).await
            }
            Err(DriverError::Invalid(_)) => {
                self.cpt.invalides.fetch_add(1, Relaxed);
                tokio::task::yield_now().await;
                false
            }
            Err(DriverError::Timeout) => {
                self.un_timeout();
                tokio::task::yield_now().await;
                false
            }
            Err(DriverError::Disconnected) => self.reconnecter().await,
        }
    }

    /// Un succès du pilote (`recv` ou `send` a rendu `Ok`) : fin de la série de `Timeout`.
    fn succes(&mut self) {
        self.timeouts_suite = 0;
        if self.etat.lire() == EtatBus::Degrade {
            self.etat.passer(EtatBus::Actif);
        }
    }

    fn un_timeout(&mut self) {
        self.cpt.timeouts.fetch_add(1, Relaxed);
        self.timeouts_suite = self.timeouts_suite.saturating_add(1);
        if self.timeouts_suite >= self.seuil && self.etat.lire() == EtatBus::Actif {
            self.etat.passer(EtatBus::Degrade);
        }
    }

    /// Sert une demande d'émission, bus connecté. Vrai si l'arrêt a été demandé.
    async fn servir(&mut self, d: Demande) -> bool {
        let Demande {
            trame,
            qui,
            mut reponse,
            jeton,
        } = d;
        // Premier geste : la part de budget est rendue avant toute réponse à l'appelant.
        drop(jeton);
        // Appelant parti (échéance ou abandon) : la trame n'est jamais envoyée.
        if reponse.is_closed() {
            self.cpt.echeances.fetch_add(1, Relaxed);
            return false;
        }
        let r = tokio::select! {
            biased;
            () = arret_demande(&mut self.arret) => {
                // Sort de la trame indéterminé.
                repondre(&self.cpt, reponse, Err(ErreurEmission::BusArrete));
                return true;
            }
            () = reponse.closed() => {
                // `send` abandonné : sort indéterminé, pas de numéro.
                self.cpt.echeances_apres_remise.fetch_add(1, Relaxed);
                return false;
            }
            r = self.backend.send(trame) => r,
        };
        match r {
            Ok(()) => {
                self.succes();
                self.numeroter();
                self.cpt.emises.fetch_add(1, Relaxed);
                // Réponse avant la distribution ; appelant parti entre-temps : trame distribuée quand même.
                if !repondre(&self.cpt, reponse, Ok(())) {
                    self.cpt.echeances_apres_remise.fetch_add(1, Relaxed);
                }
                self.diffuser(trame, Sens::Emise, Some(qui)).await
            }
            Err(DriverError::Invalid(_)) => {
                self.cpt.invalides.fetch_add(1, Relaxed);
                repondre(&self.cpt, reponse, Err(ErreurEmission::TrameInvalide));
                false
            }
            Err(DriverError::Timeout) => {
                self.un_timeout();
                repondre(&self.cpt, reponse, Err(ErreurEmission::Echeance));
                false
            }
            Err(DriverError::Disconnected) => {
                self.cpt.emissions_coupees.fetch_add(1, Relaxed);
                repondre(&self.cpt, reponse, Err(ErreurEmission::BusDeconnecte));
                self.reconnecter().await
            }
        }
    }

    /// Nouvel abonnement : il entre, puis, si la liste a atteint `seuil_purge`, tout abonnement
    /// abandonné sort (lui compris). Seuil : le double de la taille après la dernière purge, au moins
    /// `PLANCHER_PURGE`. La liste ne dépasse donc jamais `max(2 × abonnements gardés à la dernière
    /// purge, PLANCHER_PURGE)` (D05B1-04), et une rafale de commandes coûte un parcours amorti par
    /// commande (D05D-04). La purge ne retire que des abonnés abandonnés.
    /// shortcut: seuil et plancher posés sans mesure ; à revoir avec les mesures (D-09).
    fn inscrire(&mut self, mut abo: AboTache) {
        abo.place = None;
        self.abos.push(abo);
        if self.abos.len() < self.seuil_purge {
            return;
        }
        let avant = self.abos.len();
        self.abos.retain(|a| !a.abandonne());
        let retires = (avant - self.abos.len()) as u64;
        self.cpt.abonnements.fetch_sub(retires, Relaxed);
        self.seuil_purge = (2 * self.abos.len()).max(PLANCHER_PURGE);
    }

    /// Refuse toute demande en file : rien n'est gardé pour après la coupure.
    fn vider_emissions(&mut self) {
        while let Ok(d) = self.emissions.try_recv() {
            self.refuser_coupure(d);
        }
    }

    fn refuser_coupure(&self, mut d: Demande) {
        d.jeton = None;
        // Appelant déjà parti : trame restée en file, comptée comme échéance (§4.6), sans réponse.
        if d.reponse.is_closed() {
            self.cpt.echeances.fetch_add(1, Relaxed);
            return;
        }
        self.cpt.emissions_coupees.fetch_add(1, Relaxed);
        repondre(&self.cpt, d.reponse, Err(ErreurEmission::BusDeconnecte));
    }

    /// Trame reçue : vrai si l'arrêt a été demandé pendant la distribution.
    async fn distribuer(&mut self, trame: CanFrame) -> bool {
        // Une trame FD écartée ne consomme pas de numéro : la séquence n'a pas de trou.
        if trame.is_fd() && !self.fd {
            self.cpt.invalides.fetch_add(1, Relaxed);
            return false;
        }
        self.numeroter();
        self.cpt.recues.fetch_add(1, Relaxed);
        self.diffuser(trame, Sens::Recue, None).await
    }

    /// Distribue la trame (déjà numérotée : `self.seq`) aux abonnés. `emetteur` : un abonné de cette
    /// identité sans `echo` est sauté, sans aucun compteur. Vrai si l'arrêt a été demandé.
    async fn diffuser(&mut self, trame: CanFrame, sens: Sens, emetteur: Option<u64>) -> bool {
        let tb = TrameBus {
            bus: self.bus,
            seq: self.seq,
            horodatage_us: self.horloge.maintenant_us(),
            sens,
            trame,
        };
        let mut i = 0;
        while i < self.abos.len() {
            if emetteur == Some(self.abos[i].qui) && !self.abos[i].echo {
                i += 1;
                continue;
            }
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
    /// ouverts : rien n'arrive, aucune perte n'est inventée. Aucune émission demandée avant ou
    /// pendant la coupure ne part après : file vidée à l'entrée, pendant l'attente et après chaque `open`.
    async fn reconnecter(&mut self) -> bool {
        self.etat.passer(EtatBus::Deconnecte);
        self.timeouts_suite = 0;
        self.vider_emissions();
        loop {
            let attente = tokio::time::sleep(self.attente);
            tokio::pin!(attente);
            loop {
                tokio::select! {
                    biased;
                    () = arret_demande(&mut self.arret) => return true,
                    Some(abo) = self.commandes.recv() => self.inscrire(abo),
                    Some(d) = self.emissions.recv() => self.refuser_coupure(d),
                    () = &mut attente => break,
                }
            }
            self.cpt.reconnexions.fetch_add(1, Relaxed);
            tokio::select! {
                biased;
                () = arret_demande(&mut self.arret) => return true,
                r = self.backend.open(&self.backend_id) => {
                    self.vider_emissions();
                    if r.is_ok() {
                        self.etat.passer(EtatBus::Actif);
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
    use tokio::time::{advance, sleep, sleep_until, timeout};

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

    // Un blocage d'`abonner` échoue nettement (échéance) au lieu de bloquer le test.
    async fn tele(f: &Fabric, id: IdBus, cap: usize) -> AbonnementCan {
        timeout(
            HEURE,
            f.abonner(id, 1, &[], &[], Politique::Telemetrie, cap, false),
        )
        .await
        .expect("abonner ne doit pas bloquer")
        .unwrap()
    }

    async fn strict(f: &Fabric, id: IdBus, cap: usize) -> AbonnementCan {
        timeout(
            HEURE,
            f.abonner(id, 1, &[], &[], Politique::Strict, cap, false),
        )
        .await
        .expect("abonner ne doit pas bloquer")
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
    async fn lecture_sans_attente_rend_none_quand_rien_n_attend() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, _tx) = banc(&mut f, cfg("a")).await;
        let mut t = tele(&f, id, 4).await;
        let mut s = strict(&f, id, 4).await;
        for abo in [&mut t, &mut s] {
            assert_eq!(abo.suivante_sans_attente(), Ok(None));
            let c = abo.compteurs();
            assert_eq!((c.livrees, c.perdues, c.filtrees), (0, 0, 0));
        }
        assert_eq!(f.instantane(id).unwrap().perdues, 0);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn lecture_sans_attente_signale_la_perte_puis_les_trames() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut tx) = banc(&mut f, cfg("a")).await;
        let mut abo = tele(&f, id, 2).await;
        for n in 1..=5 {
            tx.send(trame(n)).await.unwrap();
        }
        sleep(MS).await;
        assert_eq!(abo.suivante_sans_attente(), Ok(Some(Livraison::Perte(3))));
        for attendu in [4, 5] {
            match abo.suivante_sans_attente() {
                Ok(Some(Livraison::Trame(t))) => assert_eq!(t.seq, attendu),
                autre => panic!("trame attendue, reçu {autre:?}"),
            }
        }
        assert_eq!(abo.suivante_sans_attente(), Ok(None));
        let c = abo.compteurs();
        assert_eq!((c.livrees, c.perdues), (2, 3));
        assert_eq!(f.instantane(id).unwrap().perdues, 3);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn lecture_sans_attente_stricte_vide_la_file_avant_debordement() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut tx) = banc(&mut f, cfg("a")).await;
        let mut abo = strict(&f, id, 2).await;
        for n in 1..=3 {
            tx.send(trame(n)).await.unwrap();
        }
        sleep(MS).await;
        for attendu in [1, 2] {
            match abo.suivante_sans_attente() {
                Ok(Some(Livraison::Trame(t))) => assert_eq!(t.seq, attendu),
                autre => panic!("trame attendue, reçu {autre:?}"),
            }
        }
        assert_eq!(abo.suivante_sans_attente(), Err(FinAbonnement::Debordement));
        let c = abo.compteurs();
        assert_eq!((c.livrees, c.perdues), (2, 1));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn lecture_sans_attente_rend_ferme_apres_l_arret() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut tx) = banc(&mut f, cfg("a")).await;
        let mut t = tele(&f, id, 4).await;
        let mut s = strict(&f, id, 4).await;
        tx.send(trame(1)).await.unwrap();
        sleep(MS).await;
        f.arreter().await;
        for abo in [&mut t, &mut s] {
            assert!(matches!(
                abo.suivante_sans_attente(),
                Ok(Some(Livraison::Trame(_)))
            ));
            assert_eq!(abo.suivante_sans_attente(), Err(FinAbonnement::Ferme));
        }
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
        // La panique peut survenir avant ou après l'abonnement : les deux cas finissent en `Panne`.
        let abo_p = f
            .abonner(p, 1, &[], &[], Politique::Telemetrie, 4, false)
            .await;
        sleep(MS).await;
        assert_eq!(f.etat(p), Some(EtatBus::Arrete));
        assert_eq!(f.instantane(p).unwrap().abonnements, 0);
        if let Ok(mut a) = abo_p {
            assert_eq!(a.suivante().await, Err(FinAbonnement::Panne));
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
    // ---- Émission (D-04b2) ----

    /// Pilote d'essai scripté, sans `Mutex` : des canaux bornés que le test pilote.
    struct Scripte {
        entrees: mpsc::Receiver<Result<CanFrame, DriverError>>,
        delai_send: Duration,
        resultats_send: mpsc::Receiver<Result<(), DriverError>>,
        acceptees: mpsc::Sender<CanFrame>,
        resultats_open: mpsc::Receiver<Result<(), DriverError>>,
    }

    /// Côté test du `Scripte`.
    struct Pilotage {
        entrees: mpsc::Sender<Result<CanFrame, DriverError>>,
        resultats_send: mpsc::Sender<Result<(), DriverError>>,
        acceptees: mpsc::Receiver<CanFrame>,
        resultats_open: mpsc::Sender<Result<(), DriverError>>,
    }

    fn scripte(delai_send: Duration) -> (Scripte, Pilotage) {
        let (e_tx, e_rx) = mpsc::channel(32);
        let (s_tx, s_rx) = mpsc::channel(32);
        let (a_tx, a_rx) = mpsc::channel(32);
        let (o_tx, o_rx) = mpsc::channel(32);
        (
            Scripte {
                entrees: e_rx,
                delai_send,
                resultats_send: s_rx,
                acceptees: a_tx,
                resultats_open: o_rx,
            },
            Pilotage {
                entrees: e_tx,
                resultats_send: s_tx,
                acceptees: a_rx,
                resultats_open: o_tx,
            },
        )
    }

    impl CanDriver for Scripte {
        async fn open(&mut self, _: &str) -> Result<(), DriverError> {
            self.resultats_open.try_recv().unwrap_or(Ok(()))
        }
        async fn send(&mut self, trame: CanFrame) -> Result<(), DriverError> {
            sleep(self.delai_send).await;
            let r = self.resultats_send.try_recv().unwrap_or(Ok(()));
            if r.is_ok() {
                self.acceptees.try_send(trame).unwrap();
            }
            r
        }
        async fn recv(&mut self) -> Result<CanFrame, DriverError> {
            match self.entrees.recv().await {
                Some(r) => r,
                None => std::future::pending().await,
            }
        }
        async fn close(&mut self) {}
    }

    impl Pilotage {
        /// Identifiants des trames acceptées jusqu'ici.
        fn vues(&mut self) -> Vec<u32> {
            let mut v = Vec::new();
            while let Ok(t) = self.acceptees.try_recv() {
                v.push(t.id());
            }
            v
        }
    }

    async fn banc_scripte(f: &mut Fabric, c: ConfigBus, delai: Duration) -> (IdBus, Pilotage) {
        let (s, p) = scripte(delai);
        (f.ajouter_bus(c, s).await.unwrap(), p)
    }

    async fn tb(a: &mut AbonnementCan) -> TrameBus {
        match a.suivante().await {
            Ok(Livraison::Trame(t)) => t,
            autre => panic!("trame attendue, reçu {autre:?}"),
        }
    }

    fn emetteur(f: &Fabric, id: IdBus, qui: u64) -> Arc<EmetteurCan> {
        Arc::new(f.emetteur(id, qui).unwrap())
    }

    fn lancer(
        em: &Arc<EmetteurCan>,
        id: u32,
        echeance: Duration,
    ) -> JoinHandle<Result<(), ErreurEmission>> {
        let em = em.clone();
        tokio::spawn(async move { em.emettre(trame(id), echeance).await })
    }

    async fn abo_qui(f: &Fabric, id: IdBus, qui: u64, echo: bool) -> AbonnementCan {
        f.abonner(id, qui, &[], &[], Politique::Telemetrie, 16, echo)
            .await
            .unwrap()
    }

    const LONG: Duration = Duration::from_secs(1);

    #[tokio::test(start_paused = true)]
    async fn emettre_rend_ok_quand_le_pilote_accepte() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, r, mut pair) = banc(&mut f, cfg("a")).await;
        let em = f.emetteur(id, 2).unwrap();
        assert_eq!(em.emettre(trame(5), LONG).await, Ok(()));
        assert_eq!(timeout(MS, pair.recv()).await, Ok(Ok(trame(5))));
        assert_eq!(f.instantane(id).unwrap().emises, 1);
        assert_eq!(r.compteurs().emises, 1);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn sans_pair_l_emission_s_arrete_a_acceptee_backend() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let seul = reseau("seul");
        let a = f.ajouter_bus(cfg("seul"), seul.noeud()).await.unwrap();
        let (b, avec, _pair) = banc(&mut f, cfg("avec")).await;
        for (bus, reseau) in [(a, &seul), (b, &avec)] {
            let em = f.emetteur(bus, 2).unwrap();
            assert_eq!(em.emettre(trame(1), LONG).await, Ok(()));
            assert_eq!(f.instantane(bus).unwrap().emises, 1);
            assert_eq!(reseau.compteurs().emises, 1);
        }
        assert_eq!(seul.compteurs().livrees, 0);
        assert_eq!(avec.compteurs().livrees, 1);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn trame_emise_est_vue_par_les_autres_abonnes() {
        let mut f = Fabric::new(Horloge::avec_epoque(1_000));
        let (id, _r, _pair) = banc(&mut f, cfg("a")).await;
        let mut abo = abo_qui(&f, id, 1, false).await;
        let em = f.emetteur(id, 2).unwrap();
        advance(2 * MS).await;
        em.emettre(trame(7), LONG).await.unwrap();
        let t = tb(&mut abo).await;
        assert_eq!((t.sens, t.bus, t.seq), (Sens::Emise, id, 1));
        assert_eq!(t.horodatage_us, 3_000);
        assert_eq!(t.trame, trame(7));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn sequence_commune_aux_recues_et_aux_emises() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut pair) = banc(&mut f, cfg("a")).await;
        let mut a1 = abo_qui(&f, id, 1, false).await;
        let mut a2 = abo_qui(&f, id, 3, false).await;
        let em = f.emetteur(id, 2).unwrap();
        pair.send(trame(1)).await.unwrap();
        let (x, y) = (tb(&mut a1).await, tb(&mut a2).await);
        assert_eq!((x.seq, x.sens, x), (1, Sens::Recue, y));
        em.emettre(trame(2), LONG).await.unwrap();
        let (x, y) = (tb(&mut a1).await, tb(&mut a2).await);
        assert_eq!((x.seq, x.sens, x), (2, Sens::Emise, y));
        pair.send(trame(3)).await.unwrap();
        let (x, y) = (tb(&mut a1).await, tb(&mut a2).await);
        assert_eq!((x.seq, x.sens, x), (3, Sens::Recue, y));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn l_emetteur_ne_se_relit_pas_sans_echo() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut pair) = banc(&mut f, cfg("a")).await;
        let mut abo = abo_qui(&f, id, 7, false).await;
        let em = f.emetteur(id, 7).unwrap();
        em.emettre(trame(1), LONG).await.unwrap();
        pair.send(trame(2)).await.unwrap();
        let t = tb(&mut abo).await;
        assert_eq!((t.seq, t.sens, t.trame.id()), (2, Sens::Recue, 2));
        let c = abo.compteurs();
        assert_eq!((c.filtrees, c.perdues), (0, 0));
        let i = f.instantane(id).unwrap();
        assert_eq!((i.filtrees, i.perdues), (0, 0));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn l_emetteur_se_relit_avec_echo() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, _pair) = banc(&mut f, cfg("a")).await;
        let mut abo = abo_qui(&f, id, 7, true).await;
        let em = f.emetteur(id, 7).unwrap();
        em.emettre(trame(1), LONG).await.unwrap();
        let t = tb(&mut abo).await;
        assert_eq!((t.seq, t.sens), (1, Sens::Emise));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn l_echo_ne_concerne_que_son_identite() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, _pair) = banc(&mut f, cfg("a")).await;
        let mut abo = abo_qui(&f, id, 8, false).await;
        let em = f.emetteur(id, 7).unwrap();
        em.emettre(trame(1), LONG).await.unwrap();
        assert_eq!(tb(&mut abo).await.sens, Sens::Emise);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn trame_emise_passe_par_les_filtres() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, _pair) = banc(&mut f, cfg("a")).await;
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
        let em = f.emetteur(id, 2).unwrap();
        em.emettre(trame(0x200), LONG).await.unwrap();
        sleep(MS).await;
        assert!(timeout(5 * MS, abo.suivante()).await.is_err());
        assert_eq!(abo.compteurs().filtrees, 1);
        assert_eq!(f.instantane(id).unwrap().filtrees, 1);
        em.emettre(trame(0x100), LONG).await.unwrap();
        assert_eq!(tb(&mut abo).await.seq, 2);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn emission_ne_fuit_pas_vers_un_autre_bus() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (a, _ra, _pa) = banc(&mut f, cfg("a")).await;
        let (b, _rb, mut pb) = banc(&mut f, cfg("b")).await;
        let mut aa = abo_qui(&f, a, 1, false).await;
        let mut ab = abo_qui(&f, b, 1, false).await;
        let em = f.emetteur(a, 2).unwrap();
        em.emettre(trame(1), LONG).await.unwrap();
        assert_eq!(tb(&mut aa).await.sens, Sens::Emise);
        assert!(timeout(5 * MS, ab.suivante()).await.is_err());
        assert_eq!(f.instantane(b).unwrap().emises, 0);
        pb.send(trame(2)).await.unwrap();
        assert_eq!(tb(&mut ab).await.seq, 1);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn emissions_partent_dans_l_ordre_de_la_file() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, mut p) = banc_scripte(&mut f, cfg("a"), 5 * MS).await;
        let em = f.emetteur(id, 2).unwrap();
        let (x, y, z) = tokio::join!(
            em.emettre(trame(1), LONG),
            em.emettre(trame(2), LONG),
            em.emettre(trame(3), LONG)
        );
        assert_eq!((x, y, z), (Ok(()), Ok(()), Ok(())));
        assert_eq!(p.vues(), [1, 2, 3]);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn file_d_emission_pleine_refuse_aussitot() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, mut p) = banc_scripte(
            &mut f,
            ConfigBus {
                capacite_emission: 2,
                ..cfg("a")
            },
            10 * MS,
        )
        .await;
        let (autre, mut pautre) = banc_scripte(&mut f, cfg("b"), MS).await;
        let em = emetteur(&f, id, 2);
        let h1 = lancer(&em, 1, LONG);
        sleep(MS).await; // la tâche a pris la première : elle est chez le pilote
        let h2 = lancer(&em, 2, LONG);
        let h3 = lancer(&em, 3, LONG);
        sleep(MS).await;
        assert_eq!(f.instantane(id).unwrap().en_file, 2);
        let avant = Instant::now();
        assert_eq!(
            em.emettre(trame(4), LONG).await,
            Err(ErreurEmission::FilePleine)
        );
        assert_eq!(Instant::now(), avant);
        let i = f.instantane(id).unwrap();
        assert_eq!((i.rejetees, i.en_file), (1, 2));
        // Un autre bus n'est pas gêné.
        let ea = f.emetteur(autre, 2).unwrap();
        assert_eq!(ea.emettre(trame(9), LONG).await, Ok(()));
        assert_eq!(pautre.vues(), [9]);
        for h in [h1, h2, h3] {
            assert_eq!(h.await.unwrap(), Ok(()));
        }
        assert_eq!(p.vues(), [1, 2, 3]);
        assert_eq!(f.instantane(id).unwrap().rejetees, 1);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn echeance_en_file_ecarte_la_trame() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, mut p) = banc_scripte(&mut f, cfg("a"), 10 * MS).await;
        let em = emetteur(&f, id, 2);
        let h1 = lancer(&em, 1, LONG);
        sleep(MS).await;
        let debut = Instant::now();
        assert_eq!(
            em.emettre(trame(2), 5 * MS).await,
            Err(ErreurEmission::Echeance)
        );
        assert_eq!(Instant::now() - debut, 5 * MS);
        assert_eq!(h1.await.unwrap(), Ok(()));
        sleep(MS).await;
        assert_eq!(p.vues(), [1]);
        let i = f.instantane(id).unwrap();
        assert_eq!((i.echeances, i.echeances_apres_remise, i.emises), (1, 0, 1));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn echeance_pendant_le_send_est_comptee_apres_remise() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, mut p) = banc_scripte(&mut f, cfg("a"), 10 * MS).await;
        let mut abo = abo_qui(&f, id, 1, false).await;
        let em = f.emetteur(id, 2).unwrap();
        let debut = Instant::now();
        assert_eq!(
            em.emettre(trame(1), 5 * MS).await,
            Err(ErreurEmission::Echeance)
        );
        assert_eq!(Instant::now() - debut, 5 * MS);
        sleep(MS).await;
        let i = f.instantane(id).unwrap();
        assert_eq!((i.echeances_apres_remise, i.echeances, i.emises), (1, 0, 0));
        assert_eq!(em.emettre(trame(2), LONG).await, Ok(()));
        // Aucun numéro n'a été consommé par la trame abandonnée.
        let t = tb(&mut abo).await;
        assert_eq!((t.seq, t.trame.id()), (1, 2));
        assert_eq!(p.vues(), [2]);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn emettre_abandonne_n_envoie_pas_la_trame_en_file() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, mut p) = banc_scripte(&mut f, cfg("a"), 10 * MS).await;
        let em = emetteur(&f, id, 2);
        let h1 = lancer(&em, 1, LONG);
        sleep(MS).await;
        tokio::select! {
            biased;
            _ = em.emettre(trame(2), LONG) => panic!("ne doit pas finir"),
            () = sleep(MS) => {}
        }
        assert_eq!(f.instantane(id).unwrap().en_file, 1);
        assert_eq!(h1.await.unwrap(), Ok(()));
        sleep(MS).await;
        assert_eq!(p.vues(), [1]);
        let i = f.instantane(id).unwrap();
        assert_eq!((i.echeances, i.en_file), (1, 0));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn trame_fd_refusee_a_l_emission_sur_bus_classique() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, r, mut pair) = banc(&mut f, cfg("a")).await;
        let mut abo = abo_qui(&f, id, 1, false).await;
        let em = f.emetteur(id, 2).unwrap();
        let fd = CanFrame::new_fd(2, false, &[0; 12], false, false).unwrap();
        assert_eq!(
            em.emettre(fd, LONG).await,
            Err(ErreurEmission::TrameInvalide)
        );
        let i = f.instantane(id).unwrap();
        assert_eq!((i.invalides, i.en_file, i.emises), (1, 0, 0));
        assert_eq!(r.compteurs().emises, 0);
        pair.send(trame(1)).await.unwrap();
        assert_eq!(tb(&mut abo).await.seq, 1);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn invalid_du_pilote_rend_trame_invalide_sans_changer_l_etat() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, mut p) = banc_scripte(&mut f, cfg("a"), MS).await;
        p.resultats_send
            .try_send(Err(DriverError::Invalid("essai")))
            .unwrap();
        let em = f.emetteur(id, 2).unwrap();
        assert_eq!(
            em.emettre(trame(1), LONG).await,
            Err(ErreurEmission::TrameInvalide)
        );
        let i = f.instantane(id).unwrap();
        assert_eq!(
            (i.etat, i.transitions, i.invalides, i.emises),
            (EtatBus::Actif, 0, 1, 0)
        );
        assert!(p.vues().is_empty());
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn timeout_du_pilote_a_l_emission_rend_echeance() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, p) = banc_scripte(&mut f, cfg("a"), MS).await;
        let mut abo = abo_qui(&f, id, 1, false).await;
        p.resultats_send
            .try_send(Err(DriverError::Timeout))
            .unwrap();
        let em = f.emetteur(id, 2).unwrap();
        assert_eq!(
            em.emettre(trame(1), LONG).await,
            Err(ErreurEmission::Echeance)
        );
        let i = f.instantane(id).unwrap();
        assert_eq!((i.timeouts, i.emises, i.echeances), (1, 0, 0));
        // Pas de numéro consommé.
        em.emettre(trame(2), LONG).await.unwrap();
        assert_eq!(tb(&mut abo).await.seq, 1);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn emettre_sur_bus_deconnecte_est_refuse() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, r, _pair) = banc(&mut f, cfg("a")).await;
        let em = f.emetteur(id, 2).unwrap();
        r.deconnecter();
        sleep(MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Deconnecte));
        let avant = Instant::now();
        assert_eq!(
            em.emettre(trame(1), LONG).await,
            Err(ErreurEmission::BusDeconnecte)
        );
        assert_eq!(Instant::now(), avant);
        let i = f.instantane(id).unwrap();
        assert_eq!((i.emissions_coupees, i.en_file), (1, 0));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn deconnexion_vide_la_file_d_emission() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, mut p) = banc_scripte(&mut f, cfg("a"), 5 * MS).await;
        p.resultats_send
            .try_send(Err(DriverError::Disconnected))
            .unwrap();
        let em = emetteur(&f, id, 2);
        let hs = [
            lancer(&em, 1, LONG),
            lancer(&em, 2, LONG),
            lancer(&em, 3, LONG),
        ];
        for h in hs {
            assert_eq!(h.await.unwrap(), Err(ErreurEmission::BusDeconnecte));
        }
        let i = f.instantane(id).unwrap();
        assert_eq!((i.emissions_coupees, i.en_file, i.emises), (3, 0, 0));
        sleep(15 * MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Actif));
        assert_eq!(em.emettre(trame(4), LONG).await, Ok(()));
        assert_eq!(p.vues(), [4]);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn emission_pendant_la_coupure_ne_part_pas_apres() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, mut p) = banc_scripte(&mut f, cfg("a"), MS).await;
        p.resultats_open
            .try_send(Err(DriverError::Disconnected))
            .unwrap();
        let em = emetteur(&f, id, 2);
        // La demande n'est pas encore en file ici : la tâche du bus n'a pas tourné. Le bus est encore
        // `Actif` quand elle entre en file ; la coupure arrive avant qu'elle soit servie.
        let h = lancer(&em, 1, LONG);
        sleep(Duration::ZERO).await;
        p.entrees.try_send(Err(DriverError::Disconnected)).unwrap();
        assert_eq!(h.await.unwrap(), Err(ErreurEmission::BusDeconnecte));
        assert_eq!(f.etat(id), Some(EtatBus::Deconnecte));
        // Pendant la coupure (attente, premier `open` refusé), rien n'est accepté.
        assert_eq!(
            em.emettre(trame(2), LONG).await,
            Err(ErreurEmission::BusDeconnecte)
        );
        sleep(40 * MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Actif));
        assert_eq!(em.emettre(trame(3), LONG).await, Ok(()));
        assert_eq!(p.vues(), [3]);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn timeouts_repetes_passent_en_degrade_puis_un_succes_retablit() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, p) = banc_scripte(&mut f, cfg("a"), MS).await;
        for _ in 0..2 {
            p.entrees.try_send(Err(DriverError::Timeout)).unwrap();
        }
        sleep(MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Actif));
        p.entrees.try_send(Err(DriverError::Timeout)).unwrap();
        sleep(MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Degrade));
        p.entrees.try_send(Ok(trame(1))).unwrap();
        sleep(MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Actif));
        let i = f.instantane(id).unwrap();
        assert_eq!((i.timeouts, i.transitions), (3, 2));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn timeouts_non_consecutifs_ne_degradent_pas() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, p) = banc_scripte(&mut f, cfg("a"), MS).await;
        for r in [
            Err(DriverError::Timeout),
            Err(DriverError::Timeout),
            Ok(trame(1)),
            Err(DriverError::Timeout),
            Err(DriverError::Timeout),
        ] {
            p.entrees.try_send(r).unwrap();
        }
        sleep(MS).await;
        let i = f.instantane(id).unwrap();
        assert_eq!((i.etat, i.timeouts, i.transitions), (EtatBus::Actif, 4, 0));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn degrade_puis_deconnexion_puis_actif() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, p) = banc_scripte(&mut f, cfg("a"), MS).await;
        for _ in 0..3 {
            p.entrees.try_send(Err(DriverError::Timeout)).unwrap();
        }
        sleep(MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Degrade));
        p.entrees.try_send(Err(DriverError::Disconnected)).unwrap();
        sleep(MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Deconnecte));
        sleep(15 * MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Actif));
        assert_eq!(f.instantane(id).unwrap().transitions, 3);
        // La série de `Timeout` repart de zéro.
        for _ in 0..2 {
            p.entrees.try_send(Err(DriverError::Timeout)).unwrap();
        }
        sleep(MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Actif));
        p.entrees.try_send(Err(DriverError::Timeout)).unwrap();
        sleep(MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Degrade));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn recv_interrompu_par_une_emission_ne_perd_aucune_trame() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let r = ReseauVirtuel::new(
            "a",
            1,
            ReglagesVirtuels {
                latence: 5 * MS,
                ..ReglagesVirtuels::neutres(64, true)
            },
        )
        .unwrap();
        let id = f.ajouter_bus(cfg("a"), r.noeud()).await.unwrap();
        let mut pair = r.noeud();
        let mut abo = abo_qui(&f, id, 1, false).await;
        let em = f.emetteur(id, 2).unwrap();
        pair.send(trame(1)).await.unwrap();
        sleep(MS).await; // la trame attend son échéance dans le nœud du bus
        em.emettre(trame(2), LONG).await.unwrap();
        let (a, b) = (tb(&mut abo).await, tb(&mut abo).await);
        assert_eq!((a.sens, a.trame.id(), a.seq), (Sens::Emise, 2, 1));
        assert_eq!((b.sens, b.trame.id(), b.seq), (Sens::Recue, 1, 2));
        assert!(timeout(20 * MS, abo.suivante()).await.is_err());
        assert_eq!(f.instantane(id).unwrap().recues, 1);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn reception_et_emission_alternent_sous_charge() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut pair) = banc(&mut f, cfg("a")).await;
        let mut abo = abo_qui(&f, id, 2, true).await;
        let em = f.emetteur(id, 2).unwrap();
        // Hypothèses : (1) `pair.send` ne rend pas la main, donc la tâche du bus ne tourne pas entre
        // les envois ; (2) le `recv` virtuel est prêt dès la première interrogation à latence nulle
        // (comportement de tokio 1.54.2, figé par `Cargo.lock`) ; (3) les quatre `emettre` sont en
        // file avant que la tâche du bus tourne.
        for n in 1..=4 {
            pair.send(trame(n)).await.unwrap();
        }
        let (a, b, c, d) = tokio::join!(
            em.emettre(trame(11), LONG),
            em.emettre(trame(12), LONG),
            em.emettre(trame(13), LONG),
            em.emettre(trame(14), LONG)
        );
        assert_eq!((a, b, c, d), (Ok(()), Ok(()), Ok(()), Ok(())));
        let mut vu = Vec::new();
        for _ in 0..8 {
            let t = tb(&mut abo).await;
            vu.push((t.seq, t.sens));
        }
        let attendu: Vec<_> = (1..=8u64)
            .map(|s| (s, if s % 2 == 1 { Sens::Recue } else { Sens::Emise }))
            .collect();
        assert_eq!(vu, attendu);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn arret_refuse_les_emissions_en_file() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, mut p) = banc_scripte(&mut f, cfg("a"), 10 * MS).await;
        let em = emetteur(&f, id, 2);
        let hs = [
            lancer(&em, 1, LONG),
            lancer(&em, 2, LONG),
            lancer(&em, 3, LONG),
        ];
        sleep(MS).await;
        f.arreter().await;
        for h in hs {
            assert_eq!(h.await.unwrap(), Err(ErreurEmission::BusArrete));
        }
        assert!(p.vues().is_empty());
        assert_eq!(
            em.emettre(trame(4), LONG).await,
            Err(ErreurEmission::BusArrete)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn panique_de_la_tache_refuse_les_emissions() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let p = f.ajouter_bus(cfg("p"), Paniquant).await.unwrap();
        let (b, _r, mut pair) = banc(&mut f, cfg("b")).await;
        let mut abo_b = abo_qui(&f, b, 1, false).await;
        // La tâche du bus n'a pas encore tourné (mono-tâche) : la poignée existe.
        let em = f.emetteur(p, 2).unwrap();
        assert_eq!(
            em.emettre(trame(1), LONG).await,
            Err(ErreurEmission::BusArrete)
        );
        sleep(MS).await;
        assert_eq!(f.etat(p), Some(EtatBus::Arrete));
        let i = f.instantane(p).unwrap();
        assert_eq!((i.abonnements, i.en_file, i.transitions), (0, 0, 1));
        assert_eq!(f.emetteur(p, 2).err(), Some(ErreurBus::Arrete));
        assert_eq!(
            em.emettre(trame(1), LONG).await,
            Err(ErreurEmission::BusArrete)
        );
        // L'autre bus émet et reçoit.
        let eb = f.emetteur(b, 2).unwrap();
        assert_eq!(eb.emettre(trame(2), LONG).await, Ok(()));
        pair.send(trame(3)).await.unwrap();
        assert_eq!(tb(&mut abo_b).await.sens, Sens::Emise);
        assert_eq!(tb(&mut abo_b).await.sens, Sens::Recue);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn emetteur_refuse_un_bus_inconnu() {
        let f = Fabric::new(Horloge::avec_epoque(0));
        assert_eq!(
            f.emetteur(IdBus::new(9), 1).err(),
            Some(ErreurBus::BusInconnu)
        );
    }

    #[test]
    fn erreurs_d_emission_ont_un_texte() {
        for e in [
            ErreurEmission::FilePleine,
            ErreurEmission::Echeance,
            ErreurEmission::BusDeconnecte,
            ErreurEmission::BusArrete,
            ErreurEmission::TrameInvalide,
            ErreurEmission::DroitRefuse,
        ] {
            assert!(!e.to_string().is_empty());
        }
    }

    /// Réception et émission mêlées, perte et gigue ; rend tout ce qui a été vu et les résultats d'émission.
    async fn scenario_mele() -> (
        Vec<Result<Livraison, FinAbonnement>>,
        Vec<Result<(), ErreurEmission>>,
    ) {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let reglages = ReglagesVirtuels {
            latence: 2 * MS,
            gigue: 3 * MS,
            perte_pm: 200,
            ..ReglagesVirtuels::neutres(64, true)
        };
        let r = ReseauVirtuel::new("a", 7, reglages).unwrap();
        let id = f.ajouter_bus(cfg("a"), r.noeud()).await.unwrap();
        let mut pair = r.noeud();
        let mut abo = abo_qui(&f, id, 1, false).await;
        let em = f.emetteur(id, 2).unwrap();
        let mut resultats = Vec::new();
        for n in 0..50 {
            pair.send(trame(n)).await.unwrap();
            if n % 3 == 0 {
                resultats.push(em.emettre(trame(100 + n), 10 * MS).await);
            }
            sleep(MS).await;
        }
        let mut vu = Vec::new();
        while let Ok(l) = timeout(100 * MS, abo.suivante()).await {
            vu.push(l);
        }
        f.arreter().await;
        (vu, resultats)
    }

    #[tokio::test(start_paused = true)]
    async fn meme_scenario_avec_emission_meme_resultat() {
        let (a, b) = (scenario_mele().await, scenario_mele().await);
        let sens = |v: &[Result<Livraison, FinAbonnement>]| {
            let s: Vec<_> = v
                .iter()
                .filter_map(|l| match l {
                    Ok(Livraison::Trame(t)) => Some(t.sens),
                    _ => None,
                })
                .collect();
            (s.contains(&Sens::Emise), s.contains(&Sens::Recue))
        };
        assert_eq!(sens(&a.0), (true, true));
        assert_eq!(a, b);
    }
    // Demandes déposées directement dans la file privée : le bus est déjà `Deconnecte`, le chemin
    // normal (`emettre`) les aurait refusées chez l'appelant.
    struct Lent {
        premier: bool,
        coupe: bool,
        vues: mpsc::Sender<CanFrame>,
    }
    impl CanDriver for Lent {
        async fn open(&mut self, _: &str) -> Result<(), DriverError> {
            if self.premier {
                self.premier = false;
            } else {
                sleep(5 * MS).await;
            }
            Ok(())
        }
        async fn send(&mut self, t: CanFrame) -> Result<(), DriverError> {
            self.vues.try_send(t).unwrap();
            Ok(())
        }
        async fn recv(&mut self) -> Result<CanFrame, DriverError> {
            if !self.coupe {
                self.coupe = true;
                return Err(DriverError::Disconnected);
            }
            std::future::pending().await
        }
        async fn close(&mut self) {}
    }
    fn injecter(f: &Fabric, n: u32) -> oneshot::Receiver<Result<(), ErreurEmission>> {
        let (tx, rx) = oneshot::channel();
        assert!(f.bus[0]
            .acces
            .borrow()
            .emissions
            .try_send(Demande {
                trame: trame(n),
                qui: 2,
                reponse: Enveloppe::new(tx, f.bus[0].compteurs.clone()),
                jeton: None
            })
            .is_ok());
        rx
    }
    #[tokio::test(start_paused = true)]
    async fn demande_en_file_pendant_l_attente_est_refusee() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (vtx, mut vrx) = mpsc::channel(8);
        let id = f
            .ajouter_bus(
                cfg("a"),
                Lent {
                    premier: true,
                    coupe: false,
                    vues: vtx,
                },
            )
            .await
            .unwrap();
        sleep(MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Deconnecte));
        let debut = Instant::now();
        let r = injecter(&f, 1);
        assert_eq!(r.await, Ok(Err(ErreurEmission::BusDeconnecte)));
        assert_eq!(Instant::now(), debut);
        sleep(30 * MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Actif));
        assert!(vrx.try_recv().is_err());
        assert_eq!(f.instantane(id).unwrap().emissions_coupees, 1);
        f.arreter().await;
    }
    #[tokio::test(start_paused = true)]
    async fn demande_en_file_pendant_open_est_refusee() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (vtx, mut vrx) = mpsc::channel(8);
        let id = f
            .ajouter_bus(
                cfg("a"),
                Lent {
                    premier: true,
                    coupe: false,
                    vues: vtx,
                },
            )
            .await
            .unwrap();
        sleep(11 * MS).await; // open en cours de 10 à 15 ms
        assert_eq!(f.etat(id), Some(EtatBus::Deconnecte));
        let debut = Instant::now();
        let r = injecter(&f, 2);
        assert_eq!(r.await, Ok(Err(ErreurEmission::BusDeconnecte)));
        assert_eq!(Instant::now() - debut, 4 * MS);
        sleep(MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Actif));
        assert!(vrx.try_recv().is_err());
        assert_eq!(f.instantane(id).unwrap().emissions_coupees, 1);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn appelant_parti_pendant_la_coupure_compte_comme_echeance() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, mut p) = banc_scripte(&mut f, cfg("a"), 10 * MS).await;
        p.resultats_send
            .try_send(Err(DriverError::Disconnected))
            .unwrap();
        let em = emetteur(&f, id, 2);
        let h1 = lancer(&em, 1, LONG);
        sleep(MS).await;
        assert_eq!(
            em.emettre(trame(2), 5 * MS).await,
            Err(ErreurEmission::Echeance)
        );
        assert_eq!(h1.await.unwrap(), Err(ErreurEmission::BusDeconnecte));
        let i = f.instantane(id).unwrap();
        assert_eq!((i.emissions_coupees, i.echeances, i.en_file), (1, 1, 0));
        assert!(p.vues().is_empty());
        f.arreter().await;
    }

    // ---- Relance après panique (FAB-04) ----

    const POISON: u32 = 0x7FF;
    const HEURE: Duration = Duration::from_secs(3600);

    /// Défauts réglables de `Fragile` ; 0 = jamais, pour les rangs.
    #[derive(Clone, Copy, Default)]
    struct Defauts {
        /// `recv` panique quand il reçoit la trame d'identifiant `POISON`.
        poison: bool,
        /// `recv` panique aussitôt tant que le rang est inférieur ou égal à cette valeur.
        panique_jusqu: u32,
        /// `open` ne rend jamais la main à partir de ce rang.
        bloque_des: u32,
        close_panique: bool,
        delai_send: Duration,
        /// La fabrique panique à cet appel.
        fabrique_panique_au: u32,
    }

    /// Backend d'essai : un nœud virtuel et des défauts.
    struct Fragile {
        noeud: NoeudVirtuel,
        rang: u32,
        d: Defauts,
    }

    impl CanDriver for Fragile {
        async fn open(&mut self, id: &str) -> Result<(), DriverError> {
            if self.d.bloque_des != 0 && self.rang >= self.d.bloque_des {
                std::future::pending::<()>().await;
            }
            self.noeud.open(id).await
        }
        async fn send(&mut self, t: CanFrame) -> Result<(), DriverError> {
            if !self.d.delai_send.is_zero() {
                sleep(self.d.delai_send).await;
            }
            self.noeud.send(t).await
        }
        async fn recv(&mut self) -> Result<CanFrame, DriverError> {
            assert!(self.rang > self.d.panique_jusqu, "défaut simulé (rang)");
            let t = self.noeud.recv().await?;
            assert!(
                !(self.d.poison && t.id() == POISON),
                "défaut simulé (poison)"
            );
            Ok(t)
        }
        async fn close(&mut self) {
            assert!(!self.d.close_panique, "défaut simulé (close)");
            self.noeud.close().await;
        }
    }

    /// Fabrique d'essai ; `appels` compte ses appels.
    fn fabrique(
        r: &ReseauVirtuel,
        appels: &Arc<std::sync::atomic::AtomicU32>,
        d: Defauts,
    ) -> impl Fn() -> Fragile + Send + Sync + 'static {
        let (reseau, appels) = (r.clone(), appels.clone());
        move || {
            let rang = appels.fetch_add(1, Relaxed) + 1;
            assert!(rang != d.fabrique_panique_au, "fabrique en panne");
            Fragile {
                noeud: reseau.noeud(),
                rang,
                d,
            }
        }
    }

    fn rel(relances: u32, fenetre: Duration) -> ReglagesRelance {
        ReglagesRelance {
            relances,
            fenetre_relances: fenetre,
        }
    }

    type Appels = Arc<std::sync::atomic::AtomicU32>;

    fn appels() -> Appels {
        Arc::new(std::sync::atomic::AtomicU32::new(0))
    }

    fn nb(a: &Appels) -> u32 {
        a.load(Relaxed)
    }

    /// Un bus relançable sur un réseau neuf ; rend le pair du test.
    async fn banc_rel(
        f: &mut Fabric,
        nom: &str,
        d: Defauts,
        r: ReglagesRelance,
    ) -> (IdBus, ReseauVirtuel, NoeudVirtuel, Appels) {
        let res = reseau(nom);
        let a = appels();
        let id = f
            .ajouter_bus_relancable(cfg(nom), r, fabrique(&res, &a, d))
            .await
            .unwrap();
        let pair = res.noeud();
        (id, res, pair, a)
    }

    const POIS: Defauts = Defauts {
        poison: true,
        panique_jusqu: 0,
        bloque_des: 0,
        close_panique: false,
        delai_send: Duration::ZERO,
        fabrique_panique_au: 0,
    };

    /// Envoie la trame poison et laisse la tâche paniquer ; rend l'instant de l'envoi.
    async fn empoisonner(pair: &mut NoeudVirtuel) -> Instant {
        let t0 = Instant::now();
        pair.send(trame(POISON)).await.unwrap();
        sleep(MS).await;
        t0
    }

    #[tokio::test(start_paused = true)]
    async fn ajouter_bus_relancable_refuse_les_reglages_invalides() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let r = reseau("a");
        let a = appels();
        assert_eq!(
            f.ajouter_bus_relancable(cfg("a"), rel(1, Duration::ZERO), fabrique(&r, &a, POIS))
                .await,
            Err(ErreurBus::Config("fenetre_relances"))
        );
        assert_eq!(f.id("a"), None);
        assert_eq!(
            f.ajouter_bus_relancable(
                ConfigBus {
                    seuil_degrade: 0,
                    ..cfg("a")
                },
                rel(1, HEURE),
                fabrique(&r, &a, POIS)
            )
            .await,
            Err(ErreurBus::Config("seuil_degrade"))
        );
        f.ajouter_bus(cfg("a"), r.noeud()).await.unwrap();
        assert_eq!(
            f.ajouter_bus_relancable(cfg("a"), rel(1, HEURE), fabrique(&r, &a, POIS))
                .await,
            Err(ErreurBus::NomDuplique("a".into()))
        );
        assert_eq!(f.id("a"), Some(IdBus::new(0)));
        assert_eq!(f.id("b"), None);
        assert_eq!(nb(&a), 0);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn ouverture_refusee_a_l_inscription_ne_relance_rien() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let r = reseau("a");
        r.deconnecter();
        let a = appels();
        assert_eq!(
            f.ajouter_bus_relancable(cfg("a"), rel(5, HEURE), fabrique(&r, &a, POIS))
                .await,
            Err(ErreurBus::Ouverture(DriverError::Disconnected))
        );
        assert_eq!(f.id("a"), None);
        sleep(HEURE).await;
        assert_eq!(nb(&a), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn panique_puis_relance_remet_le_bus_actif() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut pair, a) = banc_rel(&mut f, "a", POIS, rel(5, HEURE)).await;
        let (b, _rb, mut txb) = banc(&mut f, cfg("b")).await;
        let mut abo_b = tele(&f, b, 8).await;
        txb.send(trame(1)).await.unwrap();
        assert_eq!(seq(&mut abo_b).await, 1);
        let t0 = empoisonner(&mut pair).await;
        assert_eq!(f.etat(id), Some(EtatBus::Arrete));
        sleep_until(t0 + 99 * MS).await;
        assert_eq!((f.etat(id), nb(&a)), (Some(EtatBus::Arrete), 1));
        sleep_until(t0 + 101 * MS).await;
        assert_eq!((f.etat(id), nb(&a)), (Some(EtatBus::Actif), 2));
        let i = f.instantane(id).unwrap();
        assert_eq!((i.relances, i.transitions, i.quarantaine), (1, 2, false));
        let mut abo = tele(&f, id, 8).await;
        pair.send(trame(5)).await.unwrap();
        assert_eq!(ids(&mut abo, 1).await, [5]);
        // Le second bus, sans fabrique, n'a rien vu : même abonné, séquence continue.
        txb.send(trame(2)).await.unwrap();
        assert_eq!(seq(&mut abo_b).await, 2);
        let ib = f.instantane(b).unwrap();
        assert_eq!((ib.relances, ib.transitions, ib.quarantaine), (0, 0, false));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn abonnement_d_avant_la_panique_reste_ferme() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut pair, _a) = banc_rel(&mut f, "a", POIS, rel(5, HEURE)).await;
        let mut t = tele(&f, id, 8).await;
        let mut s = strict(&f, id, 8).await;
        assert_eq!(f.instantane(id).unwrap().abonnements, 2);
        pair.send(trame(1)).await.unwrap();
        let t0 = empoisonner(&mut pair).await;
        for abo in [&mut t, &mut s] {
            assert_eq!(ids(abo, 1).await, [1]);
            assert_eq!(abo.suivante().await, Err(FinAbonnement::Panne));
        }
        sleep_until(t0 + 101 * MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Actif));
        pair.send(trame(2)).await.unwrap();
        sleep(MS).await;
        for abo in [&mut t, &mut s] {
            assert_eq!(abo.suivante().await, Err(FinAbonnement::Panne));
        }
        assert_eq!(f.instantane(id).unwrap().abonnements, 0);
        let mut neuf = tele(&f, id, 8).await;
        assert_eq!(f.instantane(id).unwrap().abonnements, 1);
        pair.send(trame(3)).await.unwrap();
        assert_eq!(ids(&mut neuf, 1).await, [3]);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn emetteur_d_avant_la_panique_emet_apres_la_relance() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut pair, _a) = banc_rel(&mut f, "a", POIS, rel(5, HEURE)).await;
        let em = f.emetteur(id, 2).unwrap();
        let t0 = empoisonner(&mut pair).await;
        let avant = Instant::now();
        assert_eq!(
            em.emettre(trame(7), LONG).await,
            Err(ErreurEmission::BusArrete)
        );
        assert_eq!(Instant::now(), avant);
        assert_eq!(f.emetteur(id, 2).err(), Some(ErreurBus::Arrete));
        assert_eq!(
            f.abonner(id, 1, &[], &[], Politique::Telemetrie, 4, false)
                .await
                .err(),
            Some(ErreurBus::Arrete)
        );
        sleep_until(t0 + 101 * MS).await;
        assert_eq!(em.emettre(trame(8), LONG).await, Ok(()));
        let Ok(Ok(vue)) = timeout(LONG, pair.recv()).await else {
            panic!("trame attendue chez le pair");
        };
        assert_eq!(vue, trame(8));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn emission_en_file_a_la_panique_ne_part_pas_apres() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let d = Defauts {
            delai_send: 10 * MS,
            ..POIS
        };
        let (id, _r, mut pair, _a) = banc_rel(&mut f, "a", d, rel(5, HEURE)).await;
        let em = Arc::new(f.emetteur(id, 2).unwrap());
        let hs: Vec<_> = (1..=3)
            .map(|n| {
                let em = em.clone();
                tokio::spawn(async move { em.emettre(trame(100 + n), LONG).await })
            })
            .collect();
        sleep(2 * MS).await;
        // Le premier `send` dure 10 ms : le poison attend, deux demandes sont en file.
        assert_eq!(f.instantane(id).unwrap().en_file, 2);
        pair.send(trame(POISON)).await.unwrap();
        let mut rendus = Vec::new();
        for h in hs {
            rendus.push(h.await.unwrap());
        }
        assert_eq!(
            rendus,
            [
                Ok(()),
                Err(ErreurEmission::BusArrete),
                Err(ErreurEmission::BusArrete)
            ]
        );
        sleep(200 * MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Actif));
        let mut vus = Vec::new();
        while let Ok(Ok(t)) = timeout(1000 * MS, pair.recv()).await {
            vus.push(t.id());
        }
        assert_eq!(vus, [101]);
        assert_eq!(em.emettre(trame(104), LONG).await, Ok(()));
        let Ok(Ok(t)) = timeout(LONG, pair.recv()).await else {
            panic!("trame attendue chez le pair");
        };
        assert_eq!(t.id(), 104);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn sequence_continue_apres_la_relance() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut pair, _a) = banc_rel(&mut f, "a", POIS, rel(5, HEURE)).await;
        let mut abo = tele(&f, id, 8).await;
        pair.send(trame(1)).await.unwrap();
        pair.send(trame(2)).await.unwrap();
        let t0 = empoisonner(&mut pair).await;
        assert_eq!(seq(&mut abo).await, 1);
        let Ok(Livraison::Trame(deux)) = abo.suivante().await else {
            panic!("trame attendue");
        };
        assert_eq!(deux.seq, 2);
        sleep_until(t0 + 101 * MS).await;
        let mut neuf = tele(&f, id, 8).await;
        pair.send(trame(3)).await.unwrap();
        let Ok(Livraison::Trame(trois)) = neuf.suivante().await else {
            panic!("trame attendue");
        };
        assert_eq!(trois.seq, 3);
        assert!(trois.horodatage_us >= deux.horodatage_us);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn ouverture_refusee_a_la_relance_compte_un_echec() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, r, mut pair, a) = banc_rel(&mut f, "a", POIS, rel(10, HEURE)).await;
        let t0 = empoisonner(&mut pair).await;
        r.deconnecter();
        sleep_until(t0 + 150 * MS).await;
        let i = f.instantane(id).unwrap();
        assert_eq!((i.etat, i.relances, i.transitions), (EtatBus::Arrete, 1, 1));
        assert_eq!(nb(&a), 2);
        r.reconnecter();
        // Attente doublée : 100 ms puis 200 ms.
        sleep_until(t0 + 299 * MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Arrete));
        sleep_until(t0 + 301 * MS).await;
        let i = f.instantane(id).unwrap();
        assert_eq!(
            (i.etat, i.relances, i.quarantaine),
            (EtatBus::Actif, 2, false)
        );
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn panique_de_la_fabrique_compte_un_echec() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let d = Defauts {
            fabrique_panique_au: 2,
            ..POIS
        };
        let (id, _r, mut pair, a) = banc_rel(&mut f, "a", d, rel(10, HEURE)).await;
        let t0 = empoisonner(&mut pair).await;
        sleep_until(t0 + 150 * MS).await;
        assert_eq!((f.etat(id), nb(&a)), (Some(EtatBus::Arrete), 2));
        sleep_until(t0 + 299 * MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Arrete));
        sleep_until(t0 + 301 * MS).await;
        let i = f.instantane(id).unwrap();
        assert_eq!((i.etat, i.relances, nb(&a)), (EtatBus::Actif, 2, 3));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn attente_de_relance_double_a_chaque_echec() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let d = Defauts {
            panique_jusqu: 3,
            ..POIS
        };
        let (id, _r, _pair, a) = banc_rel(&mut f, "a", d, rel(10, HEURE)).await;
        let t0 = Instant::now();
        // Relances à 100, 300 puis 700 ms ; le rang 4 tient.
        for (ms, appels_attendus) in [(99, 1), (101, 2), (299, 2), (301, 3), (699, 3), (701, 4)] {
            sleep_until(t0 + ms * MS).await;
            assert_eq!(nb(&a), appels_attendus, "à {ms} ms");
        }
        sleep(HEURE).await;
        assert_eq!((nb(&a), f.etat(id)), (4, Some(EtatBus::Actif)));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn marche_longue_remet_l_attente_a_son_depart() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut pair, a) = banc_rel(&mut f, "a", POIS, rel(10, HEURE)).await;
        let t0 = empoisonner(&mut pair).await;
        sleep_until(t0 + 101 * MS).await;
        assert_eq!((f.etat(id), nb(&a)), (Some(EtatBus::Actif), 2));
        // Plus de 60 s de marche, puis un nouvel échec : 100 ms, pas 200.
        sleep(61 * Duration::from_secs(1)).await;
        let t1 = empoisonner(&mut pair).await;
        sleep_until(t1 + 99 * MS).await;
        assert_eq!((f.etat(id), nb(&a)), (Some(EtatBus::Arrete), 2));
        sleep_until(t1 + 101 * MS).await;
        assert_eq!((f.etat(id), nb(&a)), (Some(EtatBus::Actif), 3));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn limite_de_relances_met_le_bus_en_quarantaine() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let d = Defauts {
            panique_jusqu: u32::MAX,
            ..POIS
        };
        let (id, _r, _pair, a) = banc_rel(&mut f, "a", d, rel(2, HEURE)).await;
        let (b, _rb, mut txb) = banc(&mut f, cfg("b")).await;
        let mut abo_b = abo_qui(&f, b, 1, false).await;
        sleep(Duration::from_secs(1)).await;
        let i = f.instantane(id).unwrap();
        assert_eq!(
            (i.etat, i.relances, i.quarantaine),
            (EtatBus::Arrete, 2, true)
        );
        assert_eq!(nb(&a), 3);
        sleep(HEURE).await;
        let j = f.instantane(id).unwrap();
        assert_eq!(j, i);
        assert_eq!(nb(&a), 3);
        assert_eq!(f.emetteur(id, 2).err(), Some(ErreurBus::Arrete));
        assert_eq!(
            f.abonner(id, 1, &[], &[], Politique::Strict, 4, false)
                .await
                .err(),
            Some(ErreurBus::Arrete)
        );
        let eb = f.emetteur(b, 2).unwrap();
        assert_eq!(eb.emettre(trame(2), LONG).await, Ok(()));
        txb.send(trame(3)).await.unwrap();
        assert_eq!(tb(&mut abo_b).await.sens, Sens::Emise);
        assert_eq!(tb(&mut abo_b).await.sens, Sens::Recue);
        timeout(LONG, f.arreter()).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn echecs_hors_fenetre_ne_comptent_pas() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut pair, a) =
            banc_rel(&mut f, "a", POIS, rel(1, Duration::from_secs(1))).await;
        let cinq = Duration::from_secs(5);
        // Deux poisons à 5 s d'écart : deux relances, pas de quarantaine.
        empoisonner(&mut pair).await;
        sleep(cinq).await;
        empoisonner(&mut pair).await;
        sleep(cinq).await;
        let i = f.instantane(id).unwrap();
        assert_eq!(
            (i.etat, i.relances, i.quarantaine),
            (EtatBus::Actif, 2, false)
        );
        // Puis deux poisons dans la même seconde : quarantaine.
        empoisonner(&mut pair).await;
        sleep(500 * MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Actif));
        empoisonner(&mut pair).await;
        sleep(HEURE).await;
        let i = f.instantane(id).unwrap();
        assert_eq!(
            (i.etat, i.relances, i.quarantaine),
            (EtatBus::Arrete, 3, true)
        );
        assert_eq!(nb(&a), 4);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn arret_pendant_l_attente_de_relance_rend_la_main() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut pair, a) = banc_rel(&mut f, "a", POIS, rel(5, HEURE)).await;
        empoisonner(&mut pair).await;
        assert_eq!(f.etat(id), Some(EtatBus::Arrete));
        let avant = Instant::now();
        f.arreter().await;
        assert_eq!(Instant::now(), avant);
        assert_eq!(nb(&a), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn arret_pendant_l_ouverture_de_relance_rend_la_main() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let d = Defauts {
            bloque_des: 2,
            ..POIS
        };
        let (_id, _r, mut pair, a) = banc_rel(&mut f, "a", d, rel(5, HEURE)).await;
        let t0 = empoisonner(&mut pair).await;
        sleep_until(t0 + 101 * MS).await;
        assert_eq!(nb(&a), 2);
        let avant = Instant::now();
        f.arreter().await;
        assert_eq!(Instant::now(), avant);
    }

    #[tokio::test(start_paused = true)]
    async fn panique_pendant_l_arret_ne_relance_pas() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let d = Defauts {
            close_panique: true,
            ..POIS
        };
        let (_id, _r, _pair, a) = banc_rel(&mut f, "a", d, rel(5, HEURE)).await;
        sleep(MS).await;
        f.arreter().await;
        sleep(HEURE).await;
        assert_eq!(nb(&a), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn registre_lache_pendant_l_attente_ne_relance_pas() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (_id, _r, mut pair, a) = banc_rel(&mut f, "a", POIS, rel(5, HEURE)).await;
        empoisonner(&mut pair).await;
        drop(f);
        sleep(HEURE).await;
        assert_eq!(nb(&a), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn bus_sans_fabrique_n_est_jamais_relance() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let p = f.ajouter_bus(cfg("p"), Paniquant).await.unwrap();
        sleep(HEURE).await;
        let i = f.instantane(p).unwrap();
        assert_eq!(
            (i.etat, i.relances, i.quarantaine),
            (EtatBus::Arrete, 0, false)
        );
        f.arreter().await;
    }

    /// Un scénario avec perte, gigue et un poison au milieu ; rend ce que deux abonnés ont vu.
    async fn scenario_relance() -> (
        Vec<Result<Livraison, FinAbonnement>>,
        Vec<Result<Livraison, FinAbonnement>>,
        u64,
    ) {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let reglages = ReglagesVirtuels {
            latence: 2 * MS,
            gigue: 3 * MS,
            perte_pm: 200,
            ..ReglagesVirtuels::neutres(64, true)
        };
        let r = ReseauVirtuel::new("a", 7, reglages).unwrap();
        let a = appels();
        let id = f
            .ajouter_bus_relancable(cfg("a"), rel(5, HEURE), fabrique(&r, &a, POIS))
            .await
            .unwrap();
        let mut pair = r.noeud();
        let mut avant = tele(&f, id, 128).await;
        for n in 0..30 {
            pair.send(trame(n)).await.unwrap();
            sleep(MS).await;
        }
        pair.send(trame(POISON)).await.unwrap();
        sleep(300 * MS).await;
        let mut apres = tele(&f, id, 128).await;
        for n in 30..60 {
            pair.send(trame(n)).await.unwrap();
            sleep(MS).await;
        }
        let mut vus = [Vec::new(), Vec::new()];
        for (abo, vu) in [&mut avant, &mut apres].into_iter().zip(&mut vus) {
            while let Ok(l) = timeout(100 * MS, abo.suivante()).await {
                vu.push(l);
                if l.is_err() {
                    break;
                }
            }
        }
        let relances = f.instantane(id).unwrap().relances;
        f.arreter().await;
        let [v1, v2] = vus;
        (v1, v2, relances)
    }

    #[tokio::test(start_paused = true)]
    async fn meme_scenario_avec_relance_meme_resultat() {
        let (a, b) = (scenario_relance().await, scenario_relance().await);
        assert_eq!(a.2, 1);
        assert!(a.0.contains(&Err(FinAbonnement::Panne)));
        assert!(a.1.len() > 1);
        assert_eq!(a, b);
    }

    #[tokio::test(start_paused = true)]
    async fn attente_de_relance_plafonnee_a_30s() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let d = Defauts {
            panique_jusqu: 10,
            ..POIS
        };
        let (_id, _r, _pair, a) = banc_rel(&mut f, "a", d, rel(20, HEURE)).await;
        let t0 = Instant::now();
        // Attentes 100, 200, ... 25 600 ms (somme 51 100 ms) : le rang 10 démarre à 51,1 s.
        // Son échec attend 30 s (51,2 s sans plafond) : le rang 11 démarre à 81,1 s.
        for (ms, appels_attendus) in [(51_099, 9), (51_101, 10), (81_099, 10), (81_101, 11)] {
            sleep_until(t0 + ms * MS).await;
            assert_eq!(nb(&a), appels_attendus, "à {ms} ms");
        }
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn fenetre_glissante_avec_deux_relances() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut pair, a) =
            banc_rel(&mut f, "a", POIS, rel(2, Duration::from_secs(3))).await;
        let t0 = Instant::now();
        let s = Duration::from_secs(1);
        // Échecs à 0 s, 2 s, 3,1 s : le premier sort de la fenêtre de 3 s, les deux autres y restent.
        empoisonner(&mut pair).await;
        sleep_until(t0 + 2 * s).await;
        empoisonner(&mut pair).await;
        sleep_until(t0 + 3100 * MS).await;
        empoisonner(&mut pair).await;
        sleep_until(t0 + 3550 * MS).await;
        let i = f.instantane(id).unwrap();
        assert_eq!(
            (i.etat, i.relances, i.quarantaine),
            (EtatBus::Actif, 3, false)
        );
        // Un échec de plus dans la fenêtre : trois échecs dedans, quarantaine.
        sleep_until(t0 + 3600 * MS).await;
        empoisonner(&mut pair).await;
        sleep(HEURE).await;
        let i = f.instantane(id).unwrap();
        assert_eq!(
            (i.etat, i.relances, i.quarantaine),
            (EtatBus::Arrete, 3, true)
        );
        assert_eq!(nb(&a), 4);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn abonner_abandonne_pendant_l_attente_ne_reste_pas_compte() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        // `send` du pilote très long : la tâche ne lit plus les commandes, leur file se remplit.
        let d = Defauts {
            delai_send: HEURE,
            ..POIS
        };
        let (id, _r, _pair, _a) = banc_rel(&mut f, "a", d, rel(2, HEURE)).await;
        let em = f.emetteur(id, 2).unwrap();
        let h = tokio::spawn(async move { em.emettre(trame(1), 2 * HEURE).await });
        sleep(MS).await;
        let mut abos = Vec::new();
        for _ in 0..FILE_COMMANDES {
            abos.push(tele(&f, id, 4).await);
        }
        assert_eq!(f.instantane(id).unwrap().abonnements, FILE_COMMANDES as u64);
        // File pleine : le neuvième `abonner` attend, puis est abandonné.
        let essai = f.abonner(id, 1, &[], &[], Politique::Telemetrie, 4, false);
        assert!(timeout(10 * MS, essai).await.is_err());
        assert_eq!(f.instantane(id).unwrap().abonnements, FILE_COMMANDES as u64);
        h.abort();
        f.arreter().await;
    }

    // ---- Purge des abonnements lâchés (D05B1-04) ----

    #[tokio::test(start_paused = true)]
    async fn abonnements_laches_sont_purges_sans_trame() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut pair) = banc(&mut f, cfg("a")).await;
        let mut vivant = tele(&f, id, 4).await;
        for _ in 0..50 {
            drop(tele(&f, id, 4).await);
            drop(strict(&f, id, 4).await);
        }
        sleep(MS).await;
        // Purge amortie : la liste reste sous le plancher, sans qu'aucune trame ne passe.
        assert!(f.instantane(id).unwrap().abonnements < PLANCHER_PURGE as u64);
        pair.send(trame(7)).await.unwrap();
        assert_eq!(ids(&mut vivant, 1).await, [7]);
        assert_eq!(f.instantane(id).unwrap().abonnements, 1);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn abonnements_laches_sont_purges_pendant_la_coupure() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, r, mut pair) = banc(&mut f, cfg("a")).await;
        let mut vivant = tele(&f, id, 4).await;
        r.deconnecter();
        sleep(25 * MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Deconnecte));
        for _ in 0..50 {
            drop(tele(&f, id, 4).await);
        }
        sleep(MS).await;
        assert!(f.instantane(id).unwrap().abonnements < PLANCHER_PURGE as u64);
        assert_eq!(f.etat(id), Some(EtatBus::Deconnecte));
        r.reconnecter();
        sleep(20 * MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Actif));
        pair.send(trame(9)).await.unwrap();
        assert_eq!(ids(&mut vivant, 1).await, [9]);
        assert_eq!(f.instantane(id).unwrap().abonnements, 1);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn abonnement_lache_avant_son_depot_n_est_pas_garde() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, _pair) = banc(&mut f, cfg("a")).await;
        // Dépôt puis purge : le dernier abonnement, lâché avant son dépôt, atteint le seuil et sort
        // avec les autres. Une purge avant le dépôt le laisserait en place.
        for _ in 0..PLANCHER_PURGE - 1 {
            drop(tele(&f, id, 4).await);
        }
        sleep(MS).await;
        assert_eq!(
            f.instantane(id).unwrap().abonnements,
            PLANCHER_PURGE as u64 - 1
        );
        drop(strict(&f, id, 4).await);
        sleep(MS).await;
        assert_eq!(f.instantane(id).unwrap().abonnements, 0);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn purge_amortie_borne_la_liste() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, _pair) = banc(&mut f, cfg("a")).await;
        let vivants = 20;
        let mut gardes = Vec::new();
        for _ in 0..vivants {
            gardes.push(tele(&f, id, 4).await);
        }
        let borne = (2 * vivants).max(PLANCHER_PURGE) as u64;
        let mut max = 0;
        for _ in 0..300 {
            drop(strict(&f, id, 4).await);
            sleep(MS).await;
            max = max.max(f.instantane(id).unwrap().abonnements);
        }
        assert!(max <= borne, "{max} > {borne}");
        // La borne n'est pas vide : sans purge la liste aurait grandi jusqu'à 320.
        assert!(max > vivants as u64);
        // Aucun abonné vivant n'a été retiré.
        assert!(f.instantane(id).unwrap().abonnements >= vivants as u64);
        drop(gardes);
        f.arreter().await;
    }

    // ---- Part de budget portée par la demande (D-05d, A1) ----

    fn part(t: &Arc<()>) -> Option<Jeton> {
        Some(t.clone())
    }

    fn pris(t: &Arc<()>) -> bool {
        Arc::strong_count(t) > 1
    }

    /// Émission d'une demande qui porte `jeton`, lancée en tâche.
    fn lancer_avec(
        em: &Arc<EmetteurCan>,
        id: u32,
        jeton: Option<Jeton>,
    ) -> JoinHandle<Result<(), ErreurEmission>> {
        let em = em.clone();
        tokio::spawn(async move { em.emettre_avec(trame(id), LONG, jeton).await })
    }

    /// Met une demande morte (appelant parti) avec son jeton dans la file du bus.
    async fn demande_morte(em: &Arc<EmetteurCan>, id: u32, jeton: Option<Jeton>) {
        tokio::select! {
            biased;
            _ = em.emettre_avec(trame(id), LONG, jeton) => panic!("ne doit pas finir"),
            () = sleep(MS) => {}
        }
    }

    #[tokio::test(start_paused = true)]
    async fn jeton_reste_pris_tant_que_la_demande_est_en_file() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, mut p) = banc_scripte(&mut f, cfg("a"), 10 * MS).await;
        let em = emetteur(&f, id, 2);
        let (t, u) = (Arc::new(()), Arc::new(()));
        let h1 = lancer(&em, 1, LONG);
        sleep(MS).await;
        assert_eq!(
            em.emettre_avec(trame(2), Duration::ZERO, part(&t)).await,
            Err(ErreurEmission::Echeance)
        );
        demande_morte(&em, 3, part(&u)).await;
        assert!(pris(&t) && pris(&u));
        assert_eq!(f.instantane(id).unwrap().en_file, 2);
        assert_eq!(h1.await.unwrap(), Ok(()));
        sleep(MS).await;
        assert!(!pris(&t) && !pris(&u));
        assert_eq!(f.instantane(id).unwrap().echeances, 2);
        assert_eq!(p.vues(), [1]);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn jeton_rendu_des_la_sortie_de_file() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, mut p) = banc_scripte(&mut f, cfg("a"), 10 * MS).await;
        let em = emetteur(&f, id, 2);
        let t = Arc::new(());
        let h = lancer_avec(&em, 1, part(&t));
        sleep(MS).await;
        // La trame est chez le pilote, l'appelant attend encore.
        assert!(!pris(&t));
        assert!(!h.is_finished());
        assert_eq!(h.await.unwrap(), Ok(()));
        assert_eq!(p.vues(), [1]);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn jeton_rendu_par_les_refus_immediats() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _p) = banc_scripte(&mut f, cfg("a"), 10 * MS).await;
        let (autre, r2, _pair) = banc(&mut f, cfg("b")).await;
        let em = emetteur(&f, id, 2);
        let t = Arc::new(());
        // `FilePleine` : une demande chez le pilote, quatre en file.
        let h0 = lancer(&em, 1, LONG);
        sleep(MS).await;
        let hs: Vec<_> = (2..6).map(|n| lancer(&em, n, LONG)).collect();
        sleep(MS).await;
        assert_eq!(
            em.emettre_avec(trame(9), LONG, part(&t)).await,
            Err(ErreurEmission::FilePleine)
        );
        assert!(!pris(&t));
        // `TrameInvalide`.
        let fd = CanFrame::new_fd(2, false, &[0; 12], false, false).unwrap();
        assert_eq!(
            em.emettre_avec(fd, LONG, part(&t)).await,
            Err(ErreurEmission::TrameInvalide)
        );
        assert!(!pris(&t));
        // `BusDeconnecte`.
        let em2 = emetteur(&f, autre, 2);
        r2.deconnecter();
        sleep(MS).await;
        assert_eq!(
            em2.emettre_avec(trame(1), LONG, part(&t)).await,
            Err(ErreurEmission::BusDeconnecte)
        );
        assert!(!pris(&t));
        // `BusArrete`.
        h0.await.unwrap().unwrap();
        for h in hs {
            h.await.unwrap().unwrap();
        }
        f.arreter().await;
        assert_eq!(
            em.emettre_avec(trame(1), LONG, part(&t)).await,
            Err(ErreurEmission::BusArrete)
        );
        assert!(!pris(&t));
    }

    #[tokio::test(start_paused = true)]
    async fn jeton_rendu_a_la_coupure() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, p) = banc_scripte(&mut f, cfg("a"), 5 * MS).await;
        p.resultats_send
            .try_send(Err(DriverError::Disconnected))
            .unwrap();
        let em = emetteur(&f, id, 2);
        let (t, u) = (Arc::new(()), Arc::new(()));
        let h0 = lancer(&em, 1, LONG);
        sleep(MS).await;
        demande_morte(&em, 2, part(&t)).await;
        let h = lancer_avec(&em, 3, part(&u));
        sleep(MS).await;
        assert!(pris(&t) && pris(&u));
        assert_eq!(h0.await.unwrap(), Err(ErreurEmission::BusDeconnecte));
        assert_eq!(h.await.unwrap(), Err(ErreurEmission::BusDeconnecte));
        assert!(!pris(&t) && !pris(&u));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn jeton_rendu_a_l_arret() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _p) = banc_scripte(&mut f, cfg("a"), HEURE).await;
        let em = emetteur(&f, id, 2);
        let t = Arc::new(());
        let h0 = lancer(&em, 1, 2 * HEURE);
        sleep(MS).await;
        demande_morte(&em, 2, part(&t)).await;
        assert!(pris(&t));
        f.arreter().await;
        assert!(!pris(&t));
        assert_eq!(h0.await.unwrap(), Err(ErreurEmission::BusArrete));
    }

    #[tokio::test(start_paused = true)]
    async fn jeton_rendu_a_la_panique() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let d = Defauts {
            delai_send: 10 * MS,
            ..POIS
        };
        let (id, _r, mut pair, _a) = banc_rel(&mut f, "a", d, rel(2, HEURE)).await;
        let em = emetteur(&f, id, 2);
        let t = Arc::new(());
        let h0 = lancer(&em, 1, LONG);
        sleep(MS).await;
        demande_morte(&em, 2, part(&t)).await;
        assert!(pris(&t));
        pair.send(trame(POISON)).await.unwrap();
        sleep(20 * MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Arrete));
        assert!(!pris(&t));
        let _ = h0.await;
        sleep(200 * MS).await;
        let u = Arc::new(());
        assert_eq!(em.emettre_avec(trame(3), LONG, part(&u)).await, Ok(()));
        assert!(!pris(&u));
        f.arreter().await;
    }

    // ---- Relecture D-05d : ordre « jeton avant réponse », décompte de la purge ----

    /// Dépose à la main une demande dont le jeton porte le récepteur de sa propre réponse : si la
    /// tâche lâche le jeton d'abord, elle voit la demande abandonnée (comptée `echeances`) ; si elle
    /// répond d'abord, elle la voit vivante.
    fn injecter_temoin(em: &EmetteurCan, n: u32) {
        let (tx, rx) = oneshot::channel();
        let jeton: Jeton = Arc::new(rx);
        assert!(em
            .acces
            .borrow()
            .emissions
            .try_send(Demande {
                trame: trame(n),
                qui: 2,
                reponse: Enveloppe::new(tx, em.cpt.clone()),
                jeton: Some(jeton)
            })
            .is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn jeton_lache_avant_la_reponse_a_la_coupure() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, p) = banc_scripte(&mut f, cfg("a"), 5 * MS).await;
        p.resultats_send
            .try_send(Err(DriverError::Disconnected))
            .unwrap();
        let em = emetteur(&f, id, 2);
        let h0 = lancer(&em, 1, LONG);
        sleep(MS).await;
        injecter_temoin(&em, 2);
        assert_eq!(h0.await.unwrap(), Err(ErreurEmission::BusDeconnecte));
        sleep(MS).await;
        let i = f.instantane(id).unwrap();
        assert_eq!((i.echeances, i.emissions_coupees), (1, 1));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn jeton_lache_avant_la_reponse_a_l_arret() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _p) = banc_scripte(&mut f, cfg("a"), HEURE).await;
        let em = emetteur(&f, id, 2);
        let h0 = lancer(&em, 1, 2 * HEURE);
        sleep(MS).await;
        injecter_temoin(&em, 2);
        f.arreter().await;
        assert_eq!(em.cpt.echeances.load(Relaxed), 1);
        assert_eq!(h0.await.unwrap(), Err(ErreurEmission::BusArrete));
    }

    #[tokio::test(start_paused = true)]
    async fn purge_decompte_chaque_abonnement_retire() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, _pair) = banc(&mut f, cfg("a")).await;
        let mut laches = Vec::new();
        for n in 0..PLANCHER_PURGE - 1 {
            if n % 2 == 0 {
                laches.push(tele(&f, id, 4).await);
            } else {
                laches.push(strict(&f, id, 4).await);
            }
        }
        sleep(MS).await;
        assert_eq!(
            f.instantane(id).unwrap().abonnements,
            PLANCHER_PURGE as u64 - 1
        );
        drop(laches);
        sleep(MS).await;
        // Sans purge ni trame, rien ne les retire encore.
        assert_eq!(
            f.instantane(id).unwrap().abonnements,
            PLANCHER_PURGE as u64 - 1
        );
        // Le seuil est atteint : la purge retire exactement les abandonnés.
        let _vivant = tele(&f, id, 4).await;
        sleep(MS).await;
        assert_eq!(f.instantane(id).unwrap().abonnements, 1);
        f.arreter().await;
    }

    // ---- Réveil piégé d'un module, exécuté dans la tâche du bus (N1 à N4) ----

    use std::future::Future;
    use std::pin::Pin;
    use std::task::{Context, Poll, Wake, Waker};

    /// Réveil écrit par un module, en Rust sûr : `wake` et/ou `Drop` paniquent.
    struct Piege {
        au_reveil: bool,
        au_drop: bool,
    }

    impl Wake for Piege {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            assert!(!self.au_reveil, "piège du module : réveil");
        }
    }

    impl Drop for Piege {
        fn drop(&mut self) {
            assert!(
                !(self.au_drop && !std::thread::panicking()),
                "piège du module : drop"
            );
        }
    }

    /// Sonde un futur une fois avec le réveil piégé ; vrai s'il est en attente.
    fn sonder<F: Future + ?Sized>(fut: Pin<&mut F>, au_reveil: bool, au_drop: bool) -> bool {
        let w = Waker::from(Arc::new(Piege { au_reveil, au_drop }));
        let mut cx = Context::from_waker(&w);
        matches!(fut.poll(&mut cx), Poll::Pending)
    }

    /// Un abonné piégé entre deux abonnés sains, sur un bus virtuel : les deux sains reçoivent toutes
    /// les trames, dans l'ordre, et le bus ne bouge pas.
    async fn lecture_piegee(pol: Politique, au_reveil: bool, au_drop: bool) {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut pair) = banc(&mut f, cfg("a")).await;
        let mut avant = strict(&f, id, 16).await;
        let mut piege = f.abonner(id, 1, &[], &[], pol, 1, false).await.unwrap();
        let mut apres = tele(&f, id, 16).await;
        // Le réveil piégé est le seul porteur : le futur reste en vie (réveil), ou est lâché alors
        // que l'abonnement reste (le réveil n'est plus que dans le canal : `Drop`).
        let mut fut = Some(Box::pin(piege.suivante()));
        let en_attente = fut.as_mut().map(|f| sonder(f.as_mut(), au_reveil, au_drop));
        assert_eq!(en_attente, Some(true));
        if au_drop {
            fut = None;
        }
        for n in 1..=5 {
            pair.send(trame(n)).await.unwrap();
            sleep(MS).await;
        }
        assert_eq!(ids(&mut avant, 5).await, [1, 2, 3, 4, 5]);
        assert_eq!(ids(&mut apres, 5).await, [1, 2, 3, 4, 5]);
        let i = f.instantane(id).unwrap();
        assert_eq!((i.etat, i.relances, i.recues), (EtatBus::Actif, 0, 5));
        // Une seule panique : le fautif est retiré dès la première, les autres trames passent.
        assert_eq!(i.reveils_en_panique, 1);
        assert_eq!(i.abonnements, 2);
        drop(fut);
        drop(piege);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn reveil_piege_d_abonnement_ne_tue_pas_le_bus() {
        lecture_piegee(Politique::Telemetrie, true, false).await;
        lecture_piegee(Politique::Strict, true, false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn reveil_piege_d_emission_ne_tue_pas_le_bus() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, _pair) = banc(&mut f, cfg("a")).await;
        let mut victime = strict(&f, id, 16).await;
        let em = emetteur(&f, id, 2);
        let mut fut = Box::pin(em.emettre(trame(5), HEURE));
        assert!(sonder(fut.as_mut(), true, false));
        sleep(MS).await;
        assert_eq!(ids(&mut victime, 1).await, [5]);
        // Le bus sert encore les autres appelants.
        assert_eq!(em.emettre(trame(6), LONG).await, Ok(()));
        assert_eq!(ids(&mut victime, 1).await, [6]);
        let i = f.instantane(id).unwrap();
        assert_eq!(
            (i.etat, i.relances, i.reveils_en_panique),
            (EtatBus::Actif, 0, 1)
        );
        drop(fut);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn drop_piege_d_un_module_ne_tue_pas_le_bus() {
        // En télémétrie, lâcher le futur lâche aussi le réveil (dans la tâche du module) : rien à tester.
        lecture_piegee(Politique::Strict, false, true).await;
    }

    #[tokio::test(start_paused = true)]
    async fn reveil_piege_ne_met_pas_un_bus_relancable_en_quarantaine() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut pair, a) = banc_rel(&mut f, "a", Defauts::default(), rel(2, HEURE)).await;
        let mut victime = strict(&f, id, 16).await;
        let mut pieges = Vec::new();
        for n in 1..=6 {
            let mut p = tele(&f, id, 1).await;
            let mut fut: Pin<Box<dyn Future<Output = _>>> =
                Box::pin(async move { p.suivante().await });
            assert!(sonder(fut.as_mut(), true, false));
            pieges.push(fut);
            pair.send(trame(n)).await.unwrap();
            sleep(MS).await;
        }
        assert_eq!(ids(&mut victime, 6).await, [1, 2, 3, 4, 5, 6]);
        let i = f.instantane(id).unwrap();
        assert_eq!(
            (i.etat, i.relances, i.quarantaine, i.reveils_en_panique),
            (EtatBus::Actif, 0, false, 6)
        );
        assert_eq!(nb(&a), 1);
        f.arreter().await;
    }

    // ---- Relecture D-05d, tour 2 : réveils piégés quand la tâche du bus tombe ----

    /// Deux abonnés piégés encore en attente à l'arrêt : chacun est lâché sous sa propre garde.
    /// Lâchés d'un bloc, la seconde panique tombe pendant le déroulement de la première et le
    /// processus avorte.
    #[tokio::test(start_paused = true)]
    async fn deux_reveils_pieges_a_l_arret_n_avortent_pas() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, _pair) = banc(&mut f, cfg("a")).await;
        let em = emetteur(&f, id, 2);
        let mut p1 = strict(&f, id, 4).await;
        let mut p2 = tele(&f, id, 4).await;
        let mut f1 = Box::pin(p1.suivante());
        let mut f2 = Box::pin(p2.suivante());
        assert!(sonder(f1.as_mut(), true, false));
        assert!(sonder(f2.as_mut(), true, false));
        sleep(MS).await;
        f.arreter().await;
        assert_eq!(em.cpt.reveils_en_panique.load(Relaxed), 2);
        assert_eq!(em.cpt.abonnements.load(Relaxed), 0);
    }

    /// Panique du pilote avec un abonné piégé en attente et une demande piégée en file : `Tache::drop`
    /// tourne pendant le déroulement de la panique, le bus est relancé, le processus n'avorte pas.
    #[tokio::test(start_paused = true)]
    async fn reveils_pieges_a_la_panique_du_bus_n_avortent_pas() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let d = Defauts {
            delai_send: 10 * MS,
            ..POIS
        };
        let (id, _r, mut pair, _a) = banc_rel(&mut f, "a", d, rel(2, HEURE)).await;
        let em = emetteur(&f, id, 2);
        let mut p = strict(&f, id, 4).await;
        let mut lecture = Box::pin(p.suivante());
        assert!(sonder(lecture.as_mut(), true, false));
        let h0 = lancer(&em, 1, LONG);
        sleep(MS).await;
        let mut emission = Box::pin(em.emettre(trame(5), HEURE));
        assert!(sonder(emission.as_mut(), true, false));
        assert_eq!(f.instantane(id).unwrap().en_file, 1);
        pair.send(trame(POISON)).await.unwrap();
        sleep(200 * MS).await;
        let i = f.instantane(id).unwrap();
        assert_eq!(
            (i.etat, i.relances, i.reveils_en_panique, i.abonnements),
            (EtatBus::Actif, 1, 2, 0)
        );
        let _ = h0.await;
        drop(emission);
        drop(lecture);
        f.arreter().await;
    }

    /// Charge de panique choisie par le module, dont le `Drop` panique à son tour.
    struct Bombe;

    impl Drop for Bombe {
        fn drop(&mut self) {
            assert!(std::thread::panicking(), "piège du module : charge");
        }
    }

    struct PiegeCharge;

    impl Wake for PiegeCharge {
        fn wake(self: Arc<Self>) {
            std::panic::panic_any(Bombe);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn charge_de_panique_piegee_ne_tue_pas_le_bus() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut pair) = banc(&mut f, cfg("a")).await;
        let mut victime = strict(&f, id, 4).await;
        let mut p = tele(&f, id, 4).await;
        let mut fut = Box::pin(p.suivante());
        let w = Waker::from(Arc::new(PiegeCharge));
        assert!(fut.as_mut().poll(&mut Context::from_waker(&w)).is_pending());
        pair.send(trame(3)).await.unwrap();
        assert_eq!(ids(&mut victime, 1).await, [3]);
        let i = f.instantane(id).unwrap();
        assert_eq!(
            (i.etat, i.reveils_en_panique, i.abonnements),
            (EtatBus::Actif, 1, 1)
        );
        drop(fut);
        f.arreter().await;
    }

    /// Pilote dont `send` panique.
    struct PaniqueSend;

    impl CanDriver for PaniqueSend {
        async fn open(&mut self, _: &str) -> Result<(), DriverError> {
            Ok(())
        }
        async fn send(&mut self, _: CanFrame) -> Result<(), DriverError> {
            panic!("défaut simulé du pilote (send)")
        }
        async fn recv(&mut self) -> Result<CanFrame, DriverError> {
            std::future::pending().await
        }
        async fn close(&mut self) {}
    }

    /// M2b : la demande en cours chez le pilote porte un réveil piégé ; le pilote panique, la
    /// `reponse` posée sur la pile de `servir` tombe pendant le déroulement : pas d'avortement.
    #[tokio::test(start_paused = true)]
    async fn demande_en_cours_piegee_et_panique_du_pilote_n_avortent_pas() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let id = f.ajouter_bus(cfg("a"), PaniqueSend).await.unwrap();
        let em = emetteur(&f, id, 2);
        let mut fut = Box::pin(em.emettre(trame(1), HEURE));
        assert!(sonder(fut.as_mut(), true, false));
        sleep(MS).await;
        let i = f.instantane(id).unwrap();
        assert_eq!((i.etat, i.reveils_en_panique), (EtatBus::Arrete, 1));
        drop(fut);
        f.arreter().await;
    }

    /// D05D-09 : file stricte pleine, frein non nul ; l'abonné piégé lit puis se met en attente
    /// pendant que la tâche attend une place : `place.send` réveille le piège sous garde.
    #[tokio::test(start_paused = true)]
    async fn reveil_piege_au_depot_de_la_place_du_frein_ne_tue_pas_le_bus() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let c = ConfigBus {
            delai_frein: 50 * MS,
            ..cfg("a")
        };
        let (id, _r, mut pair) = banc(&mut f, c).await;
        let mut piege = strict(&f, id, 1).await;
        let mut victime = tele(&f, id, 16).await;
        pair.send(trame(1)).await.unwrap();
        sleep(MS).await;
        // La file du piège est pleine : la tâche attend une place (frein).
        pair.send(trame(2)).await.unwrap();
        sleep(MS).await;
        assert_eq!(f.instantane(id).unwrap().retardees, 1);
        assert_eq!(ids(&mut piege, 1).await, [1]);
        let mut fut = Box::pin(piege.suivante());
        assert!(sonder(fut.as_mut(), true, false));
        sleep(MS).await;
        assert_eq!(ids(&mut victime, 2).await, [1, 2]);
        let i = f.instantane(id).unwrap();
        assert_eq!(
            (i.etat, i.reveils_en_panique, i.abonnements),
            (EtatBus::Actif, 1, 1)
        );
        drop(fut);
        f.arreter().await;
    }

    // ---- P1 : plus aucun `Waker` de module dans une file bornée du bus ----

    /// Neuf abonnements sondés à la main avec un réveil piégé, pendant que la tâche est occupée chez
    /// le pilote et ne lit pas ses commandes : le neuvième attend une place. Son réveil piégé est
    /// laissé à la `oneshot` d'un relais, jamais à la tâche du bus : le bus ne panique pas, la
    /// victime continue de recevoir.
    #[tokio::test(start_paused = true)]
    async fn neuf_abonnements_pieges_sur_un_bus_occupe_ne_tuent_pas_le_bus() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, p) = banc_scripte(&mut f, cfg("a"), 10 * MS).await;
        let em = emetteur(&f, id, 2);
        let h = lancer(&em, 1, LONG);
        sleep(MS).await;
        let mut victime = strict(&f, id, 8).await;
        let w = Waker::from(Arc::new(Piege {
            au_reveil: true,
            au_drop: false,
        }));
        let mut cx = Context::from_waker(&w);
        let mut pieges = Vec::new();
        let mut neuvieme = None;
        for k in 0..FILE_COMMANDES {
            let mut fut = Box::pin(f.abonner(id, 1, &[], &[], Politique::Telemetrie, 1, false));
            match fut.as_mut().poll(&mut cx) {
                Poll::Ready(Ok(abo)) => pieges.push(abo),
                Poll::Ready(Err(e)) => panic!("{e:?}"),
                Poll::Pending => {
                    assert_eq!(
                        k,
                        FILE_COMMANDES - 1,
                        "la file de commandes a une place de moins"
                    );
                    neuvieme = Some(fut);
                }
            }
        }
        // `victime` occupe la première place : le huitième appel attend.
        let mut en_attente = neuvieme.expect("un appel doit attendre une place");
        assert_eq!(h.await.unwrap(), Ok(()));
        sleep(MS).await;
        // La tâche a lu ses commandes, libéré les places : le relais réveille l'appelant piégé dans
        // sa propre tâche (son `wake` panique là, pas dans le bus).
        let _ = std::panic::catch_unwind(AssertUnwindSafe(|| {
            let _ = en_attente.as_mut().poll(&mut cx);
        }));
        p.entrees.send(Ok(trame(7))).await.unwrap();
        assert_eq!(ids(&mut victime, 1).await, [7]);
        let i = f.instantane(id).unwrap();
        assert_eq!(
            (i.etat, i.relances, i.reveils_en_panique),
            (EtatBus::Actif, 0, 0)
        );
        drop(en_attente);
        f.arreter().await;
    }

    // ---- D05D-14 ----

    #[tokio::test(start_paused = true)]
    async fn fautif_strict_est_retire_et_non_garde_jusqu_au_debordement() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut pair) = banc(&mut f, cfg("a")).await;
        let mut piege = strict(&f, id, 1).await;
        let mut victime = tele(&f, id, 16).await;
        let mut fut = Box::pin(piege.suivante());
        assert!(sonder(fut.as_mut(), true, false));
        for n in 1..=5 {
            pair.send(trame(n)).await.unwrap();
            sleep(MS).await;
        }
        assert_eq!(ids(&mut victime, 5).await, [1, 2, 3, 4, 5]);
        // Gardé, il aurait débordé (file de 1, jamais lue) : `perdues` aurait compté.
        let i = f.instantane(id).unwrap();
        assert_eq!((i.reveils_en_panique, i.perdues, i.abonnements), (1, 0, 1));
        drop(fut);
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn reponse_dont_le_reveil_panique_n_est_pas_comptee_apres_remise() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, _pair) = banc(&mut f, cfg("a")).await;
        let em = emetteur(&f, id, 2);
        let mut fut = Box::pin(em.emettre(trame(1), HEURE));
        assert!(sonder(fut.as_mut(), true, false));
        sleep(MS).await;
        let i = f.instantane(id).unwrap();
        // La réponse a bien été remise (la valeur est posée avant le réveil) : rien d'« après remise ».
        assert_eq!(
            (i.reveils_en_panique, i.emises, i.echeances_apres_remise),
            (1, 1, 0)
        );
        drop(fut);
        f.arreter().await;
    }

    // ---- D05D-16 : le relais ----

    /// Un appel qui attend une place puis est abandonné : son relais s'arrête aussitôt (il ne tient
    /// plus le sémaphore) et ne garde aucune place ; l'abonnement n'est pas compté.
    #[tokio::test(start_paused = true)]
    async fn relais_abandonne_s_arrete_sans_garder_de_place() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _p) = banc_scripte(&mut f, cfg("a"), 10 * MS).await;
        let em = emetteur(&f, id, 2);
        let h = lancer(&em, 1, LONG);
        sleep(MS).await;
        // La tâche est chez le pilote : elle ne lit pas ses commandes, les places se remplissent.
        let mut abos = Vec::new();
        for _ in 0..FILE_COMMANDES {
            abos.push(tele(&f, id, 1).await);
        }
        let places = f.bus[0].acces.borrow().places.clone();
        let porteurs = Arc::strong_count(&places);
        assert_eq!(places.available_permits(), 0);
        tokio::select! {
            biased;
            _ = tele(&f, id, 1) => panic!("ne doit pas finir"),
            () = sleep(MS) => {}
        }
        sleep(MS).await;
        assert_eq!(Arc::strong_count(&places), porteurs);
        assert_eq!(places.available_permits(), 0);
        assert_eq!(h.await.unwrap(), Ok(()));
        sleep(MS).await;
        assert_eq!(places.available_permits(), FILE_COMMANDES);
        assert_eq!(f.instantane(id).unwrap().abonnements, FILE_COMMANDES as u64);
        drop(abos);
        f.arreter().await;
    }

    /// Un appel attend une place quand la tâche du bus panique : il rend `Arrete` (les places de la
    /// génération morte sont rendues, sa file est fermée), et la génération relancée a ses propres
    /// places, toutes libres.
    #[tokio::test(start_paused = true)]
    async fn relais_en_attente_a_la_panique_du_bus_rend_arrete() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let d = Defauts {
            delai_send: 10 * MS,
            ..POIS
        };
        let (id, _r, mut pair, _a) = banc_rel(&mut f, "a", d, rel(2, HEURE)).await;
        let f = Arc::new(f);
        let em = emetteur(&f, id, 2);
        let h0 = lancer(&em, 1, LONG);
        sleep(MS).await;
        let mut anciens = Vec::new();
        for _ in 0..FILE_COMMANDES {
            anciens.push(tele(&f, id, 1).await);
        }
        let f2 = f.clone();
        let neuvieme = tokio::spawn(async move {
            f2.abonner(id, 1, &[], &[], Politique::Telemetrie, 1, false)
                .await
                .map(|_| ())
        });
        sleep(MS).await;
        assert!(!neuvieme.is_finished());
        pair.send(trame(POISON)).await.unwrap();
        sleep(20 * MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Arrete));
        assert_eq!(neuvieme.await.unwrap(), Err(ErreurBus::Arrete));
        let _ = h0.await;
        sleep(200 * MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Actif));
        let places = f.bus[0].acces.borrow().places.clone();
        assert_eq!(places.available_permits(), FILE_COMMANDES);
        let mut neufs = Vec::new();
        for _ in 0..=FILE_COMMANDES {
            neufs.push(tele(&f, id, 1).await);
        }
        sleep(MS).await;
        let i = f.instantane(id).unwrap();
        assert_eq!(
            (i.abonnements, i.relances, i.reveils_en_panique),
            (FILE_COMMANDES as u64 + 1, 1, 0)
        );
        for a in &mut anciens {
            assert_eq!(a.suivante().await, Err(FinAbonnement::Panne));
        }
    }

    /// V1 : des appels oubliés (`std::mem::forget`) pendant que la file de commandes est pleine ne
    /// volent aucune place : le relais dépose lui-même la commande, la place revient à la tâche.
    #[tokio::test(start_paused = true)]
    async fn appels_oublies_en_attente_ne_volent_aucune_place() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _p) = banc_scripte(&mut f, cfg("a"), 10 * MS).await;
        let em = emetteur(&f, id, 2);
        let h = lancer(&em, 1, LONG);
        sleep(MS).await;
        let mut cx = Context::from_waker(Waker::noop());
        let mut prets = Vec::new();
        for _ in 0..3 * FILE_COMMANDES {
            let mut fut = Box::pin(f.abonner(id, 1, &[], &[], Politique::Strict, 1, false));
            match fut.as_mut().poll(&mut cx) {
                Poll::Ready(abo) => prets.push(abo.unwrap()),
                Poll::Pending => std::mem::forget(fut),
            }
        }
        assert_eq!(prets.len(), FILE_COMMANDES);
        assert_eq!(h.await.unwrap(), Ok(()));
        sleep(20 * MS).await;
        // Les commandes des appels oubliés ont été déposées et reçues : toutes les places sont libres.
        let places = f.bus[0].acces.borrow().places.clone();
        assert_eq!(places.available_permits(), FILE_COMMANDES);
        assert_eq!(
            f.instantane(id).unwrap().abonnements,
            3 * FILE_COMMANDES as u64
        );
        // Un autre appelant s'abonne sans attendre.
        let _autre = strict(&f, id, 1).await;
        f.arreter().await;
    }

    // ---- Fin d'un abonnement : panne ou arrêt (ADR-0007) ----

    #[tokio::test(start_paused = true)]
    async fn panique_rend_panne_apres_les_trames_en_file() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut pair, _a) = banc_rel(&mut f, "a", POIS, rel(5, HEURE)).await;
        let mut t = tele(&f, id, 8).await;
        let mut s = strict(&f, id, 8).await;
        pair.send(trame(1)).await.unwrap();
        empoisonner(&mut pair).await;
        for abo in [&mut t, &mut s] {
            assert_eq!(ids(abo, 1).await, [1]);
            assert_eq!(abo.suivante().await, Err(FinAbonnement::Panne));
            assert_eq!(abo.suivante().await, Err(FinAbonnement::Panne));
            assert_eq!(abo.suivante_sans_attente(), Err(FinAbonnement::Panne));
        }
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn panique_pendant_l_arret_rend_ferme() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let d = Defauts {
            close_panique: true,
            ..Defauts::default()
        };
        let (id, _r, _pair, _a) = banc_rel(&mut f, "a", d, rel(5, HEURE)).await;
        let mut t = tele(&f, id, 8).await;
        let mut s = strict(&f, id, 8).await;
        f.arreter().await;
        for abo in [&mut t, &mut s] {
            assert_eq!(abo.suivante().await, Err(FinAbonnement::Ferme));
            assert_eq!(abo.suivante_sans_attente(), Err(FinAbonnement::Ferme));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn registre_lache_rend_ferme() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, _pair) = banc(&mut f, cfg("a")).await;
        let mut t = tele(&f, id, 8).await;
        let mut s = strict(&f, id, 8).await;
        drop(f);
        for abo in [&mut t, &mut s] {
            assert_eq!(abo.suivante().await, Err(FinAbonnement::Ferme));
            assert_eq!(abo.suivante_sans_attente(), Err(FinAbonnement::Ferme));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn debordement_l_emporte_sur_la_panne() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut pair, _a) = banc_rel(&mut f, "a", POIS, rel(5, HEURE)).await;
        let mut s = strict(&f, id, 1).await;
        for n in 1..=2 {
            pair.send(trame(n)).await.unwrap();
            sleep(MS).await;
        }
        empoisonner(&mut pair).await;
        assert_eq!(f.etat(id), Some(EtatBus::Arrete));
        assert_eq!(ids(&mut s, 1).await, [1]);
        assert_eq!(s.suivante().await, Err(FinAbonnement::Debordement));
        assert_eq!(s.suivante().await, Err(FinAbonnement::Debordement));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn abonnement_de_la_generation_relancee_finit_en_ferme() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut pair, _a) = banc_rel(&mut f, "a", POIS, rel(5, HEURE)).await;
        let mut ancien = tele(&f, id, 8).await;
        let t0 = empoisonner(&mut pair).await;
        sleep_until(t0 + 101 * MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Actif));
        let mut neuf = tele(&f, id, 8).await;
        let mut neuf_strict = strict(&f, id, 8).await;
        f.arreter().await;
        for abo in [&mut neuf, &mut neuf_strict] {
            assert_eq!(abo.suivante().await, Err(FinAbonnement::Ferme));
        }
        assert_eq!(ancien.suivante().await, Err(FinAbonnement::Panne));
    }

    #[tokio::test(start_paused = true)]
    async fn fautif_retire_lit_ferme_pas_panne() {
        for pol in [Politique::Telemetrie, Politique::Strict] {
            let mut f = Fabric::new(Horloge::avec_epoque(0));
            let (id, _r, mut pair) = banc(&mut f, cfg("a")).await;
            let mut piege = f.abonner(id, 1, &[], &[], pol, 1, false).await.unwrap();
            let mut fut = Box::pin(piege.suivante());
            assert!(sonder(fut.as_mut(), true, false));
            pair.send(trame(1)).await.unwrap();
            sleep(MS).await;
            drop(fut);
            // Sa file est lue jusqu'à la fin : la fin est la même à chaque appel.
            let fin = loop {
                match piege.suivante_sans_attente() {
                    Ok(Some(_)) => {}
                    Ok(None) => panic!("file fermée attendue"),
                    Err(e) => break e,
                }
            };
            assert_eq!(fin, FinAbonnement::Ferme);
            assert_eq!(piege.suivante_sans_attente(), Err(FinAbonnement::Ferme));
            let i = f.instantane(id).unwrap();
            assert_eq!((i.etat, i.reveils_en_panique), (EtatBus::Actif, 1));
            f.arreter().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn fautif_retire_pendant_le_frein_lit_ferme() {
        // Troisième écriture de `RAISON_REVEIL` : le réveil panique pendant l'envoi qui suit l'attente du frein.
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let c = ConfigBus {
            delai_frein: 100 * MS,
            ..cfg("a")
        };
        let (id, _r, mut pair) = banc(&mut f, c).await;
        let mut piege = strict(&f, id, 1).await;
        for n in 1..=2 {
            pair.send(trame(n)).await.unwrap();
            sleep(MS).await;
        }
        // La trame 2 attend une place. Lire la trame 1 libère la place, puis le réveil piégé s'inscrit
        // avant que la tâche ne reprenne : son `send` le réveille.
        assert_eq!(ids(&mut piege, 1).await, [1]);
        let mut fut = Box::pin(piege.suivante());
        assert!(sonder(fut.as_mut(), true, false));
        sleep(MS).await;
        drop(fut);
        assert_eq!(ids(&mut piege, 1).await, [2]);
        assert_eq!(piege.suivante().await, Err(FinAbonnement::Ferme));
        assert_eq!(piege.suivante_sans_attente(), Err(FinAbonnement::Ferme));
        let i = f.instantane(id).unwrap();
        assert_eq!((i.etat, i.reveils_en_panique), (EtatBus::Actif, 1));
        f.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn fin_constatee_ne_consomme_rien() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let (id, _r, mut pair, _a) = banc_rel(&mut f, "a", POIS, rel(5, HEURE)).await;
        let mut t = tele(&f, id, 8).await;
        let mut s = strict(&f, id, 8).await;
        assert_eq!((t.fin_constatee(), s.fin_constatee()), (None, None));
        pair.send(trame(1)).await.unwrap();
        empoisonner(&mut pair).await;
        for abo in [&mut t, &mut s] {
            assert_eq!(abo.fin_constatee(), Some(FinAbonnement::Panne));
            // La trame restée en file est encore là.
            assert_eq!(ids(abo, 1).await, [1]);
            assert_eq!(abo.fin_constatee(), Some(FinAbonnement::Panne));
        }
        f.arreter().await;
    }
}
