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
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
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
    /// Abonnements ouverts en ce moment.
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
///   (FAB-11) ; FAB-04 impose `Ferme` : il faut s'abonner de nouveau ;
/// - un émetteur n'a aucun état dans la tâche ; ses droits sont portés par la poignée et fixés au
///   démarrage (FAB-23) : il lit les files de la génération courante, rien de ce qui était en file ne
///   survit. Entre la panique et la relance, la file lue est fermée : `BusArrete`.
#[derive(Clone)]
struct Acces {
    commandes: mpsc::Sender<AboTache>,
    emissions: mpsc::Sender<Demande>,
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
        commandes: mpsc::Receiver<AboTache>,
        emissions: mpsc::Receiver<Demande>,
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
            seuil: self.seuil,
            timeouts_suite: 0,
            abos: Vec::new(),
            seq: self.cpt.seq.load(Relaxed),
        }
    }

    /// Génération suivante : files neuves, publiées, puis état `Actif`. Aucun `.await` ici.
    fn renouveler<D>(&self, backend: D) -> Tache<D> {
        let (cmd_tx, cmd_rx) = mpsc::channel(FILE_COMMANDES);
        let (emi_tx, emi_rx) = mpsc::channel(self.capacite_emission);
        self.acces.send_replace(Acces {
            commandes: cmd_tx,
            emissions: emi_tx,
        });
        self.tache(backend, cmd_rx, emi_rx)
    }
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
        let (cmd_tx, cmd_rx) = mpsc::channel(FILE_COMMANDES);
        let (emi_tx, emi_rx) = mpsc::channel(config.capacite_emission);
        let (acces_tx, acces_rx) = watch::channel(Acces {
            commandes: cmd_tx,
            emissions: emi_tx,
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
        let tache = moule.tache(backend, cmd_rx, emi_rx);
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
            sortie,
            raison: raison.clone(),
            cpt: cpt.clone(),
        };
        // Copié avant l'attente : aucun `borrow()` de `watch` au-delà d'un `.await`.
        let commandes = b.acces.borrow().commandes.clone();
        // Compté avant l'envoi : la tâche peut retirer l'abonnement avant que `send` ne rende la main.
        // La garde décompte si le futur est abandonné ou refusé avant le dépôt de la commande.
        b.compteurs.abonnements.fetch_add(1, Relaxed);
        let mut garde = GardeCompte(Some(b.compteurs.clone()));
        if commandes.send(abo).await.is_err() {
            return Err(ErreurBus::Arrete);
        }
        garde.0 = None;
        Ok(AbonnementCan {
            entree,
            raison,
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
                Err(broadcast::error::TryRecvError::Closed) => Err(FinAbonnement::Ferme),
            },
            Entree::Strict(rx) => match rx.try_recv() {
                Ok(t) => {
                    self.cpt.livrees.fetch_add(1, Relaxed);
                    Ok(Some(Livraison::Trame(t)))
                }
                Err(mpsc::error::TryRecvError::Empty) => Ok(None),
                Err(mpsc::error::TryRecvError::Disconnected)
                    if self.raison.load(Relaxed) == RAISON_DEBORDEMENT =>
                {
                    Err(FinAbonnement::Debordement)
                }
                Err(mpsc::error::TryRecvError::Disconnected) => Err(FinAbonnement::Ferme),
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
            reponse,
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

/// Une émission demandée, côté tâche.
struct Demande {
    trame: CanFrame,
    qui: u64,
    reponse: oneshot::Sender<Result<(), ErreurEmission>>,
}

/// Côté tâche d'un abonnement.
struct AboTache {
    qui: u64,
    echo: bool,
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

/// Retire un abonnement compté mais jamais déposé (futur d'`abonner` lâché, ou bus arrêté).
struct GardeCompte(Option<Arc<CptBus>>);

impl Drop for GardeCompte {
    fn drop(&mut self) {
        if let Some(c) = &self.0 {
            c.abonnements.fetch_sub(1, Relaxed);
        }
    }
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
    commandes: mpsc::Receiver<AboTache>,
    emissions: mpsc::Receiver<Demande>,
    /// `config.seuil_degrade`.
    seuil: u32,
    timeouts_suite: u32,
    abos: Vec<AboTache>,
    seq: u64,
}

/// Fin d'une tâche, normale ou par panique : retire du compte d'abonnements ceux qu'elle emporte.
/// Fenêtre résiduelle : en multi-thread, un `abonner` qui a obtenu sa place juste avant la
/// fermeture et dépose juste après le vidage laisse le compteur à +1 (jamais de valeur négative).
impl<D> Drop for Tache<D> {
    fn drop(&mut self) {
        self.commandes.close();
        let mut n = self.abos.len() as u64;
        while self.commandes.try_recv().is_ok() {
            n += 1;
        }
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
                Some(abo) = self.commandes.recv() => self.abos.push(abo),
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
        // Avant `close()`, qui n'est pas borné : plus d'émission acceptée, celles en file échouent.
        self.emissions.close();
        while let Ok(d) = self.emissions.try_recv() {
            if d.reponse.is_closed() {
                self.cpt.echeances.fetch_add(1, Relaxed);
            } else {
                let _ = d.reponse.send(Err(ErreurEmission::BusArrete));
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
        } = d;
        // Appelant parti (échéance ou abandon) : la trame n'est jamais envoyée.
        if reponse.is_closed() {
            self.cpt.echeances.fetch_add(1, Relaxed);
            return false;
        }
        let r = tokio::select! {
            biased;
            () = arret_demande(&mut self.arret) => {
                // Sort de la trame indéterminé.
                let _ = reponse.send(Err(ErreurEmission::BusArrete));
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
                if reponse.send(Ok(())).is_err() {
                    self.cpt.echeances_apres_remise.fetch_add(1, Relaxed);
                }
                self.diffuser(trame, Sens::Emise, Some(qui)).await
            }
            Err(DriverError::Invalid(_)) => {
                self.cpt.invalides.fetch_add(1, Relaxed);
                let _ = reponse.send(Err(ErreurEmission::TrameInvalide));
                false
            }
            Err(DriverError::Timeout) => {
                self.un_timeout();
                let _ = reponse.send(Err(ErreurEmission::Echeance));
                false
            }
            Err(DriverError::Disconnected) => {
                self.cpt.emissions_coupees.fetch_add(1, Relaxed);
                let _ = reponse.send(Err(ErreurEmission::BusDeconnecte));
                self.reconnecter().await
            }
        }
    }

    /// Refuse toute demande en file : rien n'est gardé pour après la coupure.
    fn vider_emissions(&mut self) {
        while let Ok(d) = self.emissions.try_recv() {
            self.refuser_coupure(d);
        }
    }

    fn refuser_coupure(&self, d: Demande) {
        // Appelant déjà parti : trame restée en file, comptée comme échéance (§4.6), sans réponse.
        if d.reponse.is_closed() {
            self.cpt.echeances.fetch_add(1, Relaxed);
            return;
        }
        self.cpt.emissions_coupees.fetch_add(1, Relaxed);
        let _ = d.reponse.send(Err(ErreurEmission::BusDeconnecte));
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
                    Some(abo) = self.commandes.recv() => self.abos.push(abo),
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
                reponse: tx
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
            assert_eq!(abo.suivante().await, Err(FinAbonnement::Ferme));
        }
        sleep_until(t0 + 101 * MS).await;
        assert_eq!(f.etat(id), Some(EtatBus::Actif));
        pair.send(trame(2)).await.unwrap();
        sleep(MS).await;
        for abo in [&mut t, &mut s] {
            assert_eq!(abo.suivante().await, Err(FinAbonnement::Ferme));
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
        assert!(a.0.contains(&Err(FinAbonnement::Ferme)));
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
}
