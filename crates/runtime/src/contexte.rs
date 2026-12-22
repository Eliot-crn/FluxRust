//! Contexte remis à un module à chaque lancement : son état, puis ses services (CAN, liens, stockage, configuration, budgets).
//!
//! La frontière de droits est une frontière d'API, pas de sécurité : un module reste du code Rust du
//! même processus (ADR-0001 D2, D6). Elle tient si le module n'utilise que ce contexte et si le pack
//! est audité (analyse de menace D-05b, §4).

use crate::bus::Jeton;
use crate::superviseur::{accorder, passer, Interne, REFUS_MAX};
use crate::{
    AbonnementCan, CompteursAbonnement, CompteursLien, Droit, EmetteurCan, ErreurBus,
    ErreurEmission, ErreurModule, Espace, EtatModule, Fabric, Filtre, FinAbonnement, GenreLien,
    Lien, Livraison, Politique,
};
use fluxrust_core::{Besoin, Budgets, CanFrame, ErreurTransport, PointAcces};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::atomic::{
    AtomicBool, AtomicU64,
    Ordering::{Acquire, Relaxed},
};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::{timeout, Instant};

/// Refus d'un service du contexte. Ne porte aucun texte.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErreurService {
    /// Le rôle n'est pas déclaré au manifeste avec la capacité que ce service exige.
    DroitRefuse,
    /// Le rôle est déclaré, mais lié à aucune ressource présente.
    NonLie,
    /// Un budget du manifeste est épuisé (ou la capacité demandée est nulle).
    BudgetEpuise,
    /// Le service n'est plus disponible : lancement terminé, bus arrêté, orchestre arrêté.
    Fermee,
}

impl std::fmt::Display for ErreurService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let texte = match self {
            Self::DroitRefuse => {
                "droit refusé : rôle absent du manifeste ou déclaré pour une autre capacité"
            }
            Self::NonLie => "rôle déclaré mais lié à aucune ressource présente",
            Self::BudgetEpuise => "budget du manifeste épuisé",
            Self::Fermee => "service fermé : lancement terminé, bus ou orchestre arrêté",
        };
        f.write_str(texte)
    }
}

impl std::error::Error for ErreurService {}

/// `DroitRefuse`, `NonLie` → `Configuration` ; `BudgetEpuise` → `Ressource` ; `Fermee` → `Dependance`.
/// Le texte est celui du `Display`, rien d'autre.
impl From<ErreurService> for ErreurModule {
    fn from(e: ErreurService) -> Self {
        let texte = e.to_string();
        match e {
            ErreurService::DroitRefuse | ErreurService::NonLie => Self::Configuration(texte),
            ErreurService::BudgetEpuise => Self::Ressource(texte),
            ErreurService::Fermee => Self::Dependance(texte),
        }
    }
}

/// Un budget : sa limite et ses trois compteurs (MOD-34).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CompteurBudget {
    /// Limite du manifeste (0 = non renseignée : toute demande est refusée).
    pub limite: u64,
    pub courant: u64,
    /// Plus haute valeur de `courant`. Pour `sessions`, une demande refusée ensuite pour
    /// `file_entree` a pu la porter un instant : le maximum peut dépasser l'usage réel.
    pub maximum: u64,
    pub refus: u64,
}

/// Instantané des compteurs d'un module. Copie ; aucun verrou n'est tenu.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CompteursModule {
    /// Somme des capacités des files ouvertes : abonnements CAN et extrémités de lien qui lisent.
    pub file_entree: CompteurBudget,
    /// Poignées ouvertes : abonnements CAN, extrémités de lien, stockages.
    pub sessions: CompteurBudget,
    /// Émissions dont l'appel n'est pas revenu ou dont la demande est encore dans la file du bus.
    pub travaux: CompteurBudget,
    /// Échecs relançables dans la fenêtre, vus au dernier échec : `courant` ne redescend pas quand
    /// la fenêtre glisse. `refus` = passages en quarantaine.
    pub relances: CompteurBudget,
    /// Espace que le module dit occuper (`Stockage::declarer_occupation`) ; la limite est celle du manifeste.
    /// `courant` garde la dernière valeur déclarée, même quand le `Stockage` est lâché.
    pub disque_octets: CompteurBudget,
    /// `DroitRefuse` et `NonLie` rendus, plus les opérations tentées sur une poignée morte.
    pub refus_droits: u64,
    /// `Fermee` rendus.
    pub indisponibles: u64,
}

/// Trace d'un refus. Aucun champ ne peut porter une trame, une valeur de configuration
/// ni un texte fourni par le module.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EvenementRefus {
    /// Nom du service : `"can_lire"`, `"can_emettre"`, `"lien"`, `"lien_fourni"`, `"stockage"`, `"config"`.
    pub service: &'static str,
    /// Le rôle tel qu'il est écrit au manifeste ; `None` si le rôle demandé n'y figure pas, et toujours
    /// pour `"lien_fourni"` et `"config"` (le nom ou la clé demandés ne sont jamais comparés).
    pub role: Option<&'static str>,
    pub erreur: ErreurService,
    pub quand: Instant,
}

/// Un budget et ses compteurs. Réservation atomique, jamais de lecture puis écriture séparées.
struct Budget {
    limite: u64,
    courant: AtomicU64,
    maximum: AtomicU64,
    refus: AtomicU64,
}

impl Budget {
    fn nouveau(limite: u64) -> Self {
        Self {
            limite,
            courant: AtomicU64::new(0),
            maximum: AtomicU64::new(0),
            refus: AtomicU64::new(0),
        }
    }

    /// Réserve `n` sous la limite, ou compte un refus. Boucle de comparaison-échange : `fetch_update`
    /// existe en 1.85 mais est déprécié sur la chaîne récente (renommé `try_update`, instable en 1.89).
    fn reserver(&self, n: u64) -> bool {
        let mut c = self.courant.load(Relaxed);
        loop {
            let Some(v) = c.checked_add(n).filter(|v| *v <= self.limite) else {
                self.refus.fetch_add(1, Relaxed);
                return false;
            };
            match self.courant.compare_exchange_weak(c, v, Relaxed, Relaxed) {
                Ok(_) => {
                    self.maximum.fetch_max(v, Relaxed);
                    return true;
                }
                Err(actuel) => c = actuel,
            }
        }
    }

    fn refuser(&self) {
        self.refus.fetch_add(1, Relaxed);
    }

    /// Valeur observée (relances) : pas une réservation.
    fn fixer(&self, n: u64) {
        self.courant.store(n, Relaxed);
        self.maximum.fetch_max(n, Relaxed);
    }

    fn copie(&self) -> CompteurBudget {
        CompteurBudget {
            limite: self.limite,
            courant: self.courant.load(Relaxed),
            maximum: self.maximum.load(Relaxed),
            refus: self.refus.load(Relaxed),
        }
    }
}

fn en_u64(n: usize) -> u64 {
    u64::try_from(n).unwrap_or(u64::MAX)
}

/// Les budgets réservables par une garde.
#[derive(Clone, Copy)]
enum Quel {
    Sessions,
    FileEntree,
    Travaux,
}

/// Compteurs d'une instance. Un `Arc` par instance, créé par l'orchestre : il survit aux relances.
pub(crate) struct Compteurs {
    file_entree: Budget,
    sessions: Budget,
    travaux: Budget,
    relances: Budget,
    disque_octets: Budget,
    refus_droits: AtomicU64,
    indisponibles: AtomicU64,
}

impl Compteurs {
    pub(crate) fn nouveau(b: &Budgets) -> Self {
        Self {
            file_entree: Budget::nouveau(en_u64(b.file_entree)),
            sessions: Budget::nouveau(en_u64(b.sessions)),
            travaux: Budget::nouveau(en_u64(b.travaux)),
            relances: Budget::nouveau(u64::from(b.relances)),
            disque_octets: Budget::nouveau(b.disque_octets),
            refus_droits: AtomicU64::new(0),
            indisponibles: AtomicU64::new(0),
        }
    }

    fn budget(&self, q: Quel) -> &Budget {
        match q {
            Quel::Sessions => &self.sessions,
            Quel::FileEntree => &self.file_entree,
            Quel::Travaux => &self.travaux,
        }
    }

    /// Réserve `n` ; la garde rend la part en tombant. C'est le seul moyen de rendre du budget.
    fn reserver(self: &Arc<Self>, q: Quel, n: u64) -> Option<Garde> {
        self.budget(q).reserver(n).then(|| Garde {
            cpt: self.clone(),
            quel: q,
            n,
        })
    }

    pub(crate) fn instantane(&self) -> CompteursModule {
        CompteursModule {
            file_entree: self.file_entree.copie(),
            sessions: self.sessions.copie(),
            travaux: self.travaux.copie(),
            relances: self.relances.copie(),
            disque_octets: self.disque_octets.copie(),
            refus_droits: self.refus_droits.load(Relaxed),
            indisponibles: self.indisponibles.load(Relaxed),
        }
    }
}

/// Réservation réussie d'un budget ; rendue à `drop`.
struct Garde {
    cpt: Arc<Compteurs>,
    quel: Quel,
    n: u64,
}

impl Drop for Garde {
    fn drop(&mut self) {
        self.cpt
            .budget(self.quel)
            .courant
            .fetch_sub(self.n, Relaxed);
    }
}

/// Filtres au plus par abonnement. shortcut: plafond de sûreté, pas un réglage ; à revoir avec les mesures (D-09).
const FILTRES_MAX: usize = 32;

/// Capacité au plus d'une file d'abonnement. shortcut: plafond de sûreté, pas un réglage ; à revoir avec les mesures (D-09).
const CAPACITE_LECTURE_MAX: usize = 1 << 16;

/// Ligne écrite au premier refus d'un contexte. Aucun rôle, aucune ressource : rien du module.
fn ligne_refus(instance: &str, service: &str, erreur: ErreurService) -> String {
    format!("[{instance}] refus : {service} : {erreur}")
}

/// Ce que le contexte sait de ses droits et de ses ressources. Fixé à la construction : aucune
/// fonction ne modifie `besoins` ou `droits` ensuite, une relance reçoit les mêmes.
#[derive(Clone)]
pub(crate) struct Services {
    besoins: &'static [Besoin],
    /// `droits[j]` est le droit du besoin de rang `j`.
    droits: Arc<[Droit]>,
    fabric: Weak<Fabric>,
    /// Identité sur les bus, donnée par l'orchestre ; jamais rendue au module.
    qui: u64,
    compteurs: Arc<Compteurs>,
    /// Données de D-05b2 : liens, stockage, configuration.
    b2: DonneesB2,
}

/// Ce que `Services` porte pour les liens, le stockage et la configuration. Clonable à bas coût.
#[derive(Clone)]
struct DonneesB2 {
    tables: Tables,
    fournit: &'static [&'static str],
    espaces: Arc<[Espace]>,
    config: Arc<[(String, String)]>,
}

/// Une case de la table des liens : un lien consommé par une instance. Sans `Debug` : un `Lien` porte
/// des octets de message.
pub(crate) struct Case {
    consommateur: String,
    genre: GenreLien,
    /// Extrémité du fournisseur, déposée et pas encore prise.
    attente: Option<Lien>,
    /// Vrai tant que le consommateur tient son extrémité.
    ouverte: bool,
}

/// La table d'un lien : une case par consommateur. Lue et modifiée seulement dans des fermetures sans
/// `.await` : aucune `Ref` ne traverse une attente, et jamais de `Waker` de module lâché sous son verrou.
/// Une table par lien fourni : un `lien()` ne réveille que les observateurs de son propre lien.
pub(crate) type Table = Arc<watch::Sender<Vec<Case>>>;

/// Les tables de tous les liens consommés, par `<instance du fournisseur>.<nom>`.
pub(crate) type Tables = Arc<[(String, Table)]>;

/// Une table par lien, une case par (lien consommé, instance consommatrice), dans l'ordre donné.
pub(crate) fn tables(cases: Vec<(String, String, GenreLien)>) -> Tables {
    let mut par_lien: Vec<(String, Vec<Case>)> = Vec::new();
    for (ressource, consommateur, genre) in cases {
        let case = Case {
            consommateur,
            genre,
            attente: None,
            ouverte: false,
        };
        match par_lien.iter_mut().find(|(r, _)| *r == ressource) {
            Some((_, v)) => v.push(case),
            None => par_lien.push((ressource, vec![case])),
        }
    }
    par_lien
        .into_iter()
        .map(|(r, v)| (r, Arc::new(watch::channel(v).0)))
        .collect()
}

/// Exécute un geste qui peut réveiller ou lâcher un `Waker` écrit par un module. Une panique est
/// attrapée, sa charge lâchée sous garde ; rend `None`. Sans cela, le réveil d'un fournisseur piégé
/// ferait paniquer le consommateur qui ouvre un lien (D-05d, §4.1bis).
/// shortcut: copie de gardee de bus.rs, à réunir après D-07b2. Ne protège pas d'un `wake` qui bloque.
fn gardee<T>(geste: impl FnOnce() -> T) -> Option<T> {
    match catch_unwind(AssertUnwindSafe(geste)) {
        Ok(v) => Some(v),
        Err(charge) => {
            // La charge est choisie par le module : son `Drop` peut paniquer à son tour.
            if let Err(autre) = catch_unwind(AssertUnwindSafe(move || drop(charge))) {
                std::mem::forget(autre);
            }
            None
        }
    }
}

impl Services {
    /// Aucun besoin, aucun droit : pour `superviser` seul.
    pub(crate) fn aucun(relances: u32) -> Self {
        let budgets = Budgets {
            file_entree: 0,
            sessions: 0,
            travaux: 0,
            relances,
            fenetre_relances: Duration::ZERO,
            disque_octets: 0,
        };
        Self {
            besoins: &[],
            droits: Arc::from(Vec::new()),
            fabric: Weak::new(),
            qui: 0,
            compteurs: Arc::new(Compteurs::nouveau(&budgets)),
            b2: DonneesB2 {
                tables: tables(Vec::new()),
                fournit: &[],
                espaces: Arc::from(Vec::new()),
                config: Arc::from(Vec::new()),
            },
        }
    }

    pub(crate) fn nouveau(
        besoins: &'static [Besoin],
        droits: Arc<[Droit]>,
        fabric: Weak<Fabric>,
        qui: u64,
        compteurs: Arc<Compteurs>,
    ) -> Self {
        Self {
            besoins,
            droits,
            fabric,
            qui,
            compteurs,
            b2: DonneesB2 {
                tables: tables(Vec::new()),
                fournit: &[],
                espaces: Arc::from(Vec::new()),
                config: Arc::from(Vec::new()),
            },
        }
    }

    /// Ajoute les données de D-05b2 (liens, stockage, configuration de cette instance).
    pub(crate) fn avec_b2(
        mut self,
        tables: Tables,
        fournit: &'static [&'static str],
        espaces: Arc<[Espace]>,
        config: Arc<[(String, String)]>,
    ) -> Self {
        self.b2 = DonneesB2 {
            tables,
            fournit,
            espaces,
            config,
        };
        self
    }

    /// Échecs relançables dans la fenêtre (appelé par le superviseur).
    pub(crate) fn noter_relances(&self, n: usize) {
        self.compteurs.relances.fixer(en_u64(n));
    }

    /// Un passage en quarantaine (appelé par le superviseur).
    pub(crate) fn noter_quarantaine(&self) {
        self.compteurs.relances.refuser();
    }

    /// Seule recherche d'un droit : par rôle **et** capacité (lire n'implique jamais émettre).
    /// Rend la ressource liée.
    fn droit(&self, role: &str, capacite: &str) -> Result<&str, ErreurService> {
        let j = self
            .besoins
            .iter()
            .position(|b| b.role == role && b.capacite == capacite)
            .ok_or(ErreurService::DroitRefuse)?;
        match self.droits.get(j) {
            // Un droit d'une autre capacité que son besoin : assemblage incohérent, rien n'est accordé.
            Some(d) if d.capacite == capacite && !d.ressource.is_empty() => Ok(&d.ressource),
            _ => Err(ErreurService::NonLie),
        }
    }

    /// `droit` pour deux capacités d'un même rôle : la ressource liée et les capacités trouvées.
    /// Aucune trouvée : `DroitRefuse` si les deux le sont, sinon `NonLie`.
    fn droits_de(&self, role: &str, a: &str, b: &str) -> Result<(&str, bool, bool), ErreurService> {
        let (x, y) = (self.droit(role, a), self.droit(role, b));
        match (&x, &y) {
            (Ok(r), _) | (_, Ok(r)) => Ok((r, x.is_ok(), y.is_ok())),
            (Err(ErreurService::DroitRefuse), Err(ErreurService::DroitRefuse)) => {
                Err(ErreurService::DroitRefuse)
            }
            _ => Err(ErreurService::NonLie),
        }
    }
}

/// Abonnement d'un module à un bus. Rend sa part de budget quand il est lâché.
pub struct AbonnementModule {
    // Les champs tombent dans l'ordre : l'abonnement (file fermée) avant les gardes (budget rendu).
    abonnement: AbonnementCan,
    vivant: Arc<AtomicBool>,
    _sessions: Garde,
    _file: Garde,
}

impl AbonnementModule {
    /// Comme `AbonnementCan::suivante`. `Err(Ferme)` si le lancement qui l'a obtenu est terminé.
    pub async fn suivante(&mut self) -> Result<Livraison, FinAbonnement> {
        if !self.vivant.load(Acquire) {
            return Err(FinAbonnement::Ferme);
        }
        let r = self.abonnement.suivante().await;
        // Le lancement a pu finir pendant l'attente : la livraison est jetée.
        if !self.vivant.load(Acquire) {
            return Err(FinAbonnement::Ferme);
        }
        r
    }

    /// Comme `suivante`, sans attendre.
    pub fn suivante_sans_attente(&mut self) -> Result<Option<Livraison>, FinAbonnement> {
        if !self.vivant.load(Acquire) {
            return Err(FinAbonnement::Ferme);
        }
        let r = self.abonnement.suivante_sans_attente();
        if !self.vivant.load(Acquire) {
            return Err(FinAbonnement::Ferme);
        }
        r
    }

    /// Comme `AbonnementCan::fin_constatee` : la fin déjà survenue, sans rien consommer ; `None` tant
    /// que le canal est ouvert. `Some(Ferme)` si le lancement qui l'a obtenu est terminé.
    pub fn fin_constatee(&self) -> Option<FinAbonnement> {
        if !self.vivant.load(Acquire) {
            return Some(FinAbonnement::Ferme);
        }
        self.abonnement.fin_constatee()
    }

    pub fn compteurs(&self) -> CompteursAbonnement {
        self.abonnement.compteurs()
    }
}

/// Poignée d'émission d'un module sur un bus. Aucune méthode de lecture.
pub struct EmetteurModule {
    emetteur: EmetteurCan,
    vivant: Arc<AtomicBool>,
    compteurs: Arc<Compteurs>,
}

impl EmetteurModule {
    /// Comme `EmetteurCan::emettre`, plus deux refus immédiats : `DroitRefuse` si le lancement
    /// est terminé, `FilePleine` si le budget `travaux` du module est épuisé.
    ///
    /// `travaux` borne les émissions du module (toutes ses poignées) dont l'appel n'est pas revenu ou
    /// dont la demande est encore dans la file du bus. Après un `Echeance`, la part reste donc prise
    /// jusqu'à ce que le bus retire la demande : réémettre aussitôt peut rendre `FilePleine`. Il ne borne
    /// pas le débit (menace M6).
    pub async fn emettre(&self, trame: CanFrame, echeance: Duration) -> Result<(), ErreurEmission> {
        // Aucun `.await` avant l'appel au bus : les deux refus sont immédiats.
        if !self.vivant.load(Acquire) {
            self.compteurs.refus_droits.fetch_add(1, Relaxed);
            return Err(ErreurEmission::DroitRefuse);
        }
        // Le refus de budget est déjà compté par la réservation.
        let Some(garde) = self.compteurs.reserver(Quel::Travaux, 1) else {
            return Err(ErreurEmission::FilePleine);
        };
        // Deux porteurs : cet appel (jusqu'à son retour ou son abandon) et la demande (jusqu'à sa sortie
        // de la file du bus). La part est rendue quand les deux l'ont lâchée.
        let garde: Jeton = Arc::new(garde);
        self.emetteur
            .emettre_avec(trame, echeance, Some(garde.clone()))
            .await
    }
}

/// Rend le drapeau `ouverte` de la case quand l'extrémité du consommateur tombe, sans réveiller personne.
struct Ouverture {
    table: Table,
    case: usize,
}

impl Drop for Ouverture {
    fn drop(&mut self) {
        self.table.send_if_modified(|v| {
            if let Some(c) = v.get_mut(self.case) {
                c.ouverte = false;
            }
            false
        });
    }
}

/// Extrémité d'un lien remise à un module. Rend sa part de budget quand elle est lâchée.
/// Le consommateur n'a que les droits `flux.*` de son rôle ; le fournisseur a les deux sens.
pub struct LienModule {
    // Les champs tombent dans l'ordre : le lien (fermé), la case rouverte, puis les gardes.
    lien: Lien,
    _ouverture: Option<Ouverture>,
    _sessions: Garde,
    _file: Option<Garde>,
    publier: bool,
    abonner: bool,
    vivant: Arc<AtomicBool>,
    compteurs: Arc<Compteurs>,
    /// `Refus` rendus par cette poignée.
    refus: u64,
}

impl LienModule {
    /// Compteurs de cette extrémité ; `refus` compte les `Refus` rendus par cette poignée.
    pub fn compteurs(&self) -> CompteursLien {
        CompteursLien {
            refus: self.refus,
            ..self.lien.compteurs()
        }
    }

    fn refuse(&mut self) -> ErreurTransport {
        self.refus += 1;
        self.compteurs.refus_droits.fetch_add(1, Relaxed);
        ErreurTransport::Refus
    }
}

/// `envoyer` rend `Refus` sans le droit `flux.publier`, `recevoir` sans `flux.abonner`, et les deux si le
/// lancement qui a obtenu la poignée est terminé. File pleine : `Echeance`, jamais `Refus` (Q-30).
impl PointAcces for LienModule {
    fn taille_max(&self) -> usize {
        self.lien.taille_max()
    }

    async fn envoyer(&mut self, message: &[u8], echeance: Duration) -> Result<(), ErreurTransport> {
        if !self.vivant.load(Acquire) || !self.publier {
            return Err(self.refuse());
        }
        self.lien.envoyer(message, echeance).await
    }

    async fn recevoir(&mut self, echeance: Duration) -> Result<Vec<u8>, ErreurTransport> {
        if !self.vivant.load(Acquire) || !self.abonner {
            return Err(self.refuse());
        }
        let r = self.lien.recevoir(echeance).await;
        // Le lancement a pu finir pendant l'attente : le message est jeté.
        if !self.vivant.load(Acquire) {
            return Err(self.refuse());
        }
        r
    }
}

/// Ce qu'un fournisseur obtient pour un lien de son `fournit` : ses extrémités, une par consommateur.
pub struct LiensFournis {
    table: Table,
    rx: watch::Receiver<Vec<Case>>,
    consommateurs: Vec<String>,
    vivant: Arc<AtomicBool>,
    compteurs: Arc<Compteurs>,
    /// Une session par `LiensFournis` ouvert : leur nombre est borné par le budget du fournisseur.
    _session: Garde,
}

impl LiensFournis {
    /// Instances qui consomment ce lien d'après l'assemblage, dans l'ordre des inscriptions.
    pub fn consommateurs(&self) -> &[String] {
        &self.consommateurs
    }

    /// Prochaine extrémité déposée par un consommateur : (instance du consommateur, extrémité).
    /// `Ok(None)` si rien n'est déposé avant `echeance`. Sûr à l'annulation : abandonné, rien n'est pris.
    /// Un consommateur relancé dépose une nouvelle extrémité : elle sort ici sous le même nom.
    /// `BudgetEpuise` : l'extrémité reste en attente. Erreurs comptées, sans événement.
    pub async fn suivant(
        &mut self,
        echeance: Duration,
    ) -> Result<Option<(String, LienModule)>, ErreurService> {
        let r = match timeout(echeance, self.prendre()).await {
            Ok(r) => r.map(Some),
            Err(_) => Ok(None),
        };
        if matches!(r, Err(ErreurService::Fermee)) {
            self.compteurs.indisponibles.fetch_add(1, Relaxed);
        }
        r
    }

    async fn prendre(&mut self) -> Result<(String, LienModule), ErreurService> {
        loop {
            if !self.vivant.load(Acquire) {
                return Err(ErreurService::Fermee);
            }
            // L'erreur n'arrive que si la table disparaît. La `Ref` est lâchée aussitôt.
            self.rx
                .wait_for(|v| v.iter().any(|c| c.attente.is_some()))
                .await
                .map_err(|_| ErreurService::Fermee)?;
            // Le lancement a pu finir pendant l'attente : rien n'est pris.
            if !self.vivant.load(Acquire) {
                return Err(ErreurService::Fermee);
            }
            let (case, genre) = {
                let t = self.table.borrow();
                match t.iter().position(|c| c.attente.is_some()) {
                    Some(i) => (i, t[i].genre),
                    None => continue,
                }
            };
            // Aucun `.await` d'ici au retour : la réservation et la prise vont ensemble.
            let c = &self.compteurs;
            let sessions = c
                .reserver(Quel::Sessions, 1)
                .ok_or(ErreurService::BudgetEpuise)?;
            let file = c
                .reserver(Quel::FileEntree, en_u64(genre.capacite()))
                .ok_or(ErreurService::BudgetEpuise)?;
            let mut prise = None;
            self.table.send_if_modified(|v| {
                prise = v
                    .get_mut(case)
                    .and_then(|c| c.attente.take().map(|l| (c.consommateur.clone(), l)));
                false
            });
            // Disparue entre-temps : les gardes sont lâchées, on reprend l'attente.
            let Some((consommateur, lien)) = prise else {
                continue;
            };
            return Ok((
                consommateur,
                LienModule {
                    lien,
                    _ouverture: None,
                    _sessions: sessions,
                    _file: Some(file),
                    publier: true,
                    abonner: true,
                    vivant: self.vivant.clone(),
                    compteurs: self.compteurs.clone(),
                    refus: 0,
                },
            ));
        }
    }
}

/// Accès à un espace de stockage : un dossier et un mode. Le runtime ne touche jamais au disque.
/// Rend sa session quand il est lâché.
pub struct Stockage {
    dossier: PathBuf,
    ecriture: bool,
    vivant: Arc<AtomicBool>,
    compteurs: Arc<Compteurs>,
    _sessions: Garde,
}

impl Stockage {
    /// Le chemin se rend même quand le lancement est terminé : un chemin ne se reprend pas.
    pub fn dossier(&self) -> &Path {
        &self.dossier
    }

    /// Vrai si le rôle porte `stockage.ecrire`.
    pub fn ecriture(&self) -> bool {
        self.ecriture
    }

    /// Budget `disque_octets` du manifeste ; 0 sans droit d'écrire.
    pub fn limite_octets(&self) -> u64 {
        if self.ecriture {
            self.compteurs.disque_octets.limite
        } else {
            0
        }
    }

    /// Le module déclare l'espace qu'il occupe. Au-delà de la limite : `BudgetEpuise`, et il ne doit
    /// plus écrire (MOD-35). `DroitRefuse` sans droit d'écrire ; `Fermee` si le lancement est terminé.
    /// La déclaration est la parole du module : rien n'empêche un module d'écrire ailleurs ou plus que
    /// déclaré (ADR-0001 D6, Q-35). Refus comptés, sans événement.
    pub fn declarer_occupation(&self, octets: u64) -> Result<(), ErreurService> {
        let c = &self.compteurs;
        if !self.vivant.load(Acquire) {
            c.indisponibles.fetch_add(1, Relaxed);
            return Err(ErreurService::Fermee);
        }
        if !self.ecriture {
            c.refus_droits.fetch_add(1, Relaxed);
            return Err(ErreurService::DroitRefuse);
        }
        c.disque_octets.fixer(octets);
        if octets > c.disque_octets.limite {
            c.disque_octets.refuser();
            return Err(ErreurService::BudgetEpuise);
        }
        Ok(())
    }
}

/// Ce qu'un module reçoit. Ni constructeur public, ni `Clone`.
pub struct ModuleContext {
    instance: String,
    generation: u64,
    etat: Arc<watch::Sender<Interne>>,
    arret: watch::Receiver<bool>,
    services: Services,
    /// Vrai tant que la tâche du lancement qui a obtenu ce contexte existe (éteint par le superviseur).
    vivant: Arc<AtomicBool>,
    /// Vrai une fois la ligne du premier refus écrite.
    premier_refus: AtomicBool,
}

impl ModuleContext {
    pub(crate) fn nouveau(
        instance: String,
        generation: u64,
        etat: Arc<watch::Sender<Interne>>,
        arret: watch::Receiver<bool>,
        services: Services,
        vivant: Arc<AtomicBool>,
    ) -> Self {
        Self {
            instance,
            generation,
            etat,
            arret,
            services,
            vivant,
            premier_refus: AtomicBool::new(false),
        }
    }

    /// Applique `f` si ce contexte est celui du lancement courant ; `f` rend vrai s'il a changé l'état.
    fn agir(&self, f: impl FnOnce(&mut Interne) -> bool) {
        self.etat
            .send_if_modified(|i| i.generation == self.generation && f(i));
    }

    pub fn instance(&self) -> &str {
        &self.instance
    }

    /// `Demarrage` → `EnMarche`. Sans effet dans un autre état. Si un prérequis est déjà tombé,
    /// le module passe aussitôt `Degrade`.
    pub fn pret(&self) {
        self.agir(|i| {
            let ok =
                i.sante.etat == EtatModule::Demarrage && passer(i, EtatModule::EnMarche, "prêt");
            if ok {
                accorder(i);
            }
            ok
        });
    }

    /// `EnMarche` → `Degrade`, avec la raison. Dans `Degrade`, met la raison à jour.
    pub fn degrade(&self, raison: &str) {
        self.agir(|i| {
            if !matches!(i.sante.etat, EtatModule::EnMarche | EtatModule::Degrade) {
                return false;
            }
            i.raison_module = Some(raison.to_string());
            accorder(i)
        });
    }

    /// `Degrade` → `EnMarche`, sauf si un prérequis est tombé : n'efface que la demande du module.
    pub fn retabli(&self) {
        self.agir(|i| {
            i.raison_module = None;
            accorder(i)
        });
    }

    /// Signale que le module est vivant (voir `battement_max`).
    pub fn battement(&self) {
        self.agir(|i| {
            i.dernier_battement = Instant::now();
            false // pas de réveil des observateurs pour un simple battement
        });
    }

    /// Se termine quand l'arrêt est demandé. Annulable sans effet.
    pub async fn arret(&self) {
        let mut rx = self.arret.clone();
        // Erreur = émetteur disparu, ce qui n'arrive qu'à la fin de la supervision.
        let _ = rx.wait_for(|demande| *demande).await;
    }

    pub fn arret_demande(&self) -> bool {
        *self.arret.borrow()
    }

    /// Ligne de diagnostic préfixée du nom d'instance, sur la sortie d'erreur. Jamais de contenu de trame.
    pub fn log(&self, message: &str) {
        eprintln!("[{}] {message}", self.instance);
    }

    /// Ses propres compteurs, et eux seuls.
    pub fn compteurs(&self) -> CompteursModule {
        self.services.compteurs.instantane()
    }

    /// Abonnement au bus lié au rôle `role` (capacité `can.lire`). Pas d'écho : le module ne relit
    /// jamais ses émissions. Aucun filtre accordé par l'assemblage (`accordes` vide).
    ///
    /// Pas d'échéance propre : l'appel attend au plus une place dans la file de commandes du bus.
    /// Le module le borne par `ctx.arret()` ou par son battement. Abandonné, il rend son budget.
    pub async fn can_lire(
        &self,
        role: &str,
        filtres: &[Filtre],
        politique: Politique,
        capacite: usize,
    ) -> Result<AbonnementModule, ErreurService> {
        match self
            .ouvrir_lecture(role, filtres, politique, capacite)
            .await
        {
            Ok(a) => Ok(a),
            Err(e) => Err(self.refuser("can_lire", Some(role), e)),
        }
    }

    async fn ouvrir_lecture(
        &self,
        role: &str,
        filtres: &[Filtre],
        politique: Politique,
        capacite: usize,
    ) -> Result<AbonnementModule, ErreurService> {
        if !self.vivant.load(Acquire) {
            return Err(ErreurService::Fermee);
        }
        let ressource = self.services.droit(role, "can.lire")?;
        let c = &self.services.compteurs;
        // shortcut: plafond de sûreté, pas un réglage ; à revoir avec les mesures (D-09).
        // `FILTRES_MAX` : chaque trame est comparée à chaque filtre dans la tâche du bus partagé.
        // `CAPACITE_LECTURE_MAX` : `broadcast` alloue sa file d'avance, une capacité énorme avorte le processus.
        if capacite == 0 || capacite > CAPACITE_LECTURE_MAX || filtres.len() > FILTRES_MAX {
            c.file_entree.refuser();
            return Err(ErreurService::BudgetEpuise);
        }
        // Gardes locales : si ce futur est abandonné, le budget est rendu.
        let sessions = c
            .reserver(Quel::Sessions, 1)
            .ok_or(ErreurService::BudgetEpuise)?;
        let file = c
            .reserver(Quel::FileEntree, en_u64(capacite))
            .ok_or(ErreurService::BudgetEpuise)?;
        // L'`Arc` n'est tenu que le temps de l'appel : le contexte ne garde qu'un `Weak`.
        let fabric = self
            .services
            .fabric
            .upgrade()
            .ok_or(ErreurService::Fermee)?;
        let id = fabric.id(ressource).ok_or(ErreurService::NonLie)?;
        let abonnement = fabric
            .abonner(
                id,
                self.services.qui,
                &[],
                filtres,
                politique,
                capacite,
                false,
            )
            .await
            .map_err(|e| match e {
                ErreurBus::BusInconnu => ErreurService::NonLie,
                ErreurBus::Capacite => {
                    c.file_entree.refuser();
                    ErreurService::BudgetEpuise
                }
                _ => ErreurService::Fermee,
            })?;
        drop(fabric);
        Ok(AbonnementModule {
            abonnement,
            vivant: self.vivant.clone(),
            _sessions: sessions,
            _file: file,
        })
    }

    /// Poignée d'émission sur le bus lié au rôle `role` (capacité `can.emettre`). Aucun budget n'est
    /// pris à l'obtention : le budget `travaux` se prend à chaque `emettre`.
    pub fn can_emettre(&self, role: &str) -> Result<EmetteurModule, ErreurService> {
        match self.ouvrir_emission(role) {
            Ok(e) => Ok(e),
            Err(e) => Err(self.refuser("can_emettre", Some(role), e)),
        }
    }

    fn ouvrir_emission(&self, role: &str) -> Result<EmetteurModule, ErreurService> {
        if !self.vivant.load(Acquire) {
            return Err(ErreurService::Fermee);
        }
        let ressource = self.services.droit(role, "can.emettre")?;
        let fabric = self
            .services
            .fabric
            .upgrade()
            .ok_or(ErreurService::Fermee)?;
        let id = fabric.id(ressource).ok_or(ErreurService::NonLie)?;
        let emetteur = fabric
            .emetteur(id, self.services.qui)
            .map_err(|e| match e {
                ErreurBus::BusInconnu => ErreurService::NonLie,
                _ => ErreurService::Fermee,
            })?;
        Ok(EmetteurModule {
            emetteur,
            vivant: self.vivant.clone(),
            compteurs: self.services.compteurs.clone(),
        })
    }

    /// Extrémité du consommateur du lien lié au rôle `role` (capacités `flux.publier` et `flux.abonner`,
    /// MOD-30). Une seule extrémité ouverte par lien et par consommateur : tant que la première vit,
    /// un second appel rend `BudgetEpuise`. Après `Ferme`, la lâcher puis rappeler `lien`.
    pub fn lien(&self, role: &str) -> Result<LienModule, ErreurService> {
        self.ouvrir_lien(role)
            .map_err(|e| self.refuser("lien", Some(role), e))
    }

    fn ouvrir_lien(&self, role: &str) -> Result<LienModule, ErreurService> {
        if !self.vivant.load(Acquire) {
            return Err(ErreurService::Fermee);
        }
        let (ressource, publier, abonner) =
            self.services
                .droits_de(role, "flux.publier", "flux.abonner")?;
        let table = self
            .services
            .b2
            .tables
            .iter()
            .find(|(r, _)| r == ressource)
            .map(|(_, t)| t)
            .ok_or(ErreurService::NonLie)?;
        let (case, genre) = {
            let t = table.borrow();
            let i = t
                .iter()
                .position(|c| c.consommateur == self.instance)
                .ok_or(ErreurService::NonLie)?;
            (i, t[i].genre)
        };
        let c = &self.services.compteurs;
        let sessions = c
            .reserver(Quel::Sessions, 1)
            .ok_or(ErreurService::BudgetEpuise)?;
        let file = if abonner {
            let g = c.reserver(Quel::FileEntree, en_u64(genre.capacite()));
            Some(g.ok_or(ErreurService::BudgetEpuise)?)
        } else {
            None
        };
        enum Sortie {
            Deja,
            Echec,
            Prise(Lien),
        }
        let mut sortie = Sortie::Deja;
        let mut ancienne = None;
        // Le réveil des observateurs (les fournisseurs en attente) peut exécuter un `Waker` de module :
        // il passe par la garde, la table est déjà à jour quand il panique.
        gardee(|| {
            table.send_if_modified(|v| {
                let Some(cs) = v.get_mut(case) else {
                    sortie = Sortie::Echec;
                    return false;
                };
                if cs.ouverte {
                    return false;
                }
                let nom = format!("{ressource}/{}", cs.consommateur);
                let Ok((mien, autre)) = genre.paire(&nom) else {
                    sortie = Sortie::Echec;
                    return false;
                };
                // L'ancienne extrémité en attente est sortie de la table : elle tombe hors du verrou.
                ancienne = cs.attente.replace(autre);
                cs.ouverte = true;
                sortie = Sortie::Prise(mien);
                true
            })
        });
        gardee(|| drop(ancienne));
        let lien = match sortie {
            Sortie::Prise(l) => l,
            Sortie::Echec => return Err(ErreurService::NonLie),
            Sortie::Deja => {
                c.sessions.refuser();
                return Err(ErreurService::BudgetEpuise);
            }
        };
        Ok(LienModule {
            lien,
            _ouverture: Some(Ouverture {
                table: table.clone(),
                case,
            }),
            _sessions: sessions,
            _file: file,
            publier,
            abonner,
            vivant: self.vivant.clone(),
            compteurs: c.clone(),
            refus: 0,
        })
    }

    /// Les extrémités du fournisseur pour le lien `nom` de son `fournit` (Q-31). Une session par
    /// `LiensFournis` ouvert (`BudgetEpuise` au-delà) ; `suivant` réserve ensuite à chaque extrémité sortie. Ni le nom demandé ni rien du manifeste d'un
    /// autre module n'est comparé ou copié dans un refus.
    pub fn lien_fourni(&self, nom: &str) -> Result<LiensFournis, ErreurService> {
        self.ouvrir_lien_fourni(nom)
            .map_err(|e| self.refuser("lien_fourni", None, e))
    }

    fn ouvrir_lien_fourni(&self, nom: &str) -> Result<LiensFournis, ErreurService> {
        if !self.vivant.load(Acquire) {
            return Err(ErreurService::Fermee);
        }
        if !self.services.b2.fournit.contains(&nom) {
            return Err(ErreurService::DroitRefuse);
        }
        let session = self
            .services
            .compteurs
            .reserver(Quel::Sessions, 1)
            .ok_or(ErreurService::BudgetEpuise)?;
        let ressource = format!("{}.{nom}", self.instance);
        // Un lien que personne ne consomme n'a pas de table : une table vide, où rien ne sera déposé.
        let table = self
            .services
            .b2
            .tables
            .iter()
            .find(|(r, _)| *r == ressource)
            .map_or_else(
                || Arc::new(watch::channel(Vec::new()).0),
                |(_, t)| t.clone(),
            );
        let consommateurs = table
            .borrow()
            .iter()
            .map(|c| c.consommateur.clone())
            .collect();
        Ok(LiensFournis {
            rx: table.subscribe(),
            table,
            consommateurs,
            vivant: self.vivant.clone(),
            compteurs: self.services.compteurs.clone(),
            _session: session,
        })
    }

    /// Le dossier de l'espace lié au rôle `role` (capacités `stockage.lire` et `stockage.ecrire`) et son
    /// mode. Une session par poignée. Le runtime ne crée, ne lit et ne mesure rien sur le disque.
    pub fn stockage(&self, role: &str) -> Result<Stockage, ErreurService> {
        self.ouvrir_stockage(role)
            .map_err(|e| self.refuser("stockage", Some(role), e))
    }

    fn ouvrir_stockage(&self, role: &str) -> Result<Stockage, ErreurService> {
        if !self.vivant.load(Acquire) {
            return Err(ErreurService::Fermee);
        }
        let (ressource, ecriture, _) =
            self.services
                .droits_de(role, "stockage.ecrire", "stockage.lire")?;
        let dossier = self
            .services
            .b2
            .espaces
            .iter()
            .find(|e| e.nom == ressource)
            .map(|e| e.dossier.clone())
            .ok_or(ErreurService::NonLie)?;
        let sessions = self
            .services
            .compteurs
            .reserver(Quel::Sessions, 1)
            .ok_or(ErreurService::BudgetEpuise)?;
        Ok(Stockage {
            dossier,
            ecriture,
            vivant: self.vivant.clone(),
            compteurs: self.services.compteurs.clone(),
            _sessions: sessions,
        })
    }

    /// La valeur de la clé pour cette instance, et pour elle seule. `Ok(None)` : la clé n'existe pas.
    /// Exige un besoin `config.lire` au manifeste. Ni clé ni valeur dans un refus.
    pub fn config(&self, cle: &str) -> Result<Option<&str>, ErreurService> {
        self.lire_config(cle)
            .map_err(|e| self.refuser("config", None, e))
    }

    fn lire_config(&self, cle: &str) -> Result<Option<&str>, ErreurService> {
        if !self.vivant.load(Acquire) {
            return Err(ErreurService::Fermee);
        }
        if !self
            .services
            .besoins
            .iter()
            .any(|b| b.capacite == "config.lire")
        {
            return Err(ErreurService::DroitRefuse);
        }
        Ok(self
            .services
            .b2
            .config
            .iter()
            .find(|(k, _)| k == cle)
            .map(|(_, v)| v.as_str()))
    }

    /// Point unique de refus : compteur, événement, et une ligne au premier refus du contexte.
    /// Le texte `role` du module sert à une comparaison et n'est jamais copié ; `None` : aucune comparaison.
    fn refuser(
        &self,
        service: &'static str,
        role: Option<&str>,
        erreur: ErreurService,
    ) -> ErreurService {
        let c = &self.services.compteurs;
        match erreur {
            ErreurService::DroitRefuse | ErreurService::NonLie => {
                c.refus_droits.fetch_add(1, Relaxed);
            }
            ErreurService::Fermee => {
                c.indisponibles.fetch_add(1, Relaxed);
            }
            // Déjà compté dans le `refus` du budget.
            ErreurService::BudgetEpuise => {}
        }
        let evenement = EvenementRefus {
            service,
            role: role.and_then(|r| {
                self.services
                    .besoins
                    .iter()
                    .find(|b| b.role == r)
                    .map(|b| b.role)
            }),
            erreur,
            quand: Instant::now(),
        };
        // Pas de réveil des observateurs. Un contexte d'un lancement mort compte ses refus mais ne
        // les trace pas : il ne chasse pas de la trace un refus utile (attaque A6).
        if self.vivant.load(Acquire) {
            self.etat.send_if_modified(|i| {
                if i.refus.len() == REFUS_MAX {
                    i.refus.remove(0);
                }
                i.refus.push(evenement);
                false
            });
        }
        if !self.premier_refus.swap(true, Relaxed) {
            eprintln!("{}", ligne_refus(&self.instance, service, erreur));
        }
        erreur
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::superviseur::{superviser_avec, Reglages};
    use crate::{
        point_entree, superviser, Bilan, ConfigBus, Espace, GenreLien, Horloge, Inscription,
        Liaison, LienAssemble, ModuleALancer, NoeudVirtuel, Orchestre, PointEntree, ReglagesLien,
        ReglagesLienVirtuel, ReglagesVirtuels, ReseauVirtuel, Ressources, API,
    };
    use fluxrust_core::{CanDriver, DriverError, Manifeste, Sens, TrameBus, Version};
    use std::sync::atomic::AtomicUsize;
    use tokio::sync::mpsc;
    use tokio::time::{sleep, timeout};

    const MS: Duration = Duration::from_millis(1);
    const SEC: Duration = Duration::from_secs(1);

    const LIT: &[Besoin] = &[Besoin {
        capacite: "can.lire",
        role: "entree",
    }];
    const EMET: &[Besoin] = &[Besoin {
        capacite: "can.emettre",
        role: "sortie",
    }];
    const LIT_EMET: &[Besoin] = &[
        Besoin {
            capacite: "can.lire",
            role: "entree",
        },
        Besoin {
            capacite: "can.emettre",
            role: "sortie",
        },
    ];

    fn budgets(file_entree: usize, sessions: usize, travaux: usize) -> Budgets {
        Budgets {
            file_entree,
            sessions,
            travaux,
            relances: 3,
            fenetre_relances: Duration::from_secs(60),
            disque_octets: 0,
        }
    }

    fn cfg(nom: &str) -> ConfigBus {
        ConfigBus {
            nom: nom.to_string(),
            backend_id: "x".to_string(),
            fd_autorise: false,
            capacite_emission: 8,
            delai_frein: Duration::ZERO,
            attente_reconnexion: 10 * MS,
            seuil_degrade: 3,
        }
    }

    fn trame(id: u32) -> CanFrame {
        CanFrame::new(id, false, &[id as u8]).unwrap()
    }

    fn bilan() -> Bilan {
        Bilan {
            complet: true,
            resume: String::new(),
        }
    }

    /// Une fabrique avec un bus virtuel par nom, et un nœud pair par bus (celui du test).
    async fn banc(noms: &[&str]) -> (Arc<Fabric>, Vec<NoeudVirtuel>) {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        let mut pairs = Vec::new();
        for nom in noms {
            let r = ReseauVirtuel::new(nom, 1, ReglagesVirtuels::neutres(64, true)).unwrap();
            f.ajouter_bus(cfg(nom), r.noeud()).await.unwrap();
            pairs.push(r.noeud());
        }
        (Arc::new(f), pairs)
    }

    /// Pilote dont `send` dure `delai` ; `recv` ne rend jamais rien.
    struct Lent {
        delai: Duration,
    }

    impl CanDriver for Lent {
        async fn open(&mut self, _: &str) -> Result<(), DriverError> {
            Ok(())
        }
        async fn send(&mut self, _: CanFrame) -> Result<(), DriverError> {
            sleep(self.delai).await;
            Ok(())
        }
        async fn recv(&mut self) -> Result<CanFrame, DriverError> {
            std::future::pending().await
        }
        async fn close(&mut self) {}
    }

    /// Pilote dont la tâche panique aussitôt.
    struct Paniquant;

    impl CanDriver for Paniquant {
        async fn open(&mut self, _: &str) -> Result<(), DriverError> {
            Ok(())
        }
        async fn send(&mut self, _: CanFrame) -> Result<(), DriverError> {
            Ok(())
        }
        async fn recv(&mut self) -> Result<CanFrame, DriverError> {
            panic!("pilote d'essai paniquant")
        }
        async fn close(&mut self) {}
    }

    async fn banc_lent(delai: Duration) -> Arc<Fabric> {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        f.ajouter_bus(cfg("l"), Lent { delai }).await.unwrap();
        Arc::new(f)
    }

    /// `res[j]` : ressource liée au besoin de rang `j`.
    fn services(
        f: &Arc<Fabric>,
        qui: u64,
        besoins: &'static [Besoin],
        res: &[&str],
        b: &Budgets,
    ) -> Services {
        let droits: Vec<Droit> = besoins
            .iter()
            .zip(res)
            .map(|(b, r)| Droit {
                capacite: b.capacite,
                ressource: r.to_string(),
            })
            .collect();
        Services::nouveau(
            besoins,
            Arc::from(droits),
            Arc::downgrade(f),
            qui,
            Arc::new(Compteurs::nouveau(b)),
        )
    }

    /// Un contexte construit à la main, sans superviseur : le témoin est à la main du test.
    struct Hote {
        ctx: ModuleContext,
        vivant: Arc<AtomicBool>,
        etat: Arc<watch::Sender<Interne>>,
        _lecture: watch::Receiver<Interne>,
        _arret: watch::Sender<bool>,
    }

    impl Hote {
        fn refus(&self) -> Vec<EvenementRefus> {
            self.etat.borrow().refus.clone()
        }
        fn cpt(&self) -> CompteursModule {
            self.ctx.compteurs()
        }
    }

    fn hote(s: Services) -> Hote {
        let (etat, lecture) = watch::channel(Interne {
            sante: crate::Sante {
                etat: EtatModule::EnMarche,
                lancements: 1,
                derniere_erreur: None,
                bilan: None,
                raison: None,
                historique: Vec::new(),
            },
            generation: 1,
            dernier_battement: Instant::now(),
            fini: false,
            refus: Vec::new(),
            raison_module: None,
            prerequis_tombes: Vec::new(),
        });
        let etat = Arc::new(etat);
        let (arret, arret_rx) = watch::channel(false);
        let vivant = Arc::new(AtomicBool::new(true));
        let ctx = ModuleContext::nouveau(
            "essai".to_string(),
            1,
            etat.clone(),
            arret_rx,
            s,
            vivant.clone(),
        );
        Hote {
            ctx,
            vivant,
            etat,
            _lecture: lecture,
            _arret: arret,
        }
    }

    async fn lire(h: &Hote, cap: usize) -> AbonnementModule {
        h.ctx
            .can_lire("entree", &[], Politique::Telemetrie, cap)
            .await
            .ok()
            .unwrap()
    }

    async fn recevoir(a: &mut AbonnementModule) -> TrameBus {
        match timeout(SEC, a.suivante()).await {
            Ok(Ok(Livraison::Trame(t))) => t,
            autre => panic!("trame attendue, reçu {autre:?}"),
        }
    }

    async fn rien(a: &mut AbonnementModule) {
        sleep(10 * MS).await;
        assert!(matches!(a.suivante_sans_attente(), Ok(None)));
    }

    #[tokio::test(start_paused = true)]
    async fn can_lire_declare_et_lie_rend_un_abonnement() {
        let (f, mut pairs) = banc(&["a"]).await;
        let h = hote(services(&f, 1, LIT, &["a"], &budgets(16, 2, 2)));
        let mut abo = lire(&h, 8).await;
        let c = h.cpt();
        assert_eq!((c.sessions.courant, c.file_entree.courant), (1, 8));
        assert_eq!((c.sessions.limite, c.file_entree.limite), (2, 16));
        pairs[0].send(trame(5)).await.unwrap();
        let t = recevoir(&mut abo).await;
        assert_eq!((t.trame.id(), t.sens), (5, Sens::Recue));
        assert_eq!(abo.compteurs().livrees, 1);
    }

    #[test]
    fn ligne_refus_ne_contient_que_instance_service_et_erreur() {
        assert_eq!(
            ligne_refus("m", "can_lire", ErreurService::DroitRefuse),
            format!("[m] refus : can_lire : {}", ErreurService::DroitRefuse)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn droit_d_une_autre_capacite_que_le_besoin_rend_non_lie() {
        let (f, _p) = banc(&["a"]).await;
        let mut s = services(&f, 1, LIT, &["a"], &budgets(16, 2, 2));
        s.droits = Arc::from(vec![Droit {
            capacite: "can.emettre",
            ressource: "a".to_string(),
        }]);
        let h = hote(s);
        let r = h
            .ctx
            .can_lire("entree", &[], Politique::Telemetrie, 4)
            .await;
        assert_eq!(r.err(), Some(ErreurService::NonLie));
        assert_eq!(h.cpt().sessions.courant, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn trop_de_filtres_est_refuse_sans_toucher_le_bus() {
        let (f, _p) = banc(&["a"]).await;
        let h = hote(services(&f, 1, LIT, &["a"], &budgets(16, 4, 2)));
        let filtre = Filtre {
            id: 1,
            masque: 1,
            etendu: None,
        };
        let r = h
            .ctx
            .can_lire(
                "entree",
                &vec![filtre; FILTRES_MAX + 1],
                Politique::Telemetrie,
                4,
            )
            .await;
        assert_eq!(r.err(), Some(ErreurService::BudgetEpuise));
        let c = h.cpt();
        assert_eq!((c.file_entree.refus, c.sessions.courant), (1, 0));
        assert_eq!(f.instantane(f.id("a").unwrap()).unwrap().abonnements, 0);
        let r = h
            .ctx
            .can_lire(
                "entree",
                &vec![filtre; FILTRES_MAX],
                Politique::Telemetrie,
                4,
            )
            .await;
        assert!(r.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn capacite_de_lecture_au_dessus_du_plafond_est_refusee_sans_allouer() {
        let (f, _p) = banc(&["a"]).await;
        // Budget énorme : seul le plafond de sûreté refuse. Le refus précède toute allocation.
        let h = hote(services(&f, 1, LIT, &["a"], &budgets(1 << 36, 4, 2)));
        let r = h
            .ctx
            .can_lire(
                "entree",
                &[],
                Politique::Telemetrie,
                CAPACITE_LECTURE_MAX + 1,
            )
            .await;
        assert_eq!(r.err(), Some(ErreurService::BudgetEpuise));
        let r = h
            .ctx
            .can_lire("entree", &[], Politique::Telemetrie, 1 << 36)
            .await;
        assert_eq!(r.err(), Some(ErreurService::BudgetEpuise));
        let c = h.cpt();
        assert_eq!(
            (
                c.file_entree.refus,
                c.file_entree.courant,
                c.sessions.courant
            ),
            (2, 0, 0)
        );
        assert!(h
            .ctx
            .can_lire("entree", &[], Politique::Telemetrie, CAPACITE_LECTURE_MAX)
            .await
            .is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn contexte_mort_compte_ses_refus_sans_les_tracer() {
        let (f, _p) = banc(&["a"]).await;
        let h = hote(services(&f, 1, LIT, &["a"], &budgets(16, 2, 2)));
        assert!(h.ctx.can_emettre("inconnu").is_err());
        assert_eq!(h.refus().len(), 1);
        h.vivant.store(false, Relaxed);
        for _ in 0..(2 * REFUS_MAX) {
            assert!(h.ctx.can_emettre("inconnu").is_err());
        }
        let r = h
            .ctx
            .can_lire("entree", &[], Politique::Telemetrie, 4)
            .await;
        assert_eq!(r.err(), Some(ErreurService::Fermee));
        let ev = h.refus();
        assert_eq!((ev.len(), ev[0].erreur), (1, ErreurService::DroitRefuse));
        let c = h.cpt();
        assert_eq!(
            (c.refus_droits, c.indisponibles),
            (1, 2 * REFUS_MAX as u64 + 1)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn temoin_eteint_pendant_l_attente_jette_la_livraison() {
        let (f, mut pairs) = banc(&["a"]).await;
        let h = hote(services(&f, 1, LIT, &["a"], &budgets(16, 2, 2)));
        let mut abo = lire(&h, 4).await;
        let attente = tokio::spawn(async move { abo.suivante().await });
        sleep(MS).await;
        h.vivant.store(false, Relaxed);
        pairs[0].send(trame(1)).await.unwrap();
        let r = timeout(SEC, attente).await.unwrap().unwrap();
        assert_eq!(r.err(), Some(FinAbonnement::Ferme));
    }

    #[tokio::test(start_paused = true)]
    async fn can_lire_role_non_declare_est_refuse() {
        let (f, _p) = banc(&["a"]).await;
        let h = hote(services(&f, 1, LIT, &["a"], &budgets(16, 2, 2)));
        let r = h
            .ctx
            .can_lire("inconnu", &[], Politique::Telemetrie, 4)
            .await;
        assert_eq!(r.err(), Some(ErreurService::DroitRefuse));
        assert_eq!(h.cpt().refus_droits, 1);
        let ev = h.refus();
        assert_eq!(ev.len(), 1);
        assert_eq!(
            (ev[0].service, ev[0].role, ev[0].erreur),
            ("can_lire", None, ErreurService::DroitRefuse)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn can_lire_avec_un_role_d_emission_est_refuse() {
        let (f, _p) = banc(&["a"]).await;
        let h = hote(services(&f, 1, EMET, &["a"], &budgets(16, 2, 2)));
        let r = h
            .ctx
            .can_lire("sortie", &[], Politique::Telemetrie, 4)
            .await;
        assert_eq!(r.err(), Some(ErreurService::DroitRefuse));
        assert_eq!(h.refus()[0].role, Some("sortie"));
        assert_eq!(h.cpt().sessions.courant, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn can_emettre_avec_un_role_de_lecture_est_refuse() {
        let (f, _p) = banc(&["a"]).await;
        let h = hote(services(&f, 1, LIT, &["a"], &budgets(16, 2, 2)));
        assert_eq!(
            h.ctx.can_emettre("entree").err(),
            Some(ErreurService::DroitRefuse)
        );
        let ev = h.refus();
        assert_eq!((ev[0].service, ev[0].role), ("can_emettre", Some("entree")));
        assert_eq!(h.cpt().refus_droits, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn role_lie_a_un_bus_absent_rend_non_lie() {
        let (f, _p) = banc(&["a"]).await;
        for absent in ["absent", ""] {
            let h = hote(services(
                &f,
                1,
                LIT_EMET,
                &[absent, absent],
                &budgets(16, 2, 2),
            ));
            let r = h
                .ctx
                .can_lire("entree", &[], Politique::Telemetrie, 4)
                .await;
            assert_eq!(r.err(), Some(ErreurService::NonLie));
            assert_eq!(
                h.ctx.can_emettre("sortie").err(),
                Some(ErreurService::NonLie)
            );
            let c = h.cpt();
            assert_eq!((c.refus_droits, c.indisponibles), (2, 0));
            // La garde prise avant la recherche du bus a été rendue.
            assert_eq!((c.sessions.courant, c.file_entree.courant), (0, 0));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn superviser_seul_ne_donne_aucun_droit() {
        let (tx, mut rx) = mpsc::channel(1);
        let entree = point_entree(move |ctx| {
            let tx = tx.clone();
            async move {
                let a = ctx.can_lire("entree", &[], Politique::Telemetrie, 4).await;
                let b = ctx.can_emettre("sortie");
                tx.send((a.err(), b.err())).await.ok();
                Ok(bilan())
            }
        });
        let reglages = Reglages {
            instance: "seul".to_string(),
            delai_arret: SEC,
            delai_demarrage: None,
            battement_max: None,
            relances: 1,
            fenetre_relances: SEC,
        };
        let (_s, fin) = superviser(reglages, entree);
        let _ = fin.await;
        assert_eq!(
            rx.recv().await,
            Some((
                Some(ErreurService::DroitRefuse),
                Some(ErreurService::DroitRefuse)
            ))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn abonnement_ne_recoit_que_son_bus() {
        let (f, mut pairs) = banc(&["a", "b"]).await;
        let h = hote(services(&f, 1, LIT, &["a"], &budgets(16, 2, 2)));
        let mut abo = lire(&h, 8).await;
        pairs[1].send(trame(9)).await.unwrap();
        rien(&mut abo).await;
        for id in [1, 2, 3] {
            pairs[0].send(trame(id)).await.unwrap();
        }
        for id in [1, 2, 3] {
            assert_eq!(recevoir(&mut abo).await.trame.id(), id);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn module_ne_relit_pas_ses_emissions_et_voit_celles_des_autres() {
        let (f, _p) = banc(&["a"]).await;
        let b = budgets(16, 2, 2);
        let h1 = hote(services(&f, 1, LIT_EMET, &["a", "a"], &b));
        let h2 = hote(services(&f, 2, LIT_EMET, &["a", "a"], &b));
        let mut a1 = h1
            .ctx
            .can_lire("entree", &[], Politique::Telemetrie, 4)
            .await
            .ok()
            .unwrap();
        let mut a2 = h2
            .ctx
            .can_lire("entree", &[], Politique::Telemetrie, 4)
            .await
            .ok()
            .unwrap();
        let e1 = h1.ctx.can_emettre("sortie").ok().unwrap();
        let e2 = h2.ctx.can_emettre("sortie").ok().unwrap();
        e1.emettre(trame(1), SEC).await.unwrap();
        let t = recevoir(&mut a2).await;
        assert_eq!((t.trame.id(), t.sens), (1, Sens::Emise));
        rien(&mut a1).await;
        e2.emettre(trame(2), SEC).await.unwrap();
        let t = recevoir(&mut a1).await;
        assert_eq!((t.trame.id(), t.sens), (2, Sens::Emise));
        rien(&mut a2).await;
    }

    #[tokio::test(start_paused = true)]
    async fn capacite_au_dela_du_budget_est_refusee() {
        let (f, mut pairs) = banc(&["a"]).await;
        let h = hote(services(&f, 1, LIT, &["a"], &budgets(16, 4, 2)));
        let mut premier = lire(&h, 10).await;
        let r = h
            .ctx
            .can_lire("entree", &[], Politique::Telemetrie, 10)
            .await;
        assert_eq!(r.err(), Some(ErreurService::BudgetEpuise));
        let c = h.cpt();
        assert_eq!(c.file_entree.refus, 1);
        assert_eq!((c.file_entree.courant, c.sessions.courant), (10, 1));
        // Un refus de budget n'est ni un refus de droit ni une indisponibilité.
        assert_eq!((c.refus_droits, c.indisponibles), (0, 0));
        pairs[0].send(trame(4)).await.unwrap();
        assert_eq!(recevoir(&mut premier).await.trame.id(), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn capacite_nulle_est_refusee() {
        let (f, _p) = banc(&["a"]).await;
        let h = hote(services(&f, 1, LIT, &["a"], &budgets(16, 4, 2)));
        let r = h
            .ctx
            .can_lire("entree", &[], Politique::Telemetrie, 0)
            .await;
        assert_eq!(r.err(), Some(ErreurService::BudgetEpuise));
        let c = h.cpt();
        assert_eq!((c.file_entree.refus, c.sessions.courant), (1, 0));
        // Une file de capacité nulle vaut aussi pour un budget de file nul.
        let h = hote(services(&f, 2, LIT, &["a"], &budgets(0, 4, 2)));
        let r = h
            .ctx
            .can_lire("entree", &[], Politique::Telemetrie, 1)
            .await;
        assert_eq!(r.err(), Some(ErreurService::BudgetEpuise));
        assert_eq!(h.cpt().file_entree.refus, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn abonnements_au_dela_du_budget_de_sessions_sont_refuses() {
        let (f, mut pairs) = banc(&["a"]).await;
        let h = hote(services(&f, 1, LIT, &["a"], &budgets(16, 2, 2)));
        let mut a1 = lire(&h, 4).await;
        let mut a2 = lire(&h, 4).await;
        let r = h
            .ctx
            .can_lire("entree", &[], Politique::Telemetrie, 4)
            .await;
        assert_eq!(r.err(), Some(ErreurService::BudgetEpuise));
        let c = h.cpt();
        assert_eq!((c.sessions.courant, c.sessions.refus), (2, 1));
        assert_eq!(c.file_entree.courant, 8);
        assert_eq!(f.instantane(f.id("a").unwrap()).unwrap().abonnements, 2);
        pairs[0].send(trame(6)).await.unwrap();
        assert_eq!(recevoir(&mut a1).await.trame.id(), 6);
        assert_eq!(recevoir(&mut a2).await.trame.id(), 6);
    }

    #[tokio::test(start_paused = true)]
    async fn lacher_un_abonnement_rend_son_budget() {
        let (f, mut pairs) = banc(&["a"]).await;
        let h = hote(services(&f, 1, LIT, &["a"], &budgets(16, 1, 2)));
        let id = f.id("a").unwrap();
        let abo = lire(&h, 4).await;
        assert_eq!(h.cpt().sessions.courant, 1);
        drop(abo);
        let c = h.cpt();
        assert_eq!((c.sessions.courant, c.sessions.maximum), (0, 1));
        assert_eq!((c.file_entree.courant, c.file_entree.maximum), (0, 4));
        // Le bus retire l'abonnement à la trame suivante.
        pairs[0].send(trame(1)).await.unwrap();
        sleep(MS).await;
        assert_eq!(f.instantane(id).unwrap().abonnements, 0);
        let _autre = lire(&h, 4).await;
        assert_eq!(f.instantane(id).unwrap().abonnements, 1);
        assert_eq!(h.cpt().sessions.maximum, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn emissions_en_cours_au_dela_du_budget_sont_refusees() {
        let f = banc_lent(5 * SEC).await;
        let h = hote(services(&f, 1, EMET, &["l"], &budgets(8, 2, 2)));
        let e = Arc::new(h.ctx.can_emettre("sortie").ok().unwrap());
        let taches: Vec<_> = (1..=2)
            .map(|id| {
                let e = e.clone();
                tokio::spawn(async move { e.emettre(trame(id), 30 * SEC).await })
            })
            .collect();
        sleep(MS).await;
        assert_eq!(h.cpt().travaux.courant, 2);
        let avant = Instant::now();
        let r = e.emettre(trame(3), 30 * SEC).await;
        assert_eq!(r, Err(ErreurEmission::FilePleine));
        assert_eq!(Instant::now(), avant, "refus immédiat");
        let c = h.cpt();
        assert_eq!((c.travaux.refus, c.travaux.maximum), (1, 2));
        // Le bus n'a rien vu du refus.
        assert_eq!(f.instantane(f.id("l").unwrap()).unwrap().rejetees, 0);
        for t in taches {
            assert_eq!(t.await.unwrap(), Ok(()));
        }
        assert_eq!(h.cpt().travaux.courant, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn emission_abandonnee_rend_son_budget() {
        let f = banc_lent(5 * SEC).await;
        let h = hote(services(&f, 1, EMET, &["l"], &budgets(8, 2, 1)));
        let e = h.ctx.can_emettre("sortie").ok().unwrap();
        tokio::select! {
            biased;
            _ = sleep(MS) => {}
            _ = e.emettre(trame(1), 30 * SEC) => panic!("l'émission ne devait pas finir"),
        }
        assert_eq!(h.cpt().travaux.courant, 0);
        // Le budget rendu sert à nouveau.
        assert_eq!(e.emettre(trame(2), 30 * SEC).await, Ok(()));
    }

    #[tokio::test(start_paused = true)]
    async fn can_lire_abandonne_rend_son_budget() {
        let f = banc_lent(10 * SEC).await;
        let h = hote(services(&f, 1, LIT_EMET, &["l", "l"], &budgets(100, 20, 2)));
        let e = Arc::new(h.ctx.can_emettre("sortie").ok().unwrap());
        let em = e.clone();
        let _occupe = tokio::spawn(async move { em.emettre(trame(1), 60 * SEC).await });
        // Le bus est dans `send` : il ne sert plus ses commandes, la file de commandes se remplit.
        sleep(MS).await;
        let mut gardes = Vec::new();
        for _ in 0..8 {
            gardes.push(lire(&h, 4).await);
        }
        tokio::select! {
            biased;
            _ = sleep(MS) => {}
            _ = h.ctx.can_lire("entree", &[], Politique::Telemetrie, 4) => panic!("la commande ne devait pas passer"),
        }
        let c = h.cpt();
        assert_eq!((c.sessions.courant, c.file_entree.courant), (8, 32));
        assert_eq!(c.refus_droits + c.indisponibles + c.sessions.refus, 0);
        assert!(h.refus().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn budget_d_un_module_n_entame_pas_celui_d_un_autre() {
        let (f, _p) = banc(&["a"]).await;
        let b = budgets(16, 2, 2);
        let ha = hote(services(&f, 1, LIT, &["a"], &b));
        let hb = hote(services(&f, 2, LIT, &["a"], &b));
        let _a1 = lire(&ha, 4).await;
        let _a2 = lire(&ha, 4).await;
        let r = ha
            .ctx
            .can_lire("entree", &[], Politique::Telemetrie, 4)
            .await;
        assert_eq!(r.err(), Some(ErreurService::BudgetEpuise));
        let _b1 = lire(&hb, 4).await;
        let c = hb.cpt();
        assert_eq!((c.sessions.refus, c.sessions.courant), (0, 1));
    }

    fn manifeste(id: &'static str, besoins: &'static [Besoin], b: Budgets) -> &'static Manifeste {
        Box::leak(Box::new(Manifeste {
            id,
            version: Version::new(1, 0, 0),
            api: API,
            besoins,
            dependances: &[],
            fournit: &[],
            budgets: b,
            delai_arret: SEC,
            delai_demarrage: Duration::from_secs(3600),
            battement_max: None,
        }))
    }

    fn a_lancer(
        instance: &str,
        m: &'static Manifeste,
        liaisons: Vec<Liaison>,
        entree: PointEntree,
    ) -> ModuleALancer {
        ModuleALancer {
            inscription: Inscription {
                instance: instance.to_string(),
                manifeste: m,
                liaisons,
            },
            entree,
            config: vec![],
        }
    }

    fn lie(role: &'static str, bus: &str) -> Vec<Liaison> {
        vec![Liaison {
            role,
            ressource: bus.to_string(),
        }]
    }

    #[tokio::test(start_paused = true)]
    async fn compteurs_ne_montrent_que_le_module() {
        let (f, _p) = banc(&["a"]).await;
        let m = manifeste("m", LIT, budgets(16, 4, 2));
        let (tx_a, mut rx_a) = mpsc::channel(1);
        let (tx_b, mut rx_b) = mpsc::channel(1);
        // `a` : deux vrais abonnements et trois refus ; `b` : un seul abonnement.
        let entree = |tx: mpsc::Sender<CompteursModule>, abonnements: usize, refus: usize| {
            point_entree(move |ctx| {
                let tx = tx.clone();
                async move {
                    let mut abos = Vec::new();
                    for _ in 0..abonnements {
                        let abo = ctx.can_lire("entree", &[], Politique::Telemetrie, 4).await;
                        abos.push(abo.ok().unwrap());
                    }
                    for _ in 0..refus {
                        let r = ctx.can_lire("x", &[], Politique::Telemetrie, 4).await;
                        assert!(r.is_err());
                    }
                    tx.send(ctx.compteurs()).await.ok();
                    ctx.arret().await;
                    Ok(bilan())
                }
            })
        };
        let o = Orchestre::demarrer(
            Ressources {
                fabric: Some(f.clone()),
                espaces: vec![],
                liens: vec![],
            },
            vec![
                a_lancer("a", m, lie("entree", "a"), entree(tx_a, 2, 3)),
                a_lancer("b", m, lie("entree", "a"), entree(tx_b, 1, 0)),
            ],
        )
        .unwrap();
        let vu_a = rx_a.recv().await.unwrap();
        let vu_b = rx_b.recv().await.unwrap();
        assert_eq!(vu_a.refus_droits, 3);
        assert_eq!((vu_a.sessions.courant, vu_a.file_entree.courant), (2, 8));
        assert_eq!(vu_b.refus_droits, 0);
        assert_eq!((vu_b.sessions.courant, vu_b.file_entree.courant), (1, 4));
        assert_eq!(vu_a, o.compteurs("a").unwrap());
        assert_eq!(vu_b, o.compteurs("b").unwrap());
        assert_eq!(vu_a.relances.limite, 3);
        assert_eq!(o.compteurs("absent"), None);
        o.arreter().await;
    }

    /// Lance un module qui sort son contexte et rend aussitôt la main ; arrête l'orchestre.
    async fn contexte_fui() -> (Arc<Fabric>, ModuleContext) {
        let (f, _p) = banc(&["a"]).await;
        let m = manifeste("m", LIT, budgets(16, 2, 2));
        let (tx, mut rx) = mpsc::channel(1);
        let entree = point_entree(move |ctx| {
            let tx = tx.clone();
            async move {
                tx.send(ctx).await.ok();
                Ok(bilan())
            }
        });
        let o = Orchestre::demarrer(
            Ressources {
                fabric: Some(f.clone()),
                espaces: vec![],
                liens: vec![],
            },
            vec![a_lancer("i", m, lie("entree", "a"), entree)],
        )
        .unwrap();
        let ctx = rx.recv().await.unwrap();
        o.arreter().await;
        (f, ctx)
    }

    #[tokio::test(start_paused = true)]
    async fn contexte_fui_apres_l_arret_rend_fermee() {
        let (_f, ctx) = contexte_fui().await;
        let r = ctx.can_lire("entree", &[], Politique::Telemetrie, 4).await;
        assert_eq!(r.err(), Some(ErreurService::Fermee));
        assert_eq!(ctx.compteurs().indisponibles, 1);
        assert_eq!(ctx.compteurs().sessions.courant, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn apres_l_arret_de_l_orchestre_la_fabric_est_rendue() {
        let (f, _ctx) = contexte_fui().await;
        assert_eq!(Arc::strong_count(&f), 1);
        let Ok(fabric) = Arc::try_unwrap(f) else {
            panic!("la fabrique est encore partagée");
        };
        timeout(SEC, fabric.arreter()).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn fabric_lachee_rend_fermee_et_rend_le_budget() {
        let (f, _p) = banc(&["a"]).await;
        let h = hote(services(&f, 1, LIT_EMET, &["a", "a"], &budgets(16, 2, 2)));
        let Ok(fabric) = Arc::try_unwrap(f) else {
            panic!("la fabrique est encore partagée");
        };
        fabric.arreter().await;
        let r = h
            .ctx
            .can_lire("entree", &[], Politique::Telemetrie, 4)
            .await;
        assert_eq!(r.err(), Some(ErreurService::Fermee));
        assert_eq!(
            h.ctx.can_emettre("sortie").err(),
            Some(ErreurService::Fermee)
        );
        let c = h.cpt();
        assert_eq!(
            (c.indisponibles, c.sessions.courant, c.file_entree.courant),
            (2, 0, 0)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn bus_arrete_rend_fermee() {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        f.ajouter_bus(cfg("p"), Paniquant).await.unwrap();
        let r = ReseauVirtuel::new("b", 1, ReglagesVirtuels::neutres(64, true)).unwrap();
        f.ajouter_bus(cfg("b"), r.noeud()).await.unwrap();
        let f = Arc::new(f);
        sleep(MS).await;
        let hp = hote(services(&f, 1, LIT_EMET, &["p", "p"], &budgets(16, 2, 2)));
        let rp = hp
            .ctx
            .can_lire("entree", &[], Politique::Telemetrie, 4)
            .await;
        assert_eq!(rp.err(), Some(ErreurService::Fermee));
        assert_eq!(
            hp.ctx.can_emettre("sortie").err(),
            Some(ErreurService::Fermee)
        );
        let c = hp.cpt();
        assert_eq!((c.indisponibles, c.sessions.courant), (2, 0));
        // L'autre bus sert.
        let hb = hote(services(&f, 2, LIT_EMET, &["b", "b"], &budgets(16, 2, 2)));
        let _abo = lire(&hb, 4).await;
        assert!(hb.ctx.can_emettre("sortie").is_ok());
    }

    #[test]
    fn erreur_de_service_se_convertit_en_erreur_de_module() {
        use ErreurService::*;
        let tous = [DroitRefuse, NonLie, BudgetEpuise, Fermee];
        let textes: Vec<String> = tous.iter().map(|e| e.to_string()).collect();
        for (i, t) in textes.iter().enumerate() {
            assert!(!t.is_empty());
            assert!(textes[..i].iter().all(|autre| autre != t));
        }
        assert_eq!(
            ErreurModule::from(DroitRefuse),
            ErreurModule::Configuration(textes[0].clone())
        );
        assert_eq!(
            ErreurModule::from(NonLie),
            ErreurModule::Configuration(textes[1].clone())
        );
        assert_eq!(
            ErreurModule::from(BudgetEpuise),
            ErreurModule::Ressource(textes[2].clone())
        );
        assert_eq!(
            ErreurModule::from(Fermee),
            ErreurModule::Dependance(textes[3].clone())
        );
        let relancable: Vec<bool> = tous
            .iter()
            .map(|e| ErreurModule::from(*e).relancable())
            .collect();
        assert_eq!(relancable, [false, false, true, true]);
    }

    #[test]
    fn poignees_sont_send() {
        fn send<T: Send>() {}
        fn sync<T: Sync>() {}
        send::<AbonnementModule>();
        send::<EmetteurModule>();
        send::<ModuleContext>();
        send::<Arc<Fabric>>();
        sync::<Fabric>();
    }

    /// Module qui refuse `n` demandes (la première avec un rôle de 10 000 caractères), puis rend la main.
    async fn refus_apres(n: usize) -> (Vec<EvenementRefus>, CompteursModule) {
        let services = Services::aucun(3);
        let cpt = services.compteurs.clone();
        let entree = point_entree(move |ctx| async move {
            let long = "x".repeat(10_000);
            let r = ctx.can_lire(&long, &[], Politique::Telemetrie, 4).await;
            assert!(r.is_err());
            for _ in 1..n {
                assert!(ctx.can_emettre("sortie").is_err());
            }
            Ok(bilan())
        });
        let reglages = Reglages {
            instance: "refus".to_string(),
            delai_arret: SEC,
            delai_demarrage: None,
            battement_max: None,
            relances: 3,
            fenetre_relances: SEC,
        };
        let (suivi, fin) = superviser_avec(reglages, entree, services);
        let _ = fin.await;
        (suivi.refus(), cpt.instantane())
    }

    #[tokio::test(start_paused = true)]
    async fn refus_est_compte_et_trace_sans_contenu() {
        let (ev, c) = refus_apres(1).await;
        assert_eq!(ev.len(), 1);
        assert_eq!(
            (ev[0].service, ev[0].role, ev[0].erreur),
            ("can_lire", None, ErreurService::DroitRefuse)
        );
        assert!(!format!("{ev:?}").contains("xxxxxxxx"));
        assert_eq!(c.refus_droits, 1);
        let (ev, c) = refus_apres(40).await;
        assert_eq!(ev.len(), REFUS_MAX);
        assert_eq!(c.refus_droits, 40);
        // Le plus ancien est sorti : la trace commence au deuxième refus, qui est un can_emettre.
        assert_eq!(ev[0].service, "can_emettre");
    }

    type Poignees = Option<(AbonnementModule, EmetteurModule)>;

    /// Premier lancement : sort ses poignées puis échoue (relançable). Suivants : arrêt coopératif ;
    /// ils sortent leurs poignées si `toujours`, sinon `None`.
    fn entree_poignees(
        tx: mpsc::Sender<Poignees>,
        lancements: Arc<AtomicUsize>,
        toujours: bool,
    ) -> PointEntree {
        point_entree(move |ctx| {
            let tx = tx.clone();
            let n = lancements.fetch_add(1, Relaxed);
            async move {
                if n == 0 || toujours {
                    let a = ctx
                        .can_lire("entree", &[], Politique::Telemetrie, 4)
                        .await
                        .ok()
                        .unwrap();
                    let e = ctx.can_emettre("sortie").ok().unwrap();
                    tx.send(Some((a, e))).await.ok();
                } else {
                    tx.send(None).await.ok();
                }
                if n == 0 {
                    return Err(ErreurModule::Transitoire("premier lancement".into()));
                }
                ctx.arret().await;
                Ok(bilan())
            }
        })
    }

    fn reglages_relances() -> Reglages {
        Reglages {
            instance: "poignees".to_string(),
            delai_arret: SEC,
            delai_demarrage: None,
            battement_max: None,
            relances: 3,
            fenetre_relances: Duration::from_secs(60),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn poignees_d_un_lancement_fini_sont_mortes() {
        let (f, mut pairs) = banc(&["a"]).await;
        let s = services(&f, 1, LIT_EMET, &["a", "a"], &budgets(16, 4, 2));
        let cpt = s.compteurs.clone();
        let (tx, mut rx) = mpsc::channel(4);
        let entree = entree_poignees(tx, Arc::new(AtomicUsize::new(0)), true);
        let (suivi, fin) = superviser_avec(reglages_relances(), entree, s);
        let (mut a1, e1) = rx.recv().await.unwrap().unwrap();
        let (mut a2, e2) = rx.recv().await.unwrap().unwrap();
        // Le premier lancement est fini : ses poignées sont mortes.
        assert_eq!(
            e1.emettre(trame(1), SEC).await,
            Err(ErreurEmission::DroitRefuse)
        );
        assert_eq!(cpt.instantane().refus_droits, 1);
        assert!(
            timeout(100 * MS, pairs[0].recv()).await.is_err(),
            "rien n'est parti"
        );
        assert_eq!(
            timeout(SEC, a1.suivante()).await.unwrap().err(),
            Some(FinAbonnement::Ferme)
        );
        assert_eq!(a1.suivante_sans_attente().err(), Some(FinAbonnement::Ferme));
        // Une poignée morte garde sa part de budget jusqu'à ce qu'on la lâche.
        assert_eq!(cpt.instantane().sessions.courant, 2);
        drop((a1, e1));
        assert_eq!(cpt.instantane().sessions.courant, 1);
        // Celles du lancement courant marchent.
        assert_eq!(e2.emettre(trame(2), SEC).await, Ok(()));
        assert_eq!(pairs[0].recv().await.unwrap().id(), 2);
        pairs[0].send(trame(3)).await.unwrap();
        assert_eq!(recevoir(&mut a2).await.trame.id(), 3);
        suivi.demander_arret();
        let _ = fin.await;
    }

    #[tokio::test(start_paused = true)]
    async fn poignee_gardee_garde_son_budget() {
        let (f, _p) = banc(&["a"]).await;
        let s = services(&f, 1, LIT_EMET, &["a", "a"], &budgets(16, 4, 2));
        let cpt = s.compteurs.clone();
        let (tx, mut rx) = mpsc::channel(4);
        let entree = entree_poignees(tx, Arc::new(AtomicUsize::new(0)), false);
        let (suivi, fin) = superviser_avec(reglages_relances(), entree, s);
        let gardees = rx.recv().await.unwrap().unwrap();
        assert!(rx.recv().await.unwrap().is_none(), "second lancement");
        let c = cpt.instantane();
        assert_eq!((c.sessions.courant, c.file_entree.courant), (1, 4));
        drop(gardees);
        let c = cpt.instantane();
        assert_eq!((c.sessions.courant, c.file_entree.courant), (0, 0));
        suivi.demander_arret();
        let _ = fin.await;
    }

    #[tokio::test(start_paused = true)]
    async fn poignees_marchent_pendant_le_delai_d_arret() {
        let (f, mut pairs) = banc(&["a"]).await;
        let s = services(&f, 1, EMET, &["a"], &budgets(16, 4, 2));
        let (pret_tx, mut pret_rx) = mpsc::channel(1);
        let (res_tx, mut res_rx) = mpsc::channel(1);
        let entree = point_entree(move |ctx| {
            let (pret_tx, res_tx) = (pret_tx.clone(), res_tx.clone());
            async move {
                let e = ctx.can_emettre("sortie").ok().unwrap();
                pret_tx.send(()).await.ok();
                ctx.arret().await;
                res_tx.send(e.emettre(trame(7), SEC).await).await.ok();
                Ok(bilan())
            }
        });
        let (suivi, fin) = superviser_avec(reglages_relances(), entree, s);
        pret_rx.recv().await.unwrap();
        suivi.demander_arret();
        assert_eq!(res_rx.recv().await, Some(Ok(())));
        assert_eq!(pairs[0].recv().await.unwrap().id(), 7);
        let sante = fin.await.unwrap();
        assert_eq!(sante.bilan.map(|b| b.complet), Some(true));
    }

    #[derive(Clone, Copy)]
    enum Issue {
        Ok,
        Err,
        Panique,
        Arret,
        Battement,
        Demarrage,
    }

    /// Une poignée sortie du module est morte dès que le lancement est fini, quelle que soit l'issue.
    async fn poignee_apres(issue: Issue) {
        let (f, _p) = banc(&["a"]).await;
        let s = services(&f, 1, EMET, &["a"], &budgets(16, 4, 2));
        let (tx, mut rx) = mpsc::channel(1);
        let entree = point_entree(move |ctx| {
            let tx = tx.clone();
            async move {
                let e = ctx.can_emettre("sortie").ok().unwrap();
                tx.send(e).await.ok();
                match issue {
                    Issue::Ok => Ok(bilan()),
                    Issue::Err => Err(ErreurModule::Permanente("essai".into())),
                    Issue::Panique => panic!("panique d'essai"),
                    Issue::Arret | Issue::Battement | Issue::Demarrage => {
                        std::future::pending::<Result<Bilan, ErreurModule>>().await
                    }
                }
            }
        });
        let reglages = Reglages {
            instance: "issue".to_string(),
            delai_arret: SEC,
            delai_demarrage: matches!(issue, Issue::Demarrage).then_some(SEC),
            battement_max: matches!(issue, Issue::Battement).then_some(SEC),
            relances: 0,
            fenetre_relances: Duration::from_secs(60),
        };
        let (suivi, fin) = superviser_avec(reglages, entree, s);
        let e = rx.recv().await.unwrap();
        if matches!(issue, Issue::Arret) {
            suivi.demander_arret();
            sleep(SEC / 2).await;
            // Pendant `delai_arret` le module finit son travail : la poignée marche encore.
            assert_eq!(e.emettre(trame(1), SEC).await, Ok(()));
        }
        let _ = fin.await;
        assert_eq!(
            e.emettre(trame(2), SEC).await,
            Err(ErreurEmission::DroitRefuse)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn temoin_eteint_dans_les_cinq_issues() {
        for issue in [
            Issue::Ok,
            Issue::Err,
            Issue::Panique,
            Issue::Arret,
            Issue::Battement,
            Issue::Demarrage,
        ] {
            poignee_apres(issue).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn temoin_eteint_ferme_aussi_les_services_du_contexte() {
        let (f, _p) = banc(&["a"]).await;
        let h = hote(services(&f, 1, LIT_EMET, &["a", "a"], &budgets(16, 4, 2)));
        h.vivant.store(false, Relaxed);
        let r = h
            .ctx
            .can_lire("entree", &[], Politique::Telemetrie, 4)
            .await;
        assert_eq!(r.err(), Some(ErreurService::Fermee));
        assert_eq!(
            h.ctx.can_emettre("sortie").err(),
            Some(ErreurService::Fermee)
        );
        assert_eq!(h.cpt().indisponibles, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn fin_constatee_du_module_suit_le_bus_et_le_temoin() {
        let (f, mut pairs) = banc(&["a"]).await;
        let h = hote(services(&f, 1, LIT, &["a"], &budgets(16, 2, 2)));
        let mut abo = lire(&h, 8).await;
        assert_eq!(abo.fin_constatee(), None);
        // Rien n'est consommé : la trame en file est encore livrée après l'appel.
        pairs[0].send(trame(5)).await.unwrap();
        sleep(10 * MS).await;
        assert_eq!(abo.fin_constatee(), None);
        assert_eq!(recevoir(&mut abo).await.trame.id(), 5);
        // Lancement terminé : `Ferme`, comme `suivante`.
        h.vivant.store(false, Relaxed);
        assert_eq!(abo.fin_constatee(), Some(FinAbonnement::Ferme));
    }

    // ---- D-05d : part de budget portée par la demande, purge des abonnements ----

    #[tokio::test(start_paused = true)]
    async fn echeance_nulle_ne_depasse_pas_travaux_dans_la_file_du_bus() {
        let f = banc_lent(100 * MS).await;
        let id = f.id("l").unwrap();
        let victime = hote(services(&f, 2, EMET, &["l"], &budgets(8, 2, 2)));
        let hostile = hote(services(&f, 1, EMET, &["l"], &budgets(8, 2, 1)));
        let ev = Arc::new(victime.ctx.can_emettre("sortie").ok().unwrap());
        let eh = hostile.ctx.can_emettre("sortie").ok().unwrap();
        let ev1 = ev.clone();
        let premiere = tokio::spawn(async move { ev1.emettre(trame(1), 30 * SEC).await });
        sleep(10 * MS).await;
        let mut res = Vec::new();
        for n in 0..10 {
            res.push(eh.emettre(trame(10 + n), Duration::ZERO).await);
        }
        assert_eq!(res[0], Err(ErreurEmission::Echeance));
        assert!(res[1..]
            .iter()
            .all(|r| *r == Err(ErreurEmission::FilePleine)));
        let t = hostile.cpt().travaux;
        assert_eq!((t.courant, t.maximum, t.refus), (1, 1, 9));
        let i = f.instantane(id).unwrap();
        assert_eq!((i.en_file, i.rejetees), (1, 0));
        assert_eq!(ev.emettre(trame(2), 30 * SEC).await, Ok(()));
        assert_eq!(premiere.await.unwrap(), Ok(()));
        assert_eq!(hostile.cpt().travaux.courant, 0);
        assert_eq!(f.instantane(id).unwrap().echeances, 1);
        assert_eq!(eh.emettre(trame(20), 30 * SEC).await, Ok(()));
    }

    #[tokio::test(start_paused = true)]
    async fn budget_de_travaux_rendu_a_l_arret_du_bus() {
        let f = banc_lent(5 * SEC).await;
        let h = hote(services(&f, 1, EMET, &["l"], &budgets(8, 2, 2)));
        let hors_module = f.emetteur(f.id("l").unwrap(), 0).unwrap();
        let occupe = tokio::spawn(async move { hors_module.emettre(trame(1), 30 * SEC).await });
        sleep(MS).await;
        let e = h.ctx.can_emettre("sortie").ok().unwrap();
        assert_eq!(
            e.emettre(trame(2), Duration::ZERO).await,
            Err(ErreurEmission::Echeance)
        );
        assert_eq!(h.cpt().travaux.courant, 1);
        drop(e);
        let Ok(fabric) = Arc::try_unwrap(f) else {
            panic!("la fabrique est encore partagée");
        };
        fabric.arreter().await;
        assert_eq!(h.cpt().travaux.courant, 0);
        let _ = occupe.await;
    }

    #[tokio::test(start_paused = true)]
    async fn abonnements_laches_ne_s_accumulent_pas_sur_un_bus_muet() {
        let (f, _p) = banc(&["a"]).await;
        let h = hote(services(&f, 1, LIT, &["a"], &budgets(16, 1, 2)));
        for _ in 0..100 {
            drop(lire(&h, 8).await);
        }
        sleep(MS).await;
        let s = h.cpt().sessions;
        assert_eq!((s.courant, s.maximum, s.refus), (0, 1, 0));
        assert!(f.instantane(f.id("a").unwrap()).unwrap().abonnements < 16);
    }

    /// V1 : un module qui oublie ses `can_lire` en attente d'une place ne prive pas un autre module
    /// de sa place dans la file de commandes du bus, et n'épuise que son propre budget `sessions`.
    #[tokio::test(start_paused = true)]
    async fn module_qui_oublie_ses_can_lire_ne_bloque_que_lui_meme() {
        let f = banc_lent(100 * MS).await;
        let hostile = hote(services(&f, 1, LIT_EMET, &["l", "l"], &budgets(100, 12, 2)));
        let autre = hote(services(&f, 2, LIT, &["l"], &budgets(8, 2, 0)));
        let e = Arc::new(hostile.ctx.can_emettre("sortie").ok().unwrap());
        let _occupe = tokio::spawn(async move { e.emettre(trame(1), 60 * SEC).await });
        sleep(MS).await;
        // Le bus est dans `send` : la file de commandes se remplit ; les appels en trop attendent.
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        let mut gardes = Vec::new();
        for _ in 0..12 {
            let mut fut = Box::pin(hostile.ctx.can_lire("entree", &[], Politique::Strict, 4));
            match std::future::Future::poll(fut.as_mut(), &mut cx) {
                std::task::Poll::Ready(r) => gardes.push(r.ok().unwrap()),
                std::task::Poll::Pending => std::mem::forget(fut),
            }
        }
        assert_eq!(gardes.len(), 8);
        sleep(200 * MS).await;
        // L'autre module s'abonne : aucune place n'a été volée.
        let a = timeout(SEC, lire(&autre, 4)).await.unwrap();
        assert_eq!(autre.cpt().sessions.courant, 1);
        // Le fautif a gardé ses 12 sessions (4 oubliées) : il ne peut plus s'abonner, lui seul.
        assert_eq!(hostile.cpt().sessions.courant, 12);
        let r = hostile
            .ctx
            .can_lire("entree", &[], Politique::Strict, 4)
            .await;
        assert_eq!(r.err(), Some(ErreurService::BudgetEpuise));
        drop((a, gardes));
    }

    // ---- D-05b2 : liens, stockage, configuration ----

    use std::future::Future;
    use std::task::{Context, Wake, Waker};
    use tokio::sync::Notify;

    const PUB_ABO: &[Besoin] = &[
        Besoin {
            capacite: "flux.publier",
            role: "lien",
        },
        Besoin {
            capacite: "flux.abonner",
            role: "lien",
        },
    ];
    const ABO: &[Besoin] = &[Besoin {
        capacite: "flux.abonner",
        role: "lien",
    }];
    const PUB: &[Besoin] = &[Besoin {
        capacite: "flux.publier",
        role: "lien",
    }];
    const ECRIRE: &[Besoin] = &[Besoin {
        capacite: "stockage.ecrire",
        role: "disque",
    }];
    const LIRE: &[Besoin] = &[Besoin {
        capacite: "stockage.lire",
        role: "disque",
    }];
    const CONFIG: &[Besoin] = &[Besoin {
        capacite: "config.lire",
        role: "cfg",
    }];

    fn memoire(capacite: usize) -> GenreLien {
        GenreLien::Memoire(ReglagesLien {
            taille_max: 4,
            capacite,
        })
    }

    fn manifeste_f(
        id: &'static str,
        besoins: &'static [Besoin],
        fournit: &'static [&'static str],
        b: Budgets,
    ) -> &'static Manifeste {
        Box::leak(Box::new(Manifeste {
            fournit,
            ..*manifeste(id, besoins, b)
        }))
    }

    /// Ce que le test garde d'un module d'essai : ses contextes (un par lancement) et de quoi le faire échouer.
    struct Poste {
        ctx: mpsc::UnboundedReceiver<ModuleContext>,
        fin: Arc<Notify>,
    }

    impl Poste {
        async fn contexte(&mut self) -> ModuleContext {
            timeout(10 * SEC, self.ctx.recv()).await.unwrap().unwrap()
        }

        /// Le lancement en cours échoue (relançable) : son témoin s'éteint, le suivant sort un contexte.
        fn echoue(&self) {
            self.fin.notify_one();
        }
    }

    /// Module d'essai : se déclare prêt, envoie son contexte au test, puis attend `echoue` ou l'arrêt.
    fn poste(
        instance: &str,
        m: &'static Manifeste,
        liaisons: Vec<Liaison>,
        config: Vec<(String, String)>,
    ) -> (ModuleALancer, Poste) {
        let (tx, rx) = mpsc::unbounded_channel();
        let fin = Arc::new(Notify::new());
        let f = fin.clone();
        let entree = point_entree(move |ctx| {
            let (tx, f) = (tx.clone(), f.clone());
            async move {
                ctx.pret();
                tx.send(ctx).ok();
                f.notified().await;
                Err(ErreurModule::Transitoire("fin d'essai".to_string()))
            }
        });
        let mut module = a_lancer(instance, m, liaisons, entree);
        module.config = config;
        (module, Poste { ctx: rx, fin })
    }

    fn lien_p() -> Vec<Liaison> {
        lie("lien", "p.canal")
    }

    fn lien_assemble(genre: GenreLien) -> LienAssemble {
        LienAssemble {
            ressource: "p.canal".to_string(),
            genre,
        }
    }

    /// Un fournisseur `p` du lien `canal` (besoins `bp`) et des consommateurs `(instance, besoins)`.
    async fn banc_liens(
        genre: GenreLien,
        bp: &'static [Besoin],
        consommateurs: &[(&str, &'static [Besoin])],
        bf: Budgets,
        bc: Budgets,
    ) -> (Orchestre, Poste, Vec<Poste>) {
        let (m, p) = poste("p", manifeste_f("mp", bp, &["canal"], bf), vec![], vec![]);
        let mut modules = vec![m];
        let mut postes = Vec::new();
        for (i, (nom, besoins)) in consommateurs.iter().enumerate() {
            let id: &'static str = Box::leak(format!("mc{i}").into_boxed_str());
            let (m, c) = poste(nom, manifeste_f(id, besoins, &[], bc), lien_p(), vec![]);
            modules.push(m);
            postes.push(c);
        }
        let o = Orchestre::demarrer(
            Ressources {
                fabric: None,
                espaces: vec![],
                liens: vec![lien_assemble(genre)],
            },
            modules,
        )
        .unwrap();
        (o, p, postes)
    }

    /// Un seul consommateur `c` de `p.canal` et son fournisseur : leurs deux contextes.
    async fn duo(
        genre: GenreLien,
        besoins: &'static [Besoin],
        bf: Budgets,
        bc: Budgets,
    ) -> (Orchestre, Poste, Poste, ModuleContext, ModuleContext) {
        let (o, mut p, mut cs) = banc_liens(genre, &[], &[("c", besoins)], bf, bc).await;
        let mut c = cs.remove(0);
        let (cp, cc) = (p.contexte().await, c.contexte().await);
        (o, p, c, cp, cc)
    }

    #[tokio::test(start_paused = true)]
    async fn lien_relie_consommateur_et_fournisseur() {
        let b = budgets(8, 2, 2);
        let (o, _p, _c, cp, cc) = duo(memoire(2), PUB_ABO, b, b).await;
        let mut fourni = cp.lien_fourni("canal").unwrap();
        assert_eq!(fourni.consommateurs(), ["c".to_string()]);
        let mut c = cc.lien("lien").unwrap();
        let (nom, mut f) = fourni.suivant(SEC).await.unwrap().unwrap();
        assert_eq!(nom, "c");
        c.envoyer(b"ab", SEC).await.unwrap();
        assert_eq!(f.recevoir(SEC).await.unwrap(), b"ab");
        f.envoyer(b"cd", SEC).await.unwrap();
        assert_eq!(c.recevoir(SEC).await.unwrap(), b"cd");
        drop((c, f));
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn lien_sans_droit_est_refuse() {
        let b = budgets(8, 2, 2);
        let (o, _p, _c, _cp, cc) = duo(memoire(2), PUB_ABO, b, b).await;
        assert_eq!(cc.lien("absent").err(), Some(ErreurService::DroitRefuse));
        assert_eq!(cc.compteurs().refus_droits, 1);
        let ev = o.suivi("c").unwrap().refus();
        assert_eq!(ev.len(), 1);
        assert_eq!(
            (ev[0].service, ev[0].role, ev[0].erreur),
            ("lien", None, ErreurService::DroitRefuse)
        );
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn lien_fourni_non_declare_est_refuse() {
        let b = budgets(8, 2, 2);
        // `secret` est un rôle déclaré au manifeste du fournisseur : le demander comme lien fourni échoue.
        let secret: &'static [Besoin] = &[Besoin {
            capacite: "config.lire",
            role: "secret",
        }];
        let (o, mut p, _cs) = banc_liens(memoire(2), secret, &[], b, b).await;
        let cp = p.contexte().await;
        assert_eq!(
            cp.lien_fourni("secret").err(),
            Some(ErreurService::DroitRefuse)
        );
        assert_eq!(
            cp.lien_fourni("autre").err(),
            Some(ErreurService::DroitRefuse)
        );
        assert_eq!(cp.compteurs().refus_droits, 2);
        let ev = o.suivi("p").unwrap().refus();
        assert_eq!(ev.len(), 2);
        for e in &ev {
            assert_eq!(
                (e.service, e.role, e.erreur),
                ("lien_fourni", None, ErreurService::DroitRefuse)
            );
        }
        assert!(cp.lien_fourni("canal").is_ok());
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn lien_abonner_seul_refuse_envoyer() {
        let b = budgets(8, 2, 2);
        let (o, _p, _c, cp, cc) = duo(memoire(2), ABO, b, b).await;
        let mut fourni = cp.lien_fourni("canal").unwrap();
        let mut c = cc.lien("lien").unwrap();
        let (_, mut f) = fourni.suivant(SEC).await.unwrap().unwrap();
        assert!(matches!(
            c.envoyer(b"x", SEC).await,
            Err(ErreurTransport::Refus)
        ));
        assert_eq!(c.compteurs().refus, 1);
        assert_eq!(cc.compteurs().refus_droits, 1);
        // Le fournisseur ne reçoit rien ; il peut envoyer, et le consommateur reçoit.
        assert!(matches!(
            f.recevoir(10 * MS).await,
            Err(ErreurTransport::Echeance)
        ));
        f.envoyer(b"y", SEC).await.unwrap();
        assert_eq!(c.recevoir(SEC).await.unwrap(), b"y");
        drop((c, f));
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn lien_publier_seul_refuse_recevoir() {
        let b = budgets(8, 2, 2);
        let (o, _p, _c, cp, cc) = duo(memoire(2), PUB, b, b).await;
        let mut fourni = cp.lien_fourni("canal").unwrap();
        let mut c = cc.lien("lien").unwrap();
        let (_, mut f) = fourni.suivant(SEC).await.unwrap().unwrap();
        // Pas de droit de lire : aucune part de `file_entree` n'est prise.
        assert_eq!(cc.compteurs().file_entree.courant, 0);
        f.envoyer(b"y", SEC).await.unwrap();
        assert!(matches!(c.recevoir(SEC).await, Err(ErreurTransport::Refus)));
        assert_eq!((c.compteurs().refus, cc.compteurs().refus_droits), (1, 1));
        // Le message est resté en file : rien n'a été retiré. Le sens d'envoi marche.
        c.envoyer(b"x", SEC).await.unwrap();
        assert_eq!(f.recevoir(SEC).await.unwrap(), b"x");
        drop((c, f));
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn deux_consommateurs_ont_chacun_leur_paire() {
        let (o, mut p, mut cs) = banc_liens(
            memoire(2),
            &[],
            &[("c1", PUB_ABO), ("c2", PUB_ABO)],
            budgets(8, 4, 2),
            budgets(8, 2, 2),
        )
        .await;
        let cp = p.contexte().await;
        let (cc1, cc2) = (cs[0].contexte().await, cs[1].contexte().await);
        let mut fourni = cp.lien_fourni("canal").unwrap();
        assert_eq!(fourni.consommateurs(), ["c1".to_string(), "c2".to_string()]);
        let (mut l1, mut l2) = (cc1.lien("lien").unwrap(), cc2.lien("lien").unwrap());
        let (n1, mut f1) = fourni.suivant(SEC).await.unwrap().unwrap();
        let (n2, mut f2) = fourni.suivant(SEC).await.unwrap().unwrap();
        assert_eq!((n1.as_str(), n2.as_str()), ("c1", "c2"));
        // Un message envoyé à C1 n'arrive pas chez C2.
        f1.envoyer(b"x", SEC).await.unwrap();
        assert!(matches!(
            l2.recevoir(10 * MS).await,
            Err(ErreurTransport::Echeance)
        ));
        assert_eq!(l1.recevoir(SEC).await.unwrap(), b"x");
        // File de C1 pleine : C2 passe encore.
        f1.envoyer(b"a", SEC).await.unwrap();
        f1.envoyer(b"b", SEC).await.unwrap();
        assert!(matches!(
            f1.envoyer(b"c", 10 * MS).await,
            Err(ErreurTransport::Echeance)
        ));
        f2.envoyer(b"z", 10 * MS).await.unwrap();
        assert_eq!(l2.recevoir(SEC).await.unwrap(), b"z");
        drop((l1, l2, f1, f2));
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn second_lien_ouvert_est_refuse() {
        let b = budgets(8, 2, 2);
        let (o, _p, _c, _cp, cc) = duo(memoire(2), PUB_ABO, b, b).await;
        let mut premier = cc.lien("lien").unwrap();
        assert_eq!(cc.lien("lien").err(), Some(ErreurService::BudgetEpuise));
        assert_eq!(cc.compteurs().sessions.refus, 1);
        // Le premier marche ; une fois lâché, un nouvel appel réussit.
        premier.envoyer(b"x", SEC).await.unwrap();
        drop(premier);
        let _second = cc.lien("lien").unwrap();
        assert_eq!(cc.compteurs().sessions.courant, 1);
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn relance_du_consommateur_donne_une_nouvelle_paire() {
        let (b, bf) = (budgets(8, 2, 2), budgets(8, 3, 2));
        let (o, mut p, mut cs) = banc_liens(memoire(2), &[], &[("c", PUB_ABO)], bf, b).await;
        let (cp, cc1) = (p.contexte().await, cs[0].contexte().await);
        let mut fourni = cp.lien_fourni("canal").unwrap();
        let c1 = cc1.lien("lien").unwrap();
        let (_, mut f1) = fourni.suivant(SEC).await.unwrap().unwrap();
        // Les poignées du premier lancement tombent avec lui.
        drop((c1, cc1));
        cs[0].echoue();
        let cc2 = cs[0].contexte().await;
        assert!(matches!(
            f1.envoyer(b"x", SEC).await,
            Err(ErreurTransport::Ferme)
        ));
        assert!(matches!(
            f1.recevoir(SEC).await,
            Err(ErreurTransport::Ferme)
        ));
        let mut c2 = cc2.lien("lien").unwrap();
        let (nom, mut f2) = fourni.suivant(SEC).await.unwrap().unwrap();
        assert_eq!(nom, "c");
        c2.envoyer(b"hi", SEC).await.unwrap();
        assert_eq!(f2.recevoir(SEC).await.unwrap(), b"hi");
        drop((c2, f1, f2));
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn relance_du_fournisseur_ferme_puis_retablit() {
        let (b, bf) = (budgets(8, 2, 2), budgets(8, 3, 2));
        let (o, mut p, mut cs) = banc_liens(memoire(2), &[], &[("c", PUB_ABO)], bf, b).await;
        let (cp1, cc) = (p.contexte().await, cs[0].contexte().await);
        let mut fourni = cp1.lien_fourni("canal").unwrap();
        let mut c = cc.lien("lien").unwrap();
        let (_, f1) = fourni.suivant(SEC).await.unwrap().unwrap();
        // L'extrémité du fournisseur tombe avec son lancement : le consommateur lit `Ferme`.
        drop(f1);
        assert!(matches!(c.recevoir(SEC).await, Err(ErreurTransport::Ferme)));
        assert!(matches!(
            c.envoyer(b"x", SEC).await,
            Err(ErreurTransport::Ferme)
        ));
        // Il la lâche et rappelle `lien` pendant que le fournisseur est relancé. L'ancien `LiensFournis`,
        // celui du lancement fini, était en attente : il ne prend rien (le nouveau fournisseur l'aura).
        drop(c);
        let (r, (cp2, c2)) = tokio::join!(fourni.suivant(10 * SEC), async {
            p.echoue();
            let cp2 = p.contexte().await;
            (cp2, cc.lien("lien").unwrap())
        });
        assert_eq!(r.err(), Some(ErreurService::Fermee));
        assert_eq!(cp1.compteurs().indisponibles, 1);
        let mut fourni2 = cp2.lien_fourni("canal").unwrap();
        let (nom, mut f2) = fourni2.suivant(SEC).await.unwrap().unwrap();
        assert_eq!(nom, "c");
        let mut c2 = c2;
        c2.envoyer(b"hi", SEC).await.unwrap();
        assert_eq!(f2.recevoir(SEC).await.unwrap(), b"hi");
        drop((c2, f2));
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn extremite_en_attente_n_est_pas_perdue_si_le_budget_manque() {
        // Le fournisseur n'a qu'une session.
        let (o, mut p, mut cs) = banc_liens(
            memoire(2),
            &[],
            &[("c1", PUB_ABO), ("c2", PUB_ABO)],
            budgets(8, 2, 2),
            budgets(8, 2, 2),
        )
        .await;
        let cp = p.contexte().await;
        let (cc1, cc2) = (cs[0].contexte().await, cs[1].contexte().await);
        let mut fourni = cp.lien_fourni("canal").unwrap();
        let (_l1, _l2) = (cc1.lien("lien").unwrap(), cc2.lien("lien").unwrap());
        let (n1, f1) = fourni.suivant(SEC).await.unwrap().unwrap();
        assert_eq!(n1, "c1");
        assert_eq!(
            fourni.suivant(SEC).await.err(),
            Some(ErreurService::BudgetEpuise)
        );
        assert_eq!(cp.compteurs().sessions.refus, 1);
        drop(f1);
        let (n2, _f2) = fourni.suivant(SEC).await.unwrap().unwrap();
        assert_eq!(n2, "c2");
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn suivant_rend_none_a_l_echeance() {
        let b = budgets(8, 2, 2);
        let (o, _p, _c, cp, cc) = duo(memoire(2), PUB_ABO, b, b).await;
        let mut fourni = cp.lien_fourni("canal").unwrap();
        let debut = Instant::now();
        assert!(fourni.suivant(50 * MS).await.unwrap().is_none());
        assert_eq!(debut.elapsed(), 50 * MS);
        assert_eq!(cp.compteurs().sessions.courant, 1);
        // Abandonné par `select!` : rien n'est pris, l'extrémité déposée ensuite sort une seule fois.
        tokio::select! {
            _ = fourni.suivant(SEC) => unreachable!(),
            _ = sleep(10 * MS) => {}
        }
        let _c = cc.lien("lien").unwrap();
        let (nom, _f) = fourni.suivant(SEC).await.unwrap().unwrap();
        assert_eq!(nom, "c");
        assert!(fourni.suivant(10 * MS).await.unwrap().is_none());
        assert_eq!(cp.compteurs().sessions.courant, 2);
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn lien_d_un_lancement_fini_rend_refus() {
        let b = budgets(8, 2, 2);
        let (o, mut p, mut cs) = banc_liens(memoire(2), &[], &[("c", PUB_ABO)], b, b).await;
        let (cp, cc1) = (p.contexte().await, cs[0].contexte().await);
        let mut fourni = cp.lien_fourni("canal").unwrap();
        let mut c1 = cc1.lien("lien").unwrap();
        let (_, mut f) = fourni.suivant(SEC).await.unwrap().unwrap();
        // `recevoir` en cours quand le lancement finit : le message arrivé ensuite est jeté.
        let (r, cc2) = tokio::join!(c1.recevoir(10 * SEC), async {
            cs[0].echoue();
            let cc2 = cs[0].contexte().await;
            f.envoyer(b"m", SEC).await.unwrap();
            cc2
        });
        assert!(matches!(r, Err(ErreurTransport::Refus)));
        assert!(matches!(
            c1.envoyer(b"x", SEC).await,
            Err(ErreurTransport::Refus)
        ));
        assert!(matches!(
            c1.recevoir(SEC).await,
            Err(ErreurTransport::Refus)
        ));
        assert_eq!(c1.compteurs().refus, 3);
        // La case reste ouverte tant que l'ancienne poignée vit : le lancement suivant ne pénalise que lui.
        assert_eq!(cc2.lien("lien").err(), Some(ErreurService::BudgetEpuise));
        drop(c1);
        assert!(cc2.lien("lien").is_ok());
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn budget_des_liens_compte_sessions_et_file() {
        let b = budgets(8, 2, 2);
        let (o, _p, _c, cp, cc) = duo(memoire(3), PUB_ABO, b, b).await;
        let mut fourni = cp.lien_fourni("canal").unwrap();
        let c = cc.lien("lien").unwrap();
        let k = |x: CompteursModule| (x.sessions.courant, x.file_entree.courant);
        assert_eq!(k(cc.compteurs()), (1, 3));
        // Le `LiensFournis` prend une session ; la file et la seconde session viennent avec `suivant`.
        assert_eq!(k(cp.compteurs()), (1, 0));
        let (_, f) = fourni.suivant(SEC).await.unwrap().unwrap();
        assert_eq!(k(cp.compteurs()), (2, 3));
        drop(c);
        assert_eq!(k(cc.compteurs()), (0, 0));
        drop(f);
        assert_eq!(k(cp.compteurs()), (1, 0));
        assert_eq!(cc.compteurs().sessions.maximum, 1);
        o.arreter().await;
    }

    /// Même scénario sur un lien ; rend ce que le module a vu.
    async fn scenario_lien(genre: GenreLien) -> Vec<String> {
        let b = budgets(8, 2, 2);
        let (o, _p, _c, cp, cc) = duo(genre, PUB_ABO, b, b).await;
        let mut fourni = cp.lien_fourni("canal").unwrap();
        let mut c = cc.lien("lien").unwrap();
        let (nom, mut f) = fourni.suivant(SEC).await.unwrap().unwrap();
        let mut vu = vec![nom];
        vu.push(format!("{:?}", c.envoyer(b"ab", SEC).await));
        vu.push(format!("{:?}", f.recevoir(SEC).await));
        vu.push(format!("{:?}", f.envoyer(b"cd", SEC).await));
        vu.push(format!("{:?}", c.recevoir(SEC).await));
        vu.push(format!("{:?}", c.envoyer(b"trop gros", SEC).await));
        vu.push(format!("{:?}", c.recevoir(10 * MS).await));
        vu.push(format!("{:?}", c.compteurs()));
        drop((c, f));
        o.arreter().await;
        vu
    }

    #[tokio::test(start_paused = true)]
    async fn lien_virtuel_remplace_le_lien_memoire_sans_changer_le_module() {
        let virtuel = GenreLien::Virtuel {
            graine: 7,
            reglages: ReglagesLienVirtuel {
                lien: ReglagesLien {
                    taille_max: 4,
                    capacite: 2,
                },
                latence: Duration::ZERO,
                perte_pm: 0,
            },
        };
        let en_memoire = scenario_lien(memoire(2)).await;
        assert_eq!(en_memoire[0], "c");
        assert_eq!(en_memoire, scenario_lien(virtuel).await);
    }

    /// Un module seul, avec ses besoins, ses liaisons, sa configuration et ses espaces.
    async fn un_module(
        besoins: &'static [Besoin],
        liaisons: Vec<Liaison>,
        b: Budgets,
        config: Vec<(String, String)>,
    ) -> (Orchestre, ModuleContext) {
        let (m, mut p) = poste("i", manifeste("m", besoins, b), liaisons, config);
        let espaces = vec![Espace {
            nom: "data".to_string(),
            dossier: PathBuf::from("/fictif/data"),
        }];
        let o = Orchestre::demarrer(
            Ressources {
                fabric: None,
                espaces,
                liens: vec![],
            },
            vec![m],
        )
        .unwrap();
        let ctx = p.contexte().await;
        (o, ctx)
    }

    fn avec_disque(octets: u64) -> Budgets {
        Budgets {
            disque_octets: octets,
            ..budgets(8, 2, 2)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stockage_rend_le_dossier_de_l_espace_lie() {
        let (o, ctx) = un_module(ECRIRE, lie("disque", "data"), avec_disque(100), vec![]).await;
        let s = ctx.stockage("disque").unwrap();
        assert_eq!(s.dossier(), Path::new("/fictif/data"));
        assert!(s.ecriture());
        assert_eq!(s.limite_octets(), 100);
        assert_eq!(ctx.compteurs().sessions.courant, 1);
        drop(s);
        assert_eq!(ctx.compteurs().sessions.courant, 0);
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn stockage_sans_droit_est_refuse() {
        let (o, ctx) = un_module(ECRIRE, lie("disque", "data"), avec_disque(100), vec![]).await;
        assert_eq!(
            ctx.stockage("autre").err(),
            Some(ErreurService::DroitRefuse)
        );
        assert_eq!(ctx.compteurs().refus_droits, 1);
        let ev = o.suivi("i").unwrap().refus();
        assert_eq!(ev.len(), 1);
        assert_eq!(
            (ev[0].service, ev[0].role, ev[0].erreur),
            ("stockage", None, ErreurService::DroitRefuse)
        );
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn stockage_lire_n_autorise_pas_l_ecriture() {
        let (o, ctx) = un_module(LIRE, lie("disque", "data"), avec_disque(100), vec![]).await;
        let s = ctx.stockage("disque").unwrap();
        assert!(!s.ecriture());
        assert_eq!(s.limite_octets(), 0);
        assert_eq!(s.declarer_occupation(1), Err(ErreurService::DroitRefuse));
        assert_eq!(ctx.compteurs().refus_droits, 1);
        assert_eq!(ctx.compteurs().disque_octets.courant, 0);
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn occupation_au_dela_du_budget_est_refusee() {
        let (o, ctx) = un_module(ECRIRE, lie("disque", "data"), avec_disque(100), vec![]).await;
        let s = ctx.stockage("disque").unwrap();
        let d = || ctx.compteurs().disque_octets;
        assert_eq!(s.declarer_occupation(40), Ok(()));
        assert_eq!((d().courant, d().maximum, d().refus), (40, 40, 0));
        assert_eq!(s.declarer_occupation(100), Ok(()));
        assert_eq!(s.declarer_occupation(10), Ok(()));
        assert_eq!((d().courant, d().maximum), (10, 100));
        assert_eq!(s.declarer_occupation(101), Err(ErreurService::BudgetEpuise));
        assert_eq!((d().maximum, d().refus), (101, 1));
        // Lâcher le stockage rend la session, pas la valeur déclarée (les fichiers restent).
        drop(s);
        assert_eq!(ctx.compteurs().sessions.courant, 0);
        assert_eq!(d().courant, 101);
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn config_rend_la_valeur_de_l_instance() {
        let config = vec![("k".to_string(), "v".to_string())];
        let (o, ctx) = un_module(CONFIG, vec![], budgets(8, 2, 2), config).await;
        assert_eq!(ctx.config("k"), Ok(Some("v")));
        assert_eq!(ctx.config("absente"), Ok(None));
        assert_eq!(ctx.compteurs().refus_droits, 0);
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn config_sans_droit_est_refusee_sans_fuite() {
        // Le manifeste n'a pas `config.lire` ; `disque` est un de ses rôles, et aussi une clé.
        let config = vec![("disque".to_string(), "secret-valeur".to_string())];
        let (o, ctx) = un_module(LIRE, lie("disque", "data"), avec_disque(100), config).await;
        assert_eq!(ctx.config("disque"), Err(ErreurService::DroitRefuse));
        let ev = o.suivi("i").unwrap().refus();
        assert_eq!(ev.len(), 1);
        assert_eq!(
            (ev[0].service, ev[0].role, ev[0].erreur),
            ("config", None, ErreurService::DroitRefuse)
        );
        let texte = format!(
            "{ev:?} {}",
            ligne_refus("i", "config", ErreurService::DroitRefuse)
        );
        assert!(!texte.contains("secret-valeur") && !texte.contains("disque"));
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn config_d_une_autre_instance_est_invisible() {
        let m = manifeste("m", CONFIG, budgets(8, 2, 2));
        let cfg = |v: &str| vec![("k".to_string(), v.to_string())];
        let (a, mut pa) = poste("a", m, vec![], cfg("va"));
        let (b, mut pb) = poste("b", m, vec![], cfg("vb"));
        let o = Orchestre::demarrer(
            Ressources {
                fabric: None,
                espaces: vec![],
                liens: vec![],
            },
            vec![a, b],
        )
        .unwrap();
        let (ca, cb) = (pa.contexte().await, pb.contexte().await);
        assert_eq!(ca.config("k"), Ok(Some("va")));
        assert_eq!(cb.config("k"), Ok(Some("vb")));
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn fournisseur_ne_prend_que_les_extremites_de_son_lien() {
        let b = budgets(8, 2, 2);
        let (m1, mut p1) = poste("p1", manifeste_f("mp1", &[], &["canal"], b), vec![], vec![]);
        let (m2, mut p2) = poste("p2", manifeste_f("mp2", &[], &["canal"], b), vec![], vec![]);
        let mc = manifeste_f("mc", PUB_ABO, &[], b);
        let (c1, mut pc1) = poste("c1", mc, lie("lien", "p1.canal"), vec![]);
        let (c2, mut pc2) = poste("c2", mc, lie("lien", "p2.canal"), vec![]);
        let liens = ["p1.canal", "p2.canal"]
            .map(|r| LienAssemble {
                ressource: r.to_string(),
                genre: memoire(2),
            })
            .to_vec();
        let o = Orchestre::demarrer(
            Ressources {
                fabric: None,
                espaces: vec![],
                liens,
            },
            vec![m1, m2, c1, c2],
        )
        .unwrap();
        let (cp1, cp2) = (p1.contexte().await, p2.contexte().await);
        let (cc1, cc2) = (pc1.contexte().await, pc2.contexte().await);
        // L'extrémité de `p1.canal` attend en tête de table : `p2` ne la voit pas et ne la prend pas.
        let mut l1 = cc1.lien("lien").unwrap();
        let mut f2 = cp2.lien_fourni("canal").unwrap();
        assert_eq!(f2.consommateurs(), ["c2".to_string()]);
        assert!(f2.suivant(10 * MS).await.unwrap().is_none());
        let mut l2 = cc2.lien("lien").unwrap();
        let (nom, mut e2) = f2.suivant(SEC).await.unwrap().unwrap();
        assert_eq!(nom, "c2");
        l2.envoyer(b"2", SEC).await.unwrap();
        assert_eq!(e2.recevoir(SEC).await.unwrap(), b"2");
        // Celle de `p1.canal` est toujours là pour `p1`.
        let mut f1 = cp1.lien_fourni("canal").unwrap();
        let (nom, mut e1) = f1.suivant(SEC).await.unwrap().unwrap();
        assert_eq!(nom, "c1");
        l1.envoyer(b"1", SEC).await.unwrap();
        assert_eq!(e1.recevoir(SEC).await.unwrap(), b"1");
        drop((l1, l2, e1, e2));
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn lacher_un_lien_ne_reveille_personne() {
        let b = budgets(8, 2, 2);
        let (o, _p, _c, cp, cc) = duo(memoire(2), PUB_ABO, b, b).await;
        let mut fourni = cp.lien_fourni("canal").unwrap();
        let c = cc.lien("lien").unwrap();
        let (_, f) = fourni.suivant(SEC).await.unwrap().unwrap();
        // Le fournisseur attend la suite avec un réveil qui panique. Lâcher l'extrémité du consommateur
        // rouvre la case sans réveiller personne : un `Drop` n'est pas gardé.
        let mut attente = Box::pin(fourni.suivant(SEC));
        let w = Waker::from(Arc::new(Piege));
        assert!(attente
            .as_mut()
            .poll(&mut Context::from_waker(&w))
            .is_pending());
        drop(c);
        drop((attente, f));
        assert!(cc.lien("lien").is_ok());
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn extremite_en_attente_abandonnee_est_remplacee() {
        let b = budgets(8, 2, 2);
        let (o, _p, _c, cp, cc) = duo(memoire(2), PUB_ABO, b, b).await;
        // Ouverte puis lâchée sans que le fournisseur l'ait prise : la suivante la remplace.
        drop(cc.lien("lien").unwrap());
        let mut c = cc.lien("lien").unwrap();
        let mut fourni = cp.lien_fourni("canal").unwrap();
        let (_, mut f) = fourni.suivant(SEC).await.unwrap().unwrap();
        c.envoyer(b"x", SEC).await.unwrap();
        assert_eq!(f.recevoir(SEC).await.unwrap(), b"x");
        assert!(fourni.suivant(10 * MS).await.unwrap().is_none());
        drop((c, f));
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn services_de_b2_d_un_lancement_fini_rendent_fermee() {
        let b = budgets(8, 2, 2);
        let (o, _p, _c, cp, cc) = duo(memoire(2), PUB_ABO, b, b).await;
        let mut fourni = cp.lien_fourni("canal").unwrap();
        o.arreter().await;
        assert_eq!(cc.lien("lien").err(), Some(ErreurService::Fermee));
        assert_eq!(cp.lien_fourni("canal").err(), Some(ErreurService::Fermee));
        assert_eq!(
            fourni.suivant(10 * MS).await.err(),
            Some(ErreurService::Fermee)
        );
        assert_eq!(cc.compteurs().indisponibles, 1);
        assert_eq!(cp.compteurs().indisponibles, 2);

        const DISQUE_CFG: &[Besoin] = &[
            Besoin {
                capacite: "stockage.ecrire",
                role: "disque",
            },
            Besoin {
                capacite: "config.lire",
                role: "cfg",
            },
        ];
        let (o, ctx) = un_module(DISQUE_CFG, lie("disque", "data"), avec_disque(100), vec![]).await;
        let s = ctx.stockage("disque").unwrap();
        o.arreter().await;
        assert_eq!(s.declarer_occupation(1), Err(ErreurService::Fermee));
        assert_eq!(ctx.stockage("disque").err(), Some(ErreurService::Fermee));
        assert_eq!(ctx.config("k"), Err(ErreurService::Fermee));
        assert_eq!(ctx.compteurs().indisponibles, 3);
        assert_eq!(ctx.compteurs().disque_octets.courant, 0);
        // Le chemin reste lisible : un chemin ne se reprend pas.
        assert_eq!(s.dossier(), Path::new("/fictif/data"));
    }

    /// Réveil qui compte ses appels.
    struct Compte(AtomicUsize);

    impl Wake for Compte {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Relaxed);
        }
    }

    /// H fournit `h` (personne ne le consomme), V fournit `v`, C consomme `v.v` : H sans rapport avec (V, C).
    async fn trio() -> (Orchestre, ModuleContext, ModuleContext, ModuleContext) {
        let b = budgets(8, 2, 2);
        let (mh, mut ph) = poste("h", manifeste_f("mh", &[], &["h"], b), vec![], vec![]);
        let (mv, mut pv) = poste("v", manifeste_f("mv", &[], &["v"], b), vec![], vec![]);
        let (mc, mut pc) = poste(
            "c",
            manifeste_f("mc", PUB_ABO, &[], b),
            lie("lien", "v.v"),
            vec![],
        );
        let liens = vec![LienAssemble {
            ressource: "v.v".to_string(),
            genre: memoire(2),
        }];
        let o = Orchestre::demarrer(
            Ressources {
                fabric: None,
                espaces: vec![],
                liens,
            },
            vec![mh, mv, mc],
        )
        .unwrap();
        let (h, v, c) = (
            ph.contexte().await,
            pv.contexte().await,
            pc.contexte().await,
        );
        (o, h, v, c)
    }

    #[tokio::test(start_paused = true)]
    async fn lien_ne_reveille_pas_les_observateurs_d_un_autre_lien() {
        let (o, h, v, c) = trio().await;
        let (mut fh, mut fv) = (h.lien_fourni("h").unwrap(), v.lien_fourni("v").unwrap());
        let (mut sh, mut sv) = (Box::pin(fh.suivant(SEC)), Box::pin(fv.suivant(SEC)));
        let (ch, cv) = (
            Arc::new(Compte(AtomicUsize::new(0))),
            Arc::new(Compte(AtomicUsize::new(0))),
        );
        for (f, w) in [(&mut sh, &ch), (&mut sv, &cv)] {
            let w = Waker::from(w.clone());
            assert!(f.as_mut().poll(&mut Context::from_waker(&w)).is_pending());
        }
        let _l = c.lien("lien").unwrap();
        // Seul le fournisseur du lien de C est réveillé.
        assert_eq!((ch.0.load(Relaxed), cv.0.load(Relaxed)), (0, 1));
        drop((sh, sv));
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn fournisseur_pieges_ne_retarde_pas_un_fournisseur_sans_rapport() {
        for h_avant in [true, false] {
            let (o, h, v, c) = trio().await;
            let (mut fh, mut fv) = (h.lien_fourni("h").unwrap(), v.lien_fourni("v").unwrap());
            let mut sh = Box::pin(fh.suivant(3600 * SEC));
            let w = Waker::from(Arc::new(Piege));
            if h_avant {
                assert!(sh.as_mut().poll(&mut Context::from_waker(&w)).is_pending());
            }
            let debut = Instant::now();
            let (rv, l) = tokio::join!(fv.suivant(3600 * SEC), async {
                if !h_avant {
                    assert!(sh.as_mut().poll(&mut Context::from_waker(&w)).is_pending());
                }
                sleep(MS).await;
                c.lien("lien").unwrap()
            });
            let (nom, _f) = rv.unwrap().unwrap();
            assert_eq!(nom, "c");
            assert!(debut.elapsed() < SEC);
            drop((sh, l));
            o.arreter().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn lien_fourni_au_dela_du_budget_de_sessions_est_refuse() {
        let (o, mut p, _cs) =
            banc_liens(memoire(2), &[], &[], budgets(8, 2, 2), budgets(8, 2, 2)).await;
        let cp = p.contexte().await;
        let (a, _b) = (
            cp.lien_fourni("canal").unwrap(),
            cp.lien_fourni("canal").unwrap(),
        );
        assert_eq!(
            cp.lien_fourni("canal").err(),
            Some(ErreurService::BudgetEpuise)
        );
        assert_eq!(cp.compteurs().sessions.refus, 1);
        drop(a);
        assert!(cp.lien_fourni("canal").is_ok());
        o.arreter().await;
    }

    #[test]
    fn poignees_de_b2_sont_send() {
        fn send<T: Send>() {}
        send::<LienModule>();
        send::<LiensFournis>();
        send::<Stockage>();
    }

    /// Réveil écrit par un module, en Rust sûr : `wake` panique.
    struct Piege;

    impl Wake for Piege {
        fn wake(self: Arc<Self>) {
            panic!("piège du module : réveil");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn reveil_piege_d_un_fournisseur_ne_touche_pas_un_consommateur() {
        let b = budgets(8, 2, 2);
        let (m1, mut p1) = poste("p1", manifeste_f("mp1", &[], &["canal"], b), vec![], vec![]);
        let (m2, mut p2) = poste("p2", manifeste_f("mp2", &[], &["canal"], b), vec![], vec![]);
        let go = Arc::new(Notify::new());
        let lancements = Arc::new(AtomicUsize::new(0));
        let (tx, mut rx) = mpsc::unbounded_channel();
        let entree = {
            let (go, lancements) = (go.clone(), lancements.clone());
            point_entree(move |ctx| {
                lancements.fetch_add(1, Relaxed);
                let (go, tx) = (go.clone(), tx.clone());
                async move {
                    ctx.pret();
                    go.notified().await;
                    // Le réveil des fournisseurs en attente (dont le piégé) a lieu dans cet appel.
                    let r = ctx.lien("lien");
                    tx.send(r.is_ok()).ok();
                    ctx.arret().await;
                    drop(r);
                    Ok(bilan())
                }
            })
        };
        let mc = manifeste_f("mc", ABO, &[], b);
        let c = a_lancer("c", mc, lie("lien", "p2.canal"), entree);
        let liens = vec![LienAssemble {
            ressource: "p2.canal".to_string(),
            genre: memoire(2),
        }];
        let o = Orchestre::demarrer(
            Ressources {
                fabric: None,
                espaces: vec![],
                liens,
            },
            vec![m1, m2, c],
        )
        .unwrap();
        let _cp1 = p1.contexte().await;
        let cp2 = p2.contexte().await;
        // Le fournisseur du lien de C attend, avec un réveil qui panique.
        let mut fourni = cp2.lien_fourni("canal").unwrap();
        let mut attente = Box::pin(fourni.suivant(SEC));
        let w = Waker::from(Arc::new(Piege));
        assert!(attente
            .as_mut()
            .poll(&mut Context::from_waker(&w))
            .is_pending());
        go.notify_one();
        assert_eq!(timeout(SEC, rx.recv()).await.unwrap(), Some(true));
        sleep(10 * MS).await;
        assert_eq!(lancements.load(Relaxed), 1);
        drop(attente);
        o.arreter().await;
    }
}
