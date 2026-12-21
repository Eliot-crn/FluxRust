//! Superviseur d'un module : huit états, relances avec attente, arrêt sous délai, quarantaine.

use crate::contexte::Services;
use crate::{
    transition_legale, Bilan, ErreurModule, EtatModule, EvenementRefus, ModuleContext, PointEntree,
};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering::Release};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::{JoinError, JoinHandle};
use tokio::time::Instant;

/// Réglages d'un module supervisé. Aucune valeur par défaut.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reglages {
    pub instance: String,
    pub delai_arret: Duration,
    /// Durée accordée entre un lancement et `pret()`. `None` : aucune limite (superviseur seul).
    pub delai_demarrage: Option<Duration>,
    pub battement_max: Option<Duration>,
    /// Échecs relançables tolérés sur `fenetre_relances` ; un de plus mène en quarantaine.
    pub relances: u32,
    pub fenetre_relances: Duration,
}

impl Reglages {
    pub fn du_manifeste(instance: &str, m: &fluxrust_core::Manifeste) -> Self {
        Self {
            instance: instance.to_string(),
            delai_arret: m.delai_arret,
            delai_demarrage: Some(m.delai_demarrage),
            battement_max: m.battement_max,
            relances: m.budgets.relances,
            fenetre_relances: m.budgets.fenetre_relances,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Transition {
    pub de: EtatModule,
    pub vers: EtatModule,
    pub quand: Instant,
    pub note: String,
}

/// Vue instantanée d'un module.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sante {
    pub etat: EtatModule,
    /// Lancements faits (1 au premier).
    pub lancements: u32,
    pub derniere_erreur: Option<ErreurModule>,
    /// Bilan de la dernière fin normale ou forcée.
    pub bilan: Option<Bilan>,
    /// Raison d'un `Degrade` ou cause d'un `Arrete`.
    pub raison: Option<String>,
    /// Les `HISTORIQUE_MAX` dernières transitions, de la plus ancienne à la plus récente.
    pub historique: Vec<Transition>,
}

/// Taille de l'historique gardé par module (constante de structure, pas une cible de performance).
pub const HISTORIQUE_MAX: usize = 32;

/// Taille de la trace des refus par module (constante de structure, pas une cible).
pub const REFUS_MAX: usize = 32;

/// État partagé par `watch` entre superviseur, contextes et observateurs.
pub(crate) struct Interne {
    pub(crate) sante: Sante,
    /// Numéro du lancement courant : un contexte d'un autre numéro n'a plus d'effet.
    pub(crate) generation: u64,
    pub(crate) dernier_battement: Instant,
    /// Vrai quand la supervision est terminée.
    pub(crate) fini: bool,
    /// Les `REFUS_MAX` derniers refus de services, jamais vidés par une relance.
    pub(crate) refus: Vec<EvenementRefus>,
    /// Dégradation demandée par le module ; remise à `None` à chaque lancement.
    pub(crate) raison_module: Option<String>,
    /// Instances des prérequis tombés ; gardée d'un lancement à l'autre.
    pub(crate) prerequis_tombes: Vec<String>,
}

/// Seul point de changement d'état : refuse une transition illégale (rend `false`).
pub(crate) fn passer(i: &mut Interne, vers: EtatModule, note: &str) -> bool {
    let de = i.sante.etat;
    if !transition_legale(de, vers) {
        return false;
    }
    i.sante.etat = vers;
    if i.sante.historique.len() == HISTORIQUE_MAX {
        i.sante.historique.remove(0);
    }
    i.sante.historique.push(Transition {
        de,
        vers,
        quand: Instant::now(),
        note: note.to_string(),
    });
    true
}

/// Seul endroit qui décide de `Degrade` : le module l'a demandé, ou un prérequis est tombé.
/// Rend vrai si quelque chose a changé.
pub(crate) fn accorder(i: &mut Interne) -> bool {
    let texte = if i.prerequis_tombes.is_empty() {
        i.raison_module.clone()
    } else {
        let tombes = format!("prérequis tombé : {}", i.prerequis_tombes.join(", "));
        Some(match &i.raison_module {
            Some(m) => format!("{tombes} ; {m}"),
            None => tombes,
        })
    };
    match (i.sante.etat, texte) {
        (EtatModule::EnMarche, Some(t)) => {
            let ok = passer(i, EtatModule::Degrade, &t);
            i.sante.raison = Some(t);
            ok
        }
        (EtatModule::Degrade, None) => {
            i.sante.raison = None;
            passer(i, EtatModule::EnMarche, "rétabli")
        }
        (EtatModule::Degrade, Some(t)) if i.sante.raison.as_deref() != Some(&t) => {
            i.sante.raison = Some(t);
            true
        }
        _ => false,
    }
}

/// Poignée d'observation et de commande. Clonable.
#[derive(Clone)]
pub struct Suivi {
    etat: Arc<watch::Sender<Interne>>,
    lecture: watch::Receiver<Interne>,
    arret: Arc<watch::Sender<bool>>,
}

impl Suivi {
    pub fn sante(&self) -> Sante {
        self.lecture.borrow().sante.clone()
    }

    pub fn etat(&self) -> EtatModule {
        self.lecture.borrow().sante.etat
    }

    /// Les `REFUS_MAX` derniers refus du module, du plus ancien au plus récent.
    pub fn refus(&self) -> Vec<EvenementRefus> {
        self.lecture.borrow().refus.clone()
    }

    pub fn demander_arret(&self) {
        self.arret.send_replace(true);
    }

    /// `Quarantaine` → `Arrete`. Rend `false` dans un autre état.
    pub fn lever_quarantaine(&self) -> bool {
        self.etat.send_if_modified(|i| {
            i.sante.etat == EtatModule::Quarantaine
                && passer(i, EtatModule::Arrete, "quarantaine levée")
        })
    }

    /// Appelé par l'orchestre : le prérequis `nom` est tombé (`true`) ou revenu (`false`). Sans doublon.
    pub(crate) fn signaler_prerequis(&self, nom: &str, tombe: bool) {
        self.etat.send_if_modified(|i| {
            let present = i.prerequis_tombes.iter().position(|n| n == nom);
            match (present, tombe) {
                (None, true) => i.prerequis_tombes.push(nom.to_string()),
                (Some(p), false) => {
                    i.prerequis_tombes.remove(p);
                }
                _ => return false,
            }
            accorder(i);
            true
        });
    }

    /// Pour un veilleur : attendre un changement de ce module.
    pub(crate) fn lecture(&self) -> watch::Receiver<Interne> {
        self.lecture.clone()
    }

    /// Attend que l'état courant soit `etat`. Rend `false` si la supervision se termine dans un autre état.
    /// Un état traversé brièvement peut ne pas être vu : pour savoir si le module y est passé,
    /// lire `sante().historique`.
    pub async fn attendre(&self, etat: EtatModule) -> bool {
        self.attendre_un(&[etat]).await
    }

    /// Attend que l'état courant soit l'un de `etats`. Rend `false` si la supervision se termine avant.
    pub async fn attendre_un(&self, etats: &[EtatModule]) -> bool {
        let mut rx = self.lecture.clone();
        let res = rx
            .wait_for(|i| etats.contains(&i.sante.etat) || i.fini)
            .await;
        res.is_ok_and(|i| etats.contains(&i.sante.etat))
    }

    /// Attend la fin de la supervision.
    pub async fn attendre_la_fin(&self) {
        let mut rx = self.lecture.clone();
        // Erreur = émetteur disparu : la supervision est de toute façon terminée.
        let _ = rx.wait_for(|i| i.fini).await;
    }
}

const ATTENTE_INITIALE: Duration = Duration::from_millis(100);
const ATTENTE_MAX: Duration = Duration::from_secs(30);
const MARCHE_LONGUE: Duration = Duration::from_secs(60);

enum Fin {
    Tache(Result<Result<Bilan, ErreurModule>, JoinError>),
    Arret,
    BattementManque,
    DemarrageTropLong,
}

/// Lance la tâche de supervision d'un module. Le `JoinHandle` rend la santé finale.
///
/// Limite : `abort()` n'agit qu'à un point d'attente ; un module qui boucle sans `.await`
/// ou bloque un thread n'est ni interrompu ni détecté par le battement.
///
/// Sans orchestre, le contexte n'a aucun droit : tout service CAN est refusé.
pub fn superviser(reglages: Reglages, entree: PointEntree) -> (Suivi, JoinHandle<Sante>) {
    let services = Services::aucun(reglages.relances);
    superviser_avec(reglages, entree, services)
}

/// Comme `superviser`, avec les services (droits, bus, compteurs) donnés par l'orchestre.
pub(crate) fn superviser_avec(
    reglages: Reglages,
    entree: PointEntree,
    services: Services,
) -> (Suivi, JoinHandle<Sante>) {
    let (etat, lecture) = watch::channel(Interne {
        sante: Sante {
            etat: EtatModule::Arrete,
            lancements: 0,
            derniere_erreur: None,
            bilan: None,
            raison: None,
            historique: Vec::new(),
        },
        generation: 0,
        dernier_battement: Instant::now(),
        fini: false,
        refus: Vec::new(),
        raison_module: None,
        prerequis_tombes: Vec::new(),
    });
    let etat = Arc::new(etat);
    let (arret, _) = watch::channel(false);
    let arret = Arc::new(arret);
    let suivi = Suivi {
        etat: etat.clone(),
        lecture,
        arret: arret.clone(),
    };
    let fin = tokio::spawn(boucle(reglages, entree, etat, arret, services));
    (suivi, fin)
}

fn texte_panique(e: &JoinError) -> String {
    format!("panique : {e}")
}

async fn boucle(
    r: Reglages,
    entree: PointEntree,
    etat: Arc<watch::Sender<Interne>>,
    arret: Arc<watch::Sender<bool>>,
    services: Services,
) -> Sante {
    let mut arret_rx = arret.subscribe();
    let lecture = etat.subscribe();
    let mut attente = ATTENTE_INITIALE;
    let mut echecs: VecDeque<Instant> = VecDeque::new();
    let mut generation = 0u64;
    // Un battement qui déborde vaut aucune surveillance (A7b).
    let echeance_battement = || {
        r.battement_max
            .and_then(|d| lecture.borrow().dernier_battement.checked_add(d))
    };
    'vie: loop {
        // 1. Lancement : l'appel de `entree` est dans la tâche, une panique de la fabrique est rattrapée.
        generation += 1;
        let debut = Instant::now();
        let echeance_demarrage = r.delai_demarrage.and_then(|d| debut.checked_add(d));
        let mut demarre = false;
        etat.send_modify(|i| {
            passer(i, EtatModule::Demarrage, "lancement");
            // La raison d'un lancement précédent ne se lit pas sur le nouveau (D03A-04).
            i.sante.raison = None;
            i.raison_module = None;
            i.sante.lancements += 1;
            i.generation = generation;
            i.dernier_battement = debut;
        });
        // Éteint dès que la tâche du lancement n'existe plus, avant tout changement d'état qui suit :
        // une poignée gardée par une sous-tâche meurt avec son lancement (menace M4).
        let vivant = Arc::new(AtomicBool::new(true));
        let ctx = ModuleContext::nouveau(
            r.instance.clone(),
            generation,
            etat.clone(),
            arret.subscribe(),
            services.clone(),
            vivant.clone(),
        );
        let entree_tache = entree.clone();
        let mut tache = tokio::spawn(async move { entree_tache(ctx).await });

        // 2. Premier événement : fin de la tâche, arrêt demandé, délai de démarrage, battement manqué.
        // À délai et battement simultanés, le délai gagne (ordre des branches, `biased`).
        let fin = loop {
            let echeance = echeance_battement();
            tokio::select! {
                biased;
                res = &mut tache => break Fin::Tache(res),
                _ = arret_rx.wait_for(|d| *d) => break Fin::Arret,
                _ = tokio::time::sleep_until(echeance_demarrage.unwrap_or(debut)), if !demarre && echeance_demarrage.is_some() => {
                    // Constat et passage en `EnEchec` dans la même prise : un `pret()` arrivé ensuite
                    // (section sans point d'attente, autre thread) est refusé (D05B3-01).
                    let note = delai_depasse().to_string();
                    let trop_long = etat.send_if_modified(|i| {
                        i.sante.etat == EtatModule::Demarrage
                            && passer(i, EtatModule::EnEchec, &note)
                    });
                    if trop_long {
                        break Fin::DemarrageTropLong;
                    }
                    // Prêt à temps : la minuterie ne sert plus pour ce lancement.
                    demarre = true;
                }
                _ = tokio::time::sleep_until(echeance.unwrap_or(debut)), if echeance.is_some() => {
                    // Un battement a pu arriver pendant l'attente : on revérifie.
                    let reel = echeance_battement();
                    if reel.is_some_and(|e| Instant::now() >= e) {
                        break Fin::BattementManque;
                    }
                }
            }
        };
        if matches!(fin, Fin::Tache(_)) {
            vivant.store(false, Release);
        }
        let erreur = match fin {
            Fin::Tache(Ok(Ok(bilan))) => {
                finir(&etat, "fin normale", Some(bilan));
                break 'vie;
            }
            // Échec arrivé en même temps que la demande d'arrêt : c'est une erreur pendant l'arrêt.
            Fin::Tache(Ok(Err(e))) if *arret_rx.borrow() => {
                let bilan = bilan_incomplet(format!("erreur pendant l'arrêt : {e}"));
                finir(&etat, "arrêt demandé", Some(bilan));
                break 'vie;
            }
            Fin::Tache(Err(e)) if *arret_rx.borrow() => {
                let bilan =
                    bilan_incomplet(format!("erreur pendant l'arrêt : {}", texte_panique(&e)));
                finir(&etat, "arrêt demandé", Some(bilan));
                break 'vie;
            }
            Fin::Tache(Ok(Err(e))) => e,
            Fin::Tache(Err(e)) => ErreurModule::Transitoire(texte_panique(&e)),
            Fin::Arret => {
                etat.send_modify(|i| {
                    passer(i, EtatModule::EnArret, "arrêt demandé");
                });
                let bilan = match tokio::time::timeout(r.delai_arret, &mut tache).await {
                    Ok(Ok(Ok(b))) => b,
                    Ok(Ok(Err(e))) => bilan_incomplet(format!("erreur pendant l'arrêt : {e}")),
                    Ok(Err(e)) => {
                        bilan_incomplet(format!("erreur pendant l'arrêt : {}", texte_panique(&e)))
                    }
                    Err(_) => {
                        tache.abort();
                        let _ = (&mut tache).await;
                        bilan_incomplet("arrêt forcé".to_string())
                    }
                };
                // Pendant `delai_arret` les poignées marchent : le module finit son travail.
                vivant.store(false, Release);
                finir(&etat, "arrêt demandé", Some(bilan));
                break 'vie;
            }
            Fin::BattementManque => {
                tache.abort();
                let _ = (&mut tache).await;
                vivant.store(false, Release);
                ErreurModule::Transitoire("battement manqué".to_string())
            }
            Fin::DemarrageTropLong => {
                tache.abort();
                let _ = (&mut tache).await;
                vivant.store(false, Release);
                delai_depasse()
            }
        };

        // 3. Échec.
        eprintln!("[{}] {erreur}", r.instance);
        etat.send_modify(|i| {
            // Déjà `EnEchec` si le délai de démarrage est dépassé : sans effet alors.
            passer(i, EtatModule::EnEchec, &erreur.to_string());
            i.sante.derniere_erreur = Some(erreur.clone());
        });
        if !erreur.relancable() {
            finir(&etat, &erreur.to_string(), None);
            break;
        }
        let maintenant = Instant::now();
        echecs.push_back(maintenant);
        while echecs
            .front()
            .is_some_and(|t| maintenant.duration_since(*t) > r.fenetre_relances)
        {
            echecs.pop_front();
        }
        services.noter_relances(echecs.len());
        if echecs.len() > r.relances as usize {
            services.noter_quarantaine();
            etat.send_modify(|i| {
                passer(i, EtatModule::Quarantaine, "trop d'échecs dans la fenêtre");
                i.sante.raison = Some("quarantaine : trop d'échecs dans la fenêtre".to_string());
                i.fini = true;
            });
            break;
        }
        // Un module qui a tourné longtemps repart vite au prochain incident.
        if debut.elapsed() > MARCHE_LONGUE {
            attente = ATTENTE_INITIALE;
        }
        etat.send_modify(|i| {
            passer(i, EtatModule::Relance, "attente avant relance");
        });
        tokio::select! {
            biased;
            _ = arret_rx.wait_for(|d| *d) => {
                etat.send_modify(|i| {
                    passer(i, EtatModule::EnArret, "arrêt demandé");
                });
                finir(&etat, "arrêt demandé", None);
                break;
            }
            _ = tokio::time::sleep(attente) => {}
        }
        attente = (attente * 2).min(ATTENTE_MAX);
    }
    let sante = lecture.borrow().sante.clone();
    sante
}

fn delai_depasse() -> ErreurModule {
    ErreurModule::Permanente("délai de démarrage dépassé".to_string())
}

fn bilan_incomplet(resume: String) -> Bilan {
    Bilan {
        complet: false,
        resume,
    }
}

/// Termine la supervision : passe par `EnArret` si la transition existe, puis `Arrete`.
fn finir(etat: &watch::Sender<Interne>, raison: &str, bilan: Option<Bilan>) {
    etat.send_modify(|i| {
        passer(i, EtatModule::EnArret, raison);
        passer(i, EtatModule::Arrete, raison);
        i.sante.raison = Some(raison.to_string());
        if bilan.is_some() {
            i.sante.bilan = bilan;
        }
        i.fini = true;
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{adapter, point_entree};
    use std::future::{ready, Ready};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Mutex;
    use tokio::sync::{mpsc, Notify};

    fn reglages(relances: u32) -> Reglages {
        Reglages {
            instance: "test".to_string(),
            delai_arret: Duration::from_secs(5),
            delai_demarrage: None,
            battement_max: None,
            relances,
            fenetre_relances: Duration::from_secs(3600),
        }
    }

    fn bilan(resume: &str) -> Bilan {
        Bilan {
            complet: true,
            resume: resume.to_string(),
        }
    }

    /// Module qui se déclare prêt puis attend l'arrêt, et rend son bilan.
    fn module_sage() -> PointEntree {
        point_entree(|ctx| async move {
            ctx.pret();
            ctx.arret().await;
            Ok(bilan("propre"))
        })
    }

    static APPELS_FABRIQUE: AtomicUsize = AtomicUsize::new(0);
    static APPELS_CORPS: AtomicUsize = AtomicUsize::new(0);
    static APPELS_ERREUR: AtomicUsize = AtomicUsize::new(0);

    /// La fabrique panique au premier appel, puis renvoie Ok.
    fn fabrique_qui_panique() -> Ready<Result<(), String>> {
        if APPELS_FABRIQUE.fetch_add(1, Ordering::SeqCst) == 0 {
            panic!("panique dans la fabrique");
        }
        ready(Ok(()))
    }

    /// Le corps panique au premier appel, puis renvoie Ok.
    async fn corps_qui_panique() -> Result<(), String> {
        if APPELS_CORPS.fetch_add(1, Ordering::SeqCst) == 0 {
            panic!("panique dans le corps");
        }
        Ok(())
    }

    /// Le corps renvoie une erreur au premier appel, puis Ok.
    async fn corps_qui_echoue() -> Result<(), String> {
        if APPELS_ERREUR.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err("erreur au premier appel".into());
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn relance_apres_panique_de_la_fabrique() {
        let (_s, fin) = superviser(reglages(10), adapter(fabrique_qui_panique));
        let _ = fin.await;
        assert_eq!(APPELS_FABRIQUE.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn relance_apres_panique_du_corps() {
        let (_s, fin) = superviser(reglages(10), adapter(corps_qui_panique));
        let _ = fin.await;
        assert_eq!(APPELS_CORPS.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn relance_apres_erreur() {
        let debut = Instant::now();
        let (_s, fin) = superviser(reglages(10), adapter(corps_qui_echoue));
        let _ = fin.await;
        assert_eq!(APPELS_ERREUR.load(Ordering::SeqCst), 2);
        assert!(debut.elapsed() >= Duration::from_millis(100));
    }

    /// Le motif du README : un module supervisé capture un clone de l'émetteur et publie.
    #[tokio::test(start_paused = true)]
    async fn module_publie_dans_un_flux_capture() {
        let (tx, mut lecteur) = fluxrust_core::canal::<u32>(8);
        let entree = adapter(move || {
            let tx = tx.clone();
            async move {
                let _ = tx.send(7);
                Ok(())
            }
        });
        let (_s, fin) = superviser(reglages(10), entree);
        let _ = fin.await;
        assert_eq!(lecteur.recv().await, Ok(7));
    }

    /// Lance un module dont le corps reçoit son numéro d'appel (1, 2, …).
    /// Renvoie l'heure de chaque appel.
    async fn releve_des_appels<F, Fut>(corps: F) -> Vec<Instant>
    where
        F: Fn(usize) -> Fut + Clone + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<(), String>> + Send + 'static,
    {
        let heures = Arc::new(Mutex::new(Vec::<Instant>::new()));
        let vues = heures.clone();
        let entree = adapter(move || {
            let n = {
                let mut v = vues.lock().unwrap();
                v.push(Instant::now());
                v.len()
            };
            corps.clone()(n)
        });
        let (_s, fin) = superviser(reglages(u32::MAX), entree);
        let _ = fin.await;
        let releve = heures.lock().unwrap().clone();
        releve
    }

    /// Après une longue marche (plus de 60 s), le prochain incident repart à 100 ms,
    /// même si les échecs précédents avaient fait monter l'attente.
    #[tokio::test(start_paused = true)]
    async fn attente_repart_a_100ms_apres_une_longue_marche() {
        let heures = releve_des_appels(|n| async move {
            match n {
                // 3 échecs rapides : l'attente monte jusqu'à 800 ms.
                1..=3 => Err("panne rapide".to_string()),
                // Une longue marche de 61 s, puis un échec.
                4 => {
                    tokio::time::sleep(Duration::from_secs(61)).await;
                    Err("panne après 61 s".to_string())
                }
                _ => Ok(()),
            }
        })
        .await;
        assert_eq!(heures.len(), 5);
        // Entre la fin de l'appel 4 (début + 61 s) et le début de l'appel 5 : 100 ms.
        assert_eq!(
            heures[4] - heures[3] - Duration::from_secs(61),
            Duration::from_millis(100)
        );
    }

    /// Les échecs rapides doublent l'attente, puis elle plafonne à 30 s.
    #[tokio::test(start_paused = true)]
    async fn attente_plafonnee_a_30s() {
        let heures = releve_des_appels(|n| async move {
            if n <= 11 {
                Err("panne rapide".to_string())
            } else {
                Ok(())
            }
        })
        .await;
        assert_eq!(heures.len(), 12);
        // Attentes : 100, 200, 400… ms ; après l'appel 9 : 25,6 s ; ensuite plafond à 30 s.
        assert_eq!(heures[9] - heures[8], Duration::from_millis(25_600));
        assert_eq!(heures[10] - heures[9], Duration::from_secs(30));
        assert_eq!(heures[11] - heures[10], Duration::from_secs(30));
    }

    #[tokio::test(start_paused = true)]
    async fn pret_fait_passer_en_marche() {
        let go = Arc::new(Notify::new());
        let go2 = go.clone();
        let entree = point_entree(move |ctx| {
            let go = go2.clone();
            async move {
                go.notified().await;
                ctx.pret();
                ctx.arret().await;
                Ok(bilan("ok"))
            }
        });
        let (suivi, fin) = superviser(reglages(10), entree);
        assert!(suivi.attendre(EtatModule::Demarrage).await);
        go.notify_one();
        assert!(suivi.attendre(EtatModule::EnMarche).await);
        suivi.demander_arret();
        let sante = fin.await.unwrap();
        assert_eq!(sante.etat, EtatModule::Arrete);
    }

    #[tokio::test(start_paused = true)]
    async fn degrade_puis_retabli() {
        let go = Arc::new(Notify::new());
        let go2 = go.clone();
        let entree = point_entree(move |ctx| {
            let go = go2.clone();
            async move {
                ctx.pret();
                go.notified().await;
                ctx.degrade("capteur muet");
                go.notified().await;
                ctx.retabli();
                ctx.arret().await;
                Ok(bilan("ok"))
            }
        });
        let (suivi, fin) = superviser(reglages(10), entree);
        assert!(suivi.attendre(EtatModule::EnMarche).await);
        go.notify_one();
        assert!(suivi.attendre(EtatModule::Degrade).await);
        assert_eq!(suivi.sante().raison.as_deref(), Some("capteur muet"));
        go.notify_one();
        // Dégradé puis rétabli : on attend le retour en marche après le passage par Degrade.
        tokio::task::yield_now().await;
        assert!(suivi.attendre(EtatModule::EnMarche).await);
        assert_eq!(suivi.sante().raison, None);
        suivi.demander_arret();
        let sante = fin.await.unwrap();
        let vers: Vec<_> = sante.historique.iter().map(|t| t.vers).collect();
        assert_eq!(
            vers,
            [
                EtatModule::Demarrage,
                EtatModule::EnMarche,
                EtatModule::Degrade,
                EtatModule::EnMarche,
                EtatModule::EnArret,
                EtatModule::Arrete
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn ok_avant_pret_est_un_arret_normal() {
        let entree = point_entree(|_ctx| async { Ok(bilan("fait")) });
        let (_s, fin) = superviser(reglages(10), entree);
        let sante = fin.await.unwrap();
        assert_eq!(sante.etat, EtatModule::Arrete);
        assert_eq!(sante.lancements, 1);
        assert_eq!(sante.bilan, Some(bilan("fait")));
    }

    #[tokio::test(start_paused = true)]
    async fn erreur_permanente_n_est_pas_relancee() {
        for e in [
            ErreurModule::Permanente("disque absent".into()),
            ErreurModule::Configuration("réglage faux".into()),
        ] {
            let e2 = e.clone();
            let entree = point_entree(move |_ctx| {
                let e = e2.clone();
                async move { Err(e) }
            });
            let (_s, fin) = superviser(reglages(10), entree);
            let sante = fin.await.unwrap();
            assert_eq!(sante.lancements, 1);
            assert_eq!(sante.etat, EtatModule::Arrete);
            assert_eq!(sante.derniere_erreur, Some(e.clone()));
            assert_eq!(sante.raison, Some(e.to_string()));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn erreurs_relancables_sont_relancees() {
        for e in [
            ErreurModule::Transitoire("a".into()),
            ErreurModule::Dependance("b".into()),
            ErreurModule::Ressource("c".into()),
        ] {
            let appels = Arc::new(AtomicUsize::new(0));
            let entree = point_entree(move |_ctx| {
                let e = e.clone();
                let n = appels.fetch_add(1, Ordering::SeqCst);
                async move {
                    if n == 0 {
                        Err(e)
                    } else {
                        Ok(bilan("ok"))
                    }
                }
            });
            let (_s, fin) = superviser(reglages(10), entree);
            let sante = fin.await.unwrap();
            assert_eq!(sante.lancements, 2);
            assert_eq!(sante.etat, EtatModule::Arrete);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn arret_cooperatif_rend_le_bilan_du_module() {
        let (suivi, fin) = superviser(reglages(10), module_sage());
        assert!(suivi.attendre(EtatModule::EnMarche).await);
        suivi.demander_arret();
        let sante = fin.await.unwrap();
        assert_eq!(sante.etat, EtatModule::Arrete);
        assert_eq!(sante.bilan, Some(bilan("propre")));
    }

    #[tokio::test(start_paused = true)]
    async fn arret_force_apres_le_delai() {
        let entree = point_entree(|ctx| async move {
            ctx.pret();
            tokio::time::sleep(Duration::from_secs(3600)).await;
            Ok(bilan("jamais"))
        });
        let (suivi, fin) = superviser(reglages(10), entree);
        assert!(suivi.attendre(EtatModule::EnMarche).await);
        let debut = Instant::now();
        suivi.demander_arret();
        let sante = fin.await.unwrap();
        assert_eq!(debut.elapsed(), Duration::from_secs(5));
        assert_eq!(sante.etat, EtatModule::Arrete);
        assert_eq!(
            sante.bilan,
            Some(Bilan {
                complet: false,
                resume: "arrêt forcé".to_string()
            })
        );
    }

    #[tokio::test(start_paused = true)]
    async fn arret_pendant_l_attente_de_relance() {
        let entree = point_entree(|_ctx| async { Err(ErreurModule::Transitoire("panne".into())) });
        let (suivi, fin) = superviser(reglages(10), entree);
        assert!(suivi.attendre(EtatModule::Relance).await);
        suivi.demander_arret();
        let sante = fin.await.unwrap();
        assert_eq!(sante.lancements, 1);
        assert_eq!(sante.etat, EtatModule::Arrete);
    }

    #[tokio::test(start_paused = true)]
    async fn panique_pendant_l_arret() {
        let entree = point_entree(|ctx| async move {
            ctx.pret();
            ctx.arret().await;
            panic!("panique pendant l'arrêt");
        });
        let (suivi, fin) = superviser(reglages(10), entree);
        assert!(suivi.attendre(EtatModule::EnMarche).await);
        suivi.demander_arret();
        let sante = fin.await.unwrap();
        assert_eq!(sante.etat, EtatModule::Arrete);
        assert!(sante.bilan.is_some_and(|b| !b.complet));
    }

    #[tokio::test(start_paused = true)]
    async fn battement_manque_est_une_defaillance() {
        let appels = Arc::new(AtomicUsize::new(0));
        let entree = point_entree(move |ctx| {
            let n = appels.fetch_add(1, Ordering::SeqCst);
            async move {
                if n == 0 {
                    ctx.pret();
                    tokio::time::sleep(Duration::from_secs(3600)).await;
                }
                Ok(bilan("ok"))
            }
        });
        let mut r = reglages(10);
        r.battement_max = Some(Duration::from_secs(10));
        let debut = Instant::now();
        let (_s, fin) = superviser(r, entree);
        let sante = fin.await.unwrap();
        assert_eq!(sante.lancements, 2);
        let echec = sante
            .historique
            .iter()
            .find(|t| t.vers == EtatModule::EnEchec)
            .unwrap();
        assert_eq!(echec.quand, debut + Duration::from_secs(10));
        assert_eq!(
            sante.derniere_erreur,
            Some(ErreurModule::Transitoire("battement manqué".into()))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn battement_regulier_ne_declenche_rien() {
        let entree = point_entree(|ctx| async move {
            ctx.pret();
            for _ in 0..100 {
                tokio::time::sleep(Duration::from_secs(5)).await;
                ctx.battement();
            }
            Ok(bilan("ok"))
        });
        let mut r = reglages(10);
        r.battement_max = Some(Duration::from_secs(10));
        let (_s, fin) = superviser(r, entree);
        let sante = fin.await.unwrap();
        assert_eq!(sante.lancements, 1);
        assert!(sante
            .historique
            .iter()
            .all(|t| t.vers != EtatModule::EnEchec));
    }

    fn toujours_en_echec() -> PointEntree {
        point_entree(|_ctx| async { Err(ErreurModule::Transitoire("panne".into())) })
    }

    #[tokio::test(start_paused = true)]
    async fn quarantaine_apres_trop_d_echecs() {
        let (suivi, fin) = superviser(reglages(2), toujours_en_echec());
        let sante = fin.await.unwrap();
        assert_eq!(sante.etat, EtatModule::Quarantaine);
        assert_eq!(sante.lancements, 3);
        tokio::time::sleep(Duration::from_secs(600)).await;
        assert_eq!(suivi.sante().lancements, 3);
    }

    #[tokio::test(start_paused = true)]
    async fn echecs_hors_fenetre_ne_comptent_pas() {
        let appels = Arc::new(AtomicUsize::new(0));
        let entree = point_entree(move |_ctx| {
            let n = appels.fetch_add(1, Ordering::SeqCst);
            async move {
                if n < 6 {
                    Err(ErreurModule::Transitoire("panne".into()))
                } else {
                    Ok(bilan("ok"))
                }
            }
        });
        // Les attentes (100 ms, 200 ms…) dépassent la fenêtre de 50 ms.
        let mut r = reglages(1);
        r.fenetre_relances = Duration::from_millis(50);
        let (_s, fin) = superviser(r, entree);
        let sante = fin.await.unwrap();
        assert_eq!(sante.lancements, 7);
        assert_eq!(sante.etat, EtatModule::Arrete);
    }

    #[tokio::test(start_paused = true)]
    async fn lever_quarantaine_rend_arrete() {
        let (suivi, fin) = superviser(reglages(0), toujours_en_echec());
        assert!(suivi.attendre(EtatModule::Quarantaine).await);
        let _ = fin.await;
        assert!(suivi.lever_quarantaine());
        assert_eq!(suivi.etat(), EtatModule::Arrete);
        assert!(!suivi.lever_quarantaine());

        let (suivi, fin) = superviser(reglages(10), module_sage());
        assert!(suivi.attendre(EtatModule::EnMarche).await);
        assert!(!suivi.lever_quarantaine());
        suivi.demander_arret();
        let _ = fin.await;
    }

    #[tokio::test(start_paused = true)]
    async fn historique_est_borne() {
        let appels = Arc::new(AtomicUsize::new(0));
        let entree = point_entree(move |_ctx| {
            let n = appels.fetch_add(1, Ordering::SeqCst);
            async move {
                if n < 20 {
                    Err(ErreurModule::Transitoire("panne".into()))
                } else {
                    Ok(bilan("ok"))
                }
            }
        });
        let (_s, fin) = superviser(reglages(1000), entree);
        let sante = fin.await.unwrap();
        assert_eq!(sante.historique.len(), HISTORIQUE_MAX);
        assert_eq!(
            sante.historique.last().map(|t| t.vers),
            Some(EtatModule::Arrete)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn contexte_d_un_ancien_lancement_est_sans_effet() {
        let ancien: Arc<Mutex<Option<ModuleContext>>> = Arc::new(Mutex::new(None));
        let signal = Arc::new(Notify::new());
        let (a, s) = (ancien.clone(), signal.clone());
        let entree = point_entree(move |ctx| {
            let (a, s) = (a.clone(), s.clone());
            async move {
                let vieux = a.lock().unwrap().take();
                match vieux {
                    None => {
                        *a.lock().unwrap() = Some(ctx);
                        Err(ErreurModule::Transitoire("premier lancement".into()))
                    }
                    Some(vieux) => {
                        vieux.pret();
                        s.notify_one();
                        tokio::time::sleep(Duration::from_secs(3600)).await;
                        Ok(bilan("jamais"))
                    }
                }
            }
        });
        let (suivi, fin) = superviser(reglages(10), entree);
        signal.notified().await;
        assert_eq!(suivi.etat(), EtatModule::Demarrage);
        suivi.demander_arret();
        let _ = fin.await;
    }

    #[tokio::test(start_paused = true)]
    async fn panique_d_un_module_ne_touche_pas_l_autre() {
        let appels = Arc::new(AtomicUsize::new(0));
        let fragile = point_entree(move |_ctx| {
            let n = appels.fetch_add(1, Ordering::SeqCst);
            async move {
                if n == 0 {
                    panic!("panique du module fragile");
                }
                Ok(bilan("ok"))
            }
        });
        let (_sa, fin_a) = superviser(reglages(10), fragile);
        let (sb, fin_b) = superviser(reglages(10), module_sage());
        assert_eq!(fin_a.await.unwrap().lancements, 2);
        assert_eq!(sb.sante().lancements, 1);
        assert_eq!(sb.etat(), EtatModule::EnMarche);
        sb.demander_arret();
        let _ = fin_b.await;
    }

    #[tokio::test(start_paused = true)]
    async fn adaptateur_garde_le_comportement_ancien() {
        let (_s, fin) = superviser(reglages(10), adapter(|| async { Ok(()) }));
        let sante = fin.await.unwrap();
        assert_eq!((sante.lancements, sante.etat), (1, EtatModule::Arrete));
        assert_eq!(sante.bilan, Some(bilan("")));

        let appels = Arc::new(AtomicUsize::new(0));
        let entree = adapter(move || {
            let n = appels.fetch_add(1, Ordering::SeqCst);
            async move {
                if n == 0 {
                    Err("panne".to_string())
                } else {
                    Ok(())
                }
            }
        });
        let (_s, fin) = superviser(reglages(10), entree);
        assert_eq!(fin.await.unwrap().lancements, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn attendre_un_rend_faux_si_la_supervision_finit() {
        let (suivi, fin) = superviser(reglages(10), adapter(|| async { Ok(()) }));
        let _ = fin.await;
        assert!(
            !suivi
                .attendre_un(&[EtatModule::Quarantaine, EtatModule::Degrade])
                .await
        );
        assert!(suivi.attendre_un(&[EtatModule::Arrete]).await);
    }

    #[tokio::test(start_paused = true)]
    async fn attendre_la_fin_se_termine() {
        let (suivi, fin) = superviser(reglages(10), module_sage());
        assert!(suivi.attendre(EtatModule::EnMarche).await);
        suivi.demander_arret();
        suivi.attendre_la_fin().await;
        assert_eq!(suivi.etat(), EtatModule::Arrete);
        let _ = fin.await;
        // Déjà finie : rend aussitôt.
        suivi.attendre_la_fin().await;
    }

    #[tokio::test(start_paused = true)]
    async fn raison_remise_a_zero_au_lancement() {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<()>(1);
        let appels = Arc::new(AtomicUsize::new(0));
        let entree = point_entree(move |ctx| {
            let n = appels.fetch_add(1, Ordering::SeqCst);
            let tx = tx.clone();
            async move {
                if n == 0 {
                    ctx.pret();
                    ctx.degrade("capteur muet");
                    return Err(ErreurModule::Transitoire("panne".to_string()));
                }
                // Second lancement : la raison du premier ne doit plus se lire.
                let _ = tx.send(()).await;
                ctx.arret().await;
                Ok(bilan("ok"))
            }
        });
        let (suivi, fin) = superviser(reglages(10), entree);
        assert!(rx.recv().await.is_some());
        let sante = suivi.sante();
        assert_eq!(sante.lancements, 2);
        assert_eq!(sante.raison, None);
        assert!(sante
            .historique
            .iter()
            .any(|t| t.vers == EtatModule::Degrade));
        suivi.demander_arret();
        let _ = fin.await;
    }

    /// Régression A7b : un battement énorme ne fait pas paniquer la supervision.
    #[tokio::test(start_paused = true)]
    async fn battement_enorme_ne_fait_pas_paniquer_la_supervision() {
        let r = Reglages {
            battement_max: Some(Duration::MAX),
            ..reglages(0)
        };
        let (s, fin) = superviser(r, module_sage());
        assert!(s.attendre(EtatModule::EnMarche).await);
        tokio::time::sleep(Duration::from_secs(3600)).await;
        assert_eq!(s.etat(), EtatModule::EnMarche);
        s.demander_arret();
        let sante = fin.await.expect("la supervision ne panique pas");
        assert_eq!(sante.etat, EtatModule::Arrete);
        assert!(sante.bilan.is_some_and(|b| b.complet));
    }

    // --- D-05b3 : délai de démarrage et deux causes de `Degrade` ---

    fn avec_delai(relances: u32, delai: Option<Duration>) -> Reglages {
        Reglages {
            delai_demarrage: delai,
            ..reglages(relances)
        }
    }

    /// N'appelle jamais `pret()` ; un témoin compte les tours de son corps.
    fn muet(temoin: Arc<AtomicUsize>) -> PointEntree {
        point_entree(move |_ctx| {
            let temoin = temoin.clone();
            async move {
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    temoin.fetch_add(1, Ordering::SeqCst);
                }
            }
        })
    }

    fn vers(s: &Sante) -> Vec<EtatModule> {
        s.historique.iter().map(|t| t.vers).collect()
    }

    /// Le module envoie son contexte au test puis attend `fin` ; il échoue si `echec` est levé.
    fn module_a_contexte(
        tx: mpsc::UnboundedSender<ModuleContext>,
        fin: Arc<Notify>,
        echec: Arc<AtomicBool>,
    ) -> PointEntree {
        point_entree(move |ctx| {
            let (tx, fin, echec) = (tx.clone(), fin.clone(), echec.clone());
            async move {
                let _ = tx.send(ctx);
                fin.notified().await;
                if echec.load(Ordering::SeqCst) {
                    return Err(ErreurModule::Transitoire("panne".into()));
                }
                Ok(bilan("propre"))
            }
        })
    }

    struct Banc {
        suivi: Suivi,
        fin: JoinHandle<Sante>,
        contextes: mpsc::UnboundedReceiver<ModuleContext>,
        arret_module: Arc<Notify>,
        echec: Arc<AtomicBool>,
    }

    fn banc(r: Reglages) -> Banc {
        let (tx, contextes) = mpsc::unbounded_channel();
        let arret_module = Arc::new(Notify::new());
        let echec = Arc::new(AtomicBool::new(false));
        let (suivi, fin) = superviser(
            r,
            module_a_contexte(tx, arret_module.clone(), echec.clone()),
        );
        Banc {
            suivi,
            fin,
            contextes,
            arret_module,
            echec,
        }
    }

    impl Banc {
        async fn contexte(&mut self) -> ModuleContext {
            self.contextes.recv().await.unwrap()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn delai_de_demarrage_depasse_arrete_le_module() {
        let temoin = Arc::new(AtomicUsize::new(0));
        let debut = Instant::now();
        let (s, fin) = superviser(
            avec_delai(5, Some(Duration::from_secs(10))),
            muet(temoin.clone()),
        );
        tokio::time::sleep(Duration::from_millis(9_999)).await;
        assert_eq!(s.etat(), EtatModule::Demarrage);
        let sante = fin.await.unwrap();
        assert_eq!(debut.elapsed(), Duration::from_secs(10));
        assert_eq!(sante.etat, EtatModule::Arrete);
        assert_eq!(
            vers(&sante),
            [
                EtatModule::Demarrage,
                EtatModule::EnEchec,
                EtatModule::Arrete
            ]
        );
        assert!(sante
            .raison
            .as_deref()
            .is_some_and(|r| r.contains("délai de démarrage dépassé")));
        assert_eq!(sante.lancements, 1);
        assert_eq!(sante.bilan, None);
        let vu = temoin.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(
            temoin.load(Ordering::SeqCst),
            vu,
            "la tâche est interrompue"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn pret_avant_le_delai_desarme_la_minuterie() {
        let entree = point_entree(|ctx| async move {
            tokio::time::sleep(Duration::from_secs(9)).await;
            ctx.pret();
            ctx.arret().await;
            Ok(bilan("propre"))
        });
        let (s, fin) = superviser(avec_delai(5, Some(Duration::from_secs(10))), entree);
        tokio::time::sleep(Duration::from_secs(3600)).await;
        assert_eq!(s.etat(), EtatModule::EnMarche);
        s.demander_arret();
        assert_eq!(fin.await.unwrap().lancements, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn delai_s_applique_a_chaque_lancement() {
        let appels = Arc::new(AtomicUsize::new(0));
        let entree = point_entree(move |ctx| {
            let appels = appels.clone();
            async move {
                if appels.fetch_add(1, Ordering::SeqCst) == 0 {
                    ctx.pret();
                    return Err(ErreurModule::Transitoire("panne".into()));
                }
                ctx.arret().await;
                Ok(bilan("propre"))
            }
        });
        let debut = Instant::now();
        let (_s, fin) = superviser(avec_delai(5, Some(Duration::from_secs(10))), entree);
        let sante = fin.await.unwrap();
        assert_eq!(sante.lancements, 2);
        assert_eq!(sante.etat, EtatModule::Arrete);
        // Attente initiale de relance (100 ms), puis le délai compté depuis le second lancement.
        assert_eq!(debut.elapsed(), Duration::from_millis(10_100));
    }

    #[tokio::test(start_paused = true)]
    async fn sans_delai_aucune_limite() {
        let (s, fin) = superviser(avec_delai(5, None), muet(Arc::new(AtomicUsize::new(0))));
        tokio::time::sleep(Duration::from_secs(3600)).await;
        assert_eq!(s.etat(), EtatModule::Demarrage);
        s.demander_arret();
        assert!(fin.await.unwrap().bilan.is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn delai_de_demarrage_enorme_ne_deborde_pas() {
        let (s, fin) = superviser(
            avec_delai(5, Some(Duration::MAX)),
            muet(Arc::new(AtomicUsize::new(0))),
        );
        tokio::time::sleep(Duration::from_secs(3600)).await;
        assert_eq!(s.etat(), EtatModule::Demarrage);
        s.demander_arret();
        assert!(fin.await.unwrap().bilan.is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn delai_et_battement_au_meme_instant_le_delai_gagne() {
        let r = Reglages {
            battement_max: Some(Duration::from_secs(10)),
            ..avec_delai(5, Some(Duration::from_secs(10)))
        };
        let (_s, fin) = superviser(r, muet(Arc::new(AtomicUsize::new(0))));
        let sante = fin.await.unwrap();
        assert_eq!(sante.etat, EtatModule::Arrete);
        assert_eq!(sante.lancements, 1);
        assert!(sante
            .raison
            .as_deref()
            .is_some_and(|r| r.contains("délai de démarrage dépassé")));
    }

    #[tokio::test(start_paused = true)]
    async fn arret_demande_avant_le_delai_reste_un_arret() {
        let entree = point_entree(|ctx| async move {
            ctx.arret().await;
            Ok(bilan("propre"))
        });
        let (s, fin) = superviser(avec_delai(5, Some(Duration::from_secs(10))), entree);
        tokio::time::sleep(Duration::from_secs(1)).await;
        s.demander_arret();
        let sante = fin.await.unwrap();
        assert_eq!(sante.bilan, Some(bilan("propre")));
        assert_eq!(sante.lancements, 1);
        assert!(sante.derniere_erreur.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn prerequis_tombe_degrade_puis_retablit() {
        let mut b = banc(reglages(5));
        b.contexte().await.pret();
        b.suivi.signaler_prerequis("p", true);
        assert_eq!(b.suivi.etat(), EtatModule::Degrade);
        assert_eq!(
            b.suivi.sante().raison.as_deref(),
            Some("prérequis tombé : p")
        );
        b.suivi.signaler_prerequis("p", true);
        b.suivi.signaler_prerequis("p", false);
        b.suivi.signaler_prerequis("p", false);
        let sante = b.suivi.sante();
        assert_eq!(sante.etat, EtatModule::EnMarche);
        assert_eq!(sante.raison, None);
        assert_eq!(
            vers(&sante),
            [
                EtatModule::Demarrage,
                EtatModule::EnMarche,
                EtatModule::Degrade,
                EtatModule::EnMarche
            ]
        );
        b.arret_module.notify_one();
    }

    #[tokio::test(start_paused = true)]
    async fn retabli_du_module_n_efface_pas_un_prerequis_tombe() {
        let mut b = banc(reglages(5));
        let ctx = b.contexte().await;
        ctx.pret();
        b.suivi.signaler_prerequis("p", true);
        ctx.retabli();
        assert_eq!(b.suivi.etat(), EtatModule::Degrade);
        b.suivi.signaler_prerequis("p", false);
        assert_eq!(b.suivi.etat(), EtatModule::EnMarche);
        b.arret_module.notify_one();
    }

    #[tokio::test(start_paused = true)]
    async fn prerequis_revenu_n_efface_pas_la_degradation_du_module() {
        let mut b = banc(reglages(5));
        let ctx = b.contexte().await;
        ctx.pret();
        ctx.degrade("x");
        b.suivi.signaler_prerequis("p", true);
        b.suivi.signaler_prerequis("p", false);
        let sante = b.suivi.sante();
        assert_eq!(sante.etat, EtatModule::Degrade);
        assert_eq!(sante.raison.as_deref(), Some("x"));
        ctx.retabli();
        assert_eq!(b.suivi.etat(), EtatModule::EnMarche);
        b.arret_module.notify_one();
    }

    #[tokio::test(start_paused = true)]
    async fn prerequis_tombe_avant_pret_degrade_des_pret() {
        let mut b = banc(reglages(5));
        let ctx = b.contexte().await;
        b.suivi.signaler_prerequis("p", true);
        let avant = b.suivi.sante();
        assert_eq!(avant.etat, EtatModule::Demarrage);
        assert_eq!(vers(&avant), [EtatModule::Demarrage]);
        ctx.pret();
        let sante = b.suivi.sante();
        assert_eq!(
            vers(&sante),
            [
                EtatModule::Demarrage,
                EtatModule::EnMarche,
                EtatModule::Degrade
            ]
        );
        assert_eq!(sante.raison.as_deref(), Some("prérequis tombé : p"));
        b.arret_module.notify_one();
    }

    #[tokio::test(start_paused = true)]
    async fn prerequis_tombe_survit_a_la_relance_du_dependant() {
        let mut b = banc(reglages(5));
        let ctx = b.contexte().await;
        ctx.pret();
        ctx.degrade("avant");
        b.suivi.signaler_prerequis("p", true);
        b.echec.store(true, Ordering::SeqCst);
        b.arret_module.notify_one();
        let ctx2 = b.contexte().await;
        b.echec.store(false, Ordering::SeqCst);
        ctx2.pret();
        let sante = b.suivi.sante();
        assert_eq!(sante.lancements, 2);
        assert_eq!(sante.etat, EtatModule::Degrade);
        assert_eq!(sante.raison.as_deref(), Some("prérequis tombé : p"));
        b.arret_module.notify_one();
    }

    #[tokio::test(start_paused = true)]
    async fn signalement_hors_marche_est_sans_transition() {
        // `Relance`
        let mut b = banc(reglages(5));
        b.contexte().await;
        b.echec.store(true, Ordering::SeqCst);
        b.arret_module.notify_one();
        assert!(b.suivi.attendre(EtatModule::Relance).await);
        let avant = b.suivi.sante().historique.len();
        b.suivi.signaler_prerequis("p", true);
        assert_eq!(b.suivi.etat(), EtatModule::Relance);
        assert_eq!(b.suivi.sante().historique.len(), avant);
        b.suivi.demander_arret();
        b.fin.await.unwrap();

        // `Quarantaine`
        let mut b = banc(reglages(0));
        b.contexte().await;
        b.echec.store(true, Ordering::SeqCst);
        b.arret_module.notify_one();
        assert!(b.suivi.attendre(EtatModule::Quarantaine).await);
        let avant = b.suivi.sante().historique.len();
        b.suivi.signaler_prerequis("p", true);
        assert_eq!(b.suivi.etat(), EtatModule::Quarantaine);
        assert_eq!(b.suivi.sante().historique.len(), avant);

        // `Arrete`
        let mut b = banc(reglages(5));
        b.contexte().await;
        b.arret_module.notify_one();
        let sante = b.fin.await.unwrap();
        b.suivi.signaler_prerequis("p", true);
        assert_eq!(b.suivi.etat(), EtatModule::Arrete);
        assert_eq!(b.suivi.sante().historique.len(), sante.historique.len());
    }
}
