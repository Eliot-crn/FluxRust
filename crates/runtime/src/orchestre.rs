//! Orchestre : lance plusieurs modules, chacun dès que ses propres prérequis sont en marche, et les
//! arrête dans l'ordre inverse du plan.

use crate::contexte::{tables, Compteurs, Services};
use crate::superviseur::superviser_avec;
use crate::{
    lien_memoire, lien_virtuel, verifier, Assemblage, CompteursModule, ErreurLien, ErreurRegistre,
    EtatModule, Fabric, Inscription, Lien, Plan, PointEntree, Reglages, ReglagesLien,
    ReglagesLienVirtuel, Sante, Suivi,
};
use fluxrust_core::IdBus;
use std::path::PathBuf;
use std::sync::{Arc, Weak};
use tokio::sync::watch;
use tokio::task::JoinHandle;

const RAISON_ARRET: &str = "arrêt demandé avant le lancement";

/// Un module à lancer : son inscription, son point d'entrée et sa configuration.
pub struct ModuleALancer {
    pub inscription: Inscription,
    pub entree: PointEntree,
    /// Configuration de cette instance : (clé, valeur). Lue par `ctx.config` si `config.lire` est déclaré.
    pub config: Vec<(String, String)>,
}

/// État d'un module vu de l'orchestre.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EtatLancement {
    pub instance: String,
    /// `None` tant que le module n'a pas été lancé.
    pub sante: Option<Sante>,
    /// Pourquoi il n'est pas lancé : en attente de ses prérequis (provisoire), prérequis non prêt,
    /// ou arrêt demandé avant son tour.
    pub non_lance: Option<String>,
}

/// Place d'un module dans le suivi partagé entre le lanceur et l'orchestre.
#[derive(Clone)]
enum Poste {
    Attente,
    Lance(Suivi),
    Ecarte(String),
}

/// Modules lancés, triés par place dans le plan : (place dans le plan, supervision).
type Lances = Vec<(usize, JoinHandle<Sante>)>;

/// Un espace de stockage et son dossier. Le dossier est rendu tel quel par `ModuleContext::stockage` :
/// le runtime ne le crée ni ne le lit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Espace {
    pub nom: String,
    pub dossier: PathBuf,
}

/// Nature d'un lien, choisie par l'assemblage. Le module ne la voit pas (MOD-32).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GenreLien {
    Memoire(ReglagesLien),
    Virtuel {
        graine: u64,
        reglages: ReglagesLienVirtuel,
    },
}

impl GenreLien {
    /// Messages en file par sens : la part de `file_entree` d'une extrémité qui lit.
    pub(crate) fn capacite(&self) -> usize {
        match self {
            Self::Memoire(r) => r.capacite,
            Self::Virtuel { reglages, .. } => reglages.lien.capacite,
        }
    }

    pub(crate) fn paire(&self, nom: &str) -> Result<(Lien, Lien), ErreurLien> {
        match self {
            Self::Memoire(r) => lien_memoire(*r),
            Self::Virtuel { graine, reglages } => lien_virtuel(nom, *graine, *reglages),
        }
    }
}

/// Réglages du lien `<instance du fournisseur>.<nom du lien>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LienAssemble {
    pub ressource: String,
    pub genre: GenreLien,
}

/// Ce que l'assemblage confie à l'orchestre. Aucune valeur par défaut.
pub struct Ressources {
    /// Les bus. `None` : aucun bus. L'appelant garde son propre `Arc` pour arrêter la `Fabric`
    /// après l'orchestre.
    pub fabric: Option<Arc<Fabric>>,
    pub espaces: Vec<Espace>,
    /// Un réglage par lien consommé. Les mêmes réglages servent à chaque paire de ce lien.
    pub liens: Vec<LienAssemble>,
}

/// Lance et arrête un ensemble de modules. Si l'orchestre est lâché sans `arreter`, les supervisions
/// déjà lancées continuent et plus aucun module n'est lancé ; `arreter` est la seule fin propre.
/// Les veilleurs de prérequis sortent alors aussi : l'émetteur de l'arrêt a disparu.
/// Les contextes ne tiennent qu'un `Weak` de la `Fabric` : une fois l'orchestre lâché et l'`Arc` de
/// l'appelant lâché, toute nouvelle demande de poignée rend `Fermee` ; les poignées déjà obtenues
/// continuent.
pub struct Orchestre {
    /// Instances dans l'ordre du plan.
    instances: Vec<String>,
    postes: watch::Receiver<Vec<Poste>>,
    arret: watch::Sender<bool>,
    lanceur: JoinHandle<(Lances, Vec<JoinHandle<()>>)>,
    /// Seul `Arc` fort de l'orchestre sur la `Fabric`, lâché par `arreter`.
    fabric: Option<Arc<Fabric>>,
    /// Compteurs de chaque instance (même `Arc` que dans son contexte).
    compteurs: Vec<(String, Arc<Compteurs>)>,
}

impl Orchestre {
    /// Vérifie l'assemblage. En cas d'erreur, rien n'est lancé. Sinon rend aussitôt : les lancements
    /// se font en tâche de fond, chaque module dès que ses prérequis sont en marche. À appeler dans un
    /// runtime tokio.
    /// Les noms de bus sont ceux de la `Fabric`.
    pub fn demarrer(
        ressources: Ressources,
        modules: Vec<ModuleALancer>,
    ) -> Result<Self, ErreurRegistre> {
        let Ressources {
            fabric,
            espaces,
            liens,
        } = ressources;
        let bus = fabric
            .as_deref()
            .map(|f| {
                (0..=u16::MAX)
                    .map_while(|n| f.nom(IdBus::new(n)).map(|nom| nom.as_str().to_string()))
                    .collect()
            })
            .unwrap_or_default();
        let plan = verifier(&Assemblage {
            bus,
            espaces: espaces.iter().map(|e| e.nom.clone()).collect(),
            inscriptions: modules.iter().map(|m| m.inscription.clone()).collect(),
        })?;
        let consommes = consommes(&plan, &modules);
        controler(&consommes, &liens, &espaces)?;
        // Une case par (lien consommé, consommateur) ; `controler` a vérifié que chaque lien a son réglage.
        let mut cases: Vec<(String, String, GenreLien)> = Vec::new();
        for (ressource, instance, _) in &consommes {
            let genre = liens.iter().find(|l| l.ressource == *ressource);
            let deja = cases
                .iter()
                .any(|(r, i, _)| r == ressource && i == instance);
            if let (Some(l), false) = (genre, deja) {
                cases.push((ressource.clone(), instance.to_string(), l.genre));
            }
        }
        let tables = tables(cases);
        let espaces: Arc<[Espace]> = Arc::from(espaces);
        // `qui` : rang de l'inscription plus un (0 est laissé au code hors module).
        let compteurs: Vec<Arc<Compteurs>> = modules
            .iter()
            .map(|m| Arc::new(Compteurs::nouveau(&m.inscription.manifeste.budgets)))
            .collect();
        let services: Vec<Services> = modules
            .iter()
            .enumerate()
            .map(|(i, m)| {
                Services::nouveau(
                    m.inscription.manifeste.besoins,
                    Arc::from(plan.droits.get(i).cloned().unwrap_or_default()),
                    fabric.as_ref().map_or_else(Weak::new, Arc::downgrade),
                    i as u64 + 1,
                    compteurs[i].clone(),
                )
                .avec_b2(
                    tables.clone(),
                    m.inscription.manifeste.fournit,
                    espaces.clone(),
                    Arc::from(m.config.clone()),
                )
            })
            .collect();
        let compteurs = modules
            .iter()
            .zip(compteurs)
            .map(|(m, c)| (m.inscription.instance.clone(), c))
            .collect();
        let instances = plan
            .ordre
            .iter()
            .map(|&i| modules[i].inscription.instance.clone())
            .collect();
        let (postes_tx, postes) = watch::channel(vec![Poste::Attente; modules.len()]);
        let (arret, arret_rx) = watch::channel(false);
        let lanceur = tokio::spawn(lancer(
            plan.ordre,
            plan.prerequis,
            modules,
            services,
            postes_tx,
            arret_rx,
        ));
        Ok(Self {
            instances,
            postes,
            arret,
            lanceur,
            fabric,
            compteurs,
        })
    }

    /// Compteurs d'un module, lancé ou non. Réservé à l'assemblage : un module n'a pas l'orchestre.
    pub fn compteurs(&self, instance: &str) -> Option<CompteursModule> {
        self.compteurs
            .iter()
            .find(|(nom, _)| nom == instance)
            .map(|(_, c)| c.instantane())
    }

    /// Pour le harnais : les compteurs de chaque instance survivent à `arreter`.
    pub(crate) fn compteurs_partages(&self) -> Vec<(String, Arc<Compteurs>)> {
        self.compteurs.clone()
    }

    /// Poignée d'un module déjà lancé.
    pub fn suivi(&self, instance: &str) -> Option<Suivi> {
        let k = self.instances.iter().position(|i| i == instance)?;
        match self.postes.borrow().get(k) {
            Some(Poste::Lance(s)) => Some(s.clone()),
            _ => None,
        }
    }

    /// Un état par module, dans l'ordre du plan.
    pub fn etats(&self) -> Vec<EtatLancement> {
        etats_des(&self.instances, &self.postes)
    }

    /// Se termine quand tout module a fini ou a été écarté (plus rien ne tourne ni n'attend).
    pub async fn attendre_la_fin(&self) {
        let mut rx = self.postes.clone();
        let _ = rx
            .wait_for(|v| v.iter().all(|p| !matches!(p, Poste::Attente)))
            .await;
        // Copie : une `Ref` de `watch` ne se garde pas au travers d'un `.await`.
        let postes = rx.borrow().clone();
        for poste in postes {
            if let Poste::Lance(s) = poste {
                s.attendre_la_fin().await;
            }
        }
    }

    /// Arrête dans l'ordre inverse du plan (un module avant ses prérequis), puis rend l'état final de chaque module, dans l'ordre du plan.
    pub async fn arreter(self) -> Vec<EtatLancement> {
        let Self {
            instances,
            postes,
            arret,
            lanceur,
            fabric,
            compteurs: _,
        } = self;
        arret.send_replace(true);
        let vus = postes.borrow().clone();
        match lanceur.await {
            Ok((lances, veilleurs)) => {
                // Un module après l'autre : le suivant n'est arrêté qu'une fois le précédent fini.
                // Le délai est celui du module, appliqué par son superviseur.
                for (k, fin) in lances.into_iter().rev() {
                    if let Some(Poste::Lance(s)) = postes.borrow().get(k) {
                        s.demander_arret();
                    }
                    let _ = fin.await;
                }
                // Les veilleurs sortent à l'arrêt demandé : aucune tâche orpheline.
                for v in veilleurs {
                    let _ = v.await;
                }
            }
            // Le lanceur ne panique pas ; par prudence, on demande quand même l'arrêt de ce qu'il a lancé.
            Err(_) => {
                for poste in vus {
                    if let Poste::Lance(s) = poste {
                        s.demander_arret();
                    }
                }
            }
        }
        let etats = etats_des(&instances, &postes);
        // Les contextes n'ont qu'un `Weak` : l'`Arc` de l'appelant devient le seul fort.
        drop(fabric);
        etats
    }
}

/// Les liens consommés : (ressource, instance consommatrice, rôle), dans l'ordre des inscriptions.
fn consommes<'a>(
    plan: &Plan,
    modules: &'a [ModuleALancer],
) -> Vec<(String, &'a str, &'static str)> {
    modules
        .iter()
        .zip(&plan.droits)
        .flat_map(|(m, droits)| {
            let instance = m.inscription.instance.as_str();
            m.inscription
                .manifeste
                .besoins
                .iter()
                .zip(droits)
                .filter(|(b, _)| b.capacite.starts_with("flux."))
                .map(move |(b, d)| (d.ressource.clone(), instance, b.role))
        })
        .collect()
}

/// Contrôles d'assemblage après `verifier`, avant tout lancement ; la première erreur est rendue.
/// Les doublons rendent `RessourceExclusive` dont le message (« a deux écrivains ») est inexact ici
/// (Q-46), comme un dossier d'espace relatif ou avec `..`. Les dossiers se comparent par le texte
/// (`Path::starts_with`), sans accès au disque : les liens symboliques ne sont pas vus (`app` est de confiance).
fn controler(
    consommes: &[(String, &str, &'static str)],
    liens: &[LienAssemble],
    espaces: &[Espace],
) -> Result<(), ErreurRegistre> {
    let exclusif = |ressource: &str| ErreurRegistre::RessourceExclusive {
        ressource: ressource.to_string(),
    };
    for (i, l) in liens.iter().enumerate() {
        if liens[..i].iter().any(|p| p.ressource == l.ressource) {
            return Err(exclusif(&l.ressource));
        }
    }
    let non_lie = |instance: &str, role: &str| ErreurRegistre::RoleNonLie {
        instance: instance.to_string(),
        role: role.to_string(),
    };
    for (ressource, instance, role) in consommes {
        if !liens.iter().any(|l| l.ressource == *ressource) {
            return Err(non_lie(instance, role));
        }
    }
    for (ressource, instance, role) in consommes {
        let refuse = liens
            .iter()
            .find(|l| l.ressource == *ressource)
            .is_some_and(|l| l.genre.paire(ressource).is_err());
        if refuse {
            return Err(non_lie(instance, role));
        }
    }
    // Dossiers absolus et sans `..` : la comparaison par le texte vaut alors pour des chemins nets.
    // Les liens symboliques ne sont pas contrôlés (aucun accès disque).
    for e in espaces {
        let net = e.dossier.is_absolute()
            && !e
                .dossier
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir));
        if !net {
            return Err(exclusif(&e.nom));
        }
    }
    for (i, e) in espaces.iter().enumerate() {
        if espaces[..i].iter().any(|p| p.nom == e.nom) {
            return Err(exclusif(&e.nom));
        }
    }
    for (i, e) in espaces.iter().enumerate() {
        let imbrique = espaces[..i]
            .iter()
            .any(|p| p.dossier.starts_with(&e.dossier) || e.dossier.starts_with(&p.dossier));
        if imbrique {
            return Err(exclusif(&e.nom));
        }
    }
    Ok(())
}

fn etats_des(instances: &[String], postes: &watch::Receiver<Vec<Poste>>) -> Vec<EtatLancement> {
    let postes = postes.borrow().clone();
    instances
        .iter()
        .zip(postes)
        .map(|(instance, poste)| {
            let (sante, non_lance) = match poste {
                Poste::Attente => (None, Some("en attente de ses prérequis".to_string())),
                Poste::Lance(s) => (Some(s.sante()), None),
                Poste::Ecarte(raison) => (None, Some(raison)),
            };
            EtatLancement {
                instance: instance.clone(),
                sante,
                non_lance,
            }
        })
        .collect()
}

/// Raison d'écartement d'un module si un prérequis n'est pas en marche, `Ok` sinon.
async fn prerequis_en_marche(
    poste: &Poste,
    nom: &str,
    arret: &mut watch::Receiver<bool>,
) -> Result<(), String> {
    let Poste::Lance(s) = poste else {
        return Err(format!("prérequis `{nom}` : écarté"));
    };
    // L'attente dure tant que le prérequis est en `Demarrage` ou en `Relance` ; elle est bornée par
    // son délai de démarrage (un module jamais prêt finit `Arrete`) et par l'arrêt demandé.
    tokio::select! {
        biased;
        _ = arret.wait_for(|a| *a) => Err(RAISON_ARRET.to_string()),
        en_marche = s.attendre_un(&[EtatModule::EnMarche, EtatModule::Degrade]) => {
            // Une seule copie : l'état et la raison viennent du même instant.
            let sante = s.sante();
            // Un module rapide a pu être en marche puis fini avant que l'attente le voie.
            let passe_par_la = sante
                .historique
                .iter()
                .any(|t| matches!(t.vers, EtatModule::EnMarche));
            if en_marche || passe_par_la {
                Ok(())
            } else {
                let raison = sante.raison.map(|r| format!(" ({r})")).unwrap_or_default();
                Err(format!("prérequis `{nom}` : {:?}{raison}", sante.etat))
            }
        }
    }
}

/// Poste de `idx` dès qu'il n'est plus en attente, ou `None` si l'arrêt est demandé (ou l'orchestre lâché).
/// Copie : une `Ref` de `watch` ne se garde pas au travers d'un `.await`.
async fn poste_decide(
    postes: &mut watch::Receiver<Vec<Poste>>,
    idx: usize,
    arret: &mut watch::Receiver<bool>,
) -> Option<Poste> {
    tokio::select! {
        biased;
        _ = arret.wait_for(|a| *a) => None,
        r = postes.wait_for(|v| !matches!(v[idx], Poste::Attente)) => r.ok().map(|v| v[idx].clone()),
    }
}

/// Tâche d'un module : attend ses propres prérequis, puis le lance. `None` = écarté.
async fn attendre_et_lancer(
    k: usize,
    module: ModuleALancer,
    services: Services,
    prerequis: Vec<(usize, String)>,
    postes: Arc<watch::Sender<Vec<Poste>>>,
    mut arret: watch::Receiver<bool>,
) -> Option<JoinHandle<Sante>> {
    let mut rx = postes.subscribe();
    let mut raison = None;
    for (p, nom) in &prerequis {
        let Some(poste) = poste_decide(&mut rx, *p, &mut arret).await else {
            raison = Some(RAISON_ARRET.to_string());
            break;
        };
        if let Err(r) = prerequis_en_marche(&poste, nom, &mut arret).await {
            raison = Some(r);
            break;
        }
    }
    // Arrêt demandé, ou orchestre lâché (émetteur disparu) : plus rien n'est lancé.
    if raison.is_none() && (*arret.borrow() || arret.has_changed().is_err()) {
        raison = Some(RAISON_ARRET.to_string());
    }
    if let Some(r) = raison {
        postes.send_modify(|v| v[k] = Poste::Ecarte(r));
        return None;
    }
    // Aucun `.await` entre le dernier contrôle d'arrêt et `superviser` : un module lancé est suivi.
    let ModuleALancer {
        inscription,
        entree,
        ..
    } = module;
    let reglages = Reglages::du_manifeste(&inscription.instance, inscription.manifeste);
    let (suivi, fin) = superviser_avec(reglages, entree, services);
    postes.send_modify(|v| v[k] = Poste::Lance(suivi));
    Some(fin)
}

/// Le lanceur : une tâche d'attente par module, dans l'ordre du plan ; rend les supervisions lancées,
/// triées par place dans le plan. Entre modules sans lien, aucun ordre de lancement n'est promis
/// (en runtime à un seul thread, l'ordre du plan ne vaut qu'entre modules dont les prérequis sont
/// déjà en marche).
async fn lancer(
    ordre: Vec<usize>,
    prerequis: Vec<Vec<usize>>,
    modules: Vec<ModuleALancer>,
    services: Vec<Services>,
    postes: watch::Sender<Vec<Poste>>,
    arret: watch::Receiver<bool>,
) -> (Lances, Vec<JoinHandle<()>>) {
    // Place dans le plan de chaque inscription.
    let mut place = vec![0usize; ordre.len()];
    for (k, &i) in ordre.iter().enumerate() {
        place[i] = k;
    }
    let noms: Vec<String> = modules
        .iter()
        .map(|m| m.inscription.instance.clone())
        .collect();
    let mut modules: Vec<Option<ModuleALancer>> = modules.into_iter().map(Some).collect();
    let mut services: Vec<Option<Services>> = services.into_iter().map(Some).collect();
    let postes = Arc::new(postes);
    let mut taches = Vec::new();
    for (k, &i) in ordre.iter().enumerate() {
        let (Some(module), Some(services)) = (modules[i].take(), services[i].take()) else {
            continue;
        };
        let siens = prerequis[i]
            .iter()
            .map(|&p| (place[p], noms[p].clone()))
            .collect();
        taches.push((
            k,
            tokio::spawn(attendre_et_lancer(
                k,
                module,
                services,
                siens,
                postes.clone(),
                arret.clone(),
            )),
        ));
    }
    // Un veilleur par module qui a au moins un dépendant.
    let mut veilleurs = Vec::new();
    for (p, nom) in noms.iter().enumerate() {
        let dependants: Vec<usize> = (0..prerequis.len())
            .filter(|&i| prerequis[i].contains(&p))
            .map(|i| place[i])
            .collect();
        if !dependants.is_empty() {
            veilleurs.push(tokio::spawn(veiller(
                place[p],
                nom.clone(),
                dependants,
                postes.subscribe(),
                arret.clone(),
            )));
        }
    }
    let mut lances: Lances = Vec::new();
    for (k, tache) in taches {
        match tache.await {
            Ok(Some(fin)) => lances.push((k, fin)),
            Ok(None) => {}
            // Panique de la tâche d'attente : écarté s'il n'était pas lancé, sinon arrêt demandé.
            Err(_) => {
                let poste = postes.borrow()[k].clone();
                match poste {
                    Poste::Attente => postes.send_modify(|v| {
                        v[k] = Poste::Ecarte("défaut interne du lanceur".to_string());
                    }),
                    Poste::Lance(s) => s.demander_arret(),
                    Poste::Ecarte(_) => {}
                }
            }
        }
    }
    (lances, veilleurs)
}

/// Un prérequis est tombé s'il est en panne : table du §4.5 de D-05b3. Une fin normale, un arrêt
/// demandé (`Arrete` avec bilan) et un arrêt en cours ne sont pas une chute (Q-34).
fn est_tombe(s: &Sante) -> bool {
    use EtatModule::*;
    match s.etat {
        EnMarche | Degrade | EnArret => false,
        Arrete => s.lancements > 0 && s.bilan.is_none(),
        Demarrage | EnEchec | Relance | Quarantaine => true,
    }
}

/// Signale aux dépendants lancés du module `p` (place `p`) qu'il est tombé ou revenu. Sans effet sur
/// leur cycle de vie : seule leur santé change (`Degrade`).
async fn veiller(
    p: usize,
    nom: String,
    dependants: Vec<usize>,
    mut postes: watch::Receiver<Vec<Poste>>,
    mut arret: watch::Receiver<bool>,
) {
    // Écarté, arrêt demandé ou orchestre lâché : rien à surveiller.
    let Some(Poste::Lance(s)) = poste_decide(&mut postes, p, &mut arret).await else {
        return;
    };
    let mut lecture = s.lecture();
    // Le lanceur finit avant les modules et son émetteur de postes disparaît : `changed()` rend alors
    // `Err` aussitôt et pour toujours. La branche est désactivée à la première erreur (pas de boucle à vide).
    let mut postes_clos = false;
    loop {
        // Copies prises avant l'attente et marquées vues : un changement postérieur réveille.
        let tombe = est_tombe(&lecture.borrow_and_update().sante);
        let copie = postes.borrow_and_update().clone();
        for &d in &dependants {
            if let Some(Poste::Lance(dep)) = copie.get(d) {
                dep.signaler_prerequis(&nom, tombe);
            }
        }
        tokio::select! {
            biased;
            // `Ok` (arrêt demandé) comme `Err` (orchestre lâché) : on sort.
            _ = arret.wait_for(|a| *a) => return,
            r = lecture.changed() => {
                if r.is_err() {
                    return;
                }
            }
            r = postes.changed(), if !postes_clos => {
                postes_clos = r.is_err();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        point_entree, Bilan, ConfigBus, ErreurModule, Horloge, Liaison, Livraison, Politique,
        ReglagesVirtuels, ReseauVirtuel, API,
    };
    use fluxrust_core::{Besoin, Budgets, Dependance, Manifeste, Version};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::time::{sleep, Instant};

    type Journal = Arc<Mutex<Vec<String>>>;

    fn journal() -> Journal {
        Arc::new(Mutex::new(Vec::new()))
    }

    fn lu(j: &Journal) -> Vec<String> {
        j.lock().unwrap().clone()
    }

    fn noter(j: &Journal, ligne: String) {
        j.lock().unwrap().push(ligne);
    }

    fn bilan(resume: &str) -> Bilan {
        Bilan {
            complet: true,
            resume: resume.to_string(),
        }
    }

    const B: Budgets = Budgets {
        file_entree: 8,
        sessions: 2,
        travaux: 4,
        relances: 1,
        fenetre_relances: Duration::from_secs(60),
        disque_octets: 1 << 20,
    };

    fn man_avec(
        id: &'static str,
        besoins: &'static [Besoin],
        dependances: &'static [Dependance],
        fournit: &'static [&'static str],
        delai_arret: Duration,
        budgets: Budgets,
    ) -> &'static Manifeste {
        Box::leak(Box::new(Manifeste {
            id,
            version: Version::new(1, 0, 0),
            api: API,
            besoins,
            dependances,
            fournit,
            budgets,
            delai_arret,
            delai_demarrage: Duration::from_secs(3600),
            battement_max: None,
        }))
    }

    fn man(id: &'static str, dependances: &'static [Dependance]) -> &'static Manifeste {
        man_avec(id, &[], dependances, &[], Duration::from_secs(1), B)
    }

    fn dep(id: &'static str, optionnelle: bool) -> Dependance {
        Dependance {
            id,
            version_min: Version::new(1, 0, 0),
            optionnelle,
        }
    }

    fn deps(d: Vec<Dependance>) -> &'static [Dependance] {
        Box::leak(d.into_boxed_slice())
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

    fn simple(instance: &str, m: &'static Manifeste, entree: PointEntree) -> ModuleALancer {
        a_lancer(instance, m, vec![], entree)
    }

    /// Note son lancement, se déclare prêt après `delai`, attend l'arrêt, note sa fin.
    fn module(nom: &'static str, delai: Duration, j: &Journal) -> PointEntree {
        let j = j.clone();
        point_entree(move |ctx| {
            let j = j.clone();
            async move {
                noter(&j, format!("lance:{nom}"));
                sleep(delai).await;
                ctx.pret();
                ctx.arret().await;
                noter(&j, format!("fin:{nom}"));
                Ok(bilan("propre"))
            }
        })
    }

    fn sage(nom: &'static str, j: &Journal) -> PointEntree {
        module(nom, Duration::ZERO, j)
    }

    /// Note son lancement puis échoue avant `pret()`.
    fn echoue(nom: &'static str, erreur: ErreurModule, j: &Journal) -> PointEntree {
        let j = j.clone();
        point_entree(move |_ctx| {
            let j = j.clone();
            let erreur = erreur.clone();
            async move {
                noter(&j, format!("lance:{nom}"));
                Err(erreur)
            }
        })
    }

    /// Note son lancement et n'appelle jamais `pret()`.
    fn sans_pret(nom: &'static str, j: &Journal) -> PointEntree {
        let j = j.clone();
        point_entree(move |ctx| {
            let j = j.clone();
            async move {
                noter(&j, format!("lance:{nom}"));
                ctx.arret().await;
                Ok(bilan("sans pret"))
            }
        })
    }

    fn demarrer(modules: Vec<ModuleALancer>) -> Result<Orchestre, ErreurRegistre> {
        Orchestre::demarrer(
            Ressources {
                fabric: None,
                espaces: vec![],
                liens: vec![],
            },
            modules,
        )
    }

    fn lien_assemble(ressource: &str, capacite: usize) -> LienAssemble {
        LienAssemble {
            ressource: ressource.to_string(),
            genre: GenreLien::Memoire(ReglagesLien {
                taille_max: 8,
                capacite,
            }),
        }
    }

    fn demarrer_avec(
        liens: Vec<LienAssemble>,
        espaces: Vec<Espace>,
        modules: Vec<ModuleALancer>,
    ) -> Result<Orchestre, ErreurRegistre> {
        Orchestre::demarrer(
            Ressources {
                fabric: None,
                espaces,
                liens,
            },
            modules,
        )
    }

    /// Un consommateur `c` du lien `p.sortie` et son fournisseur `p`, qui notent leur lancement.
    fn paire_de_lien(j: &Journal) -> Vec<ModuleALancer> {
        let besoins: &'static [Besoin] = Box::leak(Box::new([Besoin {
            capacite: "flux.abonner",
            role: "entree",
        }]));
        let m_c = man_avec("mc", besoins, &[], &[], Duration::from_secs(1), B);
        let m_p = man_avec("mp", &[], &[], &["sortie"], Duration::from_secs(1), B);
        let lien = Liaison {
            role: "entree",
            ressource: "p.sortie".to_string(),
        };
        vec![
            a_lancer("c", m_c, vec![lien], sage("c", j)),
            simple("p", m_p, sage("p", j)),
        ]
    }

    fn espace(nom: &str, dossier: &str) -> Espace {
        Espace {
            nom: nom.to_string(),
            dossier: PathBuf::from(dossier),
        }
    }

    async fn rien_n_est_lance(j: &Journal) {
        laisser_faire(1).await;
        assert!(lu(j).is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn lien_sans_reglage_refuse_l_assemblage() {
        let j = journal();
        let r = demarrer_avec(
            vec![lien_assemble("autre.lien", 2)],
            vec![],
            paire_de_lien(&j),
        );
        assert_eq!(
            r.err(),
            Some(ErreurRegistre::RoleNonLie {
                instance: "c".to_string(),
                role: "entree".to_string()
            })
        );
        rien_n_est_lance(&j).await;
    }

    #[tokio::test(start_paused = true)]
    async fn reglage_de_lien_invalide_refuse_l_assemblage() {
        let invalide_virtuel = LienAssemble {
            ressource: "p.sortie".to_string(),
            genre: GenreLien::Virtuel {
                graine: 1,
                reglages: ReglagesLienVirtuel {
                    lien: ReglagesLien {
                        taille_max: 8,
                        capacite: 2,
                    },
                    latence: Duration::ZERO,
                    perte_pm: 1001,
                },
            },
        };
        for reglage in [lien_assemble("p.sortie", 0), invalide_virtuel] {
            let j = journal();
            let r = demarrer_avec(vec![reglage], vec![], paire_de_lien(&j));
            assert_eq!(
                r.err(),
                Some(ErreurRegistre::RoleNonLie {
                    instance: "c".to_string(),
                    role: "entree".to_string()
                })
            );
            rien_n_est_lance(&j).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn reglage_de_lien_en_double_est_refuse() {
        let j = journal();
        let liens = vec![lien_assemble("p.sortie", 2), lien_assemble("p.sortie", 4)];
        let r = demarrer_avec(liens, vec![], paire_de_lien(&j));
        assert_eq!(
            r.err(),
            Some(ErreurRegistre::RessourceExclusive {
                ressource: "p.sortie".to_string()
            })
        );
        rien_n_est_lance(&j).await;
    }

    #[tokio::test(start_paused = true)]
    async fn espaces_imbriques_sont_refuses() {
        // Même dossier, dossier préfixe de l'autre (dans les deux ordres), même nom.
        let cas = [
            // Relatif, ou avec `..` : refusé (le premier espace fautif est rendu).
            vec![espace("b", "d/x")],
            vec![espace("b", "/d/../x")],
            vec![espace("a", "/d/x"), espace("b", "/d/x")],
            vec![espace("a", "/d/x"), espace("b", "/d/x/y")],
            vec![espace("a", "/d/x/y"), espace("b", "/d/x")],
            vec![espace("a", "/d/x"), espace("a", "/d/z")],
        ];
        for espaces in cas {
            let j = journal();
            let attendu = Some(ErreurRegistre::RessourceExclusive {
                ressource: "b".to_string(),
            });
            let attendu = if espaces.len() == 2 && espaces[0].nom == espaces[1].nom {
                Some(ErreurRegistre::RessourceExclusive {
                    ressource: "a".to_string(),
                })
            } else {
                attendu
            };
            let m = man("m", &[]);
            let r = demarrer_avec(vec![], espaces, vec![simple("x", m, sage("x", &j))]);
            assert_eq!(r.err(), attendu);
            rien_n_est_lance(&j).await;
        }
        // Dossiers voisins : acceptés.
        let j = journal();
        let m = man("m", &[]);
        let voisins = vec![espace("a", "/d/x"), espace("b", "/d/xy")];
        let o = demarrer_avec(vec![], voisins, vec![simple("x", m, sage("x", &j))]).unwrap();
        o.arreter().await;
    }

    async fn laisser_faire(secondes: u64) {
        sleep(Duration::from_secs(secondes)).await;
    }

    fn etat<'a>(etats: &'a [EtatLancement], instance: &str) -> &'a EtatLancement {
        etats.iter().find(|e| e.instance == instance).unwrap()
    }

    /// Chaîne a -> b -> c (a dépend de b, b de c).
    fn chaine() -> [&'static Manifeste; 3] {
        [
            man("ma", deps(vec![dep("mb", false)])),
            man("mb", deps(vec![dep("mc", false)])),
            man("mc", &[]),
        ]
    }

    #[tokio::test(start_paused = true)]
    async fn assemblage_invalide_ne_lance_rien() {
        let j = journal();
        let sans_budget = man_avec(
            "m",
            &[],
            &[],
            &[],
            Duration::from_secs(1),
            Budgets { relances: 0, ..B },
        );
        let r = demarrer(vec![simple("a", sans_budget, sage("a", &j))]);
        assert!(matches!(r, Err(ErreurRegistre::BudgetManquant { .. })));
        laisser_faire(1).await;
        assert!(lu(&j).is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn lance_dans_l_ordre_du_plan() {
        let j = journal();
        let [ma, mb, mc] = chaine();
        let o = demarrer(vec![
            simple("a", ma, sage("a", &j)),
            simple("b", mb, sage("b", &j)),
            simple("c", mc, sage("c", &j)),
        ])
        .unwrap();
        laisser_faire(1).await;
        assert_eq!(lu(&j), ["lance:c", "lance:b", "lance:a"]);
        let etats = o.arreter().await;
        assert_eq!(
            etats
                .iter()
                .map(|e| e.instance.as_str())
                .collect::<Vec<_>>(),
            ["c", "b", "a"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn attend_que_le_prerequis_soit_pret() {
        let j = journal();
        let m_a = man("ma", deps(vec![dep("mb", false)]));
        let m_b = man("mb", &[]);
        let o = demarrer(vec![
            simple("a", m_a, sage("a", &j)),
            simple("b", m_b, module("b", Duration::from_secs(5), &j)),
        ])
        .unwrap();
        laisser_faire(4).await;
        assert_eq!(lu(&j), ["lance:b"]);
        laisser_faire(2).await;
        assert_eq!(lu(&j), ["lance:b", "lance:a"]);
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn module_en_attente_ne_retient_que_ses_dependants() {
        let j = journal();
        let m_a = man("ma", deps(vec![dep("mb", false)]));
        let m_b = man("mb", &[]);
        let m_c = man("mc", &[]);
        // `b` n'appelle jamais `pret()` : `a` attend, `c` (indépendant) est lancé.
        let o = demarrer(vec![
            simple("a", m_a, sage("a", &j)),
            simple("b", m_b, sans_pret("b", &j)),
            simple("c", m_c, sage("c", &j)),
        ])
        .unwrap();
        laisser_faire(10).await;
        assert_eq!(lu(&j), ["lance:b", "lance:c"]);
        assert_eq!(
            etat(&o.etats(), "a").non_lance.as_deref(),
            Some("en attente de ses prérequis")
        );
        let etats = o.arreter().await;
        assert_eq!(etat(&etats, "a").non_lance.as_deref(), Some(RAISON_ARRET));
        assert_eq!(
            etat(&etats, "c").sante.as_ref().unwrap().bilan,
            Some(bilan("propre"))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn independant_lance_sans_attendre_un_prerequis_lent() {
        let j = journal();
        let o = demarrer(vec![
            simple("y", man("my", deps(vec![dep("mx", false)])), sage("y", &j)),
            simple("x", man("mx", &[]), module("x", Duration::from_secs(5), &j)),
            simple("z", man("mz", &[]), sage("z", &j)),
        ])
        .unwrap();
        laisser_faire(1).await;
        assert_eq!(o.suivi("z").unwrap().etat(), EtatModule::EnMarche);
        assert!(o.suivi("y").is_none());
        laisser_faire(5).await;
        assert!(o.suivi("y").is_some());
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn plusieurs_prerequis_sont_attendus_ensemble() {
        let j = journal();
        let debut = Instant::now();
        let a = {
            let j = j.clone();
            point_entree(move |ctx| {
                let j = j.clone();
                async move {
                    noter(&j, format!("lance:a@{}", debut.elapsed().as_secs()));
                    ctx.pret();
                    ctx.arret().await;
                    Ok(bilan("propre"))
                }
            })
        };
        let o = demarrer(vec![
            simple(
                "a",
                man("ma", deps(vec![dep("mb", false), dep("mc", false)])),
                a,
            ),
            simple("b", man("mb", &[]), module("b", Duration::from_secs(3), &j)),
            simple("c", man("mc", &[]), module("c", Duration::from_secs(5), &j)),
        ])
        .unwrap();
        laisser_faire(4).await;
        assert!(!lu(&j).iter().any(|l| l.starts_with("lance:a")));
        laisser_faire(4).await;
        assert!(lu(&j).contains(&"lance:a@5".to_string()));
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn arret_dans_l_ordre_inverse_du_plan() {
        let j = journal();
        let o = demarrer(vec![
            simple("d", man("md", deps(vec![dep("mp", false)])), sage("d", &j)),
            simple("p", man("mp", &[]), module("p", Duration::from_secs(5), &j)),
            simple("q", man("mq", &[]), sage("q", &j)),
        ])
        .unwrap();
        laisser_faire(6).await;
        let lancements = lu(&j);
        let pos = |l: &str| lancements.iter().position(|x| x == l).unwrap();
        assert!(pos("lance:q") < pos("lance:d"));
        let plan: Vec<String> = o.etats().into_iter().map(|e| e.instance).collect();
        // d est avant q dans le plan alors qu'il est lancé après lui : l'ordre du plan et du temps diffèrent.
        let rang = |n: &str| plan.iter().position(|x| x == n).unwrap();
        assert!(rang("d") < rang("q") && rang("p") < rang("d"));
        o.arreter().await;
        let fins: Vec<String> = lu(&j)
            .into_iter()
            .filter(|l| l.starts_with("fin:"))
            .collect();
        let attendu: Vec<String> = plan.iter().rev().map(|n| format!("fin:{n}")).collect();
        assert_eq!(fins, attendu);
    }

    #[tokio::test(start_paused = true)]
    async fn ecartement_ne_retient_pas_les_independants() {
        let j = journal();
        let o = demarrer(vec![
            simple("y", man("my", deps(vec![dep("mx", false)])), sage("y", &j)),
            simple(
                "x",
                man("mx", &[]),
                echoue("x", ErreurModule::Permanente("fatal".into()), &j),
            ),
            simple("z", man("mz", &[]), sage("z", &j)),
        ])
        .unwrap();
        laisser_faire(1).await;
        let etats = o.etats();
        assert_eq!(
            etat(&etats, "y").non_lance.as_deref(),
            Some("prérequis `x` : Arrete (erreur permanente : fatal)")
        );
        assert_eq!(
            etat(&etats, "z").sante.as_ref().unwrap().etat,
            EtatModule::EnMarche
        );
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn orchestre_lache_ne_lance_plus_rien() {
        let j = journal();
        let o = demarrer(vec![simple("a", man("ma", &[]), sage("a", &j))]).unwrap();
        drop(o);
        laisser_faire(1).await;
        assert!(lu(&j).is_empty());

        let j = journal();
        let o = demarrer(vec![
            simple("a", man("ma", deps(vec![dep("mb", false)])), sage("a", &j)),
            simple("b", man("mb", &[]), module("b", Duration::from_secs(5), &j)),
        ])
        .unwrap();
        laisser_faire(1).await;
        drop(o);
        laisser_faire(10).await;
        assert_eq!(lu(&j), ["lance:b"]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn lancement_concurrent_en_multi_thread_se_termine() {
        tokio::time::timeout(Duration::from_secs(60), async {
            let j = journal();
            let id = |n: usize| -> &'static str { Box::leak(format!("m{n}").into_boxed_str()) };
            let mut modules = Vec::new();
            for n in 0..8 {
                // Chaîne m0 -> m1 -> m2 ; m3 à m7 indépendants.
                let d = if n < 2 {
                    deps(vec![dep(id(n + 1), false)])
                } else {
                    &[]
                };
                modules.push(simple(&format!("i{n}"), man(id(n), d), sage("x", &j)));
            }
            let o = demarrer(modules).unwrap();
            // Les postes sont indexés par place dans le plan.
            for (k, e) in o.etats().into_iter().enumerate() {
                let mut rx = o.postes.clone();
                let _ = rx.wait_for(|v| !matches!(v[k], Poste::Attente)).await;
                let suivi = o.suivi(&e.instance).unwrap();
                assert!(suivi.attendre_un(&[EtatModule::EnMarche]).await);
            }
            let etats = o.arreter().await;
            assert_eq!(etats.len(), 8);
            for e in etats {
                let s = e.sante.unwrap();
                assert_eq!(s.etat, EtatModule::Arrete);
                assert_eq!(s.bilan, Some(bilan("propre")));
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn prerequis_degrade_compte_comme_en_marche() {
        let j = journal();
        let m_a = man("ma", deps(vec![dep("mb", false)]));
        let m_b = man("mb", &[]);
        let j2 = j.clone();
        let degrade = point_entree(move |ctx| {
            let j = j2.clone();
            async move {
                noter(&j, "lance:b".to_string());
                ctx.pret();
                ctx.degrade("capteur muet");
                ctx.arret().await;
                Ok(bilan("propre"))
            }
        });
        let o = demarrer(vec![
            simple("a", m_a, sage("a", &j)),
            simple("b", m_b, degrade),
        ])
        .unwrap();
        laisser_faire(1).await;
        assert_eq!(lu(&j), ["lance:b", "lance:a"]);
        assert_eq!(o.suivi("b").unwrap().etat(), EtatModule::Degrade);
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn fournisseur_de_lien_est_un_prerequis() {
        let j = journal();
        let besoins: &'static [Besoin] = Box::leak(Box::new([Besoin {
            capacite: "flux.abonner",
            role: "entree",
        }]));
        let m_c = man_avec("mc", besoins, &[], &[], Duration::from_secs(1), B);
        let m_p = man_avec("mp", &[], &[], &["sortie"], Duration::from_secs(1), B);
        let lien = Liaison {
            role: "entree",
            ressource: "p.sortie".to_string(),
        };
        let o = demarrer_avec(
            vec![lien_assemble("p.sortie", 1)],
            vec![],
            vec![
                a_lancer("c", m_c, vec![lien], sage("c", &j)),
                simple("p", m_p, module("p", Duration::from_secs(5), &j)),
            ],
        )
        .unwrap();
        laisser_faire(4).await;
        assert_eq!(lu(&j), ["lance:p"]);
        laisser_faire(2).await;
        assert_eq!(lu(&j), ["lance:p", "lance:c"]);
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn dependance_optionnelle_n_est_pas_un_prerequis() {
        let j = journal();
        let m_a = man("ma", deps(vec![dep("mb", true)]));
        let m_b = man("mb", &[]);
        let o = demarrer(vec![
            simple("a", m_a, sage("a", &j)),
            simple("b", m_b, sans_pret("b", &j)),
        ])
        .unwrap();
        laisser_faire(1).await;
        assert_eq!(lu(&j), ["lance:b", "lance:a"]);
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn prerequis_en_quarantaine_ecarte_le_dependant() {
        let j = journal();
        let m_a = man("ma", deps(vec![dep("mb", false)]));
        let m_b = man("mb", &[]);
        let m_d = man("md", &[]);
        let o = demarrer(vec![
            simple("a", m_a, sage("a", &j)),
            simple(
                "b",
                m_b,
                echoue("b", ErreurModule::Transitoire("panne".into()), &j),
            ),
            simple("d", m_d, sage("d", &j)),
        ])
        .unwrap();
        laisser_faire(10).await;
        assert!(!lu(&j).contains(&"lance:a".to_string()));
        let etats = o.etats();
        let a = etat(&etats, "a");
        assert_eq!(a.sante, None);
        assert_eq!(
            a.non_lance.as_deref(),
            Some("prérequis `b` : Quarantaine (quarantaine : trop d'échecs dans la fenêtre)")
        );
        assert_eq!(
            etat(&etats, "b").sante.as_ref().unwrap().etat,
            EtatModule::Quarantaine
        );
        assert_eq!(
            etat(&etats, "d").sante.as_ref().unwrap().etat,
            EtatModule::EnMarche
        );
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn prerequis_arrete_sans_marche_ecarte_le_dependant() {
        let j = journal();
        let m_a = man("ma", deps(vec![dep("mb", false)]));
        let m_b = man("mb", &[]);
        let o = demarrer(vec![
            simple("a", m_a, sage("a", &j)),
            simple(
                "b",
                m_b,
                echoue("b", ErreurModule::Permanente("fatal".into()), &j),
            ),
        ])
        .unwrap();
        laisser_faire(1).await;
        assert_eq!(lu(&j), ["lance:b"]);
        let etats = o.etats();
        assert_eq!(
            etat(&etats, "a").non_lance.as_deref(),
            Some("prérequis `b` : Arrete (erreur permanente : fatal)")
        );
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn ecartement_en_cascade() {
        let j = journal();
        let [ma, mb, mc] = chaine();
        let o = demarrer(vec![
            simple("a", ma, sage("a", &j)),
            simple("b", mb, sage("b", &j)),
            simple(
                "c",
                mc,
                echoue("c", ErreurModule::Permanente("fatal".into()), &j),
            ),
        ])
        .unwrap();
        laisser_faire(1).await;
        assert_eq!(lu(&j), ["lance:c"]);
        let etats = o.etats();
        assert_eq!(
            etat(&etats, "b").non_lance.as_deref(),
            Some("prérequis `c` : Arrete (erreur permanente : fatal)")
        );
        assert_eq!(
            etat(&etats, "a").non_lance.as_deref(),
            Some("prérequis `b` : écarté")
        );
        assert!(etat(&etats, "a").sante.is_none() && etat(&etats, "b").sante.is_none());
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn arret_dans_l_ordre_inverse() {
        let j = journal();
        let [ma, mb, mc] = chaine();
        let o = demarrer(vec![
            simple("a", ma, sage("a", &j)),
            simple("b", mb, sage("b", &j)),
            simple("c", mc, sage("c", &j)),
        ])
        .unwrap();
        laisser_faire(1).await;
        let etats = o.arreter().await;
        assert_eq!(
            lu(&j),
            ["lance:c", "lance:b", "lance:a", "fin:a", "fin:b", "fin:c"]
        );
        assert!(etats.iter().all(|e| e
            .sante
            .as_ref()
            .is_some_and(|s| s.etat == EtatModule::Arrete)));
    }

    #[tokio::test(start_paused = true)]
    async fn arret_pendant_l_attente_d_un_prerequis() {
        let j = journal();
        let m_a = man("ma", deps(vec![dep("mb", false)]));
        let m_b = man("mb", &[]);
        let o = demarrer(vec![
            simple("a", m_a, sage("a", &j)),
            simple("b", m_b, sans_pret("b", &j)),
        ])
        .unwrap();
        laisser_faire(1).await;
        assert_eq!(
            etat(&o.etats(), "a").non_lance.as_deref(),
            Some("en attente de ses prérequis")
        );
        let etats = o.arreter().await;
        assert_eq!(lu(&j), ["lance:b"]);
        let a = etat(&etats, "a");
        assert_eq!(a.non_lance.as_deref(), Some(RAISON_ARRET));
        assert!(a.sante.is_none());
        assert_eq!(
            etat(&etats, "b").sante.as_ref().unwrap().bilan,
            Some(bilan("sans pret"))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn arret_respecte_le_delai_de_chaque_module() {
        let j = journal();
        let m_x = man_avec("mx", &[], &[], &[], Duration::from_secs(2), B);
        let m_y = man("my", deps(vec![dep("mx", false)]));
        let sourd = point_entree(|ctx| async move {
            ctx.pret();
            sleep(Duration::from_secs(3600)).await;
            Ok(bilan("jamais"))
        });
        let o = demarrer(vec![
            simple("y", m_y, sage("y", &j)),
            simple("x", m_x, sourd),
        ])
        .unwrap();
        laisser_faire(1).await;
        let debut = Instant::now();
        let etats = o.arreter().await;
        assert_eq!(debut.elapsed(), Duration::from_secs(2));
        let x = etat(&etats, "x").sante.clone().unwrap();
        let bilan_x = x.bilan.unwrap();
        assert!(!bilan_x.complet);
        assert_eq!(bilan_x.resume, "arrêt forcé");
        assert_eq!(
            etat(&etats, "y").sante.as_ref().unwrap().bilan,
            Some(bilan("propre"))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn attendre_la_fin_rend_quand_tout_est_fini() {
        let j = journal();
        let m_a = man("ma", deps(vec![dep("mb", false)]));
        let m_b = man("mb", &[]);
        let m_c = man("mc", deps(vec![dep("mz", false)]));
        let m_z = man("mz", &[]);
        let bref = |nom: &'static str| {
            let j = j.clone();
            point_entree(move |ctx| {
                let j = j.clone();
                async move {
                    noter(&j, format!("lance:{nom}"));
                    ctx.pret();
                    sleep(Duration::from_secs(1)).await;
                    Ok(bilan("fini"))
                }
            })
        };
        let o = demarrer(vec![
            simple("a", m_a, bref("a")),
            simple("b", m_b, bref("b")),
            simple("c", m_c, sage("c", &j)),
            simple(
                "z",
                m_z,
                echoue("z", ErreurModule::Permanente("fatal".into()), &j),
            ),
        ])
        .unwrap();
        tokio::time::timeout(Duration::from_secs(60), o.attendre_la_fin())
            .await
            .unwrap();
        let etats = o.arreter().await;
        assert_eq!(
            etat(&etats, "c").non_lance.as_deref(),
            Some("prérequis `z` : Arrete (erreur permanente : fatal)")
        );
        for nom in ["a", "b"] {
            assert_eq!(
                etat(&etats, nom).sante.as_ref().unwrap().bilan,
                Some(bilan("fini"))
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn etats_suivent_les_lancements() {
        let j = journal();
        let m_a = man("ma", deps(vec![dep("mb", false)]));
        let m_b = man("mb", &[]);
        let o = demarrer(vec![
            simple("a", m_a, sage("a", &j)),
            simple("b", m_b, module("b", Duration::from_secs(5), &j)),
        ])
        .unwrap();
        // Le lanceur n'a pas encore couru.
        let etats = o.etats();
        assert!(etats.iter().all(|e| e.sante.is_none()));
        assert!(o.suivi("b").is_none());
        laisser_faire(1).await;
        let etats = o.etats();
        assert_eq!(etats[0].instance, "b");
        assert!(etats[0].sante.is_some() && etats[0].non_lance.is_none());
        assert!(etats[1].sante.is_none() && etats[1].non_lance.is_some());
        assert!(o.suivi("a").is_none());
        laisser_faire(10).await;
        let etats = o.etats();
        assert!(etats[1].sante.is_some() && etats[1].non_lance.is_none());
        assert!(o.suivi("a").is_some());
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn panique_d_un_module_ne_touche_pas_les_autres() {
        let j = journal();
        let appels = Arc::new(Mutex::new(0u32));
        let fragile = {
            let j = j.clone();
            point_entree(move |ctx| {
                let j = j.clone();
                let appels = appels.clone();
                async move {
                    let n = {
                        let mut a = appels.lock().unwrap();
                        *a += 1;
                        *a
                    };
                    if n == 1 {
                        panic!("panique du module fragile");
                    }
                    noter(&j, "relance:x".to_string());
                    ctx.pret();
                    ctx.arret().await;
                    Ok(bilan("propre"))
                }
            })
        };
        let o = demarrer(vec![
            simple("x", man("mx", &[]), fragile),
            simple("y", man("my", &[]), sage("y", &j)),
            simple("z", man("mz", &[]), sage("z", &j)),
        ])
        .unwrap();
        laisser_faire(2).await;
        let lancements = |nom: &str| o.suivi(nom).unwrap().sante().lancements;
        assert_eq!(
            (lancements("x"), lancements("y"), lancements("z")),
            (2, 1, 1)
        );
        assert!(lu(&j).contains(&"relance:x".to_string()));
        o.arreter().await;
    }

    // ---- Droits et compteurs (D-05b1) ----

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

    fn lie(role: &'static str, bus: &str) -> Vec<Liaison> {
        vec![Liaison {
            role,
            ressource: bus.to_string(),
        }]
    }

    async fn fabric_avec(noms: &[&str]) -> Arc<Fabric> {
        let mut f = Fabric::new(Horloge::avec_epoque(0));
        for nom in noms {
            let r = ReseauVirtuel::new(nom, 1, ReglagesVirtuels::neutres(8, false)).unwrap();
            let config = ConfigBus {
                nom: nom.to_string(),
                backend_id: "x".to_string(),
                fd_autorise: false,
                capacite_emission: 4,
                delai_frein: Duration::ZERO,
                attente_reconnexion: Duration::from_millis(10),
                seuil_degrade: 3,
            };
            f.ajouter_bus(config, r.noeud()).await.unwrap();
        }
        Arc::new(f)
    }

    #[tokio::test(start_paused = true)]
    async fn relances_sont_comptees() {
        let j = journal();
        let o = demarrer(vec![simple(
            "a",
            man("ma", &[]),
            echoue("a", ErreurModule::Transitoire("essai".into()), &j),
        )])
        .unwrap();
        laisser_faire(60).await;
        let c = o.compteurs("a").unwrap();
        // `B.relances` vaut 1 : le deuxième échec de la fenêtre mène en quarantaine.
        assert_eq!(
            (c.relances.limite, c.relances.courant, c.relances.maximum),
            (1, 2, 2)
        );
        assert_eq!(c.relances.refus, 1);
        assert_eq!(o.suivi("a").unwrap().etat(), EtatModule::Quarantaine);
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn demarrer_prend_les_bus_de_la_fabric() {
        let j = journal();
        let m = man_avec("ml", LIT_EMET, &[], &[], Duration::from_secs(1), B);
        let fabric = fabric_avec(&["moteur"]).await;
        let ressources = |f: Option<Arc<Fabric>>| Ressources {
            fabric: f,
            espaces: vec![],
            liens: vec![],
        };
        let liaisons = |bus: &str| {
            let mut v = lie("entree", bus);
            v.extend(lie("sortie", bus));
            v
        };
        let o = Orchestre::demarrer(
            ressources(Some(fabric.clone())),
            vec![a_lancer("l", m, liaisons("moteur"), sage("l", &j))],
        )
        .unwrap();
        laisser_faire(1).await;
        o.arreter().await;
        let r = Orchestre::demarrer(
            ressources(Some(fabric.clone())),
            vec![a_lancer("l", m, liaisons("absent"), sage("l", &j))],
        );
        assert!(matches!(r, Err(ErreurRegistre::RoleNonLie { .. })));
        let r = Orchestre::demarrer(
            ressources(None),
            vec![a_lancer("l", m, liaisons("moteur"), sage("l", &j))],
        );
        assert!(matches!(r, Err(ErreurRegistre::RoleNonLie { .. })));
        laisser_faire(1).await;
        assert_eq!(
            lu(&j),
            ["lance:l", "fin:l"],
            "seul le premier assemblage a tourné"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn deux_instances_ont_des_identites_distinctes() {
        let fabric = fabric_avec(&["moteur"]).await;
        let m = man_avec("ml", LIT_EMET, &[], &[], Duration::from_secs(1), B);
        let (tx, mut rx) = tokio::sync::mpsc::channel(2);
        let entree = point_entree(move |ctx| {
            let tx = tx.clone();
            async move {
                let abo = ctx
                    .can_lire("entree", &[], Politique::Telemetrie, 4)
                    .await
                    .ok()
                    .unwrap();
                let em = ctx.can_emettre("sortie").ok().unwrap();
                tx.send((ctx.instance().to_string(), abo, em)).await.ok();
                ctx.arret().await;
                Ok(bilan("propre"))
            }
        });
        let liaisons = || {
            let mut v = lie("entree", "moteur");
            v.extend(lie("sortie", "moteur"));
            v
        };
        let o = Orchestre::demarrer(
            Ressources {
                fabric: Some(fabric),
                espaces: vec![],
                liens: vec![],
            },
            vec![
                a_lancer("i1", m, liaisons(), entree.clone()),
                a_lancer("i2", m, liaisons(), entree),
            ],
        )
        .unwrap();
        let mut modules = vec![rx.recv().await.unwrap(), rx.recv().await.unwrap()];
        modules.sort_by(|a, b| a.0.cmp(&b.0));
        let [(_, mut a1, e1), (_, mut a2, e2)] = <[_; 2]>::try_from(modules).ok().unwrap();
        let vue = |t: fluxrust_core::TrameBus| (t.trame.id(), t.sens);
        let un_pas = Duration::from_millis(10);
        e1.emettre(fluxrust_core::CanFrame::new(1, false, &[]).unwrap(), un_pas)
            .await
            .unwrap();
        e2.emettre(fluxrust_core::CanFrame::new(2, false, &[]).unwrap(), un_pas)
            .await
            .unwrap();
        // Chacun voit l'émission de l'autre, jamais la sienne.
        for (abo, attendu) in [(&mut a1, 2), (&mut a2, 1)] {
            match tokio::time::timeout(Duration::from_secs(1), abo.suivante())
                .await
                .unwrap()
            {
                Ok(Livraison::Trame(t)) => {
                    assert_eq!(vue(t), (attendu, fluxrust_core::Sens::Emise))
                }
                autre => panic!("trame attendue, reçu {autre:?}"),
            }
            assert!(matches!(abo.suivante_sans_attente(), Ok(None)));
        }
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn chaque_instance_recoit_ses_propres_droits() {
        use fluxrust_core::CanFrame;
        let fabric = fabric_avec(&["x", "y"]).await;
        const LIT1: &[Besoin] = &[Besoin {
            capacite: "can.lire",
            role: "entree",
        }];
        let deps: &'static [Dependance] = Box::leak(Box::new([dep("mb", false)]));
        let ma = man_avec("ma", LIT1, deps, &[], Duration::from_secs(1), B);
        let mb = man_avec("mb", LIT1, &[], &[], Duration::from_secs(1), B);
        let (tx, mut rx) = tokio::sync::mpsc::channel(2);
        let entree = point_entree(move |ctx| {
            let tx = tx.clone();
            async move {
                let abo = ctx
                    .can_lire("entree", &[], Politique::Telemetrie, 4)
                    .await
                    .ok()
                    .unwrap();
                ctx.pret();
                tx.send((ctx.instance().to_string(), abo)).await.ok();
                ctx.arret().await;
                Ok(bilan("propre"))
            }
        });
        let o = Orchestre::demarrer(
            Ressources {
                fabric: Some(fabric.clone()),
                espaces: vec![],
                liens: vec![],
            },
            vec![
                a_lancer("a", ma, lie("entree", "x"), entree.clone()),
                a_lancer("b", mb, lie("entree", "y"), entree),
            ],
        )
        .unwrap();
        let mut modules = vec![rx.recv().await.unwrap(), rx.recv().await.unwrap()];
        modules.sort_by(|p, q| p.0.cmp(&q.0));
        let [(_, mut aa), (_, mut ab)] = <[_; 2]>::try_from(modules).ok().unwrap();
        let pas = Duration::from_millis(10);
        let ex = fabric.emetteur(fabric.id("x").unwrap(), 0).unwrap();
        let ey = fabric.emetteur(fabric.id("y").unwrap(), 0).unwrap();
        ex.emettre(CanFrame::new(1, false, &[]).unwrap(), pas)
            .await
            .unwrap();
        ey.emettre(CanFrame::new(2, false, &[]).unwrap(), pas)
            .await
            .unwrap();
        sleep(pas).await;
        // Chaque instance ne voit que le bus qui lui est lié.
        for (abo, attendu) in [(&mut aa, 1), (&mut ab, 2)] {
            match abo.suivante_sans_attente() {
                Ok(Some(Livraison::Trame(t))) => assert_eq!(t.trame.id(), attendu),
                autre => panic!("trame attendue, reçu {autre:?}"),
            }
            assert!(matches!(abo.suivante_sans_attente(), Ok(None)));
        }
        o.arreter().await;
    }

    // ---- D-05d : plafonds de durées du manifeste ----

    const PLAFOND: Duration = Duration::from_secs(60);

    /// Note son lancement, puis ne fait plus rien : ni `pret()`, ni battement, ignore l'arrêt.
    fn sourd(j: &Journal) -> PointEntree {
        let j = j.clone();
        point_entree(move |_ctx| {
            let j = j.clone();
            async move {
                noter(&j, "lance:sourd".to_string());
                std::future::pending().await
            }
        })
    }

    fn man_battement(id: &'static str, battement: Duration) -> &'static Manifeste {
        Box::leak(Box::new(Manifeste {
            battement_max: Some(battement),
            ..*man(id, &[])
        }))
    }

    fn hors_bornes(id: &str, champ: &'static str) -> ErreurRegistre {
        ErreurRegistre::DureeHorsBornes {
            id: id.to_string(),
            champ,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn delai_d_arret_sans_borne_est_refuse_au_demarrage() {
        let j = journal();
        let m = man_avec("mx", &[], &[], &[], Duration::MAX, B);
        let r = demarrer(vec![simple("x", m, sourd(&j))]);
        assert_eq!(r.err(), Some(hors_bornes("mx", "delai_arret")));
        laisser_faire(1).await;
        assert!(lu(&j).is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn arret_d_un_module_sourd_au_plafond_rend_la_main() {
        let j = journal();
        let m = man_avec("mx", &[], &[], &[], PLAFOND, B);
        let o = demarrer(vec![simple("x", m, sourd(&j))]).unwrap();
        laisser_faire(1).await;
        let debut = Instant::now();
        let etats = o.arreter().await;
        assert_eq!(debut.elapsed(), PLAFOND);
        let x = etat(&etats, "x").sante.clone().unwrap();
        assert_eq!(x.etat, EtatModule::Arrete);
        assert!(!x.bilan.unwrap().complet);
    }

    #[tokio::test(start_paused = true)]
    async fn battement_sans_borne_est_refuse_au_demarrage() {
        let j = journal();
        let m = man_battement("mx", Duration::MAX);
        let r = demarrer(vec![simple("x", m, sourd(&j))]);
        assert_eq!(r.err(), Some(hors_bornes("mx", "battement_max")));
        laisser_faire(1).await;
        assert!(lu(&j).is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn battement_au_plafond_est_surveille() {
        let j = journal();
        let o = demarrer(vec![simple("x", man_battement("mx", PLAFOND), sourd(&j))]).unwrap();
        let lancements = || o.suivi("x").unwrap().sante().lancements;
        sleep(PLAFOND - Duration::from_millis(1)).await;
        assert_eq!(lancements(), 1);
        sleep(Duration::from_secs(1)).await;
        assert_eq!(lancements(), 2);
        let _ = tokio::time::timeout(Duration::from_secs(PLAFOND.as_secs() + 1), o.arreter())
            .await
            .unwrap();
    }

    // --- D-05b3 : délai de démarrage et cascade `Degrade` ---

    fn avec_delai(m: &'static Manifeste, d: Duration) -> &'static Manifeste {
        Box::leak(Box::new(Manifeste {
            delai_demarrage: d,
            ..*m
        }))
    }

    /// Prêt, tient `tenu`, puis rend `fin`.
    fn tient_puis(tenu: Duration, fin: Result<Bilan, ErreurModule>) -> PointEntree {
        point_entree(move |ctx| {
            let fin = fin.clone();
            async move {
                ctx.pret();
                sleep(tenu).await;
                fin
            }
        })
    }

    /// Premier lancement : prêt, tient `tenu`, échoue (relançable). Les suivants : prêts après `retour`.
    fn tombe_puis_revient(tenu: Duration, retour: Duration) -> PointEntree {
        let n = Arc::new(AtomicUsize::new(0));
        point_entree(move |ctx| {
            let n = n.clone();
            async move {
                if n.fetch_add(1, Ordering::SeqCst) == 0 {
                    ctx.pret();
                    sleep(tenu).await;
                    return Err(ErreurModule::Transitoire("panne".into()));
                }
                sleep(retour).await;
                ctx.pret();
                ctx.arret().await;
                Ok(bilan("propre"))
            }
        })
    }

    fn sante_de(o: &Orchestre, instance: &str) -> Sante {
        o.suivi(instance).unwrap().sante()
    }

    fn a_ete_degrade(s: &Sante) -> bool {
        s.historique.iter().any(|t| t.vers == EtatModule::Degrade)
    }

    #[tokio::test(start_paused = true)]
    async fn prerequis_jamais_pret_ecarte_ses_dependants_avec_la_raison() {
        let j = journal();
        let m_a = man("ma", deps(vec![dep("mb", false)]));
        let m_b = avec_delai(man("mb", &[]), Duration::from_secs(5));
        let o = demarrer(vec![
            simple("a", m_a, sage("a", &j)),
            simple("b", m_b, sans_pret("b", &j)),
            simple("c", man("mc", &[]), sage("c", &j)),
        ])
        .unwrap();
        laisser_faire(4).await;
        assert_eq!(sante_de(&o, "b").etat, EtatModule::Demarrage);
        laisser_faire(2).await;
        let etats = o.etats();
        assert_eq!(
            etat(&etats, "b").sante.as_ref().unwrap().etat,
            EtatModule::Arrete
        );
        assert_eq!(etat(&etats, "a").sante, None);
        assert_eq!(
            etat(&etats, "a").non_lance.as_deref(),
            Some("prérequis `b` : Arrete (erreur permanente : délai de démarrage dépassé)")
        );
        assert_eq!(
            etat(&etats, "c").sante.as_ref().unwrap().etat,
            EtatModule::EnMarche
        );
        assert!(!lu(&j).contains(&"lance:a".to_string()));
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn prerequis_en_relance_degrade_ses_dependants_sans_les_arreter() {
        let j = journal();
        let o = demarrer(vec![
            simple("a", man("ma", deps(vec![dep("mb", false)])), sage("a", &j)),
            simple(
                "b",
                man("mb", &[]),
                tombe_puis_revient(Duration::from_secs(5), Duration::from_secs(10)),
            ),
        ])
        .unwrap();
        laisser_faire(1).await;
        assert_eq!(sante_de(&o, "a").etat, EtatModule::EnMarche);
        laisser_faire(8).await;
        let a = sante_de(&o, "a");
        assert_eq!(a.etat, EtatModule::Degrade);
        assert_eq!(a.raison.as_deref(), Some("prérequis tombé : b"));
        assert_eq!(a.lancements, 1);
        laisser_faire(10).await;
        let a = sante_de(&o, "a");
        assert_eq!(a.etat, EtatModule::EnMarche);
        assert_eq!(a.raison, None);
        assert_eq!(a.lancements, 1);
        assert_eq!(sante_de(&o, "b").lancements, 2);
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn prerequis_en_quarantaine_laisse_ses_dependants_degrades() {
        let j = journal();
        let o = demarrer(vec![
            simple("a", man("ma", deps(vec![dep("mb", false)])), sage("a", &j)),
            simple(
                "b",
                man("mb", &[]),
                tient_puis(
                    Duration::from_secs(1),
                    Err(ErreurModule::Transitoire("panne".into())),
                ),
            ),
        ])
        .unwrap();
        laisser_faire(60).await;
        assert_eq!(sante_de(&o, "b").etat, EtatModule::Quarantaine);
        let a = sante_de(&o, "a");
        assert_eq!(a.etat, EtatModule::Degrade);
        assert_eq!(a.lancements, 1);
        let etats = tokio::time::timeout(Duration::from_secs(10), o.arreter())
            .await
            .unwrap();
        let a = etat(&etats, "a").sante.as_ref().unwrap();
        assert_eq!(a.bilan, Some(bilan("propre")));
        assert_eq!(a.etat, EtatModule::Arrete);
    }

    #[tokio::test(start_paused = true)]
    async fn prerequis_fini_normalement_ne_degrade_pas() {
        let j = journal();
        let o = demarrer(vec![
            simple("a", man("ma", deps(vec![dep("mb", false)])), sage("a", &j)),
            simple(
                "b",
                man("mb", &[]),
                tient_puis(Duration::from_secs(2), Ok(bilan("fini"))),
            ),
        ])
        .unwrap();
        laisser_faire(10).await;
        assert_eq!(sante_de(&o, "b").etat, EtatModule::Arrete);
        let a = sante_de(&o, "a");
        assert_eq!(a.etat, EtatModule::EnMarche);
        assert!(!a_ete_degrade(&a));
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn prerequis_arrete_sur_erreur_permanente_degrade() {
        let j = journal();
        let o = demarrer(vec![
            simple("a", man("ma", deps(vec![dep("mb", false)])), sage("a", &j)),
            simple(
                "b",
                man("mb", &[]),
                tient_puis(
                    Duration::from_secs(2),
                    Err(ErreurModule::Permanente("fatal".into())),
                ),
            ),
        ])
        .unwrap();
        laisser_faire(10).await;
        assert_eq!(sante_de(&o, "b").etat, EtatModule::Arrete);
        let a = sante_de(&o, "a");
        assert_eq!(a.etat, EtatModule::Degrade);
        assert_eq!(a.raison.as_deref(), Some("prérequis tombé : b"));
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn dependant_lance_pendant_la_chute_est_degrade() {
        let j = journal();
        // `b` est prêt puis échoue aussitôt ; sa relance ne devient prête qu'après une heure.
        let o = demarrer(vec![
            simple("a", man("ma", deps(vec![dep("mb", false)])), sage("a", &j)),
            simple(
                "b",
                man("mb", &[]),
                tombe_puis_revient(Duration::ZERO, Duration::from_secs(3600)),
            ),
        ])
        .unwrap();
        laisser_faire(5).await;
        let a = sante_de(&o, "a");
        assert_eq!(a.etat, EtatModule::Degrade);
        assert_eq!(a.lancements, 1);
        assert!(a_ete_degrade(&a));
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn aucun_arret_en_chaine() {
        let j = journal();
        let [ma, mb, mc] = chaine();
        let o = demarrer(vec![
            simple("a", ma, sage("a", &j)),
            simple("b", mb, sage("b", &j)),
            simple(
                "c",
                mc,
                tombe_puis_revient(Duration::from_secs(5), Duration::from_secs(3600)),
            ),
        ])
        .unwrap();
        laisser_faire(10).await;
        assert_eq!(sante_de(&o, "c").etat, EtatModule::Demarrage);
        assert_eq!(sante_de(&o, "b").etat, EtatModule::Degrade);
        // `b` est `Degrade`, pas tombé : la dégradation ne se propage pas.
        let a = sante_de(&o, "a");
        assert_eq!(a.etat, EtatModule::EnMarche);
        assert!(!a_ete_degrade(&a));
        for (nom, n) in [("a", 1), ("b", 1), ("c", 2)] {
            assert_eq!(sante_de(&o, nom).lancements, n, "{nom}");
        }
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn deux_prerequis_tombes_puis_un_seul_revient() {
        let j = journal();
        let o = demarrer(vec![
            simple(
                "a",
                man("ma", deps(vec![dep("mb", false), dep("mc", false)])),
                sage("a", &j),
            ),
            simple(
                "b",
                man("mb", &[]),
                tombe_puis_revient(Duration::from_secs(5), Duration::from_secs(10)),
            ),
            simple(
                "c",
                man("mc", &[]),
                tombe_puis_revient(Duration::from_secs(5), Duration::from_secs(3600)),
            ),
        ])
        .unwrap();
        laisser_faire(8).await;
        let a = sante_de(&o, "a");
        assert_eq!(a.etat, EtatModule::Degrade);
        let raison = a.raison.unwrap();
        assert!(raison.contains('b') && raison.contains('c'), "{raison}");
        laisser_faire(10).await;
        let a = sante_de(&o, "a");
        assert_eq!(a.etat, EtatModule::Degrade);
        assert_eq!(a.raison.as_deref(), Some("prérequis tombé : c"));
        o.arreter().await;
    }

    #[tokio::test(start_paused = true)]
    async fn veilleurs_finis_apres_arreter() {
        let j = journal();
        let o = demarrer(vec![
            simple("a", man("ma", deps(vec![dep("mb", false)])), sage("a", &j)),
            simple(
                "b",
                man("mb", &[]),
                tient_puis(
                    Duration::from_secs(1),
                    Err(ErreurModule::Transitoire("panne".into())),
                ),
            ),
        ])
        .unwrap();
        // Une heure : le lanceur a fini, l'émetteur des postes a disparu. Une boucle à vide bloquerait ici.
        laisser_faire(3600).await;
        assert_eq!(sante_de(&o, "b").etat, EtatModule::Quarantaine);
        assert_eq!(sante_de(&o, "a").etat, EtatModule::Degrade);
        laisser_faire(3600).await;
        tokio::time::timeout(Duration::from_secs(10), o.arreter())
            .await
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn arret_ordonne_ne_degrade_personne() {
        let j = journal();
        let o = demarrer(vec![
            simple("a", man("ma", deps(vec![dep("mb", false)])), sage("a", &j)),
            simple("b", man("mb", deps(vec![dep("mc", false)])), sage("b", &j)),
            simple("c", man("mc", &[]), sage("c", &j)),
        ])
        .unwrap();
        laisser_faire(1).await;
        let etats = o.arreter().await;
        for e in &etats {
            let s = e.sante.as_ref().unwrap();
            assert_eq!(s.etat, EtatModule::Arrete, "{}", e.instance);
            assert!(!a_ete_degrade(s), "{}", e.instance);
        }
    }

    // ===== Relecture D-05b3 (Fable) : attaque ciblée veilleurs et délai =====

    fn vivantes() -> usize {
        tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks()
    }

    fn budgets_relances(n: u32) -> Budgets {
        Budgets { relances: n, ..B }
    }

    /// Prêt, tient 1 s, échoue (relançable), à chaque lancement.
    fn clignote() -> PointEntree {
        tient_puis(
            Duration::from_secs(1),
            Err(ErreurModule::Transitoire("panne".into())),
        )
    }

    // A1. Beaucoup de relances du prérequis : aucune tâche veilleuse de plus, dépendant jamais relancé.
    #[tokio::test(start_paused = true)]
    async fn att_relances_nombreuses_sans_fuite_de_taches() {
        let j = journal();
        let m_b = man_avec(
            "mb",
            &[],
            &[],
            &[],
            Duration::from_secs(1),
            budgets_relances(100_000),
        );
        let o = demarrer(vec![
            simple("a", man("ma", deps(vec![dep("mb", false)])), sage("a", &j)),
            simple("b", m_b, clignote()),
        ])
        .unwrap();
        laisser_faire(120).await;
        let avant = vivantes();
        let l0 = sante_de(&o, "b").lancements;
        laisser_faire(20_000).await;
        let b = sante_de(&o, "b");
        assert!(b.lancements > l0 + 300, "{}", b.lancements);
        assert_eq!(
            vivantes(),
            avant,
            "tâches en plus après {} relances",
            b.lancements
        );
        let a = sante_de(&o, "a");
        assert_eq!(a.lancements, 1);
        assert!(a.historique.len() <= crate::HISTORIQUE_MAX);
        let base = vivantes();
        tokio::time::timeout(Duration::from_secs(10), o.arreter())
            .await
            .unwrap();
        tokio::task::yield_now().await;
        eprintln!("A1 taches avant arreter={base} apres={}", vivantes());
        assert_eq!(vivantes(), 0, "tâche orpheline après arreter");
    }

    // A2. Orchestre lâché sans `arreter` : les veilleurs sortent (pas de fuite, pas de boucle à vide).
    #[tokio::test(start_paused = true)]
    async fn att_orchestre_lache_les_veilleurs_sortent() {
        let j = journal();
        let o = demarrer(vec![
            simple("a", man("ma", deps(vec![dep("mb", false)])), sage("a", &j)),
            simple("b", man("mb", deps(vec![dep("mc", false)])), sage("b", &j)),
            simple("c", man("mc", &[]), sage("c", &j)),
            // `e` n'est jamais prêt : `d` attend, le veilleur de `e` est dans sa boucle,
            simple("d", man("md", deps(vec![dep("me", false)])), sage("d", &j)),
            simple("e", man("me", &[]), sans_pret("e", &j)),
        ])
        .unwrap();
        laisser_faire(1).await;
        let avant = vivantes();
        let suivis: Vec<Suivi> = ["a", "b", "c", "e"]
            .iter()
            .map(|n| o.suivi(n).unwrap())
            .collect();
        drop(o);
        laisser_faire(1).await;
        let apres = vivantes();
        eprintln!("A2 taches avant lâcher={avant} après={apres}");
        // Restent : 4 supervisions + 4 tâches de module = 8. Les 3 veilleurs (b, c, e) et l'attente de `d` sont sortis.
        assert_eq!(apres, 8, "veilleur ou attente resté vivant");
        // Le temps avance encore (pas de boucle à vide).
        laisser_faire(3600).await;
        for s in &suivis {
            s.demander_arret();
        }
        for s in &suivis {
            s.attendre_la_fin().await;
        }
        tokio::task::yield_now().await;
        assert_eq!(vivantes(), 0);
    }

    // A3. Orchestre lâché : la santé des dépendants se fige (Degrade collé, ou chute non vue).
    #[tokio::test(start_paused = true)]
    async fn att_orchestre_lache_fige_la_cascade() {
        let j = journal();
        let o = demarrer(vec![
            simple("a", man("ma", deps(vec![dep("mb", false)])), sage("a", &j)),
            simple(
                "b",
                man("mb", &[]),
                tombe_puis_revient(Duration::from_secs(5), Duration::from_secs(10)),
            ),
        ])
        .unwrap();
        laisser_faire(8).await;
        let (a, b) = (o.suivi("a").unwrap(), o.suivi("b").unwrap());
        assert_eq!(a.etat(), EtatModule::Degrade);
        drop(o);
        laisser_faire(60).await;
        assert_eq!(b.etat(), EtatModule::EnMarche);
        eprintln!(
            "A3 après lâcher : b={:?} a={:?} raison={:?}",
            b.etat(),
            a.etat(),
            a.sante().raison
        );
        // Constat : `a` reste Degrade « prérequis tombé : b » alors que `b` est revenu.
        assert_eq!(a.etat(), EtatModule::Degrade);
        a.demander_arret();
        b.demander_arret();
    }

    // A4. `arreter` n'attend pas un veilleur sans borne : prérequis jamais prêt, chaîne en attente, écartés.
    #[tokio::test(start_paused = true)]
    async fn att_arreter_rend_la_main_veilleurs_en_attente() {
        let j = journal();
        let [ma, mb, mc] = chaine();
        let o = demarrer(vec![
            simple("a", ma, sage("a", &j)),
            simple("b", mb, sage("b", &j)),
            simple("c", mc, sans_pret("c", &j)),
        ])
        .unwrap();
        laisser_faire(1).await;
        let t0 = Instant::now();
        let etats = tokio::time::timeout(Duration::from_secs(5), o.arreter())
            .await
            .unwrap();
        assert!(t0.elapsed() <= Duration::from_secs(1), "{:?}", t0.elapsed());
        assert_eq!(etat(&etats, "a").non_lance.as_deref(), Some(RAISON_ARRET));
        tokio::task::yield_now().await;
        assert_eq!(vivantes(), 0);
    }

    // A5. Délai dépassé puis écartement en cascade, puis arreter : veilleurs des écartés sortis avant.
    #[tokio::test(start_paused = true)]
    async fn att_delai_depasse_cascade_d_ecartement_sans_orphelin() {
        let j = journal();
        let [ma, mb, mc] = chaine();
        let o = demarrer(vec![
            simple("a", ma, sage("a", &j)),
            simple("b", mb, sage("b", &j)),
            simple(
                "c",
                avec_delai(mc, Duration::from_secs(3)),
                sans_pret("c", &j),
            ),
        ])
        .unwrap();
        laisser_faire(4).await;
        let etats = o.etats();
        assert_eq!(
            etat(&etats, "b").non_lance.as_deref(),
            Some("prérequis `c` : Arrete (erreur permanente : délai de démarrage dépassé)")
        );
        assert_eq!(
            etat(&etats, "a").non_lance.as_deref(),
            Some("prérequis `b` : écarté")
        );
        let c = etat(&etats, "c").sante.clone().unwrap();
        let chemin: Vec<_> = c.historique.iter().map(|t| t.vers).collect();
        assert_eq!(
            chemin,
            [
                EtatModule::Demarrage,
                EtatModule::EnEchec,
                EtatModule::Arrete
            ]
        );
        assert_eq!(c.bilan, None);
        // Supervision de c finie, tâche de c interrompue ; restent les veilleurs de c (boucle) seulement.
        eprintln!("A5 tâches vivantes après écartement : {}", vivantes());
        tokio::time::timeout(Duration::from_secs(5), o.arreter())
            .await
            .unwrap();
        tokio::task::yield_now().await;
        assert_eq!(vivantes(), 0);
    }

    // A6. Course `pret()` / échéance au même instant simulé : issue cohérente dans les deux cas.
    #[tokio::test(start_paused = true)]
    async fn att_pret_a_l_instant_de_l_echeance_est_coherent() {
        for decalage in [-1_000_000i64, -1, 0, 1_000_000] {
            let j = journal();
            let d = Duration::from_secs(5);
            let quand = Duration::from_nanos((d.as_nanos() as i64 + decalage) as u64);
            let o = demarrer(vec![
                simple("a", man("ma", deps(vec![dep("mb", false)])), sage("a", &j)),
                simple("b", avec_delai(man("mb", &[]), d), module("b", quand, &j)),
            ])
            .unwrap();
            laisser_faire(6).await;
            let etats = o.etats();
            let b = etat(&etats, "b").sante.clone().unwrap();
            let a = etat(&etats, "a");
            let passe = b.historique.iter().any(|t| t.vers == EtatModule::EnMarche);
            eprintln!(
                "A6 décalage {decalage} ns : b={:?} raison={:?} a lancé={}",
                b.etat,
                b.raison,
                a.sante.is_some()
            );
            if b.etat == EtatModule::Arrete {
                assert!(!passe, "arrêté pour délai alors qu'il a été en marche");
                assert!(a.sante.is_none());
                assert!(a
                    .non_lance
                    .as_deref()
                    .unwrap()
                    .contains("délai de démarrage dépassé"));
            } else {
                assert_eq!(b.etat, EtatModule::EnMarche);
                assert_eq!(a.sante.as_ref().unwrap().etat, EtatModule::EnMarche);
            }
            if decalage <= -1_000_000 {
                assert_eq!(b.etat, EtatModule::EnMarche);
            }
            if decalage > 0 {
                assert_eq!(b.etat, EtatModule::Arrete);
            }
            o.arreter().await;
        }
    }

    // A7. Panique du module à l'instant exact du délai, et panique avant tout `await` : la supervision tient.
    #[tokio::test(start_paused = true)]
    async fn att_panique_a_l_echeance_ne_casse_pas_la_supervision() {
        let d = Duration::from_secs(2);
        let entree = point_entree(move |_ctx| async move {
            sleep(d).await;
            panic!("boum à l'échéance");
            #[allow(unreachable_code)]
            Ok(bilan("jamais"))
        });
        let r = Reglages {
            instance: "p".into(),
            delai_arret: Duration::from_secs(1),
            delai_demarrage: Some(d),
            battement_max: Some(d),
            relances: 2,
            fenetre_relances: Duration::from_secs(3600),
        };
        let (s, fin) = crate::superviser(r, entree);
        laisser_faire(600).await;
        let sante = fin.await.expect("la supervision ne panique pas");
        eprintln!(
            "A7 fin : {:?} raison={:?} lancements={}",
            sante.etat, sante.raison, sante.lancements
        );
        assert!(matches!(
            sante.etat,
            EtatModule::Quarantaine | EtatModule::Arrete
        ));
        // Signalement sur une supervision finie : sans effet, sans panique.
        s.signaler_prerequis("x", true);
        s.signaler_prerequis("x", false);
        assert_eq!(s.etat(), sante.etat);
    }

    // A8. Ruse : le module ne peut pas masquer un prérequis tombé avec degrade / retabli / pret.
    #[tokio::test(start_paused = true)]
    async fn att_ruse_degrade_retabli_ne_masque_pas_le_prerequis() {
        let ruse = point_entree(|ctx| async move {
            ctx.pret();
            loop {
                tokio::select! {
                    _ = ctx.arret() => break,
                    _ = sleep(Duration::from_millis(10)) => {
                        ctx.retabli();
                        ctx.degrade("");
                        ctx.retabli();
                        ctx.pret();
                        ctx.degrade("tout va bien");
                        ctx.retabli();
                    }
                }
            }
            Ok(bilan("ruse"))
        });
        let o = demarrer(vec![
            simple("a", man("ma", deps(vec![dep("mb", false)])), ruse),
            simple(
                "b",
                man("mb", &[]),
                tombe_puis_revient(Duration::from_secs(5), Duration::from_secs(3600)),
            ),
        ])
        .unwrap();
        laisser_faire(6).await;
        let a = o.suivi("a").unwrap();
        let mut rx = a.lecture();
        // Observe chaque changement pendant 2 s : jamais EnMarche, raison toujours préfixée.
        let t_obs = Instant::now();
        let fin = t_obs + Duration::from_secs(2);
        let mut vus = 0;
        while Instant::now() < fin {
            {
                let i = rx.borrow_and_update();
                assert_eq!(i.sante.etat, EtatModule::Degrade);
                assert!(
                    i.sante
                        .raison
                        .as_deref()
                        .unwrap()
                        .starts_with("prérequis tombé : b"),
                    "{:?}",
                    i.sante.raison
                );
            }
            vus += 1;
            let _ = tokio::time::timeout(Duration::from_millis(3), rx.changed()).await;
        }
        assert!(vus > 100);
        let s = a.sante();
        assert!(
            !s.historique
                .iter()
                .any(|t| t.vers == EtatModule::EnMarche && t.quand >= t_obs),
            "rétabli malgré le prérequis tombé"
        );
        o.arreter().await;
    }

    // A9. Usurpation : un module peut écrire lui-même « prérequis tombé : b » alors que b va bien.
    #[tokio::test(start_paused = true)]
    async fn att_un_module_peut_imiter_la_raison_d_un_prerequis_tombe() {
        let j = journal();
        let faux = point_entree(|ctx| async move {
            ctx.pret();
            ctx.degrade("prérequis tombé : b");
            ctx.arret().await;
            Ok(bilan("faux"))
        });
        let o = demarrer(vec![
            simple("a", man("ma", deps(vec![dep("mb", false)])), faux),
            simple("b", man("mb", &[]), sage("b", &j)),
        ])
        .unwrap();
        laisser_faire(1).await;
        assert_eq!(sante_de(&o, "b").etat, EtatModule::EnMarche);
        let a = sante_de(&o, "a");
        eprintln!("A9 a={:?} raison={:?}", a.etat, a.raison);
        assert_eq!(a.raison.as_deref(), Some("prérequis tombé : b"));
        o.arreter().await;
    }

    // A10. Arrêt individuel du prérequis (Suivi::demander_arret) : selon l'instant, Degrade levé ou collé.
    #[tokio::test(start_paused = true)]
    async fn att_arret_individuel_du_prerequis() {
        // (attente avant l'arrêt de b, état attendu de b à cet instant)
        for (quand, etat_b) in [
            (2u64, EtatModule::EnMarche), // en marche : fin avec bilan
            (5, EtatModule::Relance),     // attente de relance (100 ms) : sans bilan
            (6, EtatModule::Demarrage),   // démarrage de la relance : bilan
        ] {
            let j = journal();
            let o = demarrer(vec![
                simple("a", man("ma", deps(vec![dep("mb", false)])), sage("a", &j)),
                simple(
                    "b",
                    man("mb", &[]),
                    tombe_puis_revient(Duration::from_secs(5), Duration::from_secs(3600)),
                ),
            ])
            .unwrap();
            sleep(Duration::from_secs(quand)).await;
            if quand == 5 {
                sleep(Duration::from_millis(50)).await;
            }
            let b = o.suivi("b").unwrap();
            assert_eq!(b.etat(), etat_b);
            b.demander_arret();
            laisser_faire(5).await;
            let (sa, sb) = (sante_de(&o, "a"), sante_de(&o, "b"));
            eprintln!(
                "A10 arrêt de b en {etat_b:?} : b={:?} bilan={} -> a={:?} raison={:?} degrade_vu={}",
                sb.etat, sb.bilan.is_some(), sa.etat, sa.raison, a_ete_degrade(&sa)
            );
            assert_eq!(sb.etat, EtatModule::Arrete);
            o.arreter().await;
        }
    }

    // A11. Dépendant lancé alors que le prérequis est déjà arrêté sur erreur (passé par EnMarche) :
    // lancé quand même (règle D-03b), et Degrade durable.
    #[tokio::test(start_paused = true)]
    async fn att_dependant_tardif_d_un_prerequis_mort_est_lance_degrade() {
        let j = journal();
        let o = demarrer(vec![
            simple(
                "a",
                man("ma", deps(vec![dep("mb", false), dep("mc", false)])),
                sage("a", &j),
            ),
            // b : prêt puis délai dépassé à la relance.
            simple(
                "b",
                avec_delai(man("mb", &[]), Duration::from_secs(3)),
                tombe_puis_revient(Duration::from_secs(1), Duration::from_secs(3600)),
            ),
            // c : prêt seulement après 30 s.
            simple(
                "c",
                man("mc", &[]),
                module("c", Duration::from_secs(30), &j),
            ),
        ])
        .unwrap();
        laisser_faire(40).await;
        let b = sante_de(&o, "b");
        assert_eq!(b.etat, EtatModule::Arrete);
        assert_eq!(
            b.raison.as_deref(),
            Some("erreur permanente : délai de démarrage dépassé")
        );
        assert_eq!(b.lancements, 2);
        let etats = o.etats();
        let a = etat(&etats, "a");
        eprintln!(
            "A11 a : sante={:?} non_lance={:?}",
            a.sante.as_ref().map(|s| (s.etat, s.raison.clone())),
            a.non_lance
        );
        let a = a.sante.clone().expect("lancé");
        assert_eq!(a.etat, EtatModule::Degrade);
        assert_eq!(a.raison.as_deref(), Some("prérequis tombé : b"));
        laisser_faire(36_000).await;
        assert_eq!(sante_de(&o, "a").etat, EtatModule::Degrade);
        assert_eq!(sante_de(&o, "a").lancements, 1);
        o.arreter().await;
    }

    // A12. Q-47 : délai dépassé pendant une relance, dépendants déjà lancés : Degrade durable, pas d'arrêt en chaîne.
    #[tokio::test(start_paused = true)]
    async fn att_q47_delai_depasse_en_relance_degrade_durable() {
        let j = journal();
        let o = demarrer(vec![
            simple("a", man("ma", deps(vec![dep("mb", false)])), sage("a", &j)),
            simple(
                "b",
                avec_delai(man("mb", &[]), Duration::from_secs(3)),
                tombe_puis_revient(Duration::from_secs(5), Duration::from_secs(3600)),
            ),
        ])
        .unwrap();
        laisser_faire(36_000).await;
        let b = sante_de(&o, "b");
        assert_eq!(
            (b.etat, b.lancements, b.bilan.is_none()),
            (EtatModule::Arrete, 2, true)
        );
        let a = sante_de(&o, "a");
        assert_eq!((a.etat, a.lancements), (EtatModule::Degrade, 1));
        assert_eq!(a.raison.as_deref(), Some("prérequis tombé : b"));
        let etats = o.arreter().await;
        assert_eq!(
            etat(&etats, "a").sante.as_ref().unwrap().bilan,
            Some(bilan("propre"))
        );
    }

    // A14. Section synchrone du prérequis à cheval sur l'échéance (multi-thread, temps réel) :
    // jugé trop lent, mais son `pret()` passe avant que l'interruption prenne effet.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn att_pret_pendant_l_interruption_lance_les_dependants() {
        let j = journal();
        let lent = point_entree(|ctx| async move {
            // Calcul sans point d'attente de 100 ms : l'échéance (50 ms) tombe dedans.
            let t0 = std::time::Instant::now();
            while t0.elapsed() < Duration::from_millis(100) {
                std::hint::spin_loop();
            }
            ctx.pret();
            ctx.arret().await;
            Ok(bilan("lent"))
        });
        let o = demarrer(vec![
            simple("a", man("ma", deps(vec![dep("mb", false)])), sage("a", &j)),
            simple(
                "b",
                avec_delai(man("mb", &[]), Duration::from_millis(50)),
                lent,
            ),
        ])
        .unwrap();
        tokio::time::sleep(Duration::from_millis(400)).await;
        let etats = o.etats();
        let b = etat(&etats, "b").sante.clone().unwrap();
        let a = etat(&etats, "a");
        eprintln!(
            "A14 b={:?} raison={:?} chemin={:?}\n    a: sante={:?} non_lance={:?}",
            b.etat,
            b.raison,
            b.historique.iter().map(|t| t.vers).collect::<Vec<_>>(),
            a.sante.as_ref().map(|s| (s.etat, s.raison.clone())),
            a.non_lance
        );
        o.arreter().await;
        // Attendu par l'ADR-0006 D1 : b arrêté pour délai => a écarté, b jamais EnMarche.
        assert!(
            a.sante.is_none(),
            "dépendant lancé alors que le prérequis est arrêté pour délai de démarrage"
        );
    }

    // A15. Parade sans test (mutation X2) : un prérequis en cours d'arrêt (`EnArret`) n'est pas tombé.
    #[tokio::test(start_paused = true)]
    async fn att_prerequis_en_cours_d_arret_ne_degrade_pas() {
        let j = journal();
        let lent_a_finir = point_entree(|ctx| async move {
            ctx.pret();
            ctx.arret().await;
            sleep(Duration::from_millis(500)).await;
            Ok(bilan("fini"))
        });
        let o = demarrer(vec![
            simple("a", man("ma", deps(vec![dep("mb", false)])), sage("a", &j)),
            simple("b", man("mb", &[]), lent_a_finir),
        ])
        .unwrap();
        laisser_faire(1).await;
        o.suivi("b").unwrap().demander_arret();
        sleep(Duration::from_millis(250)).await;
        assert_eq!(sante_de(&o, "b").etat, EtatModule::EnArret);
        assert_eq!(sante_de(&o, "a").etat, EtatModule::EnMarche);
        laisser_faire(5).await;
        assert_eq!(sante_de(&o, "b").bilan, Some(bilan("fini")));
        let a = sante_de(&o, "a");
        assert_eq!(a.etat, EtatModule::EnMarche);
        assert!(!a_ete_degrade(&a));
        o.arreter().await;
    }

    // A16. Parade sans test (mutation X4) : `degrade` avant `pret()` est sans effet, même après `pret()`.
    #[tokio::test(start_paused = true)]
    async fn att_degrade_avant_pret_est_sans_effet() {
        let entree = point_entree(|ctx| async move {
            ctx.degrade("trop tôt");
            ctx.pret();
            ctx.arret().await;
            Ok(bilan("x"))
        });
        let r = Reglages {
            instance: "tot".into(),
            delai_arret: Duration::from_secs(1),
            delai_demarrage: None,
            battement_max: None,
            relances: 0,
            fenetre_relances: Duration::from_secs(60),
        };
        let (s, fin) = crate::superviser(r, entree);
        laisser_faire(1).await;
        let sante = s.sante();
        assert_eq!(sante.etat, EtatModule::EnMarche);
        assert_eq!(sante.raison, None);
        assert!(!a_ete_degrade(&sante));
        s.demander_arret();
        fin.await.unwrap();
    }
}
