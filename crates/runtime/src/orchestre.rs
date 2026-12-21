//! Orchestre : lance plusieurs modules, chacun dès que ses propres prérequis sont en marche, et les
//! arrête dans l'ordre inverse du plan.

use crate::{
    superviser, verifier, Assemblage, ErreurRegistre, EtatModule, Inscription, PointEntree,
    Reglages, Sante, Suivi,
};
use std::sync::Arc;
use tokio::sync::watch;
use tokio::task::JoinHandle;

const RAISON_ARRET: &str = "arrêt demandé avant le lancement";

/// Un module à lancer : son inscription et son point d'entrée.
pub struct ModuleALancer {
    pub inscription: Inscription,
    pub entree: PointEntree,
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

/// Lance et arrête un ensemble de modules. Si l'orchestre est lâché sans `arreter`, les supervisions
/// déjà lancées continuent et plus aucun module n'est lancé ; `arreter` est la seule fin propre.
pub struct Orchestre {
    /// Instances dans l'ordre du plan.
    instances: Vec<String>,
    postes: watch::Receiver<Vec<Poste>>,
    arret: watch::Sender<bool>,
    lanceur: JoinHandle<Lances>,
}

impl Orchestre {
    /// Vérifie l'assemblage. En cas d'erreur, rien n'est lancé. Sinon rend aussitôt : les lancements
    /// se font en tâche de fond, chaque module dès que ses prérequis sont en marche. À appeler dans un
    /// runtime tokio.
    pub fn demarrer(
        bus: Vec<String>,
        espaces: Vec<String>,
        modules: Vec<ModuleALancer>,
    ) -> Result<Self, ErreurRegistre> {
        let plan = verifier(&Assemblage {
            bus,
            espaces,
            inscriptions: modules.iter().map(|m| m.inscription.clone()).collect(),
        })?;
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
            postes_tx,
            arret_rx,
        ));
        Ok(Self {
            instances,
            postes,
            arret,
            lanceur,
        })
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
        } = self;
        arret.send_replace(true);
        let vus = postes.borrow().clone();
        match lanceur.await {
            Ok(lances) => {
                // Un module après l'autre : le suivant n'est arrêté qu'une fois le précédent fini.
                // Le délai est celui du module, appliqué par son superviseur.
                for (k, fin) in lances.into_iter().rev() {
                    if let Some(Poste::Lance(s)) = postes.borrow().get(k) {
                        s.demander_arret();
                    }
                    let _ = fin.await;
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
        etats_des(&instances, &postes)
    }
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
    // Pas de délai propre : l'attente dure tant que le prérequis est en `Demarrage` ou en `Relance`.
    // Limite connue : un module sans `battement_max` qui n'appelle jamais `pret()` retient seulement
    // ceux qui en dépendent, jusqu'à l'arrêt.
    tokio::select! {
        biased;
        _ = arret.wait_for(|a| *a) => Err(RAISON_ARRET.to_string()),
        en_marche = s.attendre_un(&[EtatModule::EnMarche, EtatModule::Degrade]) => {
            // Un module rapide a pu être en marche puis fini avant que l'attente le voie.
            let passe_par_la = || {
                s.sante()
                    .historique
                    .iter()
                    .any(|t| matches!(t.vers, EtatModule::EnMarche))
            };
            if en_marche || passe_par_la() {
                Ok(())
            } else {
                Err(format!("prérequis `{nom}` : {:?}", s.etat()))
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
    } = module;
    let reglages = Reglages::du_manifeste(&inscription.instance, inscription.manifeste);
    let (suivi, fin) = superviser(reglages, entree);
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
    postes: watch::Sender<Vec<Poste>>,
    arret: watch::Receiver<bool>,
) -> Lances {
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
    let postes = Arc::new(postes);
    let mut taches = Vec::new();
    for (k, &i) in ordre.iter().enumerate() {
        let Some(module) = modules[i].take() else {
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
                siens,
                postes.clone(),
                arret.clone(),
            )),
        ));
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
    lances
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{point_entree, Bilan, ErreurModule, Liaison, API};
    use fluxrust_core::{Besoin, Budgets, Dependance, Manifeste, Version};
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
        Orchestre::demarrer(vec![], vec![], modules)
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
            Some("prérequis `x` : Arrete")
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
        let o = demarrer(vec![
            a_lancer("c", m_c, vec![lien], sage("c", &j)),
            simple("p", m_p, module("p", Duration::from_secs(5), &j)),
        ])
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
        assert_eq!(a.non_lance.as_deref(), Some("prérequis `b` : Quarantaine"));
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
            Some("prérequis `b` : Arrete")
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
            Some("prérequis `c` : Arrete")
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
            Some("prérequis `z` : Arrete")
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
}
