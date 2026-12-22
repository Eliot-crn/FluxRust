//! Vérification pure d'un assemblage : droits, liaisons, dépendances, ordre de démarrage.

use crate::API;
use fluxrust_core::{nom_valide, Manifeste, Version};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::time::Duration;

/// Liaison d'un rôle du manifeste à une ressource (bus, espace, ou `<instance>.<lien>`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Liaison {
    pub role: &'static str,
    pub ressource: String,
}

/// Une instance de module dans l'assemblage. Pas de point d'entrée ici (D-03).
#[derive(Debug, Clone)]
pub struct Inscription {
    pub instance: String,
    pub manifeste: &'static Manifeste,
    pub liaisons: Vec<Liaison>,
}

/// Ce qui existe (bus, espaces de stockage) et ce qu'on veut démarrer.
#[derive(Debug, Clone, Default)]
pub struct Assemblage {
    pub bus: Vec<String>,
    pub espaces: Vec<String>,
    pub inscriptions: Vec<Inscription>,
}

/// Droit accordé : une capacité sur une ressource. Affiché `can.lire:moteur`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Droit {
    pub capacite: &'static str,
    pub ressource: String,
}

impl fmt::Display for Droit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.capacite, self.ressource)
    }
}

/// Résultat accepté : `ordre` = indices d'inscriptions (dépendances d'abord), `droits[i]` = droits de l'inscription `i`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    pub ordre: Vec<usize>,
    pub droits: Vec<Vec<Droit>>,
    /// Par inscription : indices des inscriptions qui doivent être en marche avant son lancement.
    pub prerequis: Vec<Vec<usize>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErreurRegistre {
    IdInvalide {
        nom: String,
    },
    IdDuplique {
        id: String,
    },
    InstanceDupliquee {
        instance: String,
    },
    ApiIncompatible {
        id: String,
        api: Version,
    },
    CapaciteInconnue {
        id: String,
        capacite: String,
    },
    Privilegie {
        id: String,
        capacite: String,
    },
    RoleNonLie {
        instance: String,
        role: String,
    },
    LiaisonSansBesoin {
        instance: String,
        role: String,
    },
    DependanceAbsente {
        id: String,
        dependance: String,
    },
    DependanceIncompatible {
        id: String,
        dependance: String,
    },
    /// Chemin d'instances, la première répétée à la fin.
    Cycle(Vec<String>),
    BudgetManquant {
        id: String,
        budget: &'static str,
    },
    RessourceExclusive {
        ressource: String,
    },
    /// `champ` : `"delai_arret"`, `"battement_max"` ou `"delai_demarrage"` (nul).
    DureeHorsBornes {
        id: String,
        champ: &'static str,
    },
}

impl fmt::Display for ErreurRegistre {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IdInvalide { nom } => write!(f, "nom invalide : « {nom} »"),
            Self::IdDuplique { id } => {
                write!(f, "deux manifestes différents portent l'id « {id} »")
            }
            Self::InstanceDupliquee { instance } => {
                write!(f, "instance « {instance} » déclarée deux fois")
            }
            Self::ApiIncompatible { id, api } => write!(
                f,
                "le module « {id} » vise l'API {}.{}.{}, incompatible avec le runtime",
                api.majeur, api.mineur, api.correctif
            ),
            Self::CapaciteInconnue { id, capacite } => {
                write!(
                    f,
                    "le module « {id} » demande la capacité inconnue « {capacite} »"
                )
            }
            Self::Privilegie { id, capacite } => {
                write!(
                    f,
                    "le module « {id} » demande le droit privilégié « {capacite} », refusé"
                )
            }
            Self::RoleNonLie { instance, role } => {
                write!(f, "le rôle « {role} » de l'instance « {instance} » n'est pas lié à une ressource existante")
            }
            Self::LiaisonSansBesoin { instance, role } => {
                write!(
                    f,
                    "l'instance « {instance} » lie le rôle « {role} » qu'elle ne déclare pas"
                )
            }
            Self::DependanceAbsente { id, dependance } => {
                write!(
                    f,
                    "le module « {id} » dépend de « {dependance} », absent de l'assemblage"
                )
            }
            Self::DependanceIncompatible { id, dependance } => {
                write!(
                    f,
                    "aucune version de « {dependance} » ne satisfait le module « {id} »"
                )
            }
            Self::Cycle(chemin) => write!(f, "cycle de démarrage : {}", chemin.join(" -> ")),
            Self::BudgetManquant { id, budget } => {
                write!(
                    f,
                    "le module « {id} » n'a pas renseigné le budget « {budget} »"
                )
            }
            Self::RessourceExclusive { ressource } => {
                write!(f, "la ressource « {ressource} » a deux écrivains")
            }
            Self::DureeHorsBornes { id, champ } => {
                write!(
                    f,
                    "le module « {id} » déclare « {champ} » hors des bornes permises"
                )
            }
        }
    }
}

impl std::error::Error for ErreurRegistre {}

const CAPACITES: [&str; 7] = [
    "can.lire",
    "can.emettre",
    "flux.abonner",
    "flux.publier",
    "stockage.lire",
    "stockage.ecrire",
    "config.lire",
];

fn invalide(nom: &str) -> ErreurRegistre {
    ErreurRegistre::IdInvalide {
        nom: nom.to_string(),
    }
}

fn budgets_requis(m: &Manifeste) -> Result<(), ErreurRegistre> {
    let b = &m.budgets;
    let a = |c: &str| m.besoins.iter().any(|x| x.capacite == c);
    let lit = a("can.lire") || a("flux.abonner");
    let ecrit = a("can.emettre") || a("flux.publier");
    let fournit = !m.fournit.is_empty();
    // Un lien, un stockage et un `fournit` prennent une session ; un `fournit` ouvre aussi des files (MOD-34, MOD-35).
    let session = lit || fournit || a("flux.publier") || a("stockage.lire") || a("stockage.ecrire");
    let champs = [
        ("relances", b.relances == 0),
        ("fenetre_relances", b.fenetre_relances.is_zero()),
        ("file_entree", (lit || fournit) && b.file_entree == 0),
        ("sessions", session && b.sessions == 0),
        ("travaux", ecrit && b.travaux == 0),
        (
            "disque_octets",
            a("stockage.ecrire") && b.disque_octets == 0,
        ),
    ];
    match champs.into_iter().find(|(_, manque)| *manque) {
        Some((budget, _)) => Err(ErreurRegistre::BudgetManquant {
            id: m.id.to_string(),
            budget,
        }),
        None => Ok(()),
    }
}

/// shortcut: plafonds de sûreté, pas des réglages (Q-40) ; à revoir avec les mesures (D-09).
/// `delai_arret` : `Orchestre::arreter` arrête un module après l'autre, donc dure au plus la somme
/// des délais. `battement_max` : au-delà, `Instant + Duration` déborde dans `superviseur.rs` (A7b).
pub(crate) const DELAI_ARRET_MAX: Duration = Duration::from_secs(60);
/// Plafond de `battement_max` (Q-40) : au-delà, `Instant + Duration` déborde dans `superviseur.rs`.
pub(crate) const BATTEMENT_MAX_PLAFOND: Duration = Duration::from_secs(60);

/// Refuse un `delai_arret` ou un `battement_max` au-delà des plafonds (borne incluse),
/// et un `delai_demarrage` nul (aucun plafond : Q-46).
fn durees_bornees(m: &Manifeste) -> Result<(), ErreurRegistre> {
    let champ = if m.delai_arret > DELAI_ARRET_MAX {
        "delai_arret"
    } else if m.battement_max.is_some_and(|d| d > BATTEMENT_MAX_PLAFOND) {
        "battement_max"
    } else if m.delai_demarrage.is_zero() {
        "delai_demarrage"
    } else {
        return Ok(());
    };
    Err(ErreurRegistre::DureeHorsBornes {
        id: m.id.to_string(),
        champ,
    })
}

/// Index de lecture d'un assemblage, construit une fois par `verifier` (D11B-03) : les recherches par
/// `id`, par instance, par bus et par espace ne balaient plus `inscriptions`.
/// - `par_id` : pour chaque `manifeste.id`, les indices d'inscriptions, en ordre croissant (ordre d'inscription,
///   dont dépendent `aretes`, donc `ordre` et le chemin d'un `Cycle`) ;
/// - `par_instance` : pour chaque nom d'instance, **tous** les indices, en ordre croissant (les doublons ne sont
///   refusés qu'au fil de la première boucle de `verifier`, `fournisseur` doit voir les mêmes inscriptions
///   que l'ancien balayage) ;
/// - `bus`, `espaces` : ensembles de noms ; `nom_invalide` : premier nom invalide parmi bus puis espaces.
///
/// Les tables ne servent qu'à des recherches par clé : aucune itération dessus ne produit un résultat (déterminisme).
/// Le temps reste proportionnel aux inscriptions, aux liaisons et aux arêtes rendues : `k` instances d'un `id`
/// dont dépendent `m` modules donnent `k × m` arêtes, taille de la sortie et non un balayage.
struct Index<'a> {
    a: &'a Assemblage,
    par_id: HashMap<&'a str, Vec<usize>>,
    par_instance: HashMap<&'a str, Vec<usize>>,
    bus: HashSet<&'a str>,
    espaces: HashSet<&'a str>,
    nom_invalide: Option<&'a str>,
}

impl<'a> Index<'a> {
    fn new(a: &'a Assemblage) -> Self {
        let mut par_id: HashMap<&str, Vec<usize>> = HashMap::new();
        let mut par_instance: HashMap<&str, Vec<usize>> = HashMap::new();
        for (i, ins) in a.inscriptions.iter().enumerate() {
            par_id.entry(ins.manifeste.id).or_default().push(i);
            par_instance.entry(&ins.instance).or_default().push(i);
        }
        Index {
            a,
            par_id,
            par_instance,
            bus: a.bus.iter().map(String::as_str).collect(),
            espaces: a.espaces.iter().map(String::as_str).collect(),
            nom_invalide: a
                .bus
                .iter()
                .chain(&a.espaces)
                .map(String::as_str)
                .find(|n| !nom_valide(n)),
        }
    }

    /// Indices des inscriptions d'un `id`, en ordre d'inscription.
    fn instances_de(&self, id: &str) -> &[usize] {
        self.par_id.get(id).map_or(&[], Vec::as_slice)
    }
}

/// Indice de l'instance fournissant le lien `<instance>.<lien>`, si elle existe.
fn fournisseur(x: &Index, ressource: &str) -> Option<usize> {
    let (inst, lien) = ressource.split_once('.')?;
    x.par_instance
        .get(inst)?
        .iter()
        .copied()
        .find(|&i| x.a.inscriptions[i].manifeste.fournit.contains(&lien))
}

fn ressource_existe(x: &Index, capacite: &str, ressource: &str) -> bool {
    if capacite.starts_with("can.") {
        x.bus.contains(ressource)
    } else if capacite.starts_with("stockage.") {
        x.espaces.contains(ressource)
    } else {
        fournisseur(x, ressource).is_some()
    }
}

fn roles(x: &Index, ins: &Inscription) -> Result<(), ErreurRegistre> {
    for (i, l) in ins.liaisons.iter().enumerate() {
        if ins.liaisons[..i].iter().any(|p| p.role == l.role) {
            return Err(ErreurRegistre::LiaisonSansBesoin {
                instance: ins.instance.clone(),
                role: l.role.to_string(),
            });
        }
    }
    if let Some(nom) = x.nom_invalide {
        return Err(invalide(nom));
    }
    let non_lie = |role: &str| ErreurRegistre::RoleNonLie {
        instance: ins.instance.clone(),
        role: role.to_string(),
    };
    for b in ins
        .manifeste
        .besoins
        .iter()
        .filter(|b| b.capacite != "config.lire")
    {
        let ok = ins
            .liaisons
            .iter()
            .find(|l| l.role == b.role)
            .is_some_and(|l| ressource_existe(x, b.capacite, &l.ressource));
        if !ok {
            return Err(non_lie(b.role));
        }
    }
    for l in &ins.liaisons {
        let besoin = ins
            .manifeste
            .besoins
            .iter()
            .any(|b| b.role == l.role && b.capacite != "config.lire");
        if !besoin {
            return Err(ErreurRegistre::LiaisonSansBesoin {
                instance: ins.instance.clone(),
                role: l.role.to_string(),
            });
        }
    }
    Ok(())
}

/// Ressource liée à un besoin déjà validé (nom d'instance pour `config.lire`).
fn ressource_du_besoin(ins: &Inscription, role: &str, capacite: &str) -> String {
    if capacite == "config.lire" {
        return ins.instance.clone();
    }
    ins.liaisons
        .iter()
        .find(|l| l.role == role)
        .map(|l| l.ressource.clone())
        .unwrap_or_default()
}

/// Parcours en profondeur itératif (pile explicite) : la profondeur ne dépend pas de la pile du fil.
fn visiter(
    racine: usize,
    aretes: &[Vec<usize>],
    etat: &mut [u8],
    ordre: &mut Vec<usize>,
    noms: &[&str],
) -> Result<(), ErreurRegistre> {
    // (nœud, index de la prochaine arête à suivre) ; les nœuds de la pile forment le chemin courant.
    let mut pile: Vec<(usize, usize)> = vec![(racine, 0)];
    etat[racine] = 1;
    while let Some(&mut (i, ref mut k)) = pile.last_mut() {
        let Some(&j) = aretes[i].get(*k) else {
            etat[i] = 2;
            ordre.push(i);
            pile.pop();
            continue;
        };
        *k += 1;
        match etat[j] {
            1 => {
                let debut = pile.iter().position(|&(x, _)| x == j).unwrap_or(0);
                let mut c: Vec<String> = pile[debut..]
                    .iter()
                    .map(|&(x, _)| noms[x].to_string())
                    .collect();
                c.push(noms[j].to_string());
                return Err(ErreurRegistre::Cycle(c));
            }
            0 => {
                etat[j] = 1;
                pile.push((j, 0));
            }
            _ => {}
        }
    }
    Ok(())
}

/// Accepte ou refuse un assemblage. Pure : rend la première erreur, toujours la même.
pub fn verifier(assemblage: &Assemblage) -> Result<Plan, ErreurRegistre> {
    let a = assemblage;
    let x = Index::new(a);
    let mut instances: HashSet<&str> = HashSet::new();
    let mut vus: HashMap<&str, &Manifeste> = HashMap::new();
    for ins in &a.inscriptions {
        let m = ins.manifeste;
        if !nom_valide(&ins.instance) {
            return Err(invalide(&ins.instance));
        }
        if !instances.insert(&ins.instance) {
            return Err(ErreurRegistre::InstanceDupliquee {
                instance: ins.instance.clone(),
            });
        }
        if !nom_valide(m.id) {
            return Err(invalide(m.id));
        }
        if let Some(nom) = m.fournit.iter().find(|n| !nom_valide(n)) {
            return Err(invalide(nom));
        }
        // Tant qu'aucune erreur n'est rendue, les manifestes déjà vus d'un même `id` sont égaux : comparer au premier, c'est comparer à tous.
        let premier = *vus.entry(m.id).or_insert(m);
        if *premier != *m {
            return Err(ErreurRegistre::IdDuplique {
                id: m.id.to_string(),
            });
        }
        if !API.satisfait(m.api) {
            return Err(ErreurRegistre::ApiIncompatible {
                id: m.id.to_string(),
                api: m.api,
            });
        }
        for b in m.besoins {
            let (id, capacite) = (m.id.to_string(), b.capacite.to_string());
            if b.capacite.starts_with("privilegie.") {
                return Err(ErreurRegistre::Privilegie { id, capacite });
            }
            if !CAPACITES.contains(&b.capacite) {
                return Err(ErreurRegistre::CapaciteInconnue { id, capacite });
            }
        }
        budgets_requis(m)?;
        durees_bornees(m)?;
        roles(&x, ins)?;
    }

    // Un seul écrivain par espace de stockage ; bus et liens se partagent.
    let mut ecrivains: HashSet<&str> = HashSet::new();
    for ins in &a.inscriptions {
        for b in ins
            .manifeste
            .besoins
            .iter()
            .filter(|b| b.capacite == "stockage.ecrire")
        {
            if let Some(l) = ins.liaisons.iter().find(|l| l.role == b.role) {
                if !ecrivains.insert(&l.ressource) {
                    return Err(ErreurRegistre::RessourceExclusive {
                        ressource: l.ressource.clone(),
                    });
                }
            }
        }
    }

    for ins in &a.inscriptions {
        let m = ins.manifeste;
        for d in m.dependances {
            let candidats = x.instances_de(d.id);
            let (id, dependance) = (m.id.to_string(), d.id.to_string());
            if candidats.is_empty() {
                if !d.optionnelle {
                    return Err(ErreurRegistre::DependanceAbsente { id, dependance });
                }
            } else if !candidats
                .iter()
                .any(|&j| a.inscriptions[j].manifeste.version.satisfait(d.version_min))
            {
                return Err(ErreurRegistre::DependanceIncompatible { id, dependance });
            }
        }
    }

    let aretes: Vec<Vec<usize>> = a
        .inscriptions
        .iter()
        .map(|ins| {
            let mut v: Vec<usize> = Vec::new();
            for d in ins.manifeste.dependances {
                v.extend(x.instances_de(d.id));
            }
            for b in ins
                .manifeste
                .besoins
                .iter()
                .filter(|b| b.capacite.starts_with("flux."))
            {
                if let Some(l) = ins.liaisons.iter().find(|l| l.role == b.role) {
                    v.extend(fournisseur(&x, &l.ressource));
                }
            }
            v
        })
        .collect();
    let noms: Vec<&str> = a.inscriptions.iter().map(|i| i.instance.as_str()).collect();
    let mut etat = vec![0u8; noms.len()];
    let mut ordre = Vec::with_capacity(noms.len());
    for i in 0..noms.len() {
        if etat[i] == 0 {
            visiter(i, &aretes, &mut etat, &mut ordre, &noms)?;
        }
    }

    let droits = a
        .inscriptions
        .iter()
        .map(|ins| {
            ins.manifeste
                .besoins
                .iter()
                .map(|b| Droit {
                    capacite: b.capacite,
                    ressource: ressource_du_besoin(ins, b.role, b.capacite),
                })
                .collect()
        })
        .collect();
    // Prérequis : instances de chaque dépendance obligatoire et fournisseur de chaque lien.
    // Une dépendance optionnelle pèse sur `ordre` mais n'est pas un prérequis.
    let prerequis = a
        .inscriptions
        .iter()
        .map(|ins| {
            let mut v: Vec<usize> = Vec::new();
            for d in ins.manifeste.dependances.iter().filter(|d| !d.optionnelle) {
                v.extend(x.instances_de(d.id));
            }
            for b in ins
                .manifeste
                .besoins
                .iter()
                .filter(|b| b.capacite.starts_with("flux."))
            {
                if let Some(l) = ins.liaisons.iter().find(|l| l.role == b.role) {
                    v.extend(fournisseur(&x, &l.ressource));
                }
            }
            v.sort_unstable();
            v.dedup();
            v
        })
        .collect();
    Ok(Plan {
        ordre,
        droits,
        prerequis,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluxrust_core::{Besoin, Budgets, Dependance};

    const B: Budgets = Budgets {
        file_entree: 8,
        sessions: 2,
        travaux: 4,
        relances: 3,
        fenetre_relances: Duration::from_secs(60),
        disque_octets: 1 << 20,
    };

    const fn man(
        id: &'static str,
        besoins: &'static [Besoin],
        dependances: &'static [Dependance],
        fournit: &'static [&'static str],
    ) -> Manifeste {
        Manifeste {
            id,
            version: Version::new(1, 2, 0),
            api: API,
            besoins,
            dependances,
            fournit,
            budgets: B,
            delai_arret: Duration::from_secs(1),
            delai_demarrage: Duration::from_secs(1),
            battement_max: None,
        }
    }

    const fn bs(capacite: &'static str, role: &'static str) -> Besoin {
        Besoin { capacite, role }
    }

    const fn dep(id: &'static str, min: Version, optionnelle: bool) -> Dependance {
        Dependance {
            id,
            version_min: min,
            optionnelle,
        }
    }

    static CAPTEUR: Manifeste = man("capteur", &[bs("can.emettre", "sortie")], &[], &["trames"]);
    static ENREG: Manifeste = man(
        "enreg",
        &[
            bs("flux.abonner", "entree"),
            bs("stockage.ecrire", "disque"),
            bs("config.lire", "cfg"),
        ],
        &[],
        &[],
    );
    static LECTEUR: Manifeste = man("lecteur", &[bs("can.lire", "entree")], &[], &[]);
    static NU: Manifeste = man("nu", &[], &[], &[]);

    fn sl<T>(v: Vec<T>) -> &'static [T] {
        Box::leak(v.into_boxed_slice())
    }

    fn lie(m: Manifeste) -> &'static Manifeste {
        Box::leak(Box::new(m))
    }

    fn ins(
        instance: &str,
        m: &'static Manifeste,
        liaisons: &[(&'static str, &str)],
    ) -> Inscription {
        Inscription {
            instance: instance.into(),
            manifeste: m,
            liaisons: liaisons
                .iter()
                .map(|(r, s)| Liaison {
                    role: r,
                    ressource: (*s).into(),
                })
                .collect(),
        }
    }

    fn asm(inscriptions: Vec<Inscription>) -> Assemblage {
        Assemblage {
            bus: vec!["moteur".into(), "bus_2".into()],
            espaces: vec!["disque1".into(), "disque2".into()],
            inscriptions,
        }
    }

    fn seul(
        m: &'static Manifeste,
        liaisons: &[(&'static str, &str)],
    ) -> Result<Plan, ErreurRegistre> {
        verifier(&asm(vec![ins("i", m, liaisons)]))
    }

    /// Budget manquant d'un manifeste seul (avec un fournisseur `p` du lien `l` pour les besoins `flux.*`).
    fn manquant(
        besoins: &'static [Besoin],
        fournit: &'static [&'static str],
        liaisons: &[(&'static str, &str)],
        budgets: Budgets,
    ) -> Option<&'static str> {
        static FOURNISSEUR: Manifeste = man("fournisseur", &[], &[], &["l"]);
        let m = lie(Manifeste {
            budgets,
            ..man("m", besoins, &[], fournit)
        });
        let a = asm(vec![ins("p", &FOURNISSEUR, &[]), ins("i", m, liaisons)]);
        match verifier(&a) {
            Err(ErreurRegistre::BudgetManquant { budget, .. }) => Some(budget),
            Err(autre) => panic!("autre refus : {autre:?}"),
            Ok(_) => None,
        }
    }

    #[test]
    fn budget_de_sessions_exige_pour_lien_stockage_et_fournit() {
        let sans_session = Budgets { sessions: 0, ..B };
        let sans_file = Budgets {
            file_entree: 0,
            ..B
        };
        let publier = sl(vec![bs("flux.publier", "e")]);
        let abonner = sl(vec![bs("flux.abonner", "e")]);
        let lire = sl(vec![bs("stockage.lire", "d")]);
        let ecrire = sl(vec![bs("stockage.ecrire", "d")]);
        let flux = [("e", "p.l")];
        let disque = [("d", "disque1")];
        // Un lien, un stockage, un `fournit` : une session.
        assert_eq!(
            manquant(publier, &[], &flux, sans_session),
            Some("sessions")
        );
        assert_eq!(
            manquant(abonner, &[], &flux, sans_session),
            Some("sessions")
        );
        assert_eq!(manquant(lire, &[], &disque, sans_session), Some("sessions"));
        assert_eq!(
            manquant(ecrire, &[], &disque, sans_session),
            Some("sessions")
        );
        assert_eq!(manquant(&[], &["x"], &[], sans_session), Some("sessions"));
        // `fournit` et `flux.abonner` : une file d'entrée ; publier, stockage : pas de file.
        assert_eq!(manquant(&[], &["x"], &[], sans_file), Some("file_entree"));
        assert_eq!(
            manquant(abonner, &[], &flux, sans_file),
            Some("file_entree")
        );
        assert_eq!(manquant(publier, &[], &flux, sans_file), None);
        assert_eq!(manquant(lire, &[], &disque, sans_file), None);
        assert_eq!(manquant(ecrire, &[], &disque, sans_file), None);
        // Budgets renseignés : accepté.
        assert_eq!(manquant(publier, &[], &flux, B), None);
        assert_eq!(manquant(&[], &["x"], &[], B), None);
        // Sans lien, sans stockage, sans `fournit` : aucune session exigée.
        assert_eq!(manquant(&[], &[], &[], sans_session), None);
    }

    #[test]
    fn assemblage_valide_rend_un_plan() {
        let a = asm(vec![
            ins(
                "enreg",
                &ENREG,
                &[("entree", "cap.trames"), ("disque", "disque1")],
            ),
            ins("cap", &CAPTEUR, &[("sortie", "moteur")]),
        ]);
        let plan = verifier(&a).unwrap();
        assert_eq!(plan.ordre, vec![1, 0]);
        let d: Vec<String> = plan.droits[0].iter().map(|d| d.to_string()).collect();
        assert_eq!(
            d,
            [
                "flux.abonner:cap.trames",
                "stockage.ecrire:disque1",
                "config.lire:enreg"
            ]
        );
        assert_eq!(plan.droits[1][0].to_string(), "can.emettre:moteur");
    }

    #[test]
    fn plan_donne_les_prerequis() {
        let obligatoire = lie(Manifeste {
            id: "dep",
            dependances: sl(vec![dep("nu", Version::new(1, 0, 0), false)]),
            ..NU
        });
        let optionnelle = lie(Manifeste {
            id: "opt",
            dependances: sl(vec![dep("nu", Version::new(1, 0, 0), true)]),
            ..NU
        });
        let a = asm(vec![
            ins("dep", obligatoire, &[]),
            ins("opt", optionnelle, &[]),
            ins(
                "enreg",
                &ENREG,
                &[("entree", "cap.trames"), ("disque", "disque1")],
            ),
            ins("cap", &CAPTEUR, &[("sortie", "moteur")]),
            ins("nu", &NU, &[]),
        ]);
        let plan = verifier(&a).unwrap();
        assert_eq!(
            plan.prerequis,
            vec![vec![4], vec![], vec![3], vec![], vec![]]
        );
    }

    #[test]
    fn refuse_un_id_invalide() {
        for id in ["", "a/b", "é"] {
            let m = lie(Manifeste { id, ..NU });
            assert_eq!(seul(m, &[]), Err(invalide(id)));
        }
        assert_eq!(
            verifier(&asm(vec![ins("a b", &NU, &[])])),
            Err(invalide("a b"))
        );
        let mut a = asm(vec![ins("i", &NU, &[])]);
        a.bus.push("x.y".into());
        assert_eq!(verifier(&a), Err(invalide("x.y")));
    }

    #[test]
    fn refuse_un_id_duplique() {
        let autre = lie(Manifeste {
            version: Version::new(1, 3, 0),
            ..NU
        });
        let a = asm(vec![ins("a", &NU, &[]), ins("b", autre, &[])]);
        assert_eq!(
            verifier(&a),
            Err(ErreurRegistre::IdDuplique { id: "nu".into() })
        );
    }

    #[test]
    fn accepte_deux_instances_du_meme_manifeste() {
        let a = asm(vec![ins("a", &NU, &[]), ins("b", &NU, &[])]);
        assert!(verifier(&a).is_ok());
    }

    #[test]
    fn refuse_une_instance_dupliquee() {
        let a = asm(vec![ins("a", &NU, &[]), ins("a", &NU, &[])]);
        assert_eq!(
            verifier(&a),
            Err(ErreurRegistre::InstanceDupliquee {
                instance: "a".into()
            })
        );
    }

    #[test]
    fn refuse_une_api_incompatible() {
        let haut = lie(Manifeste {
            api: Version::new(0, 1, 1),
            ..NU
        });
        assert!(matches!(
            seul(haut, &[]),
            Err(ErreurRegistre::ApiIncompatible { .. })
        ));
        let m = lie(Manifeste {
            api: Version::new(0, 2, 0),
            ..NU
        });
        assert_eq!(
            seul(m, &[]),
            Err(ErreurRegistre::ApiIncompatible {
                id: "nu".into(),
                api: Version::new(0, 2, 0)
            })
        );
    }

    #[test]
    fn refuse_une_capacite_inconnue() {
        for c in ["can.ecrire", "can.*"] {
            let m = lie(Manifeste {
                besoins: sl(vec![bs(c, "r")]),
                ..NU
            });
            assert_eq!(
                seul(m, &[]),
                Err(ErreurRegistre::CapaciteInconnue {
                    id: "nu".into(),
                    capacite: c.into()
                })
            );
        }
    }

    #[test]
    fn refuse_une_capacite_privilegiee() {
        let m = lie(Manifeste {
            besoins: sl(vec![bs("privilegie.reseau", "r")]),
            ..NU
        });
        assert_eq!(
            seul(m, &[]),
            Err(ErreurRegistre::Privilegie {
                id: "nu".into(),
                capacite: "privilegie.reseau".into()
            })
        );
    }

    #[test]
    fn refuse_un_budget_manquant() {
        let cas: [(&'static [Besoin], Budgets, &str); 6] = [
            (&[], Budgets { relances: 0, ..B }, "relances"),
            (
                &[],
                Budgets {
                    fenetre_relances: Duration::ZERO,
                    ..B
                },
                "fenetre_relances",
            ),
            (
                sl(vec![bs("can.lire", "e")]),
                Budgets {
                    file_entree: 0,
                    ..B
                },
                "file_entree",
            ),
            (
                sl(vec![bs("flux.abonner", "e")]),
                Budgets { sessions: 0, ..B },
                "sessions",
            ),
            (
                sl(vec![bs("can.emettre", "e")]),
                Budgets { travaux: 0, ..B },
                "travaux",
            ),
            (
                sl(vec![bs("stockage.ecrire", "e")]),
                Budgets {
                    disque_octets: 0,
                    ..B
                },
                "disque_octets",
            ),
        ];
        for (besoins, budgets, champ) in cas {
            let m = lie(Manifeste {
                besoins,
                budgets,
                ..NU
            });
            assert_eq!(
                seul(m, &[]),
                Err(ErreurRegistre::BudgetManquant {
                    id: "nu".into(),
                    budget: champ
                })
            );
        }
    }

    #[test]
    fn durees_au_dela_du_plafond_sont_refusees() {
        let p = DELAI_ARRET_MAX;
        assert_eq!(BATTEMENT_MAX_PLAFOND, p);
        let ns = Duration::from_nanos(1);
        let essai = |delai_arret, battement_max| {
            seul(
                lie(Manifeste {
                    delai_arret,
                    battement_max,
                    ..NU
                }),
                &[],
            )
        };
        let hors = |champ| {
            Err(ErreurRegistre::DureeHorsBornes {
                id: "nu".into(),
                champ,
            })
        };
        assert!(essai(p, None).is_ok());
        assert!(essai(p, Some(p)).is_ok());
        assert!(essai(Duration::ZERO, Some(p)).is_ok());
        assert_eq!(essai(p + ns, None), hors("delai_arret"));
        assert_eq!(essai(Duration::MAX, None), hors("delai_arret"));
        assert_eq!(essai(p, Some(p + ns)), hors("battement_max"));
        assert_eq!(essai(p, Some(Duration::MAX)), hors("battement_max"));
        assert_eq!(
            essai(Duration::MAX, Some(Duration::MAX)),
            hors("delai_arret")
        );
    }

    #[test]
    fn delai_de_demarrage_nul_est_refuse() {
        let essai = |delai_arret, delai_demarrage| {
            seul(
                lie(Manifeste {
                    delai_arret,
                    delai_demarrage,
                    ..NU
                }),
                &[],
            )
        };
        let hors = |champ| {
            Err(ErreurRegistre::DureeHorsBornes {
                id: "nu".into(),
                champ,
            })
        };
        let un = Duration::from_secs(1);
        assert_eq!(essai(un, Duration::ZERO), hors("delai_demarrage"));
        assert!(essai(un, Duration::from_nanos(1)).is_ok());
        // Aucun plafond.
        assert!(essai(un, Duration::MAX).is_ok());
        // `delai_arret` est contrôlé avant.
        assert_eq!(
            essai(DELAI_ARRET_MAX + Duration::from_nanos(1), Duration::ZERO),
            hors("delai_arret")
        );
    }

    #[test]
    fn refuse_un_role_non_lie() {
        let non_lie = Err(ErreurRegistre::RoleNonLie {
            instance: "i".into(),
            role: "entree".into(),
        });
        assert_eq!(seul(&LECTEUR, &[]), non_lie);
        assert_eq!(seul(&LECTEUR, &[("entree", "absent")]), non_lie);
        let a = asm(vec![
            ins("cap", &CAPTEUR, &[("sortie", "moteur")]),
            ins(
                "i",
                &ENREG,
                &[("entree", "cap.autre"), ("disque", "disque1")],
            ),
        ]);
        assert_eq!(
            verifier(&a),
            Err(ErreurRegistre::RoleNonLie {
                instance: "i".into(),
                role: "entree".into()
            })
        );
    }

    #[test]
    fn refuse_deux_liaisons_pour_un_role() {
        let m = lie(Manifeste {
            besoins: sl(vec![bs("can.lire", "bus")]),
            ..LECTEUR
        });
        let a = asm(vec![ins("i", m, &[("bus", "moteur"), ("bus", "bus_2")])]);
        assert_eq!(
            verifier(&a),
            Err(ErreurRegistre::LiaisonSansBesoin {
                instance: "i".into(),
                role: "bus".into()
            })
        );
    }

    #[test]
    fn refuse_un_lien_fourni_au_nom_invalide() {
        let m = lie(Manifeste {
            fournit: &["a.b"],
            ..NU
        });
        assert_eq!(seul(m, &[]), Err(invalide("a.b")));
    }

    #[test]
    fn refuse_une_liaison_sans_besoin() {
        assert_eq!(
            seul(&NU, &[("zzz", "moteur")]),
            Err(ErreurRegistre::LiaisonSansBesoin {
                instance: "i".into(),
                role: "zzz".into()
            })
        );
    }

    #[test]
    fn refuse_deux_ecrivains_sur_un_espace() {
        let lien = [("entree", "cap.trames"), ("disque", "disque1")];
        let cap = ins("cap", &CAPTEUR, &[("sortie", "moteur")]);
        let deux = |d2: &'static str| {
            let mut l2 = lien;
            l2[1].1 = d2;
            asm(vec![
                cap.clone(),
                ins("e1", &ENREG, &lien),
                ins("e2", &ENREG, &l2),
            ])
        };
        assert_eq!(
            verifier(&deux("disque1")),
            Err(ErreurRegistre::RessourceExclusive {
                ressource: "disque1".into()
            })
        );
        assert!(verifier(&deux("disque2")).is_ok());
        let a = asm(vec![
            ins("c1", &CAPTEUR, &[("sortie", "moteur")]),
            ins("c2", &CAPTEUR, &[("sortie", "moteur")]),
        ]);
        assert!(verifier(&a).is_ok());
    }

    #[test]
    fn refuse_une_dependance_absente() {
        let v = Version::new(1, 0, 0);
        let obl = lie(Manifeste {
            dependances: sl(vec![dep("x", v, false)]),
            ..NU
        });
        assert_eq!(
            seul(obl, &[]),
            Err(ErreurRegistre::DependanceAbsente {
                id: "nu".into(),
                dependance: "x".into()
            })
        );
        let opt = lie(Manifeste {
            dependances: sl(vec![dep("x", v, true)]),
            ..NU
        });
        assert!(seul(opt, &[]).is_ok());
    }

    #[test]
    fn refuse_une_dependance_incompatible() {
        let m = lie(Manifeste {
            id: "a",
            dependances: sl(vec![dep("nu", Version::new(1, 5, 0), false)]),
            ..NU
        });
        let a = asm(vec![ins("a", m, &[]), ins("nu", &NU, &[])]);
        assert_eq!(
            verifier(&a),
            Err(ErreurRegistre::DependanceIncompatible {
                id: "a".into(),
                dependance: "nu".into()
            })
        );
    }

    fn cycle(noms: &[&str]) -> ErreurRegistre {
        ErreurRegistre::Cycle(noms.iter().map(|s| s.to_string()).collect())
    }

    #[test]
    fn refuse_un_cycle_de_dependances() {
        let v = Version::new(1, 0, 0);
        let a = lie(Manifeste {
            id: "a",
            dependances: sl(vec![dep("b", v, false)]),
            ..NU
        });
        let b = lie(Manifeste {
            id: "b",
            dependances: sl(vec![dep("a", v, false)]),
            ..NU
        });
        assert_eq!(
            verifier(&asm(vec![ins("a", a, &[]), ins("b", b, &[])])),
            Err(cycle(&["a", "b", "a"]))
        );
        let s = lie(Manifeste {
            id: "s",
            dependances: sl(vec![dep("s", v, false)]),
            ..NU
        });
        assert_eq!(
            verifier(&asm(vec![ins("s", s, &[])])),
            Err(cycle(&["s", "s"]))
        );
    }

    #[test]
    fn refuse_un_cycle_de_liens() {
        let m = lie(Manifeste {
            besoins: sl(vec![bs("flux.abonner", "e")]),
            fournit: &["out"],
            ..NU
        });
        let a = asm(vec![
            ins("x", m, &[("e", "y.out")]),
            ins("y", m, &[("e", "x.out")]),
        ]);
        assert_eq!(verifier(&a), Err(cycle(&["x", "y", "x"])));
    }

    #[test]
    fn ordre_met_les_dependances_d_abord() {
        let v = Version::new(1, 0, 0);
        let a = lie(Manifeste {
            id: "a",
            dependances: sl(vec![dep("b", v, false)]),
            ..NU
        });
        let b = lie(Manifeste {
            id: "b",
            dependances: sl(vec![dep("c", v, false)]),
            ..NU
        });
        let c = lie(Manifeste { id: "c", ..NU });
        let plan = verifier(&asm(vec![
            ins("a", a, &[]),
            ins("b", b, &[]),
            ins("c", c, &[]),
        ]))
        .unwrap();
        assert_eq!(plan.ordre, vec![2, 1, 0]);
    }

    #[test]
    fn ordre_met_le_fournisseur_de_lien_d_abord() {
        let a = asm(vec![
            ins(
                "l",
                &ENREG,
                &[("entree", "cap.trames"), ("disque", "disque1")],
            ),
            ins("cap", &CAPTEUR, &[("sortie", "bus_2")]),
        ]);
        assert_eq!(verifier(&a).unwrap().ordre, vec![1, 0]);
    }

    #[test]
    fn config_lire_n_a_pas_de_liaison() {
        let m = lie(Manifeste {
            besoins: sl(vec![bs("config.lire", "cfg")]),
            ..NU
        });
        let plan = seul(m, &[]).unwrap();
        assert_eq!(plan.droits[0][0].to_string(), "config.lire:i");
        // Une liaison sur ce rôle n'a pas de sens.
        assert!(matches!(
            seul(m, &[("cfg", "moteur")]),
            Err(ErreurRegistre::LiaisonSansBesoin { .. })
        ));
    }

    #[test]
    fn verifier_est_deterministe() {
        // Deux erreurs possibles : id invalide (instance 1) et rôle non lié (instance 2).
        let a = asm(vec![ins("a/b", &NU, &[]), ins("l", &LECTEUR, &[])]);
        let (x, y) = (verifier(&a), verifier(&a));
        assert_eq!(x, y);
        assert_eq!(x, Err(invalide("a/b")));
    }

    /// Chaîne `n` modules (k dépend de k+1), inscrits dans l'ordre : le parcours part de m0 et descend toute la chaîne.
    fn chaine(n: usize, boucle: bool) -> (Assemblage, Vec<String>) {
        let v = Version::new(1, 0, 0);
        let ids: Vec<&'static str> = (0..n)
            .map(|k| &*Box::leak(format!("m{k}").into_boxed_str()))
            .collect();
        let ins_k = |k: usize| {
            let suivant = if k + 1 < n {
                Some(k + 1)
            } else if boucle {
                Some(0)
            } else {
                None
            };
            let m = lie(Manifeste {
                id: ids[k],
                dependances: sl(suivant.map(|j| dep(ids[j], v, false)).into_iter().collect()),
                ..NU
            });
            ins(ids[k], m, &[])
        };
        let a = asm((0..n).map(ins_k).collect());
        (a, ids.iter().map(|s| s.to_string()).collect())
    }

    #[test]
    fn chaine_profonde_sans_depasser_la_pile() {
        // 2 000 niveaux sur 64 Kio : l'ancien parcours récursif déborde dès 500 (debug et release).
        let n = 2_000;
        let ordre = std::thread::Builder::new()
            .stack_size(64 * 1024)
            .spawn(move || {
                let (a, _) = chaine(n, false);
                verifier(&a).expect("chaîne valide").ordre
            })
            .unwrap()
            .join()
            .expect("pas de débordement");
        // Dépendances d'abord : m{n-1} (dernier indice) démarre en premier, m0 en dernier.
        assert_eq!(ordre, (0..n).rev().collect::<Vec<_>>());
    }

    #[test]
    fn cycle_long_rend_le_chemin_complet() {
        let n = 1_000;
        let (a, ids) = chaine(n, true);
        // Parcours depuis m0 : m0 -> m1 -> ... -> m{n-1} -> m0.
        let mut attendu = ids.clone();
        attendu.push(ids[0].clone());
        let Err(ErreurRegistre::Cycle(c)) = verifier(&a) else {
            panic!("cycle attendu");
        };
        assert_eq!(c, attendu);
    }

    /// Le cycle ne passe pas par la racine du parcours : le chemin rendu commence au nœud revu, pas à la racine.
    #[test]
    fn cycle_hors_racine_rend_le_seul_cycle() {
        let v = Version::new(1, 0, 0);
        let m = |id, deps: &[&'static str]| {
            lie(Manifeste {
                id,
                dependances: sl(deps.iter().map(|d| dep(d, v, false)).collect()),
                ..NU
            })
        };
        // t -> f (feuille, finie avant le cycle), t -> a -> b -> a.
        let a = asm(vec![
            ins("t", m("t", &["f", "a"]), &[]),
            ins("f", m("f", &[]), &[]),
            ins("a", m("a", &["b"]), &[]),
            ins("b", m("b", &["a"]), &[]),
        ]);
        assert_eq!(verifier(&a), Err(cycle(&["a", "b", "a"])));
    }

    /// Copie figée de `eed6f2e` : témoin de D-14b. Ne pas la corriger ni l'améliorer.
    mod reference {
        use crate::registre::{
            budgets_requis, durees_bornees, invalide, ressource_du_besoin, visiter, Assemblage,
            Droit, ErreurRegistre, Inscription, Plan, CAPACITES,
        };
        use crate::API;
        use fluxrust_core::{nom_valide, Manifeste};
        use std::collections::HashSet;

        /// Indice de l'instance fournissant le lien `<instance>.<lien>`, si elle existe.
        fn fournisseur(a: &Assemblage, ressource: &str) -> Option<usize> {
            let (inst, lien) = ressource.split_once('.')?;
            a.inscriptions
                .iter()
                .position(|i| i.instance == inst && i.manifeste.fournit.contains(&lien))
        }

        fn ressource_existe(a: &Assemblage, capacite: &str, ressource: &str) -> bool {
            if capacite.starts_with("can.") {
                a.bus.iter().any(|b| b == ressource)
            } else if capacite.starts_with("stockage.") {
                a.espaces.iter().any(|e| e == ressource)
            } else {
                fournisseur(a, ressource).is_some()
            }
        }

        fn roles(a: &Assemblage, ins: &Inscription) -> Result<(), ErreurRegistre> {
            for (i, l) in ins.liaisons.iter().enumerate() {
                if ins.liaisons[..i].iter().any(|p| p.role == l.role) {
                    return Err(ErreurRegistre::LiaisonSansBesoin {
                        instance: ins.instance.clone(),
                        role: l.role.to_string(),
                    });
                }
            }
            if let Some(nom) = a.bus.iter().chain(&a.espaces).find(|n| !nom_valide(n)) {
                return Err(invalide(nom));
            }
            let non_lie = |role: &str| ErreurRegistre::RoleNonLie {
                instance: ins.instance.clone(),
                role: role.to_string(),
            };
            for b in ins
                .manifeste
                .besoins
                .iter()
                .filter(|b| b.capacite != "config.lire")
            {
                let ok = ins
                    .liaisons
                    .iter()
                    .find(|l| l.role == b.role)
                    .is_some_and(|l| ressource_existe(a, b.capacite, &l.ressource));
                if !ok {
                    return Err(non_lie(b.role));
                }
            }
            for l in &ins.liaisons {
                let besoin = ins
                    .manifeste
                    .besoins
                    .iter()
                    .any(|b| b.role == l.role && b.capacite != "config.lire");
                if !besoin {
                    return Err(ErreurRegistre::LiaisonSansBesoin {
                        instance: ins.instance.clone(),
                        role: l.role.to_string(),
                    });
                }
            }
            Ok(())
        }
        /// Accepte ou refuse un assemblage. Pure : rend la première erreur, toujours la même.
        pub fn verifier_reference(assemblage: &Assemblage) -> Result<Plan, ErreurRegistre> {
            let a = assemblage;
            let mut instances: HashSet<&str> = HashSet::new();
            let mut vus: Vec<&Manifeste> = Vec::new();
            for ins in &a.inscriptions {
                let m = ins.manifeste;
                if !nom_valide(&ins.instance) {
                    return Err(invalide(&ins.instance));
                }
                if !instances.insert(&ins.instance) {
                    return Err(ErreurRegistre::InstanceDupliquee {
                        instance: ins.instance.clone(),
                    });
                }
                if !nom_valide(m.id) {
                    return Err(invalide(m.id));
                }
                if let Some(nom) = m.fournit.iter().find(|n| !nom_valide(n)) {
                    return Err(invalide(nom));
                }
                if vus.iter().any(|v| v.id == m.id && **v != *m) {
                    return Err(ErreurRegistre::IdDuplique {
                        id: m.id.to_string(),
                    });
                }
                vus.push(m);
                if !API.satisfait(m.api) {
                    return Err(ErreurRegistre::ApiIncompatible {
                        id: m.id.to_string(),
                        api: m.api,
                    });
                }
                for b in m.besoins {
                    let (id, capacite) = (m.id.to_string(), b.capacite.to_string());
                    if b.capacite.starts_with("privilegie.") {
                        return Err(ErreurRegistre::Privilegie { id, capacite });
                    }
                    if !CAPACITES.contains(&b.capacite) {
                        return Err(ErreurRegistre::CapaciteInconnue { id, capacite });
                    }
                }
                budgets_requis(m)?;
                durees_bornees(m)?;
                roles(a, ins)?;
            }

            // Un seul écrivain par espace de stockage ; bus et liens se partagent.
            let mut ecrivains: HashSet<&str> = HashSet::new();
            for ins in &a.inscriptions {
                for b in ins
                    .manifeste
                    .besoins
                    .iter()
                    .filter(|b| b.capacite == "stockage.ecrire")
                {
                    if let Some(l) = ins.liaisons.iter().find(|l| l.role == b.role) {
                        if !ecrivains.insert(&l.ressource) {
                            return Err(ErreurRegistre::RessourceExclusive {
                                ressource: l.ressource.clone(),
                            });
                        }
                    }
                }
            }

            for ins in &a.inscriptions {
                let m = ins.manifeste;
                for d in m.dependances {
                    let mut candidats = a
                        .inscriptions
                        .iter()
                        .filter(|i| i.manifeste.id == d.id)
                        .peekable();
                    let (id, dependance) = (m.id.to_string(), d.id.to_string());
                    if candidats.peek().is_none() {
                        if !d.optionnelle {
                            return Err(ErreurRegistre::DependanceAbsente { id, dependance });
                        }
                    } else if !candidats.any(|i| i.manifeste.version.satisfait(d.version_min)) {
                        return Err(ErreurRegistre::DependanceIncompatible { id, dependance });
                    }
                }
            }

            let aretes: Vec<Vec<usize>> = a
                .inscriptions
                .iter()
                .map(|ins| {
                    let mut v: Vec<usize> = Vec::new();
                    for d in ins.manifeste.dependances {
                        v.extend(
                            a.inscriptions
                                .iter()
                                .enumerate()
                                .filter(|(_, i)| i.manifeste.id == d.id)
                                .map(|(j, _)| j),
                        );
                    }
                    for b in ins
                        .manifeste
                        .besoins
                        .iter()
                        .filter(|b| b.capacite.starts_with("flux."))
                    {
                        if let Some(l) = ins.liaisons.iter().find(|l| l.role == b.role) {
                            v.extend(fournisseur(a, &l.ressource));
                        }
                    }
                    v
                })
                .collect();
            let noms: Vec<&str> = a.inscriptions.iter().map(|i| i.instance.as_str()).collect();
            let mut etat = vec![0u8; noms.len()];
            let mut ordre = Vec::with_capacity(noms.len());
            for i in 0..noms.len() {
                if etat[i] == 0 {
                    visiter(i, &aretes, &mut etat, &mut ordre, &noms)?;
                }
            }

            let droits = a
                .inscriptions
                .iter()
                .map(|ins| {
                    ins.manifeste
                        .besoins
                        .iter()
                        .map(|b| Droit {
                            capacite: b.capacite,
                            ressource: ressource_du_besoin(ins, b.role, b.capacite),
                        })
                        .collect()
                })
                .collect();
            // Prérequis : instances de chaque dépendance obligatoire et fournisseur de chaque lien.
            // Une dépendance optionnelle pèse sur `ordre` mais n'est pas un prérequis.
            let prerequis = a
                .inscriptions
                .iter()
                .map(|ins| {
                    let mut v: Vec<usize> = Vec::new();
                    for d in ins.manifeste.dependances.iter().filter(|d| !d.optionnelle) {
                        v.extend(
                            a.inscriptions
                                .iter()
                                .enumerate()
                                .filter(|(_, i)| i.manifeste.id == d.id)
                                .map(|(j, _)| j),
                        );
                    }
                    for b in ins
                        .manifeste
                        .besoins
                        .iter()
                        .filter(|b| b.capacite.starts_with("flux."))
                    {
                        if let Some(l) = ins.liaisons.iter().find(|l| l.role == b.role) {
                            v.extend(fournisseur(a, &l.ressource));
                        }
                    }
                    v.sort_unstable();
                    v.dedup();
                    v
                })
                .collect();
            Ok(Plan {
                ordre,
                droits,
                prerequis,
            })
        }
    }

    // ----- Générateur déterministe (splitmix64) -----

    struct Gen(u64);

    impl Gen {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }
        fn sous(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }
        fn pct(&mut self, p: u64) -> bool {
            self.next() % 100 < p
        }
        fn choisir<T: Copy>(&mut self, v: &[T]) -> T {
            v[self.sous(v.len())]
        }
    }

    const IDS: [&str; 4] = ["a", "b", "c", "d"];
    const R1: [&str; 3] = ["can.lire", "flux.abonner", "config.lire"];
    const R2: [&str; 2] = ["can.emettre", "flux.publier"];
    const R3: [&str; 2] = ["stockage.lire", "stockage.ecrire"];
    const VERSIONS: [Version; 3] = [
        Version::new(1, 0, 0),
        Version::new(1, 2, 0),
        Version::new(2, 0, 0),
    ];

    /// Un manifeste par `id` valide, sans cycle possible (les dépendances vont vers les `id` suivants).
    fn canon(g: &mut Gen) -> Vec<&'static Manifeste> {
        (0..4)
            .map(|k| {
                let mut besoins = Vec::new();
                for (r, caps) in [("r1", &R1[..]), ("r2", &R2[..]), ("r3", &R3[..])] {
                    let c = g.choisir(caps);
                    if g.pct(50) && !(k == 3 && c.starts_with("flux.")) {
                        besoins.push(bs(c, r));
                    }
                }
                let mut deps = Vec::new();
                for id in IDS.iter().skip(k + 1) {
                    if g.pct(40) {
                        let min = g.choisir(&VERSIONS[..2]);
                        deps.push(dep(id, min, g.pct(30)));
                    }
                }
                let fournit: &'static [&'static str] = if k == 3 || g.pct(50) {
                    &["l1"]
                } else if g.pct(30) {
                    &["l1", "l2"]
                } else {
                    &[]
                };
                lie(Manifeste {
                    version: Version::new(1, 2, 0),
                    ..man(IDS[k], sl(besoins), sl(deps), fournit)
                })
            })
            .collect()
    }

    /// Manifeste tiré librement : peut être invalide de bien des façons.
    fn libre(g: &mut Gen) -> &'static Manifeste {
        let id = if g.pct(6) {
            "id invalide"
        } else {
            g.choisir(&IDS)
        };
        let caps = [
            "can.lire",
            "can.emettre",
            "flux.abonner",
            "flux.publier",
            "stockage.lire",
            "stockage.ecrire",
            "config.lire",
        ];
        let mut besoins = Vec::new();
        for _ in 0..g.sous(4) {
            let c = if g.pct(6) {
                g.choisir(&["privilegie.x", "zzz.inconnue"])
            } else {
                g.choisir(&caps)
            };
            besoins.push(bs(c, g.choisir(&["r1", "r2", "r3"])));
        }
        let mut deps = Vec::new();
        for _ in 0..g.sous(3) {
            let (i, min) = (g.choisir(&IDS), g.choisir(&VERSIONS));
            deps.push(dep(i, min, g.pct(25)));
        }
        let mut fournit = Vec::new();
        for _ in 0..g.sous(3) {
            fournit.push(if g.pct(5) {
                "lien invalide"
            } else {
                g.choisir(&["l1", "l2"])
            });
        }
        let mut budgets = B;
        if g.pct(10) {
            match g.sous(6) {
                0 => budgets.sessions = 0,
                1 => budgets.file_entree = 0,
                2 => budgets.travaux = 0,
                3 => budgets.relances = 0,
                4 => budgets.disque_octets = 0,
                _ => budgets.fenetre_relances = Duration::ZERO,
            }
        }
        lie(Manifeste {
            version: g.choisir(&VERSIONS),
            api: if g.pct(8) { Version::new(9, 0, 0) } else { API },
            budgets,
            delai_arret: Duration::from_secs(if g.pct(5) { 61 } else { 1 }),
            delai_demarrage: if g.pct(4) {
                Duration::ZERO
            } else {
                Duration::from_secs(1)
            },
            battement_max: g.pct(5).then(|| Duration::from_secs(61)),
            ..man(id, sl(besoins), sl(deps), sl(fournit))
        })
    }

    fn liaison(role: &'static str, ressource: &str) -> Liaison {
        Liaison {
            role,
            ressource: ressource.into(),
        }
    }

    /// Assemblage valide par construction : plusieurs instances par `id`, liens `flux.*` vers un fournisseur.
    fn valide(g: &mut Gen, canon: &[&'static Manifeste]) -> Assemblage {
        let gros = g.pct(4);
        let mut compte = [0usize; 4];
        for c in &mut compte {
            if g.pct(55) {
                *c = 1 + g.sous(if gros { 60 } else { 3 });
            }
        }
        compte[g.sous(4)] += 1;
        for k in 0..4 {
            if compte[k] > 0 {
                for d in canon[k].dependances.iter().filter(|d| !d.optionnelle) {
                    let j = IDS.iter().position(|x| *x == d.id).unwrap_or(3);
                    compte[j] = compte[j].max(1);
                }
            }
        }
        if (0..4).any(|k| {
            compte[k] > 0
                && canon[k]
                    .besoins
                    .iter()
                    .any(|b| b.capacite.starts_with("flux."))
        }) {
            compte[3] = compte[3].max(1);
        }
        let mut ks: Vec<usize> = (0..4).flat_map(|k| vec![k; compte[k]]).collect();
        for i in (1..ks.len()).rev() {
            ks.swap(i, g.sous(i + 1));
        }
        let mut espaces = vec!["e_lecture".to_string()];
        let mut inscriptions = Vec::new();
        for (n, &k) in ks.iter().enumerate() {
            let mut liaisons = Vec::new();
            for b in canon[k]
                .besoins
                .iter()
                .filter(|b| b.capacite != "config.lire")
            {
                let ressource = if b.capacite.starts_with("can.") {
                    g.choisir(&["can0", "can1"]).to_string()
                } else if b.capacite == "stockage.ecrire" {
                    espaces.push(format!("e{n}"));
                    format!("e{n}")
                } else if b.capacite.starts_with("stockage.") {
                    "e_lecture".to_string()
                } else {
                    let cands: Vec<usize> = (0..ks.len())
                        .filter(|&j| ks[j] > k && canon[ks[j]].fournit.contains(&"l1"))
                        .collect();
                    format!("i{}.l1", cands[g.sous(cands.len())])
                };
                liaisons.push(liaison(b.role, &ressource));
            }
            inscriptions.push(Inscription {
                instance: format!("i{n}"),
                manifeste: canon[k],
                liaisons,
            });
        }
        Assemblage {
            bus: vec!["can0".into(), "can1".into()],
            espaces,
            inscriptions,
        }
    }

    fn altere(g: &mut Gen, a: &mut Assemblage, pool: &[&'static Manifeste]) {
        let n = a.inscriptions.len();
        let i = if n > 0 { g.sous(n) } else { 0 };
        match g.sous(14) {
            0 if n > 0 => a.inscriptions[i].manifeste = g.choisir(pool),
            1 if n > 1 => a.inscriptions[i].instance = a.inscriptions[g.sous(n)].instance.clone(),
            2 if n > 0 => a.inscriptions[i].instance = "nom invalide".into(),
            3 if n > 0 && !a.inscriptions[i].liaisons.is_empty() => {
                let r = g.choisir(&[
                    "can0",
                    "e_lecture",
                    "i0.l1",
                    "i0.nope",
                    "sans_point",
                    "i9.l1",
                    "zz",
                ]);
                let k = g.sous(a.inscriptions[i].liaisons.len());
                a.inscriptions[i].liaisons[k].ressource = r.into();
            }
            4 if n > 0 && !a.inscriptions[i].liaisons.is_empty() => {
                let l = a.inscriptions[i].liaisons[0].clone();
                a.inscriptions[i].liaisons.push(l);
            }
            5 if n > 0 && !a.inscriptions[i].liaisons.is_empty() => {
                a.inscriptions[i].liaisons.pop();
            }
            6 if n > 0 => {
                let r = g.choisir(&["r1", "r2", "r3", "r9"]);
                a.inscriptions[i].liaisons.push(liaison(r, "can0"));
            }
            7 => a.bus.push("bus invalide".into()),
            8 => a.bus.clear(),
            9 => a.espaces.push("espace invalide".into()),
            10 if n > 1 => a.inscriptions.swap(i, g.sous(n)),
            11 if n > 0 => {
                a.inscriptions.remove(i);
            }
            12 => a.inscriptions.push(Inscription {
                instance: g.choisir(&["i0", "i1", "nouveau"]).into(),
                manifeste: g.choisir(pool),
                liaisons: vec![],
            }),
            13 => {
                for ins in &mut a.inscriptions {
                    for l in &mut ins.liaisons {
                        if l.role == "r3" {
                            l.ressource = "e_lecture".into();
                        }
                    }
                }
            }
            _ => {}
        }
    }

    fn libre_assemblage(g: &mut Gen, pool: &[&'static Manifeste]) -> Assemblage {
        let n = if g.pct(5) {
            20 + g.sous(280)
        } else {
            g.sous(13)
        };
        let ressources = [
            "can0",
            "can1",
            "e0",
            "e1",
            "i0.l1",
            "i1.l1",
            "i2.l2",
            "i9.l1",
            "sans_point",
            "i0.nope",
            "i0.a.l1", // D14B-02 : ressource à deux points
        ];
        let inscriptions = (0..n)
            .map(|_| {
                let m = g.choisir(pool);
                let mut liaisons = Vec::new();
                for b in m.besoins {
                    if g.pct(80) {
                        liaisons.push(liaison(b.role, g.choisir(&ressources)));
                    }
                }
                if g.pct(10) {
                    liaisons.push(liaison(
                        g.choisir(&["r1", "r2", "r3", "r9"]),
                        g.choisir(&ressources),
                    ));
                }
                Inscription {
                    instance: g
                        .choisir(&["i0", "i1", "i2", "i3", "i4", "nom invalide"])
                        .into(),
                    manifeste: m,
                    liaisons,
                }
            })
            .collect();
        let (bus, espaces) = (
            match g.sous(10) {
                0 => vec![],
                1 => vec!["can0".into(), "bus invalide".into()],
                _ => vec!["can0".into(), "can1".into()],
            },
            match g.sous(10) {
                0 => vec![],
                1 => vec!["espace invalide".into()],
                _ => vec!["e0".into(), "e1".into()],
            },
        );
        Assemblage {
            bus,
            espaces,
            inscriptions,
        }
    }

    fn assemblage_alea(
        g: &mut Gen,
        canon: &[&'static Manifeste],
        pool: &[&'static Manifeste],
    ) -> Assemblage {
        if g.pct(35) {
            return libre_assemblage(g, pool);
        }
        let mut a = valide(g, canon);
        for _ in 0..g.sous(3) {
            altere(g, &mut a, pool);
        }
        a
    }

    fn reservoir(g: &mut Gen) -> (Vec<&'static Manifeste>, Vec<&'static Manifeste>) {
        let c = canon(g);
        let mut pool = c.clone();
        pool.extend((0..46).map(|_| libre(g)));
        (c, pool)
    }

    #[test]
    fn verifier_rend_le_meme_resultat_que_la_reference() {
        use std::collections::BTreeMap;
        let mut vues: BTreeMap<String, usize> = BTreeMap::new();
        let (mut ok, mut prereq2, mut dep2) = (0usize, 0usize, 0usize);
        for graine in [1u64, 2, 3] {
            let mut g = Gen(graine);
            let (c, pool) = reservoir(&mut g);
            for rang in 0..7_000 {
                let a = assemblage_alea(&mut g, &c, &pool);
                let r = verifier(&a);
                assert_eq!(
                    r,
                    reference::verifier_reference(&a),
                    "graine {graine}, tirage {rang}"
                );
                match &r {
                    Ok(p) => {
                        ok += 1;
                        prereq2 += p.prerequis.iter().any(|v| v.len() >= 2) as usize;
                        dep2 += a.inscriptions.iter().any(|i| {
                            i.manifeste.dependances.iter().any(|d| {
                                a.inscriptions
                                    .iter()
                                    .filter(|x| x.manifeste.id == d.id)
                                    .count()
                                    >= 2
                            })
                        }) as usize;
                    }
                    Err(e) => {
                        let nom = format!("{e:?}");
                        let fin = nom
                            .find(|ch: char| !ch.is_alphanumeric())
                            .unwrap_or(nom.len());
                        *vues.entry(nom[..fin].to_string()).or_default() += 1;
                    }
                }
            }
        }
        println!(
            "T1 : ok={ok} prerequis>=2:{prereq2} dependance a 2 instances:{dep2} erreurs={vues:?}"
        );
        assert!(ok >= 2_100, "au moins 10 % de Ok : {ok}");
        assert!(prereq2 >= 1 && dep2 >= 1);
        for v in [
            "IdInvalide",
            "IdDuplique",
            "InstanceDupliquee",
            "ApiIncompatible",
            "CapaciteInconnue",
            "Privilegie",
            "RoleNonLie",
            "LiaisonSansBesoin",
            "DependanceAbsente",
            "DependanceIncompatible",
            "Cycle",
            "BudgetManquant",
            "RessourceExclusive",
            "DureeHorsBornes",
        ] {
            assert!(vues.contains_key(v), "variante jamais vue : {v}");
        }
    }

    #[test]
    fn instance_en_double_apres_un_abonne_reste_instance_dupliquee() {
        static ABONNE: Manifeste = man("abonne", &[bs("flux.abonner", "e")], &[], &[]);
        static FOURNIT: Manifeste = man("fournit", &[], &[], &["l"]);
        let a = asm(vec![
            ins("x", &ABONNE, &[("e", "p.l")]),
            ins("p", &NU, &[]),
            ins("p", &FOURNIT, &[]),
        ]);
        let attendu = Err(ErreurRegistre::InstanceDupliquee {
            instance: "p".into(),
        });
        assert_eq!(verifier(&a), attendu);
        assert_eq!(reference::verifier_reference(&a), attendu);
    }

    #[test]
    fn id_duplique_compare_au_premier_manifeste() {
        let m1 = lie(man("mm", &[], &[], &[]));
        let m2 = lie(Manifeste {
            version: Version::new(1, 3, 0),
            ..*m1
        });
        let a = asm(vec![
            ins("i0", m1, &[]),
            ins("i1", m1, &[]),
            ins("i2", m2, &[]),
        ]);
        let attendu = Err(ErreurRegistre::IdDuplique { id: "mm".into() });
        assert_eq!(verifier(&a), attendu);
        assert_eq!(reference::verifier_reference(&a), attendu);
        let a = asm(vec![
            ins("i0", m1, &[]),
            ins("i1", m1, &[]),
            ins("i2", m1, &[]),
        ]);
        assert!(verifier(&a).is_ok());
    }

    #[test]
    fn bus_invalide_signale_a_la_premiere_inscription_seulement() {
        let avec = |bus: &str, espace: Option<&str>, inscriptions| Assemblage {
            bus: vec![bus.into()],
            espaces: espace.map(Into::into).into_iter().collect(),
            inscriptions,
        };
        let verifie = |a: &Assemblage, attendu: Result<(), ErreurRegistre>| {
            assert_eq!(verifier(a).map(|_| ()), attendu);
            assert_eq!(reference::verifier_reference(a).map(|_| ()), attendu);
        };
        // Zéro inscription : jamais signalé (comportement actuel, figé).
        verifie(&avec("bus invalide", None, vec![]), Ok(()));
        // Rôle lié deux fois : contrôlé avant les noms de bus.
        let double = ins("i", &LECTEUR, &[("entree", "bus1"), ("entree", "bus1")]);
        verifie(
            &avec("bus invalide", None, vec![double]),
            Err(ErreurRegistre::LiaisonSansBesoin {
                instance: "i".into(),
                role: "entree".into(),
            }),
        );
        verifie(
            &avec("bus invalide", None, vec![ins("i", &NU, &[])]),
            Err(invalide("bus invalide")),
        );
        verifie(
            &avec(
                "bus invalide",
                Some("espace invalide"),
                vec![ins("i", &NU, &[])],
            ),
            Err(invalide("bus invalide")),
        );
    }

    #[test]
    fn plusieurs_instances_d_une_dependance_en_ordre_d_inscription() {
        static DD: Manifeste = man("dd", &[], &[], &[]);
        let consommateur = lie(man(
            "cc",
            &[],
            sl(vec![dep("dd", Version::new(1, 0, 0), false)]),
            &[],
        ));
        let a = asm(vec![
            ins("c", consommateur, &[]),
            ins("d1", &DD, &[]),
            ins("n", &NU, &[]),
            ins("d3", &DD, &[]),
            ins("d4", &DD, &[]),
        ]);
        let plan = verifier(&a).expect("valide");
        assert_eq!(plan.prerequis[0], vec![1, 3, 4]);
        assert_eq!(Ok(plan), reference::verifier_reference(&a));
    }

    #[test]
    fn verifier_est_deterministe_sur_le_generateur() {
        let mut g = Gen(42);
        let (c, pool) = reservoir(&mut g);
        for rang in 0..200 {
            let a = assemblage_alea(&mut g, &c, &pool);
            assert_eq!(verifier(&a), verifier(&a), "tirage {rang}");
        }
    }
}
