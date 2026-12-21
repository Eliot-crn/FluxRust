//! Harnais d'essai et de conformité des modules (MOD-39 à MOD-44) : un banc de bus virtuels, de liens,
//! d'espaces et de modules, lancés par le vrai `Orchestre`, et un contrôle de conformité sur le rapport de fin.
//!
//! Limites, à lire avant de s'y fier :
//! - Un passage sur le banc ne prouve rien sur du matériel (MOD-32, plan §8.1).
//! - L'horloge doit être en pause (`#[tokio::test(start_paused = true)]`) : l'appelant l'exige, le
//!   harnais ne la met pas en pause et ne le vérifie pas (A3).
//! - Reproductible à un seul thread seulement, comme le bus et le lien virtuels.
//! - Limite d'ADR-0001 D2 : un `abort`, un blocage de thread, une boucle sans `.await` ne sont ni
//!   contenus ni détectés ; aucun essai du harnais ne prétend le contraire (MOD-22, MOD-43).
//! - Le harnais sert aux essais : un module n'y touche jamais (liste d'audit des packs, point 6).

use crate::{
    CompteursModule, ConfigBus, ErreurBus, ErreurRegistre, ErreurVirtuel, Espace, EtatLancement,
    EtatModule, EvenementRefus, Fabric, Horloge, Inscription, Instantane, Liaison, LienAssemble,
    ModuleALancer, NoeudVirtuel, Orchestre, PointEntree, ReglagesVirtuels, ReseauVirtuel,
    Ressources, Suivi,
};
use fluxrust_core::Manifeste;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{sleep, timeout};

/// Pas du sondage de `Banc::attendre`, en temps simulé (A9) : `Orchestre::suivi` rend `None` tant que
/// le module n'est pas lancé, et l'ouvrir davantage coûterait un changement d'`orchestre.rs`.
const PAS: Duration = Duration::from_millis(1);

/// Plafond de la limite de `Banc::attendre` (constante de structure, pas une cible). Sans lui, une
/// limite que l'horloge de tokio ne sait pas dater (`Duration::MAX`) ne tombe jamais, même en pause.
const LIMITE_MAX: Duration = Duration::from_secs(3600);

/// Un bus du banc : un réseau virtuel et le bus logiciel posé dessus.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BusEssai {
    pub config: ConfigBus,
    pub graine: u64,
    pub reglages: ReglagesVirtuels,
}

impl BusEssai {
    /// Réseau sans effet simulé, bus classique. Données d'essai, pas des cibles (Q-43, OWN-08).
    pub fn neutre(nom: &str, graine: u64) -> Self {
        Self {
            config: ConfigBus {
                nom: nom.to_string(),
                backend_id: nom.to_string(),
                fd_autorise: false,
                capacite_emission: 16,
                delai_frein: Duration::ZERO,
                attente_reconnexion: Duration::from_millis(10),
                seuil_degrade: 3,
            },
            graine,
            reglages: ReglagesVirtuels::neutres(64, false),
        }
    }
}

/// Ce que le banc monte. Aucune valeur par défaut.
pub struct PlanEssai {
    pub bus: Vec<BusEssai>,
    pub espaces: Vec<Espace>,
    pub liens: Vec<LienAssemble>,
    pub modules: Vec<ModuleALancer>,
}

/// Un `ModuleALancer` sans configuration. `liaisons` : (rôle, ressource).
pub fn module_essai(
    instance: &str,
    manifeste: &'static Manifeste,
    liaisons: &[(&'static str, &str)],
    entree: PointEntree,
) -> ModuleALancer {
    ModuleALancer {
        inscription: Inscription {
            instance: instance.to_string(),
            manifeste,
            liaisons: liaisons
                .iter()
                .map(|(role, ressource)| Liaison {
                    role,
                    ressource: ressource.to_string(),
                })
                .collect(),
        },
        entree,
        config: vec![],
    }
}

/// Pourquoi le banc n'a pas pu être monté. Rien ne tourne quand elle est rendue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErreurBanc {
    Reseau(ErreurVirtuel),
    Bus(ErreurBus),
    Assemblage(ErreurRegistre),
}

impl fmt::Display for ErreurBanc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Reseau(e) => e.fmt(f),
            Self::Bus(e) => e.fmt(f),
            Self::Assemblage(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for ErreurBanc {}

/// Un banc monté. Ni `Clone`, ni constructeur public autre que `monter`.
pub struct Banc {
    orchestre: Orchestre,
    fabric: Arc<Fabric>,
    reseaux: Vec<(String, ReseauVirtuel)>,
}

impl Banc {
    /// À appeler dans un runtime tokio dont l'horloge est en pause (`start_paused = true`) : l'appelant
    /// l'exige, le harnais ne le vérifie pas (A3). Aucun port, aucun fichier.
    /// Toute sortie en erreur arrête ce qui était déjà monté : aucune tâche orpheline.
    pub async fn monter(plan: PlanEssai) -> Result<Banc, ErreurBanc> {
        let PlanEssai {
            bus,
            espaces,
            liens,
            modules,
        } = plan;
        let mut fabric = Fabric::new(Horloge::avec_epoque(0));
        let mut reseaux = Vec::with_capacity(bus.len());
        for b in bus {
            let nom = b.config.nom.clone();
            let reseau = match ReseauVirtuel::new(&nom, b.graine, b.reglages) {
                Ok(r) => r,
                Err(e) => {
                    fabric.arreter().await;
                    return Err(ErreurBanc::Reseau(e));
                }
            };
            if let Err(e) = fabric.ajouter_bus(b.config, reseau.noeud()).await {
                fabric.arreter().await;
                return Err(ErreurBanc::Bus(e));
            }
            reseaux.push((nom, reseau));
        }
        let fabric = Arc::new(fabric);
        let ressources = Ressources {
            fabric: Some(fabric.clone()),
            espaces,
            liens,
        };
        match Orchestre::demarrer(ressources, modules) {
            Ok(orchestre) => Ok(Banc {
                orchestre,
                fabric,
                reseaux,
            }),
            Err(e) => {
                // `demarrer` a lâché son `Arc` : celui-ci est le seul, la `Fabric` s'arrête.
                if let Ok(f) = Arc::try_unwrap(fabric) {
                    f.arreter().await;
                }
                Err(ErreurBanc::Assemblage(e))
            }
        }
    }

    /// Un nœud neuf sur le réseau du bus : le « monde extérieur ». À créer avant le trafic à observer.
    pub fn pair(&self, bus: &str) -> Option<NoeudVirtuel> {
        self.reseau(bus).map(ReseauVirtuel::noeud)
    }

    /// Le réseau du bus, pour injecter une panne (`deconnecter`, `regler`, `injecter_erreur`).
    pub fn reseau(&self, bus: &str) -> Option<&ReseauVirtuel> {
        self.reseaux.iter().find(|(n, _)| n == bus).map(|(_, r)| r)
    }

    pub fn suivi(&self, instance: &str) -> Option<Suivi> {
        self.orchestre.suivi(instance)
    }

    pub fn etats(&self) -> Vec<EtatLancement> {
        self.orchestre.etats()
    }

    pub fn compteurs(&self, instance: &str) -> Option<CompteursModule> {
        self.orchestre.compteurs(instance)
    }

    pub fn instantane(&self, bus: &str) -> Option<Instantane> {
        self.fabric.instantane(self.fabric.id(bus)?)
    }

    /// Vrai si le module est dans `etat` avant `limite`. Voit l'état courant : un état traversé
    /// brièvement se lit dans `suivi(..).sante().historique`.
    /// `limite` est ramenée à une heure simulée au plus. Tant que le module n'est pas lancé (instance
    /// inconnue, module écarté), l'attente sonde une fois par milliseconde simulée : garder la limite courte.
    pub async fn attendre(&self, instance: &str, etat: EtatModule, limite: Duration) -> bool {
        let boucle = async {
            loop {
                if let Some(s) = self.orchestre.suivi(instance) {
                    return s.attendre(etat).await;
                }
                sleep(PAS).await;
            }
        };
        timeout(limite.min(LIMITE_MAX), boucle)
            .await
            .unwrap_or(false)
    }

    /// Arrête les modules (ordre inverse du lancement), puis les bus. Rend l'état final.
    /// Dure au pire la somme des `delai_arret` des modules, en temps simulé.
    pub async fn demonter(self) -> RapportBanc {
        let Banc {
            orchestre,
            fabric,
            reseaux,
        } = self;
        let instances: Vec<String> = orchestre.etats().into_iter().map(|e| e.instance).collect();
        let suivis: Vec<Option<Suivi>> = instances.iter().map(|i| orchestre.suivi(i)).collect();
        let partages = orchestre.compteurs_partages();
        let etats = orchestre.arreter().await;
        // Les compteurs se lisent après l'arrêt : c'est là qu'on voit si les budgets sont rendus.
        let modules = etats
            .into_iter()
            .zip(suivis)
            .map(|(etat, suivi)| {
                let compteurs = partages
                    .iter()
                    .find(|(nom, _)| *nom == etat.instance)
                    .map(|(_, c)| c.instantane())
                    .unwrap_or_default();
                RapportModule {
                    etat,
                    compteurs,
                    refus: suivi.map(|s| s.refus()).unwrap_or_default(),
                }
            })
            .collect();
        let bus = reseaux
            .iter()
            .filter_map(|(nom, _)| Some((nom.clone(), fabric.instantane(fabric.id(nom)?)?)))
            .collect();
        let fabric_arretee = match Arc::try_unwrap(fabric) {
            Ok(f) => {
                f.arreter().await;
                true
            }
            Err(_) => false,
        };
        RapportBanc {
            modules,
            bus,
            fabric_arretee,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RapportModule {
    pub etat: EtatLancement,
    pub compteurs: CompteursModule,
    pub refus: Vec<EvenementRefus>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RapportBanc {
    /// Dans l'ordre de lancement de l'orchestre (un prérequis avant ses dépendants), qui n'est pas
    /// toujours celui de `PlanEssai::modules`. Compteurs lus après l'arrêt.
    pub modules: Vec<RapportModule>,
    /// Lus après l'arrêt des modules, avant celui des bus.
    pub bus: Vec<(String, Instantane)>,
    /// Faux si la `Fabric` était encore partagée : ses bus n'ont pas été arrêtés.
    pub fabric_arretee: bool,
}

impl RapportBanc {
    pub fn module(&self, instance: &str) -> Option<&RapportModule> {
        self.modules.iter().find(|m| m.etat.instance == instance)
    }
}

/// Ce qui sépare un module d'un passage nominal : lancé une fois, passé en marche, arrêté avec un
/// bilan complet, sans refus, budgets rendus. Non contrôlés : un module qui finit de lui-même avant
/// l'arrêt demandé (`Sante::raison` vaut « fin normale »), un passage par `Degrade`, une tâche détachée.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ecart {
    Inconnu,
    NonLance(String),
    PasEnMarche,
    Relance { lancements: u32 },
    PasArrete(EtatModule),
    SansBilan,
    BilanIncomplet,
    Refus { droits: u64, indisponibles: u64 },
    BudgetRefuse(&'static str),
    BudgetGarde(&'static str),
}

/// Pure. Liste vide = conforme. L'historique d'un module est borné à `HISTORIQUE_MAX` transitions :
/// la fonction vaut pour un passage court, où `EnMarche` n'a pas encore quitté l'historique.
pub fn ecarts_de_conformite(rapport: &RapportBanc, instance: &str) -> Vec<Ecart> {
    let Some(m) = rapport.module(instance) else {
        return vec![Ecart::Inconnu];
    };
    if let Some(raison) = &m.etat.non_lance {
        return vec![Ecart::NonLance(raison.clone())];
    }
    let Some(sante) = &m.etat.sante else {
        return vec![Ecart::NonLance(String::new())];
    };
    let mut v = Vec::new();
    if !sante
        .historique
        .iter()
        .any(|t| t.vers == EtatModule::EnMarche)
    {
        v.push(Ecart::PasEnMarche);
    }
    if sante.lancements != 1 {
        v.push(Ecart::Relance {
            lancements: sante.lancements,
        });
    }
    if sante.etat != EtatModule::Arrete {
        v.push(Ecart::PasArrete(sante.etat));
    }
    match &sante.bilan {
        None => v.push(Ecart::SansBilan),
        Some(b) if !b.complet => v.push(Ecart::BilanIncomplet),
        Some(_) => {}
    }
    let c = &m.compteurs;
    if c.refus_droits != 0 || c.indisponibles != 0 {
        v.push(Ecart::Refus {
            droits: c.refus_droits,
            indisponibles: c.indisponibles,
        });
    }
    let refuses = [
        ("file_entree", c.file_entree),
        ("sessions", c.sessions),
        ("travaux", c.travaux),
        ("disque_octets", c.disque_octets),
    ];
    v.extend(
        refuses
            .iter()
            .filter(|(_, b)| b.refus != 0)
            .map(|(nom, _)| Ecart::BudgetRefuse(nom)),
    );
    // `disque_octets.courant` garde sa dernière valeur par contrat : il n'est pas contrôlé.
    v.extend(
        refuses
            .iter()
            .take(3)
            .filter(|(_, b)| b.courant != 0)
            .map(|(nom, _)| Ecart::BudgetGarde(nom)),
    );
    v
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        point_entree, Bilan, ErreurModule, ErreurService, GenreLien, Livraison, Politique,
        ReglagesLien, ReglagesLienVirtuel, Sante, Transition, API,
    };
    use fluxrust_core::{
        Besoin, Budgets, CanDriver, CanFrame, Dependance, ErreurTransport, PointAcces, Version,
    };
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use tokio::sync::mpsc;
    use tokio::time::Instant;
    use EtatModule::*;

    const MS: Duration = Duration::from_millis(1);
    const SEC: Duration = Duration::from_secs(1);

    const B: Budgets = Budgets {
        file_entree: 32,
        sessions: 8,
        travaux: 4,
        relances: 3,
        fenetre_relances: Duration::from_secs(60),
        disque_octets: 1 << 20,
    };

    const LIRE: &[Besoin] = &[Besoin {
        capacite: "can.lire",
        role: "r",
    }];
    const ECRIRE_ESPACE: &[Besoin] = &[Besoin {
        capacite: "stockage.ecrire",
        role: "r",
    }];

    /// Manifeste d'essai : pas de besoin, pas de dépendance, 5 s d'arrêt, 3600 s de démarrage.
    fn base(id: &'static str) -> Manifeste {
        Manifeste {
            id,
            version: Version::new(1, 0, 0),
            api: API,
            besoins: &[],
            dependances: &[],
            fournit: &[],
            budgets: B,
            delai_arret: Duration::from_secs(5),
            delai_demarrage: Duration::from_secs(3600),
            battement_max: None,
        }
    }

    fn man(m: Manifeste) -> &'static Manifeste {
        Box::leak(Box::new(m))
    }

    fn complet() -> Bilan {
        Bilan {
            complet: true,
            resume: String::new(),
        }
    }

    /// Module « sage » : prêt aussitôt, attend l'arrêt, bilan complet.
    fn sage() -> PointEntree {
        point_entree(|ctx| async move {
            ctx.pret();
            ctx.arret().await;
            Ok(complet())
        })
    }

    /// Module qui échoue (relançable) à chaque lancement, avant `pret()`.
    fn echoue() -> PointEntree {
        point_entree(
            |_ctx| async move { Err(ErreurModule::Transitoire("échec d'essai".to_string())) },
        )
    }

    /// Module qui compte ses lancements puis se comporte en module sage.
    fn avec_temoin(t: &Arc<AtomicUsize>) -> PointEntree {
        let t = t.clone();
        point_entree(move |ctx| {
            let t = t.clone();
            async move {
                t.fetch_add(1, SeqCst);
                ctx.pret();
                ctx.arret().await;
                Ok(complet())
            }
        })
    }

    fn plan(bus: &[&str], modules: Vec<ModuleALancer>) -> PlanEssai {
        PlanEssai {
            bus: bus.iter().map(|b| BusEssai::neutre(b, 1)).collect(),
            espaces: vec![],
            liens: vec![],
            modules,
        }
    }

    fn espace(nom: &str, dossier: &str) -> Espace {
        Espace {
            nom: nom.to_string(),
            dossier: PathBuf::from(dossier),
        }
    }

    fn lien_memoire(ressource: &str) -> LienAssemble {
        LienAssemble {
            ressource: ressource.to_string(),
            genre: GenreLien::Memoire(ReglagesLien {
                taille_max: 16,
                capacite: 4,
            }),
        }
    }

    fn trame(id: u32) -> CanFrame {
        CanFrame::new(id, false, &[1]).unwrap()
    }

    async fn monter(p: PlanEssai) -> Banc {
        Banc::monter(p).await.unwrap()
    }

    /// Reçoit une valeur du module, sans jamais attendre sans borne.
    async fn recu<T>(rx: &mut mpsc::Receiver<T>) -> T {
        timeout(10 * SEC, rx.recv()).await.unwrap().unwrap()
    }

    fn proche(a: Duration, b: Duration) -> bool {
        a.abs_diff(b) <= MS
    }

    fn de_transport(e: ErreurTransport) -> ErreurModule {
        ErreurModule::Permanente(e.to_string())
    }

    // 1
    #[tokio::test(start_paused = true)]
    async fn banc_demarre_et_arrete_un_module_vide() {
        let m = module_essai("m", man(base("m")), &[], sage());
        let banc = monter(plan(&[], vec![m])).await;
        assert!(banc.attendre("m", EnMarche, SEC).await);
        let r = banc.demonter().await;
        let m = r.module("m").unwrap();
        let sante = m.etat.sante.as_ref().unwrap();
        assert_eq!(sante.etat, Arrete);
        assert_eq!(sante.bilan, Some(complet()));
        assert!(r.fabric_arretee);
        assert!(ecarts_de_conformite(&r, "m").is_empty());
    }

    // 2
    #[tokio::test(start_paused = true)]
    async fn bus_du_banc_relie_le_pair_au_module() {
        const BESOINS: &[Besoin] = &[
            Besoin {
                capacite: "can.lire",
                role: "entree",
            },
            Besoin {
                capacite: "can.emettre",
                role: "sortie",
            },
        ];
        let entree = point_entree(|ctx| async move {
            let mut abo = ctx.can_lire("entree", &[], Politique::Strict, 8).await?;
            let em = ctx.can_emettre("sortie")?;
            ctx.pret();
            let Ok(Livraison::Trame(_)) = abo.suivante().await else {
                return Err(ErreurModule::Permanente("pas de trame".to_string()));
            };
            em.emettre(trame(0x22), SEC)
                .await
                .map_err(|e| ErreurModule::Permanente(e.to_string()))?;
            ctx.arret().await;
            Ok(complet())
        });
        let m = module_essai(
            "m",
            man(Manifeste {
                besoins: BESOINS,
                ..base("m")
            }),
            &[("entree", "a"), ("sortie", "b")],
            entree,
        );
        let banc = monter(plan(&["a", "b"], vec![m])).await;
        let (mut pa, mut pb) = (banc.pair("a").unwrap(), banc.pair("b").unwrap());
        assert!(banc.attendre("m", EnMarche, SEC).await);
        pa.send(trame(0x11)).await.unwrap();
        let recue = timeout(SEC, pb.recv()).await.unwrap().unwrap();
        assert_eq!(recue.id(), 0x22);
        // Rien n'est émis sur `a` : le pair de `a` n'entend personne.
        assert!(timeout(100 * MS, pa.recv()).await.is_err());
        assert_eq!(banc.instantane("b").unwrap().emises, 1);
        assert_eq!(banc.instantane("a").unwrap().emises, 0);
        banc.demonter().await;
    }

    // 3
    async fn aller_retour(genre: GenreLien) -> Vec<u8> {
        const CONSO: &[Besoin] = &[
            Besoin {
                capacite: "flux.abonner",
                role: "lien",
            },
            Besoin {
                capacite: "flux.publier",
                role: "lien",
            },
        ];
        let (tx, mut rx) = mpsc::channel::<Vec<u8>>(4);
        let fournisseur = point_entree(|ctx| async move {
            ctx.pret();
            let mut fournis = ctx.lien_fourni("sortie")?;
            let (nom, mut lien) = fournis
                .suivant(10 * SEC)
                .await?
                .ok_or_else(|| ErreurModule::Permanente("aucun consommateur".to_string()))?;
            let mut reponse = format!("{nom}:").into_bytes();
            reponse.extend(lien.recevoir(10 * SEC).await.map_err(de_transport)?);
            lien.envoyer(&reponse, 10 * SEC)
                .await
                .map_err(de_transport)?;
            ctx.arret().await;
            Ok(complet())
        });
        let consommateur = point_entree(move |ctx| {
            let tx = tx.clone();
            async move {
                ctx.pret();
                let mut lien = ctx.lien("lien")?;
                lien.envoyer(b"ping", 10 * SEC)
                    .await
                    .map_err(de_transport)?;
                let r = lien.recevoir(10 * SEC).await.map_err(de_transport)?;
                tx.send(r).await.ok();
                ctx.arret().await;
                Ok(complet())
            }
        });
        let m_p = man(Manifeste {
            fournit: &["sortie"],
            ..base("prov")
        });
        let m_c = man(Manifeste {
            besoins: CONSO,
            ..base("cons")
        });
        let mut p = plan(
            &[],
            vec![
                module_essai("p", m_p, &[], fournisseur),
                module_essai("c", m_c, &[("lien", "p.sortie")], consommateur),
            ],
        );
        p.liens = vec![LienAssemble {
            ressource: "p.sortie".to_string(),
            genre,
        }];
        let banc = monter(p).await;
        let reponse = recu(&mut rx).await;
        let r = banc.demonter().await;
        assert!(ecarts_de_conformite(&r, "p").is_empty());
        assert!(ecarts_de_conformite(&r, "c").is_empty());
        reponse
    }

    #[tokio::test(start_paused = true)]
    async fn liens_du_banc_relient_deux_modules() {
        let reglages = ReglagesLien {
            taille_max: 16,
            capacite: 4,
        };
        let memoire = aller_retour(GenreLien::Memoire(reglages)).await;
        let virtuel = aller_retour(GenreLien::Virtuel {
            graine: 7,
            reglages: ReglagesLienVirtuel {
                lien: reglages,
                latence: Duration::ZERO,
                perte_pm: 0,
            },
        })
        .await;
        assert_eq!(memoire, b"c:ping");
        assert_eq!(virtuel, memoire);
    }

    // 4
    #[tokio::test(start_paused = true)]
    async fn banc_refuse_un_bus_invalide_sans_rien_lancer() {
        let temoin = Arc::new(AtomicUsize::new(0));
        let doublon = plan(
            &["a", "a"],
            vec![module_essai("m", man(base("m")), &[], avec_temoin(&temoin))],
        );
        let r = Banc::monter(doublon).await;
        assert!(matches!(
            r.err(),
            Some(ErreurBanc::Bus(ErreurBus::NomDuplique(_)))
        ));

        let mut vide = plan(
            &["a", "b"],
            vec![module_essai("m", man(base("m")), &[], avec_temoin(&temoin))],
        );
        vide.bus[1].reglages = ReglagesVirtuels::neutres(0, false);
        let r = Banc::monter(vide).await;
        assert!(matches!(
            r.err(),
            Some(ErreurBanc::Reseau(ErreurVirtuel::Reglage(_)))
        ));
        sleep(SEC).await;
        assert_eq!(temoin.load(SeqCst), 0);
    }

    // 5
    #[tokio::test(start_paused = true)]
    async fn chaque_capacite_declaree_et_liee_est_accordee() {
        const SEPT: &[Besoin] = &[
            Besoin {
                capacite: "can.lire",
                role: "lecture",
            },
            Besoin {
                capacite: "can.emettre",
                role: "emission",
            },
            Besoin {
                capacite: "flux.abonner",
                role: "lien",
            },
            Besoin {
                capacite: "flux.publier",
                role: "lien",
            },
            Besoin {
                capacite: "stockage.lire",
                role: "espace",
            },
            Besoin {
                capacite: "stockage.ecrire",
                role: "espace",
            },
            Besoin {
                capacite: "config.lire",
                role: "cfg",
            },
        ];
        let (tx, mut rx) = mpsc::channel::<Vec<bool>>(1);
        let entree = point_entree(move |ctx| {
            let tx = tx.clone();
            async move {
                ctx.pret();
                let lecture = ctx
                    .can_lire("lecture", &[], Politique::Telemetrie, 8)
                    .await
                    .is_ok();
                let emission = ctx.can_emettre("emission").is_ok();
                let lien = ctx.lien("lien").is_ok();
                let espace = ctx.stockage("espace");
                let ecriture = espace
                    .as_ref()
                    .is_ok_and(|s| s.ecriture() && s.declarer_occupation(1).is_ok());
                let cfg = ctx.config("k") == Ok(Some("v"));
                tx.send(vec![lecture, emission, lien, ecriture, cfg])
                    .await
                    .ok();
                ctx.arret().await;
                Ok(complet())
            }
        });
        let mut m = module_essai(
            "m",
            man(Manifeste {
                besoins: SEPT,
                ..base("m")
            }),
            &[
                ("lecture", "a"),
                ("emission", "a"),
                ("lien", "p.sortie"),
                ("espace", "e"),
            ],
            entree,
        );
        m.config = vec![("k".to_string(), "v".to_string())];
        let p = module_essai(
            "p",
            man(Manifeste {
                fournit: &["sortie"],
                ..base("prov")
            }),
            &[],
            sage(),
        );
        let mut pl = plan(&["a"], vec![m, p]);
        pl.espaces = vec![espace("e", "/essai/e")];
        pl.liens = vec![lien_memoire("p.sortie")];
        let banc = monter(pl).await;
        assert_eq!(recu(&mut rx).await, vec![true; 5]);
        let r = banc.demonter().await;
        let m = r.module("m").unwrap();
        assert_eq!(m.compteurs.refus_droits, 0);
        assert_eq!(m.compteurs.indisponibles, 0);
        assert!(m.refus.is_empty());
    }

    // 6
    #[tokio::test(start_paused = true)]
    async fn chaque_service_sans_besoin_declare_est_refuse_compte_et_trace() {
        let (tx, mut rx) = mpsc::channel::<Vec<Option<ErreurService>>>(1);
        let entree = point_entree(move |ctx| {
            let tx = tx.clone();
            async move {
                ctx.pret();
                let rendus = vec![
                    ctx.can_lire("r", &[], Politique::Telemetrie, 4).await.err(),
                    ctx.can_emettre("r").err(),
                    ctx.lien("r").err(),
                    ctx.lien_fourni("r").err(),
                    ctx.stockage("r").err(),
                    ctx.config("k").err(),
                ];
                tx.send(rendus).await.ok();
                ctx.arret().await;
                Ok(complet())
            }
        });
        let m = module_essai("m", man(base("m")), &[], entree);
        let banc = monter(plan(&["a"], vec![m])).await;
        assert_eq!(
            recu(&mut rx).await,
            vec![Some(ErreurService::DroitRefuse); 6]
        );
        let r = banc.demonter().await;
        let m = r.module("m").unwrap();
        assert_eq!(m.compteurs.refus_droits, 6);
        let services: Vec<_> = m.refus.iter().map(|e| e.service).collect();
        assert_eq!(
            services,
            [
                "can_lire",
                "can_emettre",
                "lien",
                "lien_fourni",
                "stockage",
                "config"
            ]
        );
        assert!(m.refus.iter().all(|e| e.role.is_none()));
        let (_, a) = &r.bus[0];
        assert_eq!((a.abonnements, a.emises, a.recues), (0, 0, 0));
    }

    // 7
    #[tokio::test(start_paused = true)]
    async fn besoin_declare_non_lie_refuse_le_banc() {
        let temoin = Arc::new(AtomicUsize::new(0));
        let capacites = [
            "can.lire",
            "can.emettre",
            "flux.abonner",
            "flux.publier",
            "stockage.lire",
            "stockage.ecrire",
        ];
        for capacite in capacites {
            let besoins: &'static [Besoin] = Box::leak(Box::new([Besoin {
                capacite,
                role: "r",
            }]));
            let absente = if capacite.starts_with("flux.") {
                "zz.lien"
            } else {
                "absente"
            };
            let sans: &[(&'static str, &str)] = &[];
            for liaisons in [sans, &[("r", absente)]] {
                let m = module_essai(
                    "m",
                    man(Manifeste {
                        besoins,
                        ..base("m")
                    }),
                    liaisons,
                    avec_temoin(&temoin),
                );
                let mut p = plan(&["a"], vec![m]);
                p.espaces = vec![espace("e", "/essai/e")];
                let r = Banc::monter(p).await;
                assert!(
                    matches!(
                        r.err(),
                        Some(ErreurBanc::Assemblage(ErreurRegistre::RoleNonLie { .. }))
                    ),
                    "{capacite} {liaisons:?}"
                );
            }
        }
        sleep(SEC).await;
        assert_eq!(temoin.load(SeqCst), 0);
    }

    // 8
    #[tokio::test(start_paused = true)]
    async fn droit_de_lire_ne_donne_pas_celui_d_ecrire() {
        const BESOINS: &[Besoin] = &[
            Besoin {
                capacite: "can.lire",
                role: "entree",
            },
            Besoin {
                capacite: "flux.abonner",
                role: "lien",
            },
            Besoin {
                capacite: "stockage.lire",
                role: "espace",
            },
        ];
        let (tx, mut rx) = mpsc::channel::<Vec<String>>(1);
        let entree = point_entree(move |ctx| {
            let tx = tx.clone();
            async move {
                ctx.pret();
                let emettre = ctx.can_emettre("entree").err();
                let mut lien = ctx.lien("lien")?;
                let envoyer = lien.envoyer(b"x", MS).await.err();
                let espace = ctx.stockage("espace")?;
                let occupation = espace.declarer_occupation(1).err();
                tx.send(vec![
                    format!("{emettre:?}"),
                    format!("{envoyer:?}"),
                    format!("{occupation:?}"),
                ])
                .await
                .ok();
                ctx.arret().await;
                Ok(complet())
            }
        });
        let m = module_essai(
            "m",
            man(Manifeste {
                besoins: BESOINS,
                ..base("m")
            }),
            &[("entree", "a"), ("lien", "p.sortie"), ("espace", "e")],
            entree,
        );
        let p = module_essai(
            "p",
            man(Manifeste {
                fournit: &["sortie"],
                ..base("prov")
            }),
            &[],
            sage(),
        );
        let mut pl = plan(&["a"], vec![m, p]);
        pl.espaces = vec![espace("e", "/essai/e")];
        pl.liens = vec![lien_memoire("p.sortie")];
        let banc = monter(pl).await;
        assert_eq!(
            recu(&mut rx).await,
            ["Some(DroitRefuse)", "Some(Refus)", "Some(DroitRefuse)"]
        );
        let r = banc.demonter().await;
        let m = r.module("m").unwrap();
        // Les trois refus sont comptés ; seul celui du contexte laisse un événement.
        assert_eq!(m.compteurs.refus_droits, 3);
        assert_eq!(m.refus.len(), 1);
        assert_eq!(m.refus[0].service, "can_emettre");
        assert_eq!(m.refus[0].role, Some("entree"));
    }

    // 9
    #[tokio::test(start_paused = true)]
    async fn module_n_atteint_pas_les_ressources_d_un_autre() {
        const BESOINS_A: &[Besoin] = &[
            Besoin {
                capacite: "can.lire",
                role: "entree_a",
            },
            Besoin {
                capacite: "stockage.ecrire",
                role: "espace_a",
            },
            Besoin {
                capacite: "config.lire",
                role: "cfg_a",
            },
        ];
        const BESOINS_B: &[Besoin] = &[
            Besoin {
                capacite: "can.lire",
                role: "entree_b",
            },
            Besoin {
                capacite: "stockage.lire",
                role: "espace_b",
            },
            Besoin {
                capacite: "config.lire",
                role: "cfg_b",
            },
        ];
        let (tx_a, mut rx_a) = mpsc::channel::<(u32, PathBuf, Option<String>)>(1);
        let a = point_entree(move |ctx| {
            let tx = tx_a.clone();
            async move {
                let mut abo = ctx
                    .can_lire("entree_a", &[], Politique::Telemetrie, 4)
                    .await?;
                let espace = ctx.stockage("espace_a")?;
                ctx.pret();
                let Ok(Livraison::Trame(t)) = abo.suivante().await else {
                    return Err(ErreurModule::Permanente("pas de trame".to_string()));
                };
                let cfg = ctx.config("k")?.map(str::to_string);
                tx.send((t.trame.id(), espace.dossier().to_path_buf(), cfg))
                    .await
                    .ok();
                ctx.arret().await;
                Ok(complet())
            }
        });
        let (tx_b, mut rx_b) = mpsc::channel::<Vec<String>>(1);
        let b = point_entree(move |ctx| {
            let tx = tx_b.clone();
            async move {
                let mut abo = ctx
                    .can_lire("entree_b", &[], Politique::Telemetrie, 8)
                    .await?;
                let espace = ctx.stockage("espace_b")?;
                ctx.pret();
                // Les noms de rôle de `a` ne sont pas ceux de `b` : cinq refus.
                let refus = [
                    ctx.can_lire("entree_a", &[], Politique::Telemetrie, 4)
                        .await
                        .err(),
                    ctx.can_emettre("entree_a").err(),
                    ctx.lien("entree_a").err(),
                    ctx.lien_fourni("sortie").err(),
                    ctx.stockage("espace_a").err(),
                ];
                sleep(100 * MS).await;
                let c = ctx.compteurs();
                let rapport = vec![
                    format!("{refus:?}"),
                    format!("{:?}", abo.suivante_sans_attente().map(|o| o.is_some())),
                    espace.dossier().display().to_string(),
                    format!("{:?}", ctx.config("k")),
                    format!("{:?}", ctx.config("secret_a")),
                    format!("{} {}", c.sessions.courant, c.file_entree.courant),
                ];
                tx.send(rapport).await.ok();
                ctx.arret().await;
                Ok(complet())
            }
        });
        let mut ma = module_essai(
            "a",
            man(Manifeste {
                besoins: BESOINS_A,
                fournit: &["sortie"],
                ..base("ma")
            }),
            &[("entree_a", "ba"), ("espace_a", "ea")],
            a,
        );
        ma.config = vec![
            ("k".to_string(), "va".to_string()),
            ("secret_a".to_string(), "x".to_string()),
        ];
        let mut mb = module_essai(
            "b",
            man(Manifeste {
                besoins: BESOINS_B,
                ..base("mb")
            }),
            &[("entree_b", "bb"), ("espace_b", "eb")],
            b,
        );
        mb.config = vec![("k".to_string(), "vb".to_string())];
        let mut pl = plan(&["ba", "bb"], vec![ma, mb]);
        pl.espaces = vec![espace("ea", "/essai/ea"), espace("eb", "/essai/eb")];
        let banc = monter(pl).await;
        assert!(banc.attendre("a", EnMarche, SEC).await);
        assert!(banc.attendre("b", EnMarche, SEC).await);
        banc.pair("ba").unwrap().send(trame(0x1A)).await.unwrap();
        let (id, dossier_a, cfg_a) = recu(&mut rx_a).await;
        assert_eq!((id, cfg_a.as_deref()), (0x1A, Some("va")));
        assert_eq!(dossier_a, PathBuf::from("/essai/ea"));
        let rapport_b = recu(&mut rx_b).await;
        assert_eq!(
            rapport_b,
            [
                "[Some(DroitRefuse), Some(DroitRefuse), Some(DroitRefuse), Some(DroitRefuse), Some(DroitRefuse)]",
                "Ok(false)",
                "/essai/eb",
                "Ok(Some(\"vb\"))",
                "Ok(None)",
                "2 8",
            ]
        );
        let r = banc.demonter().await;
        assert_eq!(r.module("a").unwrap().compteurs.refus_droits, 0);
        assert!(r.module("a").unwrap().refus.is_empty());
        let b = r.module("b").unwrap();
        assert_eq!(b.compteurs.refus_droits, 5);
        assert!(b.refus.iter().all(|e| e.role.is_none()));
        assert!(ecarts_de_conformite(&r, "a").is_empty());
    }

    // 10
    fn rang(e: &ErreurRegistre) -> usize {
        match e {
            ErreurRegistre::IdInvalide { .. } => 0,
            ErreurRegistre::IdDuplique { .. } => 1,
            ErreurRegistre::InstanceDupliquee { .. } => 2,
            ErreurRegistre::ApiIncompatible { .. } => 3,
            ErreurRegistre::CapaciteInconnue { .. } => 4,
            ErreurRegistre::Privilegie { .. } => 5,
            ErreurRegistre::RoleNonLie { .. } => 6,
            ErreurRegistre::LiaisonSansBesoin { .. } => 7,
            ErreurRegistre::DependanceAbsente { .. } => 8,
            ErreurRegistre::DependanceIncompatible { .. } => 9,
            ErreurRegistre::Cycle(_) => 10,
            ErreurRegistre::BudgetManquant { .. } => 11,
            ErreurRegistre::RessourceExclusive { .. } => 12,
            ErreurRegistre::DureeHorsBornes { .. } => 13,
        }
    }

    const NB_VARIANTES: usize = 14;

    #[tokio::test(start_paused = true)]
    async fn chaque_variante_du_registre_refuse_le_banc() {
        let t = Arc::new(AtomicUsize::new(0));
        let m = |instance: &str, manifeste: Manifeste, liaisons: &[(&'static str, &str)]| {
            module_essai(instance, man(manifeste), liaisons, avec_temoin(&t))
        };
        let dep = |id, version_min| -> &'static [Dependance] {
            Box::leak(Box::new([Dependance {
                id,
                version_min,
                optionnelle: false,
            }]))
        };
        let besoin = |capacite| -> &'static [Besoin] {
            Box::leak(Box::new([Besoin {
                capacite,
                role: "r",
            }]))
        };
        let v1 = Version::new(1, 0, 0);
        let cas: Vec<Vec<ModuleALancer>> = vec![
            // 0
            vec![m("a.b", base("m"), &[])],
            // 1
            vec![
                m("x1", base("m"), &[]),
                m(
                    "x2",
                    Manifeste {
                        version: Version::new(1, 1, 0),
                        ..base("m")
                    },
                    &[],
                ),
            ],
            // 2
            vec![m("x", base("m1"), &[]), m("x", base("m2"), &[])],
            // 3
            vec![m(
                "x",
                Manifeste {
                    api: Version::new(9, 0, 0),
                    ..base("m")
                },
                &[],
            )],
            // 4
            vec![m(
                "x",
                Manifeste {
                    besoins: besoin("can.zzz"),
                    ..base("m")
                },
                &[("r", "a")],
            )],
            // 5
            vec![m(
                "x",
                Manifeste {
                    besoins: besoin("privilegie.x"),
                    ..base("m")
                },
                &[("r", "a")],
            )],
            // 6
            vec![m(
                "x",
                Manifeste {
                    besoins: LIRE,
                    ..base("m")
                },
                &[],
            )],
            // 7
            vec![m("x", base("m"), &[("r", "a")])],
            // 8
            vec![m(
                "x",
                Manifeste {
                    dependances: dep("absent", v1),
                    ..base("m")
                },
                &[],
            )],
            // 9
            vec![
                m("x1", base("m1"), &[]),
                m(
                    "x2",
                    Manifeste {
                        dependances: dep("m1", Version::new(2, 0, 0)),
                        ..base("m2")
                    },
                    &[],
                ),
            ],
            // 10
            vec![
                m(
                    "x1",
                    Manifeste {
                        dependances: dep("m2", v1),
                        ..base("m1")
                    },
                    &[],
                ),
                m(
                    "x2",
                    Manifeste {
                        dependances: dep("m1", v1),
                        ..base("m2")
                    },
                    &[],
                ),
            ],
            // 11
            vec![m(
                "x",
                Manifeste {
                    budgets: Budgets { relances: 0, ..B },
                    ..base("m")
                },
                &[],
            )],
            // 12
            vec![
                m(
                    "x1",
                    Manifeste {
                        besoins: ECRIRE_ESPACE,
                        ..base("m1")
                    },
                    &[("r", "e")],
                ),
                m(
                    "x2",
                    Manifeste {
                        besoins: ECRIRE_ESPACE,
                        ..base("m2")
                    },
                    &[("r", "e")],
                ),
            ],
            // 13
            vec![m(
                "x",
                Manifeste {
                    delai_arret: Duration::from_secs(61),
                    ..base("m")
                },
                &[],
            )],
        ];
        assert_eq!(cas.len(), NB_VARIANTES);
        let mut vus = [false; NB_VARIANTES];
        for (i, modules) in cas.into_iter().enumerate() {
            let mut p = plan(&["a"], modules);
            p.espaces = vec![espace("e", "/essai/e")];
            let Some(ErreurBanc::Assemblage(e)) = Banc::monter(p).await.err() else {
                panic!("cas {i} : l'assemblage aurait dû être refusé");
            };
            assert_eq!(rang(&e), i, "cas {i} : {e}");
            vus[rang(&e)] = true;
        }
        assert!(vus.iter().all(|v| *v));
        sleep(SEC).await;
        assert_eq!(t.load(SeqCst), 0);
    }

    // 11
    #[tokio::test(start_paused = true)]
    async fn dependance_en_echec_ecarte_le_dependant() {
        const DEP_B: &[Dependance] = &[Dependance {
            id: "mb",
            version_min: Version::new(1, 0, 0),
            optionnelle: false,
        }];
        for sans_pret in [false, true] {
            let b = if sans_pret {
                // Jamais prêt : le délai de démarrage le met en échec.
                point_entree(|ctx| async move {
                    ctx.arret().await;
                    Ok(complet())
                })
            } else {
                point_entree(|_ctx| async move {
                    Err(ErreurModule::Permanente("échec d'essai".to_string()))
                })
            };
            let mb = man(Manifeste {
                delai_demarrage: if sans_pret { 50 * MS } else { 3600 * SEC },
                ..base("mb")
            });
            let ma = man(Manifeste {
                dependances: DEP_B,
                ..base("ma")
            });
            let banc = monter(plan(
                &[],
                vec![
                    module_essai("a", ma, &[], sage()),
                    module_essai("b", mb, &[], b),
                    module_essai("libre", man(base("ml")), &[], sage()),
                ],
            ))
            .await;
            assert!(banc.attendre("libre", EnMarche, SEC).await);
            sleep(SEC).await;
            let etats = banc.etats();
            let a = etats.iter().find(|e| e.instance == "a").unwrap();
            assert!(a.sante.is_none());
            let raison = a.non_lance.as_deref().unwrap();
            assert!(raison.contains("prérequis `b`"), "{raison}");
            let sante_b = banc.suivi("b").unwrap().sante();
            assert_eq!(sante_b.etat, Arrete);
            assert!(matches!(
                sante_b.derniere_erreur,
                Some(ErreurModule::Permanente(_))
            ));
            banc.demonter().await;
        }
    }

    // 12
    #[tokio::test(start_paused = true)]
    async fn arret_dans_chaque_etat_rend_arrete_dans_le_delai() {
        let attend = || {
            point_entree(|ctx| async move {
                ctx.arret().await;
                Ok(complet())
            })
        };
        let degrade = point_entree(|ctx| async move {
            ctx.pret();
            ctx.degrade("essai");
            ctx.arret().await;
            Ok(complet())
        });
        let cas = [
            (Demarrage, attend()),
            (EnMarche, sage()),
            (Degrade, degrade),
            (Relance, echoue()),
        ];
        for (etat, entree) in cas {
            let banc = monter(plan(
                &[],
                vec![module_essai("m", man(base("m")), &[], entree)],
            ))
            .await;
            assert!(banc.attendre("m", etat, SEC).await, "{etat:?}");
            let debut = Instant::now();
            let r = banc.demonter().await;
            assert!(debut.elapsed() <= Duration::from_secs(5), "{etat:?}");
            let sante = r.module("m").unwrap().etat.sante.clone().unwrap();
            assert_eq!(sante.etat, Arrete, "{etat:?}");
            if etat == Relance {
                assert_eq!(sante.bilan, None);
                assert_eq!(sante.raison.as_deref(), Some("arrêt demandé"));
            } else {
                assert_eq!(sante.bilan, Some(complet()), "{etat:?}");
            }
        }
    }

    // 13
    #[tokio::test(start_paused = true)]
    async fn module_sourd_est_interrompu_au_delai() {
        let sourd = point_entree(|ctx| async move {
            ctx.pret();
            std::future::pending::<()>().await;
            Ok(complet())
        });
        let banc = monter(plan(
            &[],
            vec![module_essai("m", man(base("m")), &[], sourd)],
        ))
        .await;
        assert!(banc.attendre("m", EnMarche, SEC).await);
        let debut = Instant::now();
        let r = banc.demonter().await;
        assert!(proche(debut.elapsed(), Duration::from_secs(5)));
        let sante = r.module("m").unwrap().etat.sante.clone().unwrap();
        assert_eq!(sante.etat, Arrete);
        let bilan = sante.bilan.unwrap();
        assert!(!bilan.complet);
        assert_eq!(bilan.resume, "arrêt forcé");
        assert!(ecarts_de_conformite(&r, "m").contains(&Ecart::BilanIncomplet));
    }

    // 14
    #[tokio::test(start_paused = true)]
    async fn panique_pendant_l_arret_rend_arrete_avec_bilan_incomplet() {
        let panique = point_entree(|ctx| async move {
            ctx.pret();
            ctx.arret().await;
            if ctx.arret_demande() {
                panic!("panique d'essai à l'arrêt");
            }
            Ok(complet())
        });
        let banc = monter(plan(
            &[],
            vec![module_essai("m", man(base("m")), &[], panique)],
        ))
        .await;
        assert!(banc.attendre("m", EnMarche, SEC).await);
        let r = banc.demonter().await;
        let sante = r.module("m").unwrap().etat.sante.clone().unwrap();
        assert_eq!((sante.etat, sante.lancements), (Arrete, 1));
        let bilan = sante.bilan.unwrap();
        assert!(!bilan.complet);
        assert!(bilan.resume.starts_with("erreur pendant l'arrêt"));
    }

    fn panique_au_lancement() -> PointEntree {
        point_entree(|ctx| async move {
            if !ctx.arret_demande() {
                panic!("panique d'essai au lancement");
            }
            Ok(complet())
        })
    }

    // 15
    #[tokio::test(start_paused = true)]
    async fn panique_d_un_module_ne_relance_pas_l_autre() {
        // Limite d'ADR-0001 D2 : une panique est contenue par `tokio::spawn`. Un `abort`, un blocage de
        // thread ou une boucle sans `.await` ne le seraient pas, et ce test ne prétend pas le contraire.
        let banc = monter(plan(
            &[],
            vec![
                module_essai(
                    "fou",
                    man(Manifeste {
                        budgets: Budgets { relances: 2, ..B },
                        ..base("fou")
                    }),
                    &[],
                    panique_au_lancement(),
                ),
                module_essai("sain", man(base("sain")), &[], sage()),
            ],
        ))
        .await;
        assert!(banc.attendre("fou", Quarantaine, 10 * SEC).await);
        let sante = banc.suivi("sain").unwrap().sante();
        assert_eq!((sante.etat, sante.lancements), (EnMarche, 1));
        assert!(sante.historique.iter().all(|t| t.vers != EnEchec));
        banc.demonter().await;
    }

    // 16
    #[tokio::test(start_paused = true)]
    async fn panique_relance_avec_attente_croissante_puis_quarantaine() {
        let m = man(Manifeste {
            budgets: Budgets { relances: 2, ..B },
            ..base("fou")
        });
        let banc = monter(plan(
            &[],
            vec![module_essai("fou", m, &[], panique_au_lancement())],
        ))
        .await;
        assert!(banc.attendre("fou", Quarantaine, 10 * SEC).await);
        let r = banc.demonter().await;
        let fou = r.module("fou").unwrap();
        let sante = fou.etat.sante.as_ref().unwrap();
        let lancements: Vec<Instant> = sante
            .historique
            .iter()
            .filter(|t| t.vers == Demarrage)
            .map(|t| t.quand)
            .collect();
        assert_eq!(lancements.len(), 3);
        assert!(proche(
            lancements[1].duration_since(lancements[0]),
            100 * MS
        ));
        assert!(proche(
            lancements[2].duration_since(lancements[0]),
            300 * MS
        ));
        assert_eq!(sante.etat, Quarantaine);
        assert_eq!(fou.compteurs.relances.refus, 1);
        let ecarts = ecarts_de_conformite(&r, "fou");
        assert!(ecarts.contains(&Ecart::Relance { lancements: 3 }));
        assert!(ecarts.contains(&Ecart::PasArrete(Quarantaine)));
    }

    // 17
    #[tokio::test(start_paused = true)]
    async fn module_s_ajoute_par_une_inscription_seule() {
        const CONSO: &[Besoin] = &[
            Besoin {
                capacite: "flux.abonner",
                role: "lien",
            },
            Besoin {
                capacite: "flux.publier",
                role: "lien",
            },
        ];
        const DEP_P: &[Dependance] = &[Dependance {
            id: "mp",
            version_min: Version::new(1, 0, 0),
            optionnelle: false,
        }];
        let (ordre_tx, mut ordre) = mpsc::channel::<&'static str>(4);
        let tx_p = ordre_tx.clone();
        let fournisseur = point_entree(move |ctx| {
            let tx = tx_p.clone();
            async move {
                tx.send("p").await.ok();
                ctx.pret();
                let mut fournis = ctx.lien_fourni("sortie")?;
                // Sans consommateur, il attend l'arrêt : le même point d'entrée sert aux deux plans.
                let suivant = tokio::select! {
                    _ = ctx.arret() => return Ok(complet()),
                    s = fournis.suivant(10 * SEC) => s?,
                };
                let (_, mut lien) = suivant
                    .ok_or_else(|| ErreurModule::Permanente("aucun consommateur".to_string()))?;
                let m = lien.recevoir(10 * SEC).await.map_err(de_transport)?;
                lien.envoyer(&m, 10 * SEC).await.map_err(de_transport)?;
                ctx.arret().await;
                Ok(complet())
            }
        });
        let consommateur = point_entree(move |ctx| {
            let tx = ordre_tx.clone();
            async move {
                tx.send("c").await.ok();
                ctx.pret();
                let mut lien = ctx.lien("lien")?;
                lien.envoyer(b"x", 10 * SEC).await.map_err(de_transport)?;
                lien.recevoir(10 * SEC).await.map_err(de_transport)?;
                ctx.arret().await;
                Ok(complet())
            }
        });
        let m_p = man(Manifeste {
            fournit: &["sortie"],
            ..base("mp")
        });
        // Un module seul : le plan de départ.
        let depart = || plan(&[], vec![module_essai("p", m_p, &[], fournisseur.clone())]);
        let seul = monter(depart()).await;
        assert!(seul.attendre("p", EnMarche, SEC).await);
        assert_eq!(recu(&mut ordre).await, "p");
        let r = seul.demonter().await;
        assert!(ecarts_de_conformite(&r, "p").is_empty());
        // Le même plan, plus deux lignes : un `ModuleALancer` et son `LienAssemble`.
        let mut p = depart();
        p.modules.push(module_essai(
            "c",
            man(Manifeste {
                besoins: CONSO,
                dependances: DEP_P,
                ..base("mc")
            }),
            &[("lien", "p.sortie")],
            consommateur,
        ));
        p.liens.push(lien_memoire("p.sortie"));
        let banc = monter(p).await;
        assert!(banc.attendre("c", EnMarche, SEC).await);
        assert_eq!(recu(&mut ordre).await, "p");
        assert_eq!(recu(&mut ordre).await, "c");
        let r = banc.demonter().await;
        assert!(ecarts_de_conformite(&r, "p").is_empty());
        assert!(ecarts_de_conformite(&r, "c").is_empty());
    }

    // 18
    fn nominal(instance: &str) -> RapportModule {
        let transition = |de, vers| Transition {
            de,
            vers,
            quand: Instant::now(),
            note: String::new(),
        };
        RapportModule {
            etat: EtatLancement {
                instance: instance.to_string(),
                sante: Some(Sante {
                    etat: Arrete,
                    lancements: 1,
                    derniere_erreur: None,
                    bilan: Some(complet()),
                    raison: None,
                    historique: vec![
                        transition(Arrete, Demarrage),
                        transition(Demarrage, EnMarche),
                        transition(EnMarche, EnArret),
                        transition(EnArret, Arrete),
                    ],
                }),
                non_lance: None,
            },
            compteurs: CompteursModule::default(),
            refus: vec![],
        }
    }

    fn rapport(m: RapportModule) -> RapportBanc {
        RapportBanc {
            modules: vec![m],
            bus: vec![],
            fabric_arretee: true,
        }
    }

    fn sante(m: &mut RapportModule) -> &mut Sante {
        m.etat.sante.as_mut().unwrap()
    }

    fn ecarts_de(m: RapportModule) -> Vec<Ecart> {
        ecarts_de_conformite(&rapport(m), "m")
    }

    #[test]
    fn ecarts_de_conformite_nomme_chaque_defaut() {
        assert!(ecarts_de(nominal("m")).is_empty());
        assert_eq!(
            ecarts_de_conformite(&rapport(nominal("m")), "autre"),
            [Ecart::Inconnu]
        );

        // Non lancé : rien d'autre, même avec des compteurs fautifs.
        let mut m = nominal("m");
        m.etat.sante = None;
        m.etat.non_lance = Some("prérequis `b`".to_string());
        m.compteurs.refus_droits = 3;
        assert_eq!(ecarts_de(m), [Ecart::NonLance("prérequis `b`".to_string())]);

        let mut m = nominal("m");
        sante(&mut m).historique.retain(|t| t.vers != EnMarche);
        assert_eq!(ecarts_de(m), [Ecart::PasEnMarche]);

        let mut m = nominal("m");
        sante(&mut m).lancements = 2;
        assert_eq!(ecarts_de(m), [Ecart::Relance { lancements: 2 }]);

        let mut m = nominal("m");
        sante(&mut m).etat = Quarantaine;
        assert_eq!(ecarts_de(m), [Ecart::PasArrete(Quarantaine)]);

        let mut m = nominal("m");
        sante(&mut m).bilan = None;
        assert_eq!(ecarts_de(m), [Ecart::SansBilan]);

        let mut m = nominal("m");
        sante(&mut m).bilan = Some(Bilan {
            complet: false,
            resume: String::new(),
        });
        assert_eq!(ecarts_de(m), [Ecart::BilanIncomplet]);

        let mut m = nominal("m");
        m.compteurs.indisponibles = 2;
        assert_eq!(
            ecarts_de(m),
            [Ecart::Refus {
                droits: 0,
                indisponibles: 2
            }]
        );

        let mut m = nominal("m");
        m.compteurs.disque_octets.courant = 99;
        assert!(
            ecarts_de(m).is_empty(),
            "disque_octets.courant n'est pas contrôlé"
        );

        let mut m = nominal("m");
        m.compteurs.file_entree.refus = 1;
        m.compteurs.sessions.refus = 1;
        m.compteurs.travaux.refus = 1;
        m.compteurs.disque_octets.refus = 1;
        assert_eq!(
            ecarts_de(m),
            [
                Ecart::BudgetRefuse("file_entree"),
                Ecart::BudgetRefuse("sessions"),
                Ecart::BudgetRefuse("travaux"),
                Ecart::BudgetRefuse("disque_octets"),
            ]
        );

        let mut m = nominal("m");
        m.compteurs.file_entree.courant = 1;
        m.compteurs.sessions.courant = 1;
        m.compteurs.travaux.courant = 1;
        assert_eq!(
            ecarts_de(m),
            [
                Ecart::BudgetGarde("file_entree"),
                Ecart::BudgetGarde("sessions"),
                Ecart::BudgetGarde("travaux"),
            ]
        );

        // Tous les défauts ensemble, dans l'ordre du cahier (§4.4).
        let mut m = nominal("m");
        {
            let s = sante(&mut m);
            s.historique.clear();
            s.lancements = 2;
            s.etat = Quarantaine;
            s.bilan = None;
        }
        m.compteurs.refus_droits = 1;
        m.compteurs.sessions.refus = 1;
        m.compteurs.travaux.courant = 1;
        assert_eq!(
            ecarts_de(m),
            [
                Ecart::PasEnMarche,
                Ecart::Relance { lancements: 2 },
                Ecart::PasArrete(Quarantaine),
                Ecart::SansBilan,
                Ecart::Refus {
                    droits: 1,
                    indisponibles: 0
                },
                Ecart::BudgetRefuse("sessions"),
                Ecart::BudgetGarde("travaux"),
            ]
        );
    }

    // 19
    async fn passage_avec_abonnement(oublie: bool) -> Vec<Ecart> {
        let entree = point_entree(move |ctx| async move {
            let abo = ctx.can_lire("r", &[], Politique::Telemetrie, 8).await?;
            ctx.pret();
            if oublie {
                // Une poignée qui ne tombe jamais : son budget n'est pas rendu.
                std::mem::forget(abo);
            }
            ctx.arret().await;
            Ok(complet())
        });
        let m = module_essai(
            "m",
            man(Manifeste {
                besoins: LIRE,
                ..base("m")
            }),
            &[("r", "a")],
            entree,
        );
        let banc = monter(plan(&["a"], vec![m])).await;
        assert!(banc.attendre("m", EnMarche, SEC).await);
        let r = banc.demonter().await;
        ecarts_de_conformite(&r, "m")
    }

    #[tokio::test(start_paused = true)]
    async fn poignee_gardee_apres_l_arret_est_un_ecart() {
        assert_eq!(
            passage_avec_abonnement(true).await,
            [
                Ecart::BudgetGarde("file_entree"),
                Ecart::BudgetGarde("sessions")
            ]
        );
        assert!(passage_avec_abonnement(false).await.is_empty());
    }

    // 20
    /// (numéro du plan §8.3, nom de l'essai, l'essai). La colonne 3 lie la table à la compilation.
    macro_rules! essai {
        ($n:expr, $f:ident) => {
            ($n, stringify!($f), $f as fn())
        };
    }

    const TABLE: &[(u8, &str, fn())] = &[
        essai!(
            4,
            chaque_service_sans_besoin_declare_est_refuse_compte_et_trace
        ),
        essai!(4, droit_de_lire_ne_donne_pas_celui_d_ecrire),
        essai!(8, panique_relance_avec_attente_croissante_puis_quarantaine),
        essai!(9, module_sourd_est_interrompu_au_delai),
        essai!(10, chaque_variante_du_registre_refuse_le_banc),
        essai!(10, dependance_en_echec_ecarte_le_dependant),
        essai!(12, arret_dans_chaque_etat_rend_arrete_dans_le_delai),
        essai!(12, panique_pendant_l_arret_rend_arrete_avec_bilan_incomplet),
        essai!(14, chaque_variante_du_registre_refuse_le_banc),
        essai!(21, panique_d_un_module_ne_relance_pas_l_autre),
        essai!(25, module_n_atteint_pas_les_ressources_d_un_autre),
        essai!(27, module_s_ajoute_par_une_inscription_seule),
    ];

    /// Les essais ne sont pas appelés : chacun crée son propre runtime.
    #[test]
    fn table_des_scenarios_sans_ligne_vide() {
        for numero in [4u8, 8, 9, 10, 12, 14, 21, 25, 27] {
            assert!(
                TABLE
                    .iter()
                    .any(|(n, nom, _)| *n == numero && !nom.is_empty()),
                "scénario {numero} sans essai"
            );
        }
        assert!(TABLE
            .iter()
            .all(|(n, _, _)| [4u8, 8, 9, 10, 12, 14, 21, 25, 27].contains(n)));
        for (i, (n, nom, _)) in TABLE.iter().enumerate() {
            assert!(
                TABLE[..i]
                    .iter()
                    .all(|(m, autre, _)| (m, autre) != (n, nom)),
                "ligne en double : {n} {nom}"
            );
        }
    }

    // ---- Tests de relecture (D-06b) ----

    fn taches_vivantes() -> usize {
        tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks()
    }

    /// `monter` en erreur arrête la `Fabric` déjà montée : aucune tâche ne reste, sans même rendre
    /// la main. Lâcher la `Fabric` sans `arreter` laisserait ses tâches de bus en vie jusqu'à leur tour.
    #[tokio::test(start_paused = true)]
    async fn att_monter_en_erreur_ne_laisse_aucune_tache() {
        assert_eq!(taches_vivantes(), 0);
        // Bus en double, puis réseau refusé : le premier bus est déjà monté.
        let doublon = plan(&["a", "a"], vec![]);
        assert!(matches!(
            Banc::monter(doublon).await.err(),
            Some(ErreurBanc::Bus(_))
        ));
        assert_eq!(taches_vivantes(), 0, "bus en double");
        let mut vide = plan(&["a", "b"], vec![]);
        vide.bus[1].reglages = ReglagesVirtuels::neutres(0, false);
        assert!(matches!(
            Banc::monter(vide).await.err(),
            Some(ErreurBanc::Reseau(_))
        ));
        assert_eq!(taches_vivantes(), 0, "réseau refusé");
        // Assemblage refusé : deux bus montés.
        let refuse = plan(
            &["a", "b"],
            vec![module_essai("a.b", man(base("m")), &[], sage())],
        );
        assert!(matches!(
            Banc::monter(refuse).await.err(),
            Some(ErreurBanc::Assemblage(_))
        ));
        assert_eq!(taches_vivantes(), 0, "assemblage refusé");
        // Témoin : un banc monté a des tâches, et `demonter` n'en laisse aucune.
        let banc = monter(plan(
            &["a"],
            vec![module_essai("m", man(base("m")), &[], sage())],
        ))
        .await;
        assert!(banc.attendre("m", EnMarche, SEC).await);
        assert!(taches_vivantes() > 0);
        assert!(banc.demonter().await.fabric_arretee);
        assert_eq!(taches_vivantes(), 0, "après demonter");
    }

    /// `attendre` rend `false` à la limite : état jamais atteint, instance inconnue, limite nulle,
    /// limite que l'horloge ne sait pas dater. Un plan vide se monte et se démonte.
    #[tokio::test(start_paused = true)]
    async fn att_attendre_rend_faux_a_la_limite() {
        let banc = monter(plan(&[], vec![])).await;
        assert!(banc.etats().is_empty() && banc.pair("x").is_none());
        assert!(banc.instantane("x").is_none() && banc.reseau("x").is_none());
        let r = banc.demonter().await;
        assert!(r.modules.is_empty() && r.bus.is_empty() && r.fabric_arretee);
        assert_eq!(ecarts_de_conformite(&r, "m"), [Ecart::Inconnu]);

        let banc = monter(plan(
            &[],
            vec![module_essai("m", man(base("m")), &[], sage())],
        ))
        .await;
        assert!(banc.attendre("m", EnMarche, SEC).await);
        assert!(banc.attendre("m", EnMarche, Duration::ZERO).await);
        assert!(!banc.attendre("m", Quarantaine, Duration::ZERO).await);
        let debut = Instant::now();
        assert!(!banc.attendre("m", Quarantaine, SEC).await);
        assert!(!banc.attendre("inconnu", EnMarche, SEC).await);
        assert!(proche(debut.elapsed(), 2 * SEC));
        // Sans plafond, cet appel ne rend jamais, même en pause.
        let debut = Instant::now();
        assert!(!banc.attendre("m", Quarantaine, Duration::MAX).await);
        assert!(proche(debut.elapsed(), LIMITE_MAX));
        assert!(ecarts_de_conformite(&banc.demonter().await, "m").is_empty());
    }

    /// Le rapport suit l'ordre de lancement, pas celui de `PlanEssai::modules`.
    #[tokio::test(start_paused = true)]
    async fn att_rapport_dans_l_ordre_de_lancement() {
        const DEP_B: &[Dependance] = &[Dependance {
            id: "mb",
            version_min: Version::new(1, 0, 0),
            optionnelle: false,
        }];
        let ma = man(Manifeste {
            dependances: DEP_B,
            ..base("ma")
        });
        let banc = monter(plan(
            &[],
            vec![
                module_essai("a", ma, &[], sage()),
                module_essai("b", man(base("mb")), &[], sage()),
            ],
        ))
        .await;
        assert!(banc.attendre("a", EnMarche, SEC).await);
        let r = banc.demonter().await;
        let noms: Vec<&str> = r.modules.iter().map(|m| m.etat.instance.as_str()).collect();
        assert_eq!(noms, ["b", "a"]);
        assert!(ecarts_de_conformite(&r, "a").is_empty());
        assert!(ecarts_de_conformite(&r, "b").is_empty());
    }

    /// Ce que `ecarts_de_conformite` ne voit pas, écrit pour qu'un changement se voie : un module
    /// qui finit de lui-même, et un rapport écrit à la main sans santé ni raison.
    #[tokio::test(start_paused = true)]
    async fn att_limites_du_controle_de_conformite() {
        let pressee = point_entree(|ctx| async move {
            ctx.pret();
            Ok(complet())
        });
        let banc = monter(plan(
            &[],
            vec![module_essai("m", man(base("m")), &[], pressee)],
        ))
        .await;
        assert!(banc.attendre("m", Arrete, SEC).await);
        let r = banc.demonter().await;
        let sante = r.module("m").unwrap().etat.sante.clone().unwrap();
        assert_eq!(sante.raison.as_deref(), Some("fin normale"));
        assert!(ecarts_de_conformite(&r, "m").is_empty());

        let mut m = nominal("m");
        m.etat.sante = None;
        assert_eq!(ecarts_de(m), [Ecart::NonLance(String::new())]);
    }
}
