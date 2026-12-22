//! Binaire : le démonstrateur du plan §16.4. Deux bus virtuels, `pico-liaison`, `pico-requete`, puis
//! l'enregistreur et le rejeu du journal, en deux phases ; il affiche les compteurs et se termine seul.
//! Tout est en mémoire : le binaire ne prouve rien sur du matériel ni sur les performances.

use fluxrust_core::{Budgets, CanDriver, CanFrame, IdBus, Manifeste};
use fluxrust_pack_pico_liaison::{self as liaison, Cote, ReglagesLiaison};
use fluxrust_pack_pico_requete::{
    self as requete, ErreurRequete, ReglagesRepondeur, Reponse, Requete, Session, CORPS_MAX,
};
use fluxrust_runtime::ErreurModule;
use fluxrust_runtime::{
    point_entree, Bilan, CompteursModule, ConfigBus, Espace, EtatLancement, EtatModule, Fabric,
    GenreLien, Horloge, Inscription, Instantane, Liaison, LienAssemble, ModuleALancer, Orchestre,
    PointEntree, ReglagesVirtuels, ReseauVirtuel, Ressources, Suivi,
};
use journal::{
    manifeste_enregistreur, manifeste_rejeu, module_enregistreur, module_rejeu, Niveau,
    ReglagesCapture, ReglagesEnregistreur, ReglagesModuleRejeu, ReglagesRejeu, ROLE_BUS,
    ROLE_ESPACE,
};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::{sleep, timeout};

// Valeurs de démonstration, pas des cibles. Confrontées le 22/12/2026 aux repères validés
// (docs/PROFILES_AND_VALUES.md, QP-13, QP-14) : aucune ne change ; la raison est à côté de chacune.
const CAPACITE_RESEAU: usize = 64;
const CAPACITE_EMISSION: usize = 16;
// Plus que le total des trames du scénario (135 + 3) : aucune perte possible côté enregistreur.
// Le repère de 64 trames (VAL-22) est un conseil du guide, pas une valeur du code (QP-05).
const CAPACITE_ABONNEMENT: usize = 256;
const GRAINE: u64 = 1;
const ATTENTE_RECONNEXION: Duration = Duration::from_millis(100);
const SEUIL_DEGRADE: u32 = 3;
const DELAI_ARRET_MODULE: Duration = Duration::from_secs(5);
// Plus long que l'ouverture du journal, faite d'appels SQLite bornés chacun à 5 s (JRN-42) : sinon une
// base occupée arrête l'enregistreur pour de bon (délai de démarrage) au lieu de le faire relancer.
const DELAI_DEMARRAGE: Duration = Duration::from_secs(30);
// 2 s gardées : au-dessus du plancher et sous `DELAI_ARRET_MODULE`.
const DELAI_ARRET_CAPTURE: Duration = Duration::from_secs(2);
const _: () = {
    /// Plancher du délai d'arrêt de la capture (VAL-31, repère) : pire clôture mesurée, 26,4 ms, fin par
    /// `Ferme`. Arrêt sur signal mesuré en D-12c : au plus 24,7 ms au calme (VAL-56, proposé).
    const PLANCHER_ARRET_CAPTURE: Duration = Duration::from_nanos(26_355_663);
    assert!(
        PLANCHER_ARRET_CAPTURE.as_nanos() <= DELAI_ARRET_CAPTURE.as_nanos()
            && DELAI_ARRET_CAPTURE.as_nanos() < DELAI_ARRET_MODULE.as_nanos(),
        "le délai d'arrêt de la capture doit être au moins le plancher mesuré et strictement sous celui du module"
    );
};
const ECHEANCE_EMISSION: Duration = Duration::from_millis(100);
const ECART_MAX_REJEU: Duration = Duration::from_secs(10);
const DISQUE_OCTETS: u64 = 1 << 20;
// Durée de garde des captures : 24 heures, choix du propriétaire (QP-07), pas une mesure. Sans effet ici :
// chaque lancement écrit dans un dossier neuf, où rien n'est échu. Les dossiers `run-…` ne sont pas purgés.
const RETENTION_CAPTURES: Duration = Duration::from_secs(24 * 3600);
// Strictement plus courtes que `delai_arret` (5 s) des manifestes de `pico-liaison` et `pico-requete`.
const ECHEANCE_TRAME: Duration = Duration::from_secs(1);
const ECHEANCE_REMISE: Duration = Duration::from_millis(500);
const ECOUTE: Duration = Duration::from_millis(100);
const ECHEANCE_REPONSE: Duration = Duration::from_millis(500);
// Une requête de 447 octets fait 128 trames.
const ECHEANCE_REQUETE: Duration = Duration::from_secs(5);
const PAS_SURVEILLANCE: Duration = Duration::from_millis(10);
// Plus longue que `DELAI_DEMARRAGE`.
const LIMITE_MISE_EN_MARCHE: Duration = Duration::from_secs(60);
const REPOS_AVANT_ARRET: Duration = Duration::from_millis(200);
/// Bruit : 3 trames d'un octet, identifiant standard 0x123, hors de la plage 0x600 à 0x60F.
const BRUIT: (usize, u32, u8) = (3, 0x123, 1);
/// Scénario du demandeur : 4 échanges (Echo de 0, de 5 et de `CORPS_MAX` octets, puis Compter).
const ECHANGES_PREVUS: usize = 4;
const BUDGETS_JOURNAL: Budgets = Budgets {
    file_entree: CAPACITE_ABONNEMENT,
    sessions: 2,
    travaux: 4,
    relances: 5,
    fenetre_relances: Duration::from_secs(60),
    disque_octets: DISQUE_OCTETS,
};

const PHASE_1: [&str; 5] = [
    "enregistreur",
    "liaison-a",
    "liaison-b",
    "repondeur",
    "demandeur",
];
const PHASE_2: [&str; 1] = ["rejeu"];

/// Manifeste de l'enregistreur : un seul `static` pour toutes ses instances.
static MANIFESTE_ENREGISTREUR: Manifeste =
    manifeste_enregistreur(BUDGETS_JOURNAL, DELAI_ARRET_MODULE, DELAI_DEMARRAGE);
/// Manifeste du rejeu.
static MANIFESTE_REJEU: Manifeste =
    manifeste_rejeu(BUDGETS_JOURNAL, DELAI_ARRET_MODULE, DELAI_DEMARRAGE);

/// Ce que la démonstration a relevé. Aucune trame, aucun octet de message.
struct Releve {
    issue: Issue,
    /// Compteurs des deux bus, lus après l'arrêt de la dernière phase lancée.
    capture: Instantane,
    rejeu: Instantane,
    /// Reçues + émises de `capture` à la fin de la phase 1 ; `None` si elle n'a pas fini.
    capture_fin_phase_1: Option<u64>,
    /// Un par module lancé ou écarté, dans l'ordre des phases puis du plan.
    modules: Vec<LigneModule>,
}

enum Issue {
    Complete,
    Interrompue,
    EnEchec(Vec<String>),
}

struct LigneModule {
    phase: u8,
    etat: EtatLancement,
    /// Lus juste avant `arreter()`.
    compteurs: CompteursModule,
}

impl LigneModule {
    fn complet(&self) -> bool {
        self.etat
            .sante
            .as_ref()
            .and_then(|s| s.bilan.as_ref())
            .is_some_and(|b| b.complet)
    }
}

/// Les nombres de la vérification, séparés pour être essayés seuls.
struct Faits {
    echanges_prevus: usize,
    demandeur_complet: bool,
    enregistreur_complet: bool,
    rejeu_complet: bool,
    /// Reçues + émises, fin de phase 1.
    trames_capture: u64,
    /// Émises sur `rejeu`.
    trames_rejouees: u64,
    recues_sur_rejeu: u64,
    /// Reçues + émises, après la phase 2.
    trames_capture_a_la_fin: u64,
}

/// Un texte par écart ; vide si tout tient.
fn ecarts(f: &Faits) -> Vec<String> {
    let mut v = Vec::new();
    if !f.demandeur_complet {
        v.push(format!(
            "échanges : au moins un des {} a échoué",
            f.echanges_prevus
        ));
    }
    if !f.enregistreur_complet {
        v.push("enregistreur : bilan incomplet".to_string());
    }
    if !f.rejeu_complet {
        v.push("rejeu : bilan incomplet".to_string());
    }
    if f.trames_rejouees != f.trames_capture {
        v.push(format!(
            "rejeu : {} trames rejouées pour {} vues sur le bus enregistré (trames encore en file à l'arrêt de l'enregistreur, ou pertes)",
            f.trames_rejouees, f.trames_capture
        ));
    }
    if f.recues_sur_rejeu != 0 {
        v.push(format!(
            "isolation : {} trames reçues sur le bus du rejeu",
            f.recues_sur_rejeu
        ));
    }
    if f.trames_capture_a_la_fin != f.trames_capture {
        v.push("isolation : le bus enregistré a bougé pendant le rejeu".to_string());
    }
    v
}

fn vues(i: &Instantane) -> u64 {
    i.recues + i.emises
}

fn faits(r: &Releve) -> Faits {
    let complet = |nom: &str| {
        r.modules
            .iter()
            .any(|m| m.etat.instance == nom && m.complet())
    };
    Faits {
        echanges_prevus: ECHANGES_PREVUS,
        demandeur_complet: complet("demandeur"),
        enregistreur_complet: complet("enregistreur"),
        rejeu_complet: complet("rejeu"),
        trames_capture: r.capture_fin_phase_1.unwrap_or(0),
        trames_rejouees: r.rejeu.emises,
        recues_sur_rejeu: r.rejeu.recues,
        trames_capture_a_la_fin: vues(&r.capture),
    }
}

/// Le demandeur : déroule seul la liste fixe de requêtes une fois le départ donné par `main`.
fn demandeur(depart: watch::Receiver<bool>) -> PointEntree {
    point_entree(move |ctx| {
        let mut depart = depart.clone();
        async move {
            let mut session = Session::nouvelle(ctx.lien(requete::ROLE_LIEN)?);
            ctx.pret();
            let corps_max: Vec<u8> = (0..CORPS_MAX).map(|i| (i % 251) as u8).collect();
            let cinq = [1u8, 2, 3, 4, 5];
            let liste: [(Requete<'_>, Reponse); ECHANGES_PREVUS] = [
                (Requete::Echo(&[]), Reponse::Echo(Vec::new())),
                (Requete::Echo(&cinq), Reponse::Echo(cinq.to_vec())),
                (Requete::Echo(&corps_max), Reponse::Echo(corps_max.clone())),
                // Le répondeur compte tous les messages reçus, celui-ci compris.
                (Requete::Compter, Reponse::Compte(ECHANGES_PREVUS as u64)),
            ];
            let parti = tokio::select! {
                biased;
                () = ctx.arret() => None,
                r = async { depart.wait_for(|d| *d).await.map(|_| ()) } => Some(r),
            };
            match parti {
                None => {
                    return Ok(Bilan {
                        complet: false,
                        resume: "arrêté avant le départ".to_string(),
                    })
                }
                Some(Err(_)) => {
                    return Err(ErreurModule::Permanente(
                        "l'émetteur du départ a disparu".to_string(),
                    ))
                }
                Some(Ok(())) => {}
            }
            let (mut reussis, mut echecs) = (0usize, 0usize);
            for (demande, attendu) in &liste {
                let r: Result<Reponse, ErreurRequete> = tokio::select! {
                    biased;
                    () = ctx.arret() => {
                        return Ok(Bilan {
                            complet: false,
                            resume: format!("arrêté après {reussis} échanges réussis, {echecs} en échec"),
                        })
                    }
                    r = session.demander(*demande, ECHEANCE_REQUETE) => r,
                };
                if r.as_ref() == Ok(attendu) {
                    reussis += 1;
                } else {
                    echecs += 1;
                }
            }
            Ok(Bilan {
                complet: echecs == 0 && reussis == ECHANGES_PREVUS,
                resume: format!("{reussis} échanges réussis, {echecs} en échec"),
            })
        }
    })
}

fn liaisons(bus: &str) -> Vec<Liaison> {
    vec![
        Liaison {
            role: ROLE_BUS,
            ressource: bus.to_string(),
        },
        Liaison {
            role: ROLE_ESPACE,
            ressource: "journal".to_string(),
        },
    ]
}

fn module(
    instance: &str,
    manifeste: &'static Manifeste,
    liaisons: Vec<Liaison>,
    entree: PointEntree,
) -> ModuleALancer {
    ModuleALancer {
        inscription: Inscription {
            instance: instance.to_string(),
            manifeste,
            liaisons,
        },
        entree,
        config: vec![],
    }
}

fn liaison_pico(instance: &str, cote: Cote) -> ModuleALancer {
    module(
        instance,
        &liaison::MANIFESTE,
        vec![Liaison {
            role: liaison::ROLE_BUS,
            ressource: "capture".to_string(),
        }],
        liaison::entree(ReglagesLiaison {
            cote,
            echeance_trame: ECHEANCE_TRAME,
            echeance_remise: ECHEANCE_REMISE,
            ecoute: ECOUTE,
        }),
    )
}

fn lien_pico(instance: &str) -> Liaison {
    Liaison {
        role: requete::ROLE_LIEN,
        ressource: format!("{instance}.{}", liaison::LIEN),
    }
}

/// Les cinq modules de la phase 1, dans l'ordre d'inscription.
fn plan_phase_1(horloge: Horloge, depart: watch::Receiver<bool>) -> Vec<ModuleALancer> {
    vec![
        module(
            "enregistreur",
            &MANIFESTE_ENREGISTREUR,
            liaisons("capture"),
            module_enregistreur(ReglagesEnregistreur {
                fichier: "demonstration",
                flux: "capture",
                capture: ReglagesCapture {
                    niveau: Niveau::Telemetrie,
                    tentatives: 1,
                    retention: Some(RETENTION_CAPTURES),
                },
                capacite: CAPACITE_ABONNEMENT,
                horloge,
                delai_arret: DELAI_ARRET_CAPTURE,
            }),
        ),
        liaison_pico("liaison-a", Cote::A),
        liaison_pico("liaison-b", Cote::B),
        module(
            "repondeur",
            &requete::MANIFESTE,
            vec![lien_pico("liaison-b")],
            requete::repondeur(ReglagesRepondeur {
                ecoute: ECOUTE,
                echeance_reponse: ECHEANCE_REPONSE,
            }),
        ),
        module(
            "demandeur",
            &requete::MANIFESTE,
            vec![lien_pico("liaison-a")],
            demandeur(depart),
        ),
    ]
}

fn plan_phase_2() -> Vec<ModuleALancer> {
    vec![module(
        "rejeu",
        &MANIFESTE_REJEU,
        liaisons("rejeu"),
        module_rejeu(ReglagesModuleRejeu {
            fichier: "demonstration",
            flux: "capture",
            rejeu: ReglagesRejeu {
                facteur: 1.0,
                ecart_max: ECART_MAX_REJEU,
            },
            echeance: ECHEANCE_EMISSION,
        }),
    )]
}

fn ressources(fabric: &Arc<Fabric>, dossier: &Path, liens: Vec<LienAssemble>) -> Ressources {
    Ressources {
        fabric: Some(fabric.clone()),
        espaces: vec![Espace {
            nom: "journal".to_string(),
            dossier: dossier.to_path_buf(),
        }],
        liens,
    }
}

/// Attend que `orchestre.suivi(instance)` existe : l'orchestre n'offre pas d'attente publique.
async fn lance(orchestre: &Orchestre, instance: &str) -> Option<Suivi> {
    let sonde = async {
        loop {
            if let Some(s) = orchestre.suivi(instance) {
                return s;
            }
            sleep(PAS_SURVEILLANCE).await;
        }
    };
    timeout(LIMITE_MISE_EN_MARCHE, sonde).await.ok()
}

async fn en_marche(orchestre: &Orchestre, instance: &str) -> bool {
    let sonde = async {
        match lance(orchestre, instance).await {
            Some(s) => s.attendre(EtatModule::EnMarche).await,
            None => false,
        }
    };
    // Un module resté `Degrade` (prérequis tombé) ne finit pas et n'est jamais `EnMarche`.
    timeout(LIMITE_MISE_EN_MARCHE, sonde).await.unwrap_or(false)
}

/// Relève les compteurs de chaque module, puis arrête l'orchestre.
async fn clore(phase: u8, orchestre: Orchestre, noms: &[&str]) -> Vec<LigneModule> {
    let compteurs: Vec<CompteursModule> = noms
        .iter()
        .map(|n| orchestre.compteurs(n).unwrap_or_default())
        .collect();
    let etats = orchestre.arreter().await;
    etats
        .into_iter()
        .zip(compteurs)
        .map(|(etat, compteurs)| LigneModule {
            phase,
            etat,
            compteurs,
        })
        .collect()
}

/// Les deux phases, une fois les bus montés. `Err` : assemblage refusé.
async fn deroule<A: Future<Output = ()>>(
    fabric: &Arc<Fabric>,
    horloge: Horloge,
    (capture, rejeu): (IdBus, IdBus),
    bruit: &ReseauVirtuel,
    dossier: &Path,
    arret: &mut Pin<&mut A>,
) -> Result<Releve, String> {
    let refus = |e| format!("assemblage refusé : {e}");
    let mut modules = Vec::new();
    let mut ecarts_mise_en_marche = Vec::new();
    let mut interrompue = false;
    let mut capture_fin_phase_1 = None;

    // Phase 1 : la chaîne Pico et l'enregistreur sur `capture`.
    let (depart, depart_rx) = watch::channel(false);
    let liens = ["liaison-a", "liaison-b"]
        .iter()
        .map(|i| LienAssemble {
            ressource: format!("{i}.{}", liaison::LIEN),
            genre: GenreLien::Memoire(liaison::REGLAGES_LIEN),
        })
        .collect();
    let o1 = Orchestre::demarrer(
        ressources(fabric, dossier, liens),
        plan_phase_1(horloge, depart_rx),
    )
    .map_err(refus)?;
    let corps = async {
        for nom in PHASE_1 {
            if !en_marche(&o1, nom).await {
                return Err(nom);
            }
        }
        // Un nœud qui n'écoute pas : sa file sature sans freiner personne.
        let mut noeud = bruit.noeud();
        let (n, id, octet) = BRUIT;
        let trame = CanFrame::new(id, false, &[octet]).map_err(|_| "bruit")?;
        for _ in 0..n {
            noeud.send(trame).await.map_err(|_| "bruit")?;
        }
        depart.send_replace(true);
        match o1.suivi("demandeur") {
            Some(s) => s.attendre_la_fin().await,
            None => return Err("demandeur"),
        }
        // Les trames encore en file à l'arrêt ne sont ni lues ni comptées (JRN-23).
        sleep(REPOS_AVANT_ARRET).await;
        Ok(noeud)
    };
    let sortie = tokio::select! {
        biased;
        () = &mut *arret => None,
        r = corps => Some(r),
    };
    let fini = match sortie {
        None => {
            interrompue = true;
            None
        }
        Some(Err(nom)) => {
            ecarts_mise_en_marche.push(format!("{nom} : pas en marche ou échec de la préparation"));
            None
        }
        Some(Ok(noeud)) => Some(noeud),
    };
    modules.extend(clore(1, o1, &PHASE_1).await);
    if fini.is_some() {
        capture_fin_phase_1 = fabric.instantane(capture).as_ref().map(vues);
    }

    // Phase 2 : le rejeu seul, sur `rejeu`.
    if fini.is_some() {
        let o2 = Orchestre::demarrer(ressources(fabric, dossier, vec![]), plan_phase_2())
            .map_err(refus)?;
        let corps = async {
            // Le rejeu peut finir avant d'être vu `EnMarche` : on attend sa fin, pas son état.
            match lance(&o2, "rejeu").await {
                Some(s) => {
                    s.attendre_la_fin().await;
                    true
                }
                None => false,
            }
        };
        let sortie = tokio::select! {
            biased;
            () = &mut *arret => None,
            r = corps => Some(r),
        };
        match sortie {
            None => interrompue = true,
            Some(false) => ecarts_mise_en_marche.push("rejeu : jamais lancé".to_string()),
            Some(true) => {}
        }
        modules.extend(clore(2, o2, &PHASE_2).await);
    }
    drop(fini);

    let (c, r) = (fabric.instantane(capture), fabric.instantane(rejeu));
    let (Some(capture), Some(rejeu)) = (c, r) else {
        return Err("compteurs d'un bus introuvables".to_string());
    };
    let mut releve = Releve {
        issue: Issue::Complete,
        capture,
        rejeu,
        capture_fin_phase_1,
        modules,
    };
    releve.issue = if interrompue {
        Issue::Interrompue
    } else if !ecarts_mise_en_marche.is_empty() {
        Issue::EnEchec(ecarts_mise_en_marche)
    } else {
        match ecarts(&faits(&releve)) {
            e if e.is_empty() => Issue::Complete,
            e => Issue::EnEchec(e),
        }
    };
    Ok(releve)
}

/// Déroule les deux phases dans `dossier` (absolu). `arret` : la demande d'arrêt de l'appelant.
/// `Err` : préparation impossible ou assemblage refusé ; rien ne tourne plus au retour.
async fn demonstration(
    dossier: PathBuf,
    arret: impl Future<Output = ()>,
) -> Result<Releve, String> {
    tokio::pin!(arret);
    // SQLite et le système de fichiers restent hors du thread async.
    let a_creer = dossier.clone();
    tokio::task::spawn_blocking(move || journal::Dossier::ouvrir(a_creer))
        .await
        .map_err(|e| format!("dossier du journal : {e}"))?
        .map_err(|e| format!("dossier du journal : {e}"))?;
    // Deux réseaux virtuels en mémoire : aucun pilote, aucun port. Le rejeu ne doit jamais
    // émettre sur le bus enregistré (FAB-25, Q-23).
    let horloge = Horloge::nouvelle();
    let mut fabric = Fabric::new(horloge);
    let mut ids = Vec::new();
    let mut reseaux = Vec::new();
    let mut echec = None;
    for nom in ["capture", "rejeu"] {
        let config = ConfigBus {
            nom: nom.to_string(),
            backend_id: "virtuel".to_string(),
            fd_autorise: false,
            capacite_emission: CAPACITE_EMISSION,
            delai_frein: Duration::ZERO,
            attente_reconnexion: ATTENTE_RECONNEXION,
            seuil_degrade: SEUIL_DEGRADE,
        };
        let reseau = match ReseauVirtuel::new(
            nom,
            GRAINE,
            ReglagesVirtuels::neutres(CAPACITE_RESEAU, false),
        ) {
            Ok(r) => r,
            Err(e) => {
                echec = Some(format!("réseau virtuel {nom} : {e:?}"));
                break;
            }
        };
        match fabric.ajouter_bus(config, reseau.noeud()).await {
            Ok(id) => ids.push(id),
            Err(e) => {
                echec = Some(format!("bus {nom} : {e}"));
                break;
            }
        }
        reseaux.push(reseau);
    }
    let resultat = match (echec, ids.as_slice(), reseaux.first()) {
        (Some(e), _, _) => Err(e),
        (None, &[capture, rejeu], Some(bruit)) => {
            let fabric = Arc::new(fabric);
            let r = deroule(
                &fabric,
                horloge,
                (capture, rejeu),
                bruit,
                &dossier,
                &mut arret,
            )
            .await;
            // L'orchestre est arrêté : la `Fabric` n'a plus qu'un porteur.
            if let Ok(f) = Arc::try_unwrap(fabric) {
                f.arreter().await;
            }
            return r;
        }
        _ => Err("bus du démonstrateur incomplets".to_string()),
    };
    fabric.arreter().await;
    resultat
}

fn afficher(r: &Releve) {
    for (nom, i) in [("capture", &r.capture), ("rejeu", &r.rejeu)] {
        println!(
            "bus {nom} : {:?}, recues {}, emises {}, perdues {}, filtrees {}, rejetees {}, echeances {}, reconnexions {}, relances {}",
            i.etat, i.recues, i.emises, i.perdues, i.filtrees, i.rejetees, i.echeances, i.reconnexions, i.relances
        );
    }
    for m in &r.modules {
        let nom = &m.etat.instance;
        if let Some(raison) = &m.etat.non_lance {
            eprintln!("[{nom}] non lancé : {raison}");
        }
        let c = &m.compteurs;
        let refus = [
            c.file_entree,
            c.sessions,
            c.travaux,
            c.relances,
            c.disque_octets,
        ]
        .iter()
        .map(|b| b.refus)
        .sum::<u64>();
        let (lancements, etat, bilan) = match &m.etat.sante {
            Some(s) => (
                s.lancements,
                format!("{:?}", s.etat),
                s.bilan.as_ref().map_or_else(
                    || "pas de bilan".to_string(),
                    |b| {
                        format!(
                            "bilan {} ({})",
                            if b.complet { "complet" } else { "incomplet" },
                            b.resume
                        )
                    },
                ),
            ),
            None => (0, "non lancé".to_string(), "pas de bilan".to_string()),
        };
        println!(
            "phase {} {nom} : {lancements} lancements, {etat}, {bilan} ; file_entree {}/{}, sessions {}/{}, travaux {}/{} ; refus de budget {refus}, refus_droits {}, indisponibles {}",
            m.phase,
            c.file_entree.maximum, c.file_entree.limite,
            c.sessions.maximum, c.sessions.limite,
            c.travaux.maximum, c.travaux.limite,
            c.refus_droits, c.indisponibles
        );
    }
    let derniere = match &r.issue {
        Issue::Interrompue => "arrêt demandé",
        issue => {
            let f = faits(r);
            println!(
                "constat 1 : échanges, demandeur complet = {} sur {} prévus",
                f.demandeur_complet, f.echanges_prevus
            );
            println!(
                "constat 2 : bilans complets, enregistreur = {}, rejeu = {}",
                f.enregistreur_complet, f.rejeu_complet
            );
            println!(
                "constat 3 : {} trames rejouées pour {} vues sur capture",
                f.trames_rejouees, f.trames_capture
            );
            println!(
                "constat 4 : {} trames reçues sur rejeu ; capture {} avant, {} après le rejeu",
                f.recues_sur_rejeu, f.trames_capture, f.trames_capture_a_la_fin
            );
            if let Issue::EnEchec(e) = issue {
                for t in e {
                    eprintln!("écart : {t}");
                }
                "démonstration en échec"
            } else {
                "démonstration complète"
            }
        }
    };
    println!("{derniere}");
}

#[tokio::main]
async fn main() -> ExitCode {
    // Un dossier neuf par lancement, sous le dossier courant (absolu) ; le binaire ne supprime rien.
    let secondes = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let dossier = match std::env::current_dir() {
        Ok(d) => d
            .join("donnees")
            .join("demonstration")
            .join(format!("run-{secondes}-{}", std::process::id())),
        Err(e) => {
            eprintln!("dossier courant : {e}");
            return ExitCode::FAILURE;
        }
    };
    // Le capteur de signal n'est posé qu'au premier sondage du futur : on le sonde ici, avant tout
    // travail. Un Ctrl+C reçu plus tôt (lancement du processus) le tue encore : rien n'est ouvert.
    let mut signal = std::pin::pin!(tokio::signal::ctrl_c());
    let deja =
        std::future::poll_fn(|cx| std::task::Poll::Ready(signal.as_mut().poll(cx).is_ready()))
            .await;
    println!("démonstrateur FluxRust, bases dans {}", dossier.display());
    // Ctrl+C, ou une erreur du capteur de signal, vaut demande d'arrêt.
    let ctrl_c = async move {
        if !deja {
            let _ = signal.await;
        }
    };
    match demonstration(dossier, ctrl_c).await {
        Ok(r) => {
            afficher(&r);
            if matches!(r.issue, Issue::EnEchec(_)) {
                ExitCode::FAILURE
            } else {
                ExitCode::SUCCESS
            }
        }
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::Instant;

    fn dossier_essai(nom: &str) -> PathBuf {
        std::env::temp_dir().join(format!("fluxrust-app-{}-{nom}", std::process::id()))
    }

    /// Retire les fichiers de l'essai (`.db`, `-wal`, `-shm`), puis le dossier.
    fn nettoyer(dossier: &Path) {
        if let Ok(entrees) = std::fs::read_dir(dossier) {
            for e in entrees.flatten() {
                let _ = std::fs::remove_file(e.path());
            }
        }
        let _ = std::fs::remove_dir(dossier);
    }

    type Defaut = (fn(&mut Faits), &'static str);

    fn faits_justes() -> Faits {
        Faits {
            echanges_prevus: 4,
            demandeur_complet: true,
            enregistreur_complet: true,
            rejeu_complet: true,
            trames_capture: 138,
            trames_rejouees: 138,
            recues_sur_rejeu: 0,
            trames_capture_a_la_fin: 138,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn demonstration_complete_rejoue_ce_qui_est_enregistre() {
        let d = dossier_essai("complete");
        let r = demonstration(d.clone(), std::future::pending()).await;
        let a_wal = std::fs::read_dir(&d)
            .map(|e| {
                e.flatten()
                    .any(|f| f.path().to_string_lossy().ends_with("-wal"))
            })
            .unwrap_or(true);
        nettoyer(&d);
        let r = r.expect("la démonstration s'assemble");
        assert!(
            matches!(r.issue, Issue::Complete),
            "{:?}",
            ecarts(&faits(&r))
        );
        assert_eq!(r.capture.recues, 3);
        assert_eq!(r.capture.emises, 135);
        assert_eq!(r.rejeu.emises, 138);
        assert_eq!(r.rejeu.recues, 0);
        assert!(!a_wal);
    }

    #[tokio::test(start_paused = true)]
    async fn chaque_module_est_lance_une_fois_sans_refus() {
        let d = dossier_essai("modules");
        let r = demonstration(d.clone(), std::future::pending()).await;
        nettoyer(&d);
        let r = r.expect("la démonstration s'assemble");
        assert_eq!(r.modules.len(), 6);
        assert_eq!(r.modules.iter().filter(|m| m.phase == 1).count(), 5);
        for m in &r.modules {
            let nom = &m.etat.instance;
            let lancements = m.etat.sante.as_ref().map(|s| s.lancements);
            assert_eq!(lancements, Some(1), "{nom}");
            assert!(m.complet(), "{nom}");
            let c = &m.compteurs;
            assert_eq!((c.refus_droits, c.indisponibles), (0, 0), "{nom}");
            for b in [
                c.file_entree,
                c.sessions,
                c.travaux,
                c.relances,
                c.disque_octets,
            ] {
                assert_eq!(b.refus, 0, "{nom}");
            }
        }
        let enregistreur = &r.modules[0];
        assert_eq!(enregistreur.etat.instance, "enregistreur");
        assert_eq!(enregistreur.compteurs.sessions.maximum, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn arret_demande_avant_le_depart_arrete_tout() {
        let d = dossier_essai("arret");
        let debut = Instant::now();
        let r = demonstration(d.clone(), std::future::ready(())).await;
        let duree = debut.elapsed();
        nettoyer(&d);
        let r = r.expect("la démonstration s'assemble");
        assert!(matches!(r.issue, Issue::Interrompue));
        assert!(r.modules.iter().all(|m| m.phase == 1));
        assert_eq!((r.rejeu.emises, r.capture.emises), (0, 0));
        let somme = 2 * liaison::MANIFESTE.delai_arret
            + 2 * requete::MANIFESTE.delai_arret
            + DELAI_ARRET_MODULE;
        assert!(duree < somme, "{duree:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn dossier_impossible_rend_une_erreur() {
        let fichier = dossier_essai("impossible");
        std::fs::write(&fichier, b"").expect("fichier d'essai");
        let r = demonstration(fichier.join("sous"), std::future::pending()).await;
        let _ = std::fs::remove_file(&fichier);
        assert!(r.is_err());
    }

    #[test]
    fn ecarts_nomme_chaque_defaut() {
        assert!(ecarts(&faits_justes()).is_empty());
        let defauts: [Defaut; 6] = [
            (|f| f.demandeur_complet = false, "échanges"),
            (|f| f.enregistreur_complet = false, "enregistreur"),
            (|f| f.rejeu_complet = false, "rejeu : bilan"),
            (|f| f.trames_rejouees = 137, "rejeu : 137 trames"),
            (|f| f.recues_sur_rejeu = 1, "isolation : 1 trames reçues"),
            (
                |f| f.trames_capture_a_la_fin = 139,
                "le bus enregistré a bougé",
            ),
        ];
        for (casser, attendu) in defauts {
            let mut f = faits_justes();
            casser(&mut f);
            let e = ecarts(&f);
            assert_eq!(e.len(), 1, "{attendu}");
            assert!(e[0].contains(attendu), "{} / {attendu}", e[0]);
        }
    }
}
