//! Binaire : assemble les modules et les confie au runtime.

use fluxrust_core::{Budgets, Manifeste, Version};
use fluxrust_runtime::{
    adapter, ConfigBus, Espace, Fabric, Horloge, Inscription, Liaison, ModuleALancer, Orchestre,
    ReglagesVirtuels, ReseauVirtuel, Ressources, API,
};
use journal::{
    manifeste_enregistreur, manifeste_rejeu, module_enregistreur, module_rejeu, Niveau,
    ReglagesCapture, ReglagesEnregistreur, ReglagesModuleRejeu, ReglagesRejeu, ROLE_BUS,
    ROLE_ESPACE,
};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

// Valeurs de démonstration, pas des cibles ; à remplacer par celles de D-09b.
const CAPACITE_RESEAU: usize = 64;
const CAPACITE_EMISSION: usize = 16;
const CAPACITE_ABONNEMENT: usize = 64;
const GRAINE: u64 = 1;
const ATTENTE_RECONNEXION: Duration = Duration::from_millis(100);
const SEUIL_DEGRADE: u32 = 3;
const DELAI_ARRET_MODULE: Duration = Duration::from_secs(5);
// Plus long que l'ouverture du journal, faite d'appels SQLite bornés chacun à 5 s (JRN-42) : sinon une
// base occupée arrête l'enregistreur pour de bon (délai de démarrage) au lieu de le faire relancer.
const DELAI_DEMARRAGE: Duration = Duration::from_secs(30);
const DELAI_ARRET_CAPTURE: Duration = Duration::from_secs(2);
const ECHEANCE_EMISSION: Duration = Duration::from_millis(100);
const ECART_MAX_REJEU: Duration = Duration::from_secs(10);
const DISQUE_OCTETS: u64 = 1 << 20;
const BUDGETS_JOURNAL: Budgets = Budgets {
    file_entree: CAPACITE_ABONNEMENT,
    sessions: 2,
    travaux: 4,
    relances: 5,
    fenetre_relances: Duration::from_secs(60),
    disque_octets: DISQUE_OCTETS,
};

/// Manifeste de l'enregistreur : un seul `static` pour toutes ses instances.
static MANIFESTE_ENREGISTREUR: Manifeste =
    manifeste_enregistreur(BUDGETS_JOURNAL, DELAI_ARRET_MODULE, DELAI_DEMARRAGE);
/// Manifeste du rejeu.
static MANIFESTE_REJEU: Manifeste =
    manifeste_rejeu(BUDGETS_JOURNAL, DELAI_ARRET_MODULE, DELAI_DEMARRAGE);

/// Manifeste du module d'exemple : aucun besoin, aucune dépendance. À remplacer par celui du vrai module.
static MANIFESTE_EXEMPLE: Manifeste = Manifeste {
    id: "exemple",
    version: Version::new(0, 1, 0),
    api: API,
    besoins: &[],
    dependances: &[],
    fournit: &[],
    budgets: Budgets {
        file_entree: 0,
        sessions: 0,
        travaux: 0,
        relances: 5,
        fenetre_relances: Duration::from_secs(60),
        disque_octets: 0,
    },
    delai_arret: Duration::from_secs(5),
    delai_demarrage: Duration::from_secs(5),
    battement_max: None,
};

/// Un module : une tâche qui peut échouer ou paniquer sans faire tomber les autres.
async fn module_exemple() -> Result<(), String> {
    // Remplacer par la vraie boucle du module (lecture bus, traitement…).
    tokio::time::sleep(Duration::from_millis(100)).await;
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    // Dossier absolu sous le dossier temporaire du système, créé hors du thread async.
    let dossier = std::env::temp_dir().join("fluxrust-journal");
    let a_creer = dossier.clone();
    match tokio::task::spawn_blocking(move || journal::Dossier::ouvrir(a_creer)).await {
        Ok(Ok(_)) => {}
        Ok(Err(e)) => {
            eprintln!("dossier du journal : {e}");
            return ExitCode::FAILURE;
        }
        Err(e) => {
            eprintln!("dossier du journal : {e}");
            return ExitCode::FAILURE;
        }
    }
    // Deux réseaux virtuels en mémoire : aucun pilote, aucun port. Le rejeu ne doit jamais
    // émettre sur le bus enregistré (FAB-25, Q-23).
    let horloge = Horloge::nouvelle();
    let mut fabric = Fabric::new(horloge);
    let mut reseaux = Vec::new();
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
                eprintln!("réseau virtuel {nom} : {e:?}");
                return ExitCode::FAILURE;
            }
        };
        if let Err(e) = fabric.ajouter_bus(config, reseau.noeud()).await {
            eprintln!("bus {nom} : {e}");
            return ExitCode::FAILURE;
        }
        reseaux.push(reseau);
    }
    let fabric = Arc::new(fabric);
    let liaisons = |bus: &str| {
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
    };
    let modules = vec![
        ModuleALancer {
            inscription: Inscription {
                instance: "exemple".to_string(),
                manifeste: &MANIFESTE_EXEMPLE,
                liaisons: vec![],
            },
            entree: adapter(module_exemple),
            config: vec![],
        },
        ModuleALancer {
            inscription: Inscription {
                instance: "enregistreur".to_string(),
                manifeste: &MANIFESTE_ENREGISTREUR,
                liaisons: liaisons("capture"),
            },
            entree: module_enregistreur(ReglagesEnregistreur {
                fichier: "enregistreur",
                flux: "capture",
                capture: ReglagesCapture {
                    niveau: Niveau::Telemetrie,
                    tentatives: 1,
                },
                capacite: CAPACITE_ABONNEMENT,
                horloge,
                delai_arret: DELAI_ARRET_CAPTURE,
            }),
            config: vec![],
        },
        ModuleALancer {
            inscription: Inscription {
                instance: "rejeu".to_string(),
                manifeste: &MANIFESTE_REJEU,
                liaisons: liaisons("rejeu"),
            },
            entree: module_rejeu(ReglagesModuleRejeu {
                fichier: "enregistreur",
                flux: "capture",
                rejeu: ReglagesRejeu {
                    facteur: 1.0,
                    ecart_max: ECART_MAX_REJEU,
                },
                echeance: ECHEANCE_EMISSION,
            }),
            config: vec![],
        },
    ];
    let orchestre = match Orchestre::demarrer(
        Ressources {
            fabric: Some(fabric.clone()),
            espaces: vec![Espace {
                nom: "journal".to_string(),
                dossier: PathBuf::from(&dossier),
            }],
            liens: vec![],
        },
        modules,
    ) {
        Ok(o) => o,
        Err(e) => {
            eprintln!("assemblage refusé : {e}");
            return ExitCode::FAILURE;
        }
    };
    // Ctrl+C, ou une erreur du capteur de signal, vaut demande d'arrêt.
    tokio::select! {
        biased;
        _ = tokio::signal::ctrl_c() => {}
        () = orchestre.attendre_la_fin() => {}
    }
    for etat in orchestre.arreter().await {
        let complet = etat
            .sante
            .as_ref()
            .and_then(|s| s.bilan.as_ref())
            .is_some_and(|b| b.complet);
        if let Some(raison) = &etat.non_lance {
            eprintln!("[{}] non lancé : {raison}", etat.instance);
        } else if !complet {
            eprintln!("[{}] arrêt incomplet", etat.instance);
        }
    }
    // L'orchestre est arrêté : la `Fabric` n'a plus qu'un porteur.
    if let Ok(f) = Arc::try_unwrap(fabric) {
        f.arreter().await;
    }
    drop(reseaux);
    println!("arrêt normal");
    ExitCode::SUCCESS
}
