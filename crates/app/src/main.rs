//! Binaire : assemble les modules et les confie au runtime.

use fluxrust_core::{Budgets, Manifeste, Version};
use fluxrust_runtime::{adapter, Inscription, ModuleALancer, Orchestre, Ressources, API};
use std::process::ExitCode;
use std::time::Duration;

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
    let modules = vec![ModuleALancer {
        inscription: Inscription {
            instance: "exemple".to_string(),
            manifeste: &MANIFESTE_EXEMPLE,
            liaisons: vec![],
        },
        entree: adapter(module_exemple),
        config: vec![],
    }];
    let orchestre = match Orchestre::demarrer(
        Ressources {
            fabric: None,
            espaces: vec![],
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
    println!("arrêt normal");
    ExitCode::SUCCESS
}
