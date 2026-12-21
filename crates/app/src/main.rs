//! Binaire : assemble les modules et les confie au runtime.

use fluxrust_runtime::{adapter, superviser, Reglages};
use std::time::Duration;

/// Un module : une tâche qui peut échouer ou paniquer sans faire tomber les autres.
async fn module_exemple() -> Result<(), String> {
    // Remplacer par la vraie boucle du module (lecture bus, traitement…).
    tokio::time::sleep(Duration::from_millis(100)).await;
    Ok(())
}

#[tokio::main]
async fn main() {
    // Valeurs de l'exemple seulement : un vrai module les tire de son manifeste.
    let reglages = Reglages {
        instance: "exemple".to_string(),
        delai_arret: Duration::from_secs(5),
        battement_max: None,
        relances: 5,
        fenetre_relances: Duration::from_secs(60),
    };
    let (_suivi, fin) = superviser(reglages, adapter(module_exemple));
    let _ = fin.await;
    println!("arrêt normal");
}
