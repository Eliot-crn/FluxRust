//! Modèle de pack : un module qui compte les trames d'un bus (besoin `can.lire`, rôle `bus`).
//!
//! Pour le copier : renommer le paquet et l'`id` du manifeste, déclarer ses besoins, écrire le point
//! d'entrée, garder les essais de `tests/`, puis relire la « Liste d'audit des packs » de
//! `docs/MODULE_CONTRACTS.md`. Un passage sur le banc ne prouve rien sur du matériel.
#![forbid(unsafe_code)]

use fluxrust_core::{Besoin, Budgets, Manifeste, Version};
use fluxrust_runtime::{
    point_entree, Bilan, ErreurModule, Filtre, Livraison, ModuleContext, PointEntree, Politique,
    API,
};
use std::time::Duration;

/// Rôle du bus lu, à lier dans l'assemblage : `Liaison { role: ROLE_BUS, ressource: "<bus>" }`.
pub const ROLE_BUS: &str = "bus";

/// Trames comptées : identifiants standard 0x700 à 0x70F. Valeur d'exemple, sans lien avec un protocole.
pub const FILTRE: Filtre = Filtre {
    id: 0x700,
    masque: 0x7F0,
    etendu: Some(false),
};

/// Capacité de la file de l'abonnement. Valeur d'exemple.
const CAPACITE_FILE: usize = 16;

/// Attente maximale d'une trame avant de battre. Valeur d'exemple : le battement max est cinq fois plus long.
const PERIODE: Duration = Duration::from_secs(1);

/// Manifeste du modèle. Toutes les valeurs chiffrées sont des exemples, à mesurer (Q-06, Q-07).
pub static MANIFESTE: Manifeste = Manifeste {
    id: "modele",
    version: Version::new(0, 1, 0),
    api: API,
    // Un seul rôle, utilisé par `can_lire`.
    besoins: &[Besoin {
        capacite: "can.lire",
        role: ROLE_BUS,
    }],
    dependances: &[],
    fournit: &[],
    budgets: Budgets {
        // Une file de `CAPACITE_FILE`, un abonnement.
        file_entree: CAPACITE_FILE,
        sessions: 1,
        // Aucune émission.
        travaux: 0,
        // Exigés non nuls par le registre.
        relances: 3,
        fenetre_relances: Duration::from_secs(60),
        // Aucun stockage.
        disque_octets: 0,
    },
    // Le module répond à l'arrêt sans attendre.
    delai_arret: Duration::from_secs(1),
    // Un abonnement à obtenir.
    delai_demarrage: Duration::from_secs(1),
    // Cinq fois `PERIODE`.
    battement_max: Some(Duration::from_secs(5)),
};

/// Point d'entrée à donner à l'assemblage.
pub fn entree() -> PointEntree {
    point_entree(executer)
}

async fn executer(ctx: ModuleContext) -> Result<Bilan, ErreurModule> {
    // Pas d'échéance propre : `delai_demarrage` borne cet appel (le superviseur arrête un module
    // qui n'atteint pas `pret()`). L'erreur se convertit par le `From` existant.
    let mut abo = ctx
        .can_lire(ROLE_BUS, &[FILTRE], Politique::Telemetrie, CAPACITE_FILE)
        .await?;
    ctx.pret();
    let (mut vues, mut perdues) = (0u64, 0u64);
    loop {
        // `suivante()` est sûre à l'annulation : l'abandon par `timeout` ne perd aucune trame.
        tokio::select! {
            biased;
            () = ctx.arret() => break,
            r = tokio::time::timeout(PERIODE, abo.suivante()) => match r {
                // Bus muet : on bat et on recommence.
                Err(_) => {}
                Ok(Ok(Livraison::Trame(_))) => vues = vues.saturating_add(1),
                Ok(Ok(Livraison::Perte(n))) => perdues = perdues.saturating_add(n),
                // Toute fin d'abonnement est relançable, sans distinguer les variantes.
                Ok(Err(_)) => return Err(ErreurModule::Dependance("abonnement fermé".to_string())),
            },
        }
        ctx.battement();
    }
    Ok(bilan(vues, perdues))
}

/// Des nombres seulement : jamais un identifiant ni un octet de trame.
fn bilan(vues: u64, perdues: u64) -> Bilan {
    Bilan {
        complet: perdues == 0,
        resume: format!("{vues} trames vues, {perdues} perdues"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bilan_incomplet_apres_une_perte() {
        let b = bilan(3, 0);
        assert!(b.complet);
        assert_eq!(b.resume, "3 trames vues, 0 perdues");
        let b = bilan(3, 2);
        assert!(!b.complet);
        assert_eq!(b.resume, "3 trames vues, 2 perdues");
    }
}
