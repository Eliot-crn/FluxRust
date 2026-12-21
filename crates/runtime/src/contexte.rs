//! Contexte remis à un module à chaque lancement.

use crate::superviseur::{passer, Interne};
use crate::EtatModule;
use std::sync::Arc;
use tokio::sync::watch;
use tokio::time::Instant;

/// Ce qu'un module reçoit. Il n'agit que sur son propre état (aucun droit ici : D-05).
pub struct ModuleContext {
    instance: String,
    generation: u64,
    etat: Arc<watch::Sender<Interne>>,
    arret: watch::Receiver<bool>,
}

impl ModuleContext {
    pub(crate) fn nouveau(
        instance: String,
        generation: u64,
        etat: Arc<watch::Sender<Interne>>,
        arret: watch::Receiver<bool>,
    ) -> Self {
        Self {
            instance,
            generation,
            etat,
            arret,
        }
    }

    /// Applique `f` si ce contexte est celui du lancement courant ; `f` rend vrai s'il a changé l'état.
    fn agir(&self, f: impl FnOnce(&mut Interne) -> bool) {
        self.etat
            .send_if_modified(|i| i.generation == self.generation && f(i));
    }

    pub fn instance(&self) -> &str {
        &self.instance
    }

    /// `Demarrage` → `EnMarche`. Sans effet dans un autre état.
    pub fn pret(&self) {
        self.agir(|i| {
            i.sante.etat == EtatModule::Demarrage && passer(i, EtatModule::EnMarche, "prêt")
        });
    }

    /// `EnMarche` → `Degrade`, avec la raison.
    pub fn degrade(&self, raison: &str) {
        self.agir(|i| {
            let ok = passer(i, EtatModule::Degrade, raison);
            if ok {
                i.sante.raison = Some(raison.to_string());
            }
            ok
        });
    }

    /// `Degrade` → `EnMarche`.
    pub fn retabli(&self) {
        self.agir(|i| {
            let ok =
                i.sante.etat == EtatModule::Degrade && passer(i, EtatModule::EnMarche, "rétabli");
            if ok {
                i.sante.raison = None;
            }
            ok
        });
    }

    /// Signale que le module est vivant (voir `battement_max`).
    pub fn battement(&self) {
        self.agir(|i| {
            i.dernier_battement = Instant::now();
            false // pas de réveil des observateurs pour un simple battement
        });
    }

    /// Se termine quand l'arrêt est demandé. Annulable sans effet.
    pub async fn arret(&self) {
        let mut rx = self.arret.clone();
        // Erreur = émetteur disparu, ce qui n'arrive qu'à la fin de la supervision.
        let _ = rx.wait_for(|demande| *demande).await;
    }

    pub fn arret_demande(&self) -> bool {
        *self.arret.borrow()
    }

    /// Ligne de diagnostic préfixée du nom d'instance, sur la sortie d'erreur. Jamais de contenu de trame.
    pub fn log(&self, message: &str) {
        eprintln!("[{}] {message}", self.instance);
    }
}
