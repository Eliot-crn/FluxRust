//! Types d'un module supervisé : états, erreurs, bilan, point d'entrée.

use crate::ModuleContext;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// État d'un module vu par le superviseur.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EtatModule {
    Arrete,
    Demarrage,
    EnMarche,
    Degrade,
    EnEchec,
    Relance,
    EnArret,
    Quarantaine,
}

/// Erreur d'un module, classée pour décider de la relance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErreurModule {
    Transitoire(String),
    Permanente(String),
    Configuration(String),
    Dependance(String),
    Ressource(String),
}

impl ErreurModule {
    /// `Transitoire`, `Dependance`, `Ressource` : relancées. `Permanente`, `Configuration` : non.
    pub fn relancable(&self) -> bool {
        matches!(
            self,
            Self::Transitoire(_) | Self::Dependance(_) | Self::Ressource(_)
        )
    }
}

impl fmt::Display for ErreurModule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transitoire(t) => write!(f, "erreur transitoire : {t}"),
            Self::Permanente(t) => write!(f, "erreur permanente : {t}"),
            Self::Configuration(t) => write!(f, "erreur de configuration : {t}"),
            Self::Dependance(t) => write!(f, "dépendance indisponible : {t}"),
            Self::Ressource(t) => write!(f, "ressource indisponible : {t}"),
        }
    }
}

impl std::error::Error for ErreurModule {}

/// Ce qu'un module rend en fin de course.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bilan {
    pub complet: bool,
    pub resume: String,
}

pub type FuturModule = Pin<Box<dyn Future<Output = Result<Bilan, ErreurModule>> + Send>>;
/// Point d'entrée d'un module, appelé à chaque lancement.
pub type PointEntree = Arc<dyn Fn(ModuleContext) -> FuturModule + Send + Sync>;

/// Fabrique un `PointEntree` à partir d'une fonction asynchrone.
pub fn point_entree<F, Fut>(f: F) -> PointEntree
where
    F: Fn(ModuleContext) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Bilan, ErreurModule>> + Send + 'static,
{
    Arc::new(move |ctx| Box::pin(f(ctx)))
}

/// Branche un module de l'ancienne forme (`async fn() -> Result<(), String>`).
/// Appelle `ctx.pret()` puis le module. `Ok(())` devient un bilan complet au résumé vide ;
/// `Err(texte)` devient `ErreurModule::Transitoire(texte)`.
pub fn adapter<F, Fut>(f: F) -> PointEntree
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), String>> + Send + 'static,
{
    point_entree(move |ctx| {
        ctx.pret();
        let futur = f();
        async move {
            futur
                .await
                .map(|()| Bilan {
                    complet: true,
                    resume: String::new(),
                })
                .map_err(ErreurModule::Transitoire)
        }
    })
}

/// Vrai si le passage `de` → `vers` figure au tableau des transitions légales.
pub fn transition_legale(de: EtatModule, vers: EtatModule) -> bool {
    use EtatModule::*;
    matches!(
        (de, vers),
        (Arrete, Demarrage)
            | (Demarrage, EnMarche | EnEchec | EnArret)
            | (EnMarche, Degrade)
            | (Degrade, EnMarche)
            | (EnMarche | Degrade, EnEchec | EnArret)
            | (EnArret, Arrete)
            | (EnEchec, Relance | Quarantaine | Arrete)
            | (Relance, Demarrage | EnArret)
            | (Quarantaine, Arrete)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use EtatModule::*;

    #[test]
    fn transitions_legales_sont_celles_du_tableau() {
        let tous = [
            Arrete,
            Demarrage,
            EnMarche,
            Degrade,
            EnEchec,
            Relance,
            EnArret,
            Quarantaine,
        ];
        let attendues = [
            (Arrete, Demarrage),
            (Demarrage, EnMarche),
            (Demarrage, EnEchec),
            (Demarrage, EnArret),
            (EnMarche, Degrade),
            (Degrade, EnMarche),
            (EnMarche, EnEchec),
            (Degrade, EnEchec),
            (EnMarche, EnArret),
            (Degrade, EnArret),
            (EnArret, Arrete),
            (EnEchec, Relance),
            (EnEchec, Quarantaine),
            (EnEchec, Arrete),
            (Relance, Demarrage),
            (Relance, EnArret),
            (Quarantaine, Arrete),
        ];
        let mut legaux = 0;
        for de in tous {
            for vers in tous {
                let attendu = attendues.contains(&(de, vers));
                assert_eq!(transition_legale(de, vers), attendu, "{de:?} -> {vers:?}");
                legaux += usize::from(attendu);
            }
        }
        assert_eq!(legaux, 17);
    }
}
