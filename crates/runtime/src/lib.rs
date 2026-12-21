//! Runtime : registre des modules (vérifie un assemblage) et superviseur d'un module (états, arrêt, quarantaine).

mod registre;
mod virtuel;
pub use registre::*;
mod contexte;
mod module;
mod superviseur;
pub use contexte::*;
pub use module::*;
pub use superviseur::*;
pub use virtuel::*;

use fluxrust_core::Version;

/// Version de l'API du runtime que les manifestes doivent viser.
pub const API: Version = Version::new(0, 1, 0);
