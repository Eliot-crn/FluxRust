//! Registre des modules : vérifie un assemblage et rend l'ordre de démarrage (rien n'est lancé).

mod registre;
mod virtuel;
pub use registre::*;
pub use virtuel::*;

use fluxrust_core::Version;

/// Version de l'API du runtime que les manifestes doivent viser.
pub const API: Version = Version::new(0, 1, 0);
