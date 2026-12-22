//! Manifeste d'un module : identité, version, besoins, dépendances, budgets.

use std::time::Duration;

/// Version `majeur.mineur.correctif`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Version {
    pub majeur: u16,
    pub mineur: u16,
    pub correctif: u16,
}

impl Version {
    pub const fn new(majeur: u16, mineur: u16, correctif: u16) -> Self {
        Self {
            majeur,
            mineur,
            correctif,
        }
    }

    /// Même majeur ; tant que le majeur est 0, même mineur aussi (MOD-06).
    pub const fn compatible_avec(self, autre: Version) -> bool {
        self.majeur == autre.majeur && (self.majeur != 0 || self.mineur == autre.mineur)
    }

    /// Compatible avec `min` et au moins égale à `min`.
    pub fn satisfait(self, min: Version) -> bool {
        self.compatible_avec(min) && self >= min
    }
}

/// Un droit demandé (`capacite`) pour un rôle nommé, lié à une ressource par l'assemblage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Besoin {
    pub capacite: &'static str,
    pub role: &'static str,
}

/// Dépendance vers un autre module, par `id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Dependance {
    pub id: &'static str,
    pub version_min: Version,
    pub optionnelle: bool,
}

/// Budgets d'un module. Aucune valeur par défaut ; un budget à zéro vaut « non renseigné ».
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Budgets {
    /// Capacité totale des files d'entrée.
    pub file_entree: usize,
    /// Abonnements et liens ouverts.
    pub sessions: usize,
    /// Travail en cours (émissions en file).
    pub travaux: usize,
    /// Relances permises sur la fenêtre.
    pub relances: u32,
    pub fenetre_relances: Duration,
    pub disque_octets: u64,
}

/// Description statique d'un module.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Manifeste {
    pub id: &'static str,
    pub version: Version,
    pub api: Version,
    pub besoins: &'static [Besoin],
    pub dependances: &'static [Dependance],
    /// Noms des liens que le module fournit aux autres.
    pub fournit: &'static [&'static str],
    pub budgets: Budgets,
    pub delai_arret: Duration,
    /// Durée accordée entre un lancement et `ctx.pret()`. Passé ce délai, le module est arrêté pour de bon.
    pub delai_demarrage: Duration,
    pub battement_max: Option<Duration>,
}

/// Non vide, lettres ASCII, chiffres, `-` et `_` (même règle que `Dossier::fichier` du journal).
pub fn nom_valide(nom: &str) -> bool {
    !nom.is_empty()
        && nom
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_compatibles() {
        let v = Version::new;
        assert!(!v(1, 0, 0).compatible_avec(v(2, 0, 0)));
        assert!(!v(0, 2, 0).compatible_avec(v(0, 3, 0)));
        assert!(v(0, 2, 1).compatible_avec(v(0, 2, 4)));
        assert!(v(1, 2, 0).compatible_avec(v(1, 9, 3)));
    }

    #[test]
    fn version_satisfait_un_minimum() {
        let min = Version::new(1, 2, 0);
        assert!(Version::new(1, 4, 0).satisfait(min));
        assert!(!Version::new(1, 1, 0).satisfait(min));
        assert!(!Version::new(2, 0, 0).satisfait(min));
    }

    #[test]
    fn nom_valide_suit_la_regle() {
        assert!(nom_valide("bus_1-a"));
        for mauvais in ["", "a/b", "a.b", "a b", "é"] {
            assert!(!nom_valide(mauvais), "{mauvais:?}");
        }
    }
}
