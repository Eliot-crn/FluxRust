//! Pico, couche liaison : un message de 0 à 448 octets est découpé en trames CAN classiques, réassemblé
//! à l'arrivée et remis par un lien entre modules. Pico est un protocole fictif (ADR-0004 §7.1) : les
//! identifiants et les valeurs chiffrées sont des exemples, sans lien avec une norme (Q-42, Q-43).
//!
//! Forme : un relais. Le pack consomme `can.lire` et `can.emettre` (rôle `bus`) et fournit le lien
//! `pico` ; il prend son extrémité par `ctx.lien_fourni(LIEN)`. Ce que le consommateur y envoie part en
//! trames ; ce qui est réassemblé lui est remis. L'assemblage doit donner au lien `<instance>.pico` les
//! réglages `REGLAGES_LIEN` (448 octets, capacité 1) ; sinon le pack s'arrête en `Configuration`.
//! Un seul consommateur par instance. Si le pack est relancé, il ferme l'extrémité du consommateur (`Ferme`) :
//! celui-ci doit la lâcher puis rappeler `ctx.lien`, ou se relancer par une erreur relançable.
//! Réglages refusés au lancement (`Configuration`) : une `ecoute` nulle (la boucle ne rendrait jamais la main),
//! une `echeance_trame` ou une `echeance_remise` qui n'est pas plus courte que `delai_arret` du manifeste
//! (une émission ou une remise en cours ne se coupe qu'à son échéance).
//! Tant que le consommateur ne lit pas, chaque message reçu du bus retient la liaison pendant
//! `echeance_remise` : ses propres envois attendent (jusqu'à 64 trames en file, soit 64 remises).
//!
//! Limites, prouvées par `src/tests.rs`, que rien ne ferme (ADR-0004 §7.4 : pas de délai de réassemblage,
//! pas d'identifiant de message, pas d'intégrité) :
//! - un message d'une seule trame dupliqué par le bus est remis deux fois ;
//! - des pertes à cheval sur deux messages peuvent produire un message mêlé (début de l'un, fin de l'autre) ;
//! - aucun accusé : `envoyer` dit que le lien a accepté le message, pas que le pair l'a reçu ;
//! - une trame perdue abandonne le message en cours, et lui seul ; rien n'est retransmis ;
//! - les trames d'un message ne sont pas protégées contre l'insertion d'un autre émetteur sur le même identifiant.
//!
//! Ce que le pack garantit : aucune panique sur une trame quelconque, un tampon borné à 448 octets, la reprise
//! au prochain début de message. Un passage sur le banc ne prouve rien sur du matériel.
#![forbid(unsafe_code)]

use fluxrust_core::{
    Besoin, Budgets, CanFrame, DriverError, ErreurTransport, Manifeste, PointAcces, Version,
};
use fluxrust_runtime::{
    point_entree, Bilan, ErreurModule, ErreurService, Filtre, LienModule, Livraison, ModuleContext,
    PointEntree, Politique, ReglagesLien, API,
};
use std::time::Duration;

/// Nom du lien fourni (`fournit` du manifeste). Ressource à l'assemblage : `<instance>.pico`.
pub const LIEN: &str = "pico";
/// Rôle des deux besoins CAN.
pub const ROLE_BUS: &str = "bus";
/// 64 fragments × 7 octets. Découle du format, ce n'est pas une mesure (ADR-0004 §7.2).
pub const TAILLE_MAX: usize = 448;
/// Identifiants d'exemple, standard 11 bits, plage de démonstration 0x600 à 0x60F (Q-42).
/// Sans lien avec un protocole réel.
pub const ID_A_VERS_B: u32 = 0x600;
pub const ID_B_VERS_A: u32 = 0x601;
/// Réglage que l'assemblage donne au lien `<instance>.pico`.
pub const REGLAGES_LIEN: ReglagesLien = ReglagesLien {
    taille_max: TAILLE_MAX,
    capacite: 1,
};

/// Trames de l'abonnement : un message entier (64 fragments).
const CAPACITE_ABONNEMENT: usize = 64;
const DONNEES: usize = 7;
const FRAGMENTS: usize = 64;
const BIT_DEBUT: u8 = 0x80;
const BIT_FIN: u8 = 0x40;
const MASQUE_NUMERO: u8 = 0x3F;

/// `can.lire` et `can.emettre` sur `ROLE_BUS` ; fournit `LIEN`. Le même pour les deux côtés.
/// Valeurs chiffrées : exemples (Q-43), sauf celles que le code impose.
pub static MANIFESTE: Manifeste = Manifeste {
    id: "pico-liaison",
    version: Version::new(0, 1, 0),
    api: API,
    besoins: &[
        Besoin {
            capacite: "can.lire",
            role: ROLE_BUS,
        },
        Besoin {
            capacite: "can.emettre",
            role: ROLE_BUS,
        },
    ],
    dependances: &[],
    fournit: &[LIEN],
    budgets: Budgets {
        // 64 trames de l'abonnement, plus 1 message pour l'extrémité du lien (capacité 1).
        file_entree: CAPACITE_ABONNEMENT + 1,
        // Un abonnement, le `LiensFournis`, l'extrémité du consommateur. L'émetteur n'en prend pas.
        sessions: 3,
        // Une émission à la fois : les trames d'un message partent l'une après l'autre.
        travaux: 1,
        // Exigés non nuls par le registre ; valeurs d'exemple du modèle de pack.
        relances: 3,
        fenetre_relances: Duration::from_secs(60),
        // Aucun stockage.
        disque_octets: 0,
    },
    // Plus long que les échéances d'émission et de remise de l'assemblage (voir la tête du crate).
    delai_arret: Duration::from_secs(5),
    // Un abonnement à obtenir.
    delai_demarrage: Duration::from_secs(1),
    // Chaque attente est déjà bornée par les durées de `ReglagesLiaison`.
    battement_max: None,
};

/// Côté d'une instance : A émet `ID_A_VERS_B` et écoute `ID_B_VERS_A` ; B fait l'inverse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cote {
    A,
    B,
}

impl Cote {
    fn identifiant_emission(self) -> u32 {
        match self {
            Cote::A => ID_A_VERS_B,
            Cote::B => ID_B_VERS_A,
        }
    }

    fn identifiant_reception(self) -> u32 {
        match self {
            Cote::A => ID_B_VERS_A,
            Cote::B => ID_A_VERS_B,
        }
    }
}

/// Réglages d'une instance. Aucune valeur par défaut.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReglagesLiaison {
    pub cote: Cote,
    /// Échéance de l'émission de chaque trame.
    pub echeance_trame: Duration,
    /// Échéance de la remise d'un message réassemblé au consommateur.
    pub echeance_remise: Duration,
    /// Attente maximale d'un message ou d'une extrémité du côté du lien, par tour de boucle.
    pub ecoute: Duration,
}

// --- Codec (privé) ---

/// Découpe un message en trames. Plus de `TAILLE_MAX` octets : refus, rien n'est découpé.
fn decouper(id: u32, message: &[u8]) -> Result<Vec<CanFrame>, DriverError> {
    if message.len() > TAILLE_MAX {
        return Err(DriverError::Invalid("message trop long"));
    }
    if message.is_empty() {
        return Ok(vec![CanFrame::new(id, false, &[BIT_DEBUT | BIT_FIN])?]);
    }
    let morceaux = message.chunks(DONNEES);
    let dernier = morceaux.len() - 1;
    let mut trames = Vec::with_capacity(dernier + 1);
    for (k, morceau) in morceaux.enumerate() {
        let mut entete = (k as u8) & MASQUE_NUMERO;
        if k == 0 {
            entete |= BIT_DEBUT;
        }
        if k == dernier {
            entete |= BIT_FIN;
        }
        let mut octets = [0u8; 8];
        octets[0] = entete;
        octets[1..=morceau.len()].copy_from_slice(morceau);
        trames.push(CanFrame::new(id, false, &octets[..=morceau.len()])?);
    }
    Ok(trames)
}

/// Pourquoi un message en cours est abandonné.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Abandon {
    TrameInvalide,
    NumeroInattendu,
    Remplace,
    TropLong,
    SansDebut,
    Perte,
}

impl Abandon {
    /// Texte fixe : jamais un octet ni une longueur.
    fn texte(self) -> &'static str {
        match self {
            Abandon::TrameInvalide => "réception : trame invalide, message abandonné",
            Abandon::NumeroInattendu => {
                "réception : numéro de fragment inattendu, message abandonné"
            }
            Abandon::Remplace => "réception : nouveau début, message ouvert abandonné",
            Abandon::TropLong => "réception : message trop long, abandonné",
            Abandon::SansDebut => "réception : suite sans début, trame ignorée",
            Abandon::Perte => "réception : perte signalée par le bus, message abandonné",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Etat {
    Repos,
    /// Numéro du prochain fragment attendu.
    Ouvert(u8),
    Rejet,
}

/// Ce qu'une trame produit : un abandon à tracer, un message complet, ou les deux
/// (un nouveau début remplace le message ouvert, et peut tenir en une trame).
#[derive(Debug, Default, PartialEq, Eq)]
struct Effet {
    abandon: Option<Abandon>,
    message: Option<Vec<u8>>,
}

/// Machine de réassemblage : trois états, sans attente. Le tampon ne dépasse jamais `TAILLE_MAX`
/// (64 fragments de 7 octets au plus).
struct Reassemblage {
    etat: Etat,
    tampon: Vec<u8>,
}

impl Reassemblage {
    fn new() -> Self {
        Self {
            etat: Etat::Repos,
            tampon: Vec::with_capacity(TAILLE_MAX),
        }
    }

    /// Passe en `Rejet`. L'abandon n'est tracé que si l'on n'y était pas déjà.
    fn rejeter(&mut self, motif: Abandon) -> Effet {
        let deja = self.etat == Etat::Rejet;
        self.etat = Etat::Rejet;
        self.tampon.clear();
        Effet {
            abandon: (!deja).then_some(motif),
            message: None,
        }
    }

    fn perte(&mut self) -> Effet {
        match self.etat {
            Etat::Ouvert(_) => self.rejeter(Abandon::Perte),
            Etat::Repos | Etat::Rejet => Effet::default(),
        }
    }

    fn trame(&mut self, trame: &CanFrame) -> Effet {
        if trame.is_fd() || trame.is_remote() {
            return self.rejeter(Abandon::TrameInvalide);
        }
        let Some((&entete, donnees)) = trame.data().split_first() else {
            return self.rejeter(Abandon::TrameInvalide);
        };
        let numero = entete & MASQUE_NUMERO;
        let fin = entete & BIT_FIN != 0;
        if entete & BIT_DEBUT != 0 {
            if numero != 0 {
                return self.rejeter(Abandon::NumeroInattendu);
            }
            let abandon = matches!(self.etat, Etat::Ouvert(_)).then_some(Abandon::Remplace);
            self.tampon.clear();
            self.tampon.extend_from_slice(donnees);
            return if fin {
                self.etat = Etat::Repos;
                Effet {
                    abandon,
                    message: Some(std::mem::take(&mut self.tampon)),
                }
            } else {
                self.etat = Etat::Ouvert(1);
                Effet {
                    abandon,
                    message: None,
                }
            };
        }
        match self.etat {
            Etat::Repos => self.rejeter(Abandon::SansDebut),
            Etat::Rejet => Effet::default(),
            Etat::Ouvert(k) if numero != k => self.rejeter(Abandon::NumeroInattendu),
            Etat::Ouvert(_) if fin => {
                self.tampon.extend_from_slice(donnees);
                self.etat = Etat::Repos;
                Effet {
                    abandon: None,
                    message: Some(std::mem::take(&mut self.tampon)),
                }
            }
            Etat::Ouvert(k) if usize::from(k) + 1 < FRAGMENTS => {
                self.tampon.extend_from_slice(donnees);
                self.etat = Etat::Ouvert(k + 1);
                Effet::default()
            }
            Etat::Ouvert(_) => self.rejeter(Abandon::TropLong),
        }
    }
}

// --- Module ---

/// Nombres seulement, jamais un contenu.
#[derive(Debug, Default, Clone, Copy)]
struct Compteurs {
    emis: u64,
    remis: u64,
    abandons_reception: u64,
    /// Messages jetés à la remise ou abandonnés à l'émission.
    jetes: u64,
}

impl Compteurs {
    fn bilan(&self) -> Bilan {
        Bilan {
            complet: self.abandons_reception == 0 && self.jetes == 0,
            resume: format!(
                "{} émis, {} remis, {} abandons en réception, {} jetés ou abandonnés",
                self.emis, self.remis, self.abandons_reception, self.jetes
            ),
        }
    }
}

/// Ce que la troisième branche de la boucle a obtenu.
enum Evt {
    Extremite(Result<Option<Box<LienModule>>, ErreurService>),
    Message(Result<Vec<u8>, ErreurTransport>),
}

/// Point d'entrée d'une instance de la liaison.
pub fn entree(reglages: ReglagesLiaison) -> PointEntree {
    point_entree(move |ctx| executer(ctx, reglages))
}

async fn executer(ctx: ModuleContext, r: ReglagesLiaison) -> Result<Bilan, ErreurModule> {
    if r.ecoute.is_zero()
        || r.echeance_trame >= MANIFESTE.delai_arret
        || r.echeance_remise >= MANIFESTE.delai_arret
    {
        return Err(ErreurModule::Configuration(
            "réglages de la liaison refusés : écoute nulle, ou échéance au-delà du délai d'arrêt"
                .to_string(),
        ));
    }
    let filtre = Filtre {
        id: r.cote.identifiant_reception(),
        masque: 0x7FF,
        etendu: Some(false),
    };
    // Pas d'échéance propre : `delai_demarrage` borne l'ouverture ; l'arrêt passe d'abord.
    let filtres = [filtre];
    let abonnement = tokio::select! {
        biased;
        () = ctx.arret() => None,
        a = ctx.can_lire(ROLE_BUS, &filtres, Politique::Telemetrie, CAPACITE_ABONNEMENT) => Some(a?),
    };
    let Some(mut abonnement) = abonnement else {
        return Ok(Compteurs::default().bilan());
    };
    let emetteur = ctx.can_emettre(ROLE_BUS)?;
    let mut liens = ctx.lien_fourni(LIEN)?;
    if liens.consommateurs().len() != 1 {
        return Err(ErreurModule::Configuration(
            "la liaison exige exactement un consommateur".to_string(),
        ));
    }
    // Le consommateur n'est lancé qu'après : son extrémité arrive plus tard.
    ctx.pret();

    let mut rea = Reassemblage::new();
    let mut extremite: Option<LienModule> = None;
    let mut c = Compteurs::default();
    loop {
        // Pendant une émission ou une remise, le bus n'est pas lu : les trames attendent dans la file de 64.
        tokio::select! {
            biased;
            () = ctx.arret() => break,
            livraison = abonnement.suivante() => {
                let effet = match livraison {
                    Ok(Livraison::Trame(t)) => rea.trame(&t.trame),
                    Ok(Livraison::Perte(_)) => rea.perte(),
                    // Bus arrêté, en panne ou débordé : la relance refait l'abonnement.
                    Err(_) => return Err(ErreurModule::Dependance("abonnement terminé".to_string())),
                };
                if let Some(motif) = effet.abandon {
                    c.abandons_reception += 1;
                    ctx.log(motif.texte());
                }
                if let Some(message) = effet.message {
                    remettre(&ctx, &mut extremite, &message, r.echeance_remise, &mut c).await;
                }
            }
            obtenu = async {
                match extremite.as_mut() {
                    None => Evt::Extremite(
                        liens
                            .suivant(r.ecoute)
                            .await
                            .map(|o| o.map(|(_, e)| Box::new(e))),
                    ),
                    Some(e) => Evt::Message(e.recevoir(r.ecoute).await),
                }
            } => match obtenu {
                Evt::Extremite(Ok(Some(e))) => {
                    if e.taille_max() != TAILLE_MAX {
                        return Err(ErreurModule::Configuration(
                            "le lien doit être réglé à 448 octets (REGLAGES_LIEN)".to_string(),
                        ));
                    }
                    extremite = Some(*e);
                }
                Evt::Extremite(Ok(None)) => {}
                Evt::Extremite(Err(e)) => return Err(e.into()),
                Evt::Message(Ok(message)) => {
                    emettre(&ctx, &emetteur, r, &message, &mut c).await;
                }
                // Inatteignable : le lien est réglé à 448 octets, et `recevoir` ne rend pas `TropGrand`.
                Evt::Message(Err(ErreurTransport::Echeance | ErreurTransport::TropGrand)) => {}
                Evt::Message(Err(ErreurTransport::Ferme | ErreurTransport::Refus)) => {
                    // Le consommateur relancé en dépose une autre.
                    extremite = None;
                }
            },
        }
    }
    Ok(c.bilan())
}

/// Remet un message réassemblé. Jamais d'erreur pour l'appelant : il ne voit que l'échéance de son `recevoir`.
async fn remettre(
    ctx: &ModuleContext,
    extremite: &mut Option<LienModule>,
    message: &[u8],
    echeance: Duration,
    c: &mut Compteurs,
) {
    let Some(e) = extremite.as_mut() else {
        c.jetes += 1;
        ctx.log("remise : aucune extrémité, message jeté");
        return;
    };
    match e.envoyer(message, echeance).await {
        Ok(()) => c.remis += 1,
        Err(ErreurTransport::Echeance) => {
            c.jetes += 1;
            ctx.log("remise : le consommateur ne lit pas, message jeté");
        }
        Err(ErreurTransport::Ferme | ErreurTransport::Refus) => {
            c.jetes += 1;
            ctx.log("remise : extrémité fermée, message jeté");
            *extremite = None;
        }
        // Inatteignable : le réassemblage ne dépasse pas 448 octets.
        Err(ErreurTransport::TropGrand) => c.jetes += 1,
    }
}

/// Émet un message reçu du lien : une trame après l'autre, sans accusé. Une erreur abandonne le reste
/// du message, sans nouvelle tentative (ADR-0004 §7.4).
async fn emettre(
    ctx: &ModuleContext,
    emetteur: &fluxrust_runtime::EmetteurModule,
    r: ReglagesLiaison,
    message: &[u8],
    c: &mut Compteurs,
) {
    let trames = match decouper(r.cote.identifiant_emission(), message) {
        Ok(t) => t,
        Err(_) => {
            c.jetes += 1;
            ctx.log("émission : message jeté, découpage impossible");
            return;
        }
    };
    for trame in trames {
        if ctx.arret_demande() {
            c.jetes += 1;
            ctx.log("émission : arrêt demandé, reste du message abandonné");
            return;
        }
        if let Err(e) = emetteur.emettre(trame, r.echeance_trame).await {
            c.jetes += 1;
            // `Display` de `ErreurEmission` : texte fixe par variante.
            ctx.log(&format!("émission : reste du message abandonné ({e})"));
            return;
        }
    }
    c.emis += 1;
}

#[cfg(test)]
mod tests;
