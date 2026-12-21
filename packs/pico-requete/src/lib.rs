//! Pico, requête et réponse : deux requêtes typées, `Echo` et `Compter`, échangées sur un lien entre
//! modules, avec échéance, annulation sûre et refus explicites. Pico est un protocole fictif
//! (ADR-0004 §7.1) : les valeurs chiffrées sont des exemples (Q-43). Ce pack ne voit ni trame ni bus ;
//! les identifiants CAN (0x600 pour les requêtes, 0x601 pour les réponses, demandeur du côté A) sont
//! ceux de `pico-liaison`, qui relaie le lien à l'assemblage.
//!
//! Un manifeste, deux rôles d'exécution (C6) : le répondeur est le point d'entrée `repondeur` ; le
//! demandeur est une `Session` qu'un module de l'application construit sur son lien, sous le même
//! manifeste et un autre nom d'instance. Le rôle `lien` sert aux deux capacités du manifeste.
//! L'assemblage règle le lien à un seul message en file (`file_entree` 1) et à 448 octets au moins.
//! Réglages refusés au lancement (`Configuration`) : une `ecoute` nulle, ou une `echeance_reponse` qui
//! n'est pas plus courte que `delai_arret` du manifeste (l'envoi d'une réponse ne se coupe qu'à son échéance).
//! Après `Ferme`, le demandeur lâche sa `Session` et en construit une autre sur un nouveau `ctx.lien`.
//!
//! Format (C2). Requête : un octet de type (`0x01` Echo, `0x02` Compter), puis le corps (447 octets au
//! plus pour Echo, vide pour Compter). Réponse : un octet d'état (`0x00` succès, `0x01` refus « type
//! inconnu », `0x02` refus « corps invalide »), puis le corps (Echo : les octets reçus ; Compter : un
//! entier de 64 bits grand-boutiste ; refus : vide). `Compter` rend le nombre de messages reçus par le
//! répondeur depuis son démarrage, celui-ci compris, refus compris ; il repart de zéro à chaque relance.
//!
//! Limite non fermée (C5) : il n'y a pas d'identifiant de corrélation. Après une requête sans réponse
//! (échéance, annulation), la session vide son lien avant la requête suivante. Mais si la réponse
//! tardive arrive après l'envoi de la requête suivante (R1 sans réponse, R2 envoyée, réponse de R1,
//! réponse de R2), la réponse de R1 est prise pour celle de R2. La fermer demande un identifiant de
//! corrélation, donc un nouvel ADR (§7.4).
//!
//! Aucune requête, aucune réponse, aucun octet dans une trace, une erreur ou un bilan. Un passage sur
//! un lien d'essai ne prouve rien sur du matériel.
#![forbid(unsafe_code)]

use fluxrust_core::{Besoin, Budgets, ErreurTransport, Manifeste, PointAcces, Version};
use fluxrust_runtime::{point_entree, Bilan, ErreurModule, PointEntree, API};
use std::future::Future;
use std::time::Duration;
use tokio::time::timeout;

/// Rôle du lien consommé (`flux.publier` et `flux.abonner`).
pub const ROLE_LIEN: &str = "lien";
/// Corps maximal d'un `Echo` sur un lien de 448 octets : un octet de type précède le corps.
pub const CORPS_MAX: usize = 447;

const TYPE_ECHO: u8 = 0x01;
const TYPE_COMPTER: u8 = 0x02;
const ETAT_SUCCES: u8 = 0x00;
const ETAT_TYPE_INCONNU: u8 = 0x01;
const ETAT_CORPS_INVALIDE: u8 = 0x02;

/// Aucune capacité `can.*`. Le même pour le répondeur et pour tout module demandeur.
/// Valeurs chiffrées : exemples (Q-43), sauf celles que le code impose.
pub static MANIFESTE: Manifeste = Manifeste {
    id: "pico-requete",
    version: Version::new(0, 1, 0),
    api: API,
    // Un seul rôle, utilisé par `lien` pour les deux capacités.
    besoins: &[
        Besoin {
            capacite: "flux.publier",
            role: ROLE_LIEN,
        },
        Besoin {
            capacite: "flux.abonner",
            role: ROLE_LIEN,
        },
    ],
    dependances: &[],
    fournit: &[],
    budgets: Budgets {
        // Une requête à la fois : le lien est réglé à un message en file, la poignée en prend un.
        // Un lien réglé à plus d'un message en file est refusé (`BudgetEpuise`).
        file_entree: 1,
        // Une poignée de lien.
        sessions: 1,
        // Exigé non nul par le registre pour `flux.publier`, non consommé par un lien (écart connu de D-05b2).
        travaux: 1,
        // Valeurs d'exemple du modèle de pack.
        relances: 3,
        fenetre_relances: Duration::from_secs(60),
        disque_octets: 0,
    },
    // Plus long que `echeance_reponse` : l'envoi d'une réponse en cours ne se coupe qu'à son échéance.
    delai_arret: Duration::from_secs(5),
    // `lien` est synchrone : le répondeur est prêt aussitôt.
    delai_demarrage: Duration::from_secs(1),
    // Chaque attente est déjà bornée par les durées de `ReglagesRepondeur`.
    battement_max: None,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Requete<'a> {
    /// Le répondeur renvoie ces octets.
    Echo(&'a [u8]),
    /// Le répondeur renvoie le nombre de messages qu'il a reçus depuis son démarrage, celui-ci compris.
    Compter,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reponse {
    Echo(Vec<u8>),
    Compte(u64),
}

/// Refus explicite du répondeur.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refus {
    TypeInconnu,
    CorpsInvalide,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErreurRequete {
    /// Pas de réponse avant l'échéance : la requête est abandonnée.
    Echeance,
    /// L'autre extrémité du lien n'existe plus.
    Ferme,
    /// Corps au-delà de `CORPS_MAX`, ou message refusé par le lien. Rien n'est parti.
    TropGrand,
    /// Droit absent sur le lien (`ErreurTransport::Refus`).
    DroitRefuse,
    /// Le répondeur a refusé la requête.
    Refusee(Refus),
    /// La réponse reçue ne se lit pas comme une réponse à cette requête.
    ReponseInvalide,
}

impl std::fmt::Display for ErreurRequete {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Echeance => "pas de réponse avant l'échéance",
            Self::Ferme => "l'autre extrémité du lien n'existe plus",
            Self::TropGrand => "requête trop grande pour le lien, rien n'est parti",
            Self::DroitRefuse => "droit absent sur le lien",
            Self::Refusee(Refus::TypeInconnu) => "requête refusée : type inconnu",
            Self::Refusee(Refus::CorpsInvalide) => "requête refusée : corps invalide",
            Self::ReponseInvalide => "réponse illisible",
        })
    }
}

impl std::error::Error for ErreurRequete {}

impl From<ErreurTransport> for ErreurRequete {
    fn from(e: ErreurTransport) -> Self {
        match e {
            ErreurTransport::Echeance => Self::Echeance,
            ErreurTransport::Ferme => Self::Ferme,
            ErreurTransport::TropGrand => Self::TropGrand,
            ErreurTransport::Refus => Self::DroitRefuse,
        }
    }
}

// --- Format (privé) ---

fn encoder(requete: Requete<'_>) -> Vec<u8> {
    match requete {
        Requete::Echo(corps) => [&[TYPE_ECHO][..], corps].concat(),
        Requete::Compter => vec![TYPE_COMPTER],
    }
}

fn lire_reponse(requete: Requete<'_>, octets: &[u8]) -> Result<Reponse, ErreurRequete> {
    match (octets.split_first(), requete) {
        (Some((&ETAT_SUCCES, corps)), Requete::Echo(_)) => Ok(Reponse::Echo(corps.to_vec())),
        (Some((&ETAT_SUCCES, corps)), Requete::Compter) => <[u8; 8]>::try_from(corps)
            .map(|n| Reponse::Compte(u64::from_be_bytes(n)))
            .map_err(|_| ErreurRequete::ReponseInvalide),
        (Some((&ETAT_TYPE_INCONNU, [])), _) => Err(ErreurRequete::Refusee(Refus::TypeInconnu)),
        (Some((&ETAT_CORPS_INVALIDE, [])), _) => Err(ErreurRequete::Refusee(Refus::CorpsInvalide)),
        _ => Err(ErreurRequete::ReponseInvalide),
    }
}

/// La réponse à un message reçu. `compte` inclut déjà ce message.
fn repondre(message: &[u8], compte: u64) -> Vec<u8> {
    match message.split_first() {
        Some((&TYPE_ECHO, corps)) => [&[ETAT_SUCCES][..], corps].concat(),
        Some((&TYPE_COMPTER, [])) => [&[ETAT_SUCCES][..], &compte.to_be_bytes()].concat(),
        Some((&TYPE_COMPTER, _)) => vec![ETAT_CORPS_INVALIDE],
        _ => vec![ETAT_TYPE_INCONNU],
    }
}

// --- Demandeur ---

/// Côté demandeur : une requête en cours à la fois, sur un lien.
pub struct Session<P: PointAcces> {
    lien: P,
    /// Une requête est restée sans réponse : le lien est vidé avant la suivante.
    en_doute: bool,
}

impl<P: PointAcces> Session<P> {
    pub fn nouvelle(lien: P) -> Self {
        Self {
            lien,
            en_doute: false,
        }
    }

    /// Envoie la requête et attend sa réponse, le tout en `echeance` au plus.
    /// Sûr à l'annulation : abandonné, il ne laisse ni tâche ni attente ; la session reste utilisable.
    /// Limite : sans identifiant de corrélation, une réponse tardive arrivée après l'envoi de la
    /// requête suivante est prise pour sa réponse (ADR-0004 §7.3).
    pub async fn demander(
        &mut self,
        requete: Requete<'_>,
        echeance: Duration,
    ) -> Result<Reponse, ErreurRequete> {
        if matches!(requete, Requete::Echo(c) if c.len() > CORPS_MAX) {
            return Err(ErreurRequete::TropGrand);
        }
        let message = encoder(requete);
        // Une seule borne de temps pour le vidage, l'envoi et l'attente (C4). Le drapeau reste vrai
        // si le futur est lâché ou arrive à l'échéance.
        let lien = &mut self.lien;
        let en_doute = &mut self.en_doute;
        let fait = timeout(echeance, async {
            if *en_doute {
                loop {
                    match lien.recevoir(Duration::ZERO).await {
                        Ok(_) => {}
                        Err(ErreurTransport::Echeance) => break,
                        Err(e) => return Err(e),
                    }
                }
            }
            *en_doute = true;
            if let Err(e) = lien.envoyer(&message, echeance).await {
                // Rien n'est parti si le lien refuse la taille.
                *en_doute = e != ErreurTransport::TropGrand;
                return Err(e);
            }
            let reponse = lien.recevoir(echeance).await;
            // Une réponse lue, même refusée ou illisible, clôt la requête.
            *en_doute = reponse.is_err();
            reponse
        })
        .await;
        match fait {
            Err(_) => Err(ErreurRequete::Echeance),
            Ok(Err(e)) => Err(e.into()),
            Ok(Ok(octets)) => lire_reponse(requete, &octets),
        }
    }
}

// --- Répondeur ---

/// Réglages du répondeur. Aucune valeur par défaut.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReglagesRepondeur {
    /// Attente maximale d'une requête, par tour de boucle.
    pub ecoute: Duration,
    /// Échéance de l'envoi d'une réponse.
    pub echeance_reponse: Duration,
}

/// Point d'entrée du répondeur.
pub fn repondeur(reglages: ReglagesRepondeur) -> PointEntree {
    point_entree(move |ctx| async move {
        if reglages.ecoute.is_zero() || reglages.echeance_reponse >= MANIFESTE.delai_arret {
            return Err(ErreurModule::Configuration(
                "réglages du répondeur refusés : écoute nulle, ou échéance au-delà du délai d'arrêt"
                    .to_string(),
            ));
        }
        let mut lien = ctx.lien(ROLE_LIEN)?;
        ctx.pret();
        boucle(&mut lien, ctx.arret(), reglages, |t| ctx.log(t)).await
    })
}

/// Boucle du répondeur, sur n'importe quel lien. `arret` passe avant toute lecture.
async fn boucle<P: PointAcces>(
    lien: &mut P,
    arret: impl Future<Output = ()>,
    r: ReglagesRepondeur,
    tracer: impl Fn(&str),
) -> Result<Bilan, ErreurModule> {
    tokio::pin!(arret);
    let (mut recus, mut non_remises) = (0u64, 0u64);
    loop {
        let message = tokio::select! {
            biased;
            () = &mut arret => break,
            m = lien.recevoir(r.ecoute) => match m {
                Ok(m) => m,
                // `TropGrand` : inatteignable en réception.
                Err(ErreurTransport::Echeance | ErreurTransport::TropGrand) => continue,
                Err(ErreurTransport::Ferme) => {
                    return Err(ErreurModule::Dependance("lien fermé".to_string()))
                }
                Err(ErreurTransport::Refus) => {
                    return Err(ErreurModule::Configuration("droit absent sur le lien".to_string()))
                }
            },
        };
        recus = recus.saturating_add(1);
        match lien
            .envoyer(&repondre(&message, recus), r.echeance_reponse)
            .await
        {
            Ok(()) => {}
            Err(ErreurTransport::Echeance | ErreurTransport::TropGrand) => {
                non_remises = non_remises.saturating_add(1);
                tracer("réponse jetée : le lien ne la prend pas");
            }
            Err(ErreurTransport::Ferme) => {
                return Err(ErreurModule::Dependance("lien fermé".to_string()))
            }
            Err(ErreurTransport::Refus) => {
                return Err(ErreurModule::Configuration(
                    "droit absent sur le lien".to_string(),
                ))
            }
        }
    }
    Ok(Bilan {
        complet: non_remises == 0,
        resume: format!("{recus} reçus, {non_remises} réponses non remises"),
    })
}

#[cfg(test)]
mod tests;
