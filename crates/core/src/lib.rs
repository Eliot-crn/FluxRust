//! Types et contrats partagés. Aucun module métier ni pilote n'est ici.

mod manifeste;
pub use manifeste::*;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;
use tokio::sync::broadcast;

/// Erreur d'un pilote. Renvoyée en `Result`, jamais en `panic!`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DriverError {
    /// Le périphérique a disparu ou refuse la communication (reconnexion possible).
    Disconnected,
    /// Trame ou configuration invalide.
    Invalid(&'static str),
    /// Délai dépassé.
    Timeout,
}

impl std::fmt::Display for DriverError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Disconnected => write!(f, "périphérique déconnecté"),
            Self::Invalid(raison) => write!(f, "invalide : {raison}"),
            Self::Timeout => write!(f, "délai dépassé"),
        }
    }
}

impl std::error::Error for DriverError {}

/// Trame CAN validée (classique, FD ou distante). Construire uniquement via les constructeurs.
/// `Copy` et sans allocation : une trame se copie à peu de frais entre modules.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CanFrame {
    id: u32,
    extended: bool,
    fd: bool,
    brs: bool,
    esi: bool,
    rtr: bool,
    /// Trame de données : nombre d'octets valides de `data`. Trame distante : longueur demandée (0 à 8).
    len: u8,
    data: [u8; 64],
}

fn verifier_id(id: u32, extended: bool) -> Result<(), DriverError> {
    let max_id = if extended { 0x1FFF_FFFF } else { 0x7FF };
    if id > max_id {
        return Err(DriverError::Invalid("id CAN hors plage"));
    }
    Ok(())
}

impl CanFrame {
    /// Trame classique. ID standard : 11 bits. ID étendu : 29 bits. Données : ≤ 8 octets.
    pub fn new(id: u32, extended: bool, data: &[u8]) -> Result<Self, DriverError> {
        verifier_id(id, extended)?;
        if data.len() > 8 {
            return Err(DriverError::Invalid("plus de 8 octets (CAN classique)"));
        }
        Ok(Self::construire(id, extended, data, false, false, false))
    }

    /// Trame CAN FD. Longueurs valides : 0 à 8, 12, 16, 20, 24, 32, 48, 64 (pas de bourrage).
    pub fn new_fd(
        id: u32,
        extended: bool,
        data: &[u8],
        brs: bool,
        esi: bool,
    ) -> Result<Self, DriverError> {
        verifier_id(id, extended)?;
        if !matches!(data.len(), 0..=8 | 12 | 16 | 20 | 24 | 32 | 48 | 64) {
            return Err(DriverError::Invalid("longueur CAN FD invalide"));
        }
        Ok(Self::construire(id, extended, data, true, brs, esi))
    }

    /// Trame distante (RTR, classique) : `dlc` de 0 à 8, sans données.
    pub fn new_remote(id: u32, extended: bool, dlc: u8) -> Result<Self, DriverError> {
        verifier_id(id, extended)?;
        if dlc > 8 {
            return Err(DriverError::Invalid("DLC de trame distante hors plage"));
        }
        Ok(Self {
            id,
            extended,
            fd: false,
            brs: false,
            esi: false,
            rtr: true,
            len: dlc,
            data: [0; 64],
        })
    }

    // `data` est déjà validée : le reste de `contenu` reste à zéro (égalité dérivée exacte).
    fn construire(id: u32, extended: bool, data: &[u8], fd: bool, brs: bool, esi: bool) -> Self {
        let mut contenu = [0u8; 64];
        contenu[..data.len()].copy_from_slice(data);
        Self {
            id,
            extended,
            fd,
            brs,
            esi,
            rtr: false,
            len: data.len() as u8,
            data: contenu,
        }
    }

    pub fn id(&self) -> u32 {
        self.id
    }
    pub fn is_extended(&self) -> bool {
        self.extended
    }
    /// Octets de la trame ; vide pour une trame distante.
    pub fn data(&self) -> &[u8] {
        if self.rtr {
            &[]
        } else {
            &self.data[..self.len as usize]
        }
    }
    pub fn is_fd(&self) -> bool {
        self.fd
    }
    pub fn brs(&self) -> bool {
        self.brs
    }
    pub fn esi(&self) -> bool {
        self.esi
    }
    pub fn is_remote(&self) -> bool {
        self.rtr
    }
    /// Code de longueur (0 à 15). Trame distante : la longueur demandée.
    pub fn dlc(&self) -> u8 {
        match self.len {
            0..=8 => self.len,
            12 => 9,
            16 => 10,
            20 => 11,
            24 => 12,
            32 => 13,
            48 => 14,
            _ => 15,
        }
    }
}

/// Numéro de bus. Le registre des noms vivra dans un autre crate : le champ reste privé.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct IdBus(u16);

impl IdBus {
    pub const fn new(numero: u16) -> Self {
        Self(numero)
    }
    pub const fn numero(self) -> u16 {
        self.0
    }
}

/// Sens d'une trame vue du bus.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sens {
    Recue,
    Emise,
}

/// Enveloppe d'une trame, remplie par le futur bus logiciel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TrameBus {
    pub bus: IdBus,
    pub seq: u64,
    pub horodatage_us: i64,
    pub sens: Sens,
    pub trame: CanFrame,
}

/// Crée un flux entre modules. `tx.send(m)` publie sans attendre ; `rx` (ou `tx.subscribe()`)
/// reçoit une copie de chaque message. Un abonné trop lent perd ses plus anciens messages :
/// `suivant` les compte et les saute.
/// `capacite` : messages gardés par abonné. Doit être ≥ 1.
pub fn canal<T: Clone>(capacite: usize) -> (broadcast::Sender<T>, broadcast::Receiver<T>) {
    assert!(capacite >= 1, "capacité du flux : au moins 1");
    broadcast::channel(capacite)
}

/// Prochain message d'un abonné. Les pertes (`Lagged`) sont signalées dans les logs puis sautées :
/// un module ne doit pas redémarrer pour une perte. `None` quand le flux est fermé.
pub async fn suivant<T: Clone>(rx: &mut broadcast::Receiver<T>) -> Option<T> {
    suivant_avec(rx, signaler_pertes).await
}

/// Comme `suivant`, mais appelle `perte(n)` pour chaque lot de `n` messages sautés.
pub async fn suivant_avec<T: Clone>(
    rx: &mut broadcast::Receiver<T>,
    mut perte: impl FnMut(u64),
) -> Option<T> {
    loop {
        match rx.recv().await {
            Ok(message) => return Some(message),
            Err(broadcast::error::RecvError::Lagged(n)) => perte(n),
            Err(broadcast::error::RecvError::Closed) => return None,
        }
    }
}

/// Compte les messages perdus et n'affiche qu'un bilan par seconde, pour ne pas noyer les logs.
/// Les pertes d'une seconde sans nouvelle perte attendent la suivante pour être affichées.
/// shortcut: la dernière rafale de pertes n'est affichée qu'à la perte suivante ; l'afficher plus tôt
/// demanderait une tâche de fond.
pub fn signaler_pertes(n: u64) {
    use std::sync::OnceLock;
    use std::time::Instant;
    static DEBUT: OnceLock<Instant> = OnceLock::new();
    static EN_ATTENTE: AtomicU64 = AtomicU64::new(0);
    static DERNIER_BILAN_S: AtomicU64 = AtomicU64::new(0);
    // Temps écoulé depuis le premier appel : il ne recule jamais. +1, car 0 veut dire « jamais affiché ».
    let maintenant_s = DEBUT.get_or_init(Instant::now).elapsed().as_secs() + 1;
    if let Some(total) = bilan(n, maintenant_s, &EN_ATTENTE, &DERNIER_BILAN_S) {
        eprintln!("[flux] {total} messages perdus depuis le dernier bilan");
    }
}

/// Ajoute `n` aux pertes en attente. Renvoie le total à afficher si le dernier affichage
/// date d'au moins une seconde.
fn bilan(n: u64, maintenant_s: u64, en_attente: &AtomicU64, dernier_s: &AtomicU64) -> Option<u64> {
    en_attente.fetch_add(n, Relaxed);
    let dernier = dernier_s.load(Relaxed);
    if maintenant_s > dernier
        && dernier_s
            .compare_exchange(dernier, maintenant_s, Relaxed, Relaxed)
            .is_ok()
    {
        Some(en_attente.swap(0, Relaxed))
    } else {
        None
    }
}

/// Contrat que chaque pilote CAN implémente. Dans l'impl, écrire `async fn` :
/// le futur renvoyé doit être `Send`.
///
/// Annulation. Le bus logiciel abandonne le futur de `recv` pour servir une commande, une émission
/// ou l'arrêt, puis rappelle `recv`. Un `recv` abandonné ne doit perdre aucune trame : une trame
/// déjà retirée de sa source est gardée par le pilote et rendue à l'appel suivant. Le futur de
/// `send` peut être abandonné à l'échéance de l'émetteur : la trame est alors partie ou non, et le
/// pilote doit rester utilisable. `open` et `close` ne sont pas bornés par le bus logiciel : ils
/// doivent rendre la main d'eux-mêmes. Après une panique de la tâche du bus, l'instance est lâchée sans
/// `close` : le pilote doit libérer ses ressources à son `Drop`.
pub trait CanDriver: Send {
    fn open(&mut self, bus: &str) -> impl Future<Output = Result<(), DriverError>> + Send;
    fn send(&mut self, frame: CanFrame) -> impl Future<Output = Result<(), DriverError>> + Send;
    fn recv(&mut self) -> impl Future<Output = Result<CanFrame, DriverError>> + Send;
    fn close(&mut self) -> impl Future<Output = ()> + Send;
}

/// Pourquoi un envoi ou une réception de message a échoué.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErreurTransport {
    /// L'échéance de l'appelant est passée (réception : rien n'est arrivé ; envoi : la file est restée pleine).
    Echeance,
    /// L'autre extrémité n'existe plus. En réception : seulement une fois la file vidée.
    Ferme,
    /// Message plus long que `taille_max()`. Rien n'est entré en file.
    TropGrand,
    /// Opération non permise par les droits de la poignée (MOD-30). Réservé aux droits.
    Refus,
}

impl std::fmt::Display for ErreurTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Echeance => write!(f, "échéance dépassée"),
            Self::Ferme => write!(f, "lien fermé"),
            Self::TropGrand => write!(f, "message trop grand"),
            Self::Refus => write!(f, "opération refusée"),
        }
    }
}

impl std::error::Error for ErreurTransport {}

/// Point d'accès à un lien de messages bornés (MOD-29). Pas de flux d'octets : un message part entier ou pas
/// du tout. Dans l'impl, écrire `async fn` : le futur renvoyé doit être `Send`.
///
/// `Ok` de `envoyer` dit que le lien a accepté le message, pas que le pair l'a reçu.
///
/// Annulation. Un `recevoir` abandonné ne perd aucun message : un message déjà retiré de sa file est gardé
/// et rendu à l'appel suivant. Un `envoyer` abandonné avant son retour n'a rien envoyé. Dans les deux cas le
/// point d'accès reste utilisable.
pub trait PointAcces: Send {
    /// Longueur maximale d'un message, en octets. Ne change pas pendant la vie du point d'accès.
    fn taille_max(&self) -> usize;
    fn envoyer(
        &mut self,
        message: &[u8],
        echeance: Duration,
    ) -> impl Future<Output = Result<(), ErreurTransport>> + Send;
    fn recevoir(
        &mut self,
        echeance: Duration,
    ) -> impl Future<Output = Result<Vec<u8>, ErreurTransport>> + Send;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn erreurs_de_transport_s_affichent_distinctes() {
        use ErreurTransport::*;
        let textes: Vec<String> = [Echeance, Ferme, TropGrand, Refus]
            .iter()
            .map(|e| e.to_string())
            .collect();
        for (i, t) in textes.iter().enumerate() {
            assert!(!t.is_empty());
            assert!(textes[i + 1..].iter().all(|u| u != t));
        }
    }

    #[test]
    fn rejette_id_et_longueur_invalides() {
        assert!(CanFrame::new(0x800, false, &[]).is_err());
        assert!(CanFrame::new(0x800, true, &[]).is_ok());
        assert!(CanFrame::new(0x1FFF_FFFF, true, &[]).is_ok());
        assert!(CanFrame::new(0x2000_0000, true, &[]).is_err());
        assert!(CanFrame::new(0x1, false, &[0; 9]).is_err());
        assert!(CanFrame::new(0x1, false, &[0; 8]).is_ok());
    }

    #[test]
    fn trame_renvoie_les_octets_donnes() {
        let trame = CanFrame::new(0x123, false, &[1, 2, 3]).unwrap();
        assert_eq!(trame.data(), &[1, 2, 3]);
        assert_eq!(CanFrame::new(0x1, false, &[]).unwrap().data(), &[] as &[u8]);
    }

    #[test]
    #[should_panic(expected = "au moins 1")]
    fn canal_refuse_capacite_nulle() {
        let _ = canal::<u32>(0);
    }

    #[tokio::test]
    async fn canal_ne_bloque_pas_et_signale_les_pertes() {
        let (tx, mut lent) = canal(2);
        let mut rapide = tx.subscribe();
        // Publier plus que la capacité ne doit jamais bloquer : 5 messages, capacité 2.
        for i in 0..5u32 {
            assert!(tx.send(i).is_ok());
        }
        assert_eq!(
            lent.recv().await,
            Err(broadcast::error::RecvError::Lagged(3))
        );
        assert_eq!(lent.recv().await, Ok(3));
        assert_eq!(
            rapide.recv().await,
            Err(broadcast::error::RecvError::Lagged(3))
        );
        assert_eq!(rapide.recv().await, Ok(3));
    }

    #[tokio::test]
    async fn suivant_saute_les_pertes_puis_signale_la_fermeture() {
        let (tx, mut lent) = canal(2);
        for i in 0..5u32 {
            let _ = tx.send(i);
        }
        assert_eq!(suivant(&mut lent).await, Some(3));
        assert_eq!(suivant(&mut lent).await, Some(4));
        drop(tx);
        assert_eq!(suivant(&mut lent).await, None);
    }

    #[test]
    fn bilan_affiche_au_plus_une_fois_par_seconde() {
        let (en_attente, dernier) = (AtomicU64::new(0), AtomicU64::new(0));
        assert_eq!(bilan(3, 1, &en_attente, &dernier), Some(3));
        assert_eq!(bilan(2, 1, &en_attente, &dernier), None);
        assert_eq!(bilan(1, 2, &en_attente, &dernier), Some(3));
    }

    #[test]
    fn fd_accepte_les_longueurs_valides() {
        for n in (0..=8).chain([12, 16, 20, 24, 32, 48, 64]) {
            let octets: Vec<u8> = (0..n as u8).collect();
            let t = CanFrame::new_fd(0x1, false, &octets, false, false).unwrap();
            assert_eq!(t.data(), &octets[..]);
            assert!(t.is_fd());
        }
    }

    #[test]
    fn fd_refuse_les_longueurs_invalides() {
        for n in [9, 10, 11, 13, 15, 17, 25, 33, 49, 63, 65] {
            assert!(CanFrame::new_fd(0x1, false, &vec![0; n], false, false).is_err());
        }
    }

    #[test]
    fn fd_refuse_un_id_hors_plage() {
        assert!(CanFrame::new_fd(0x800, false, &[], false, false).is_err());
        assert!(CanFrame::new_fd(0x7FF, false, &[], false, false).is_ok());
        assert!(CanFrame::new_fd(0x800, true, &[], false, false).is_ok());
        assert!(CanFrame::new_fd(0x1FFF_FFFF, true, &[], false, false).is_ok());
        assert!(CanFrame::new_fd(0x2000_0000, true, &[], false, false).is_err());
    }

    #[test]
    fn dlc_suit_le_tableau() {
        for n in 0..=8u8 {
            assert_eq!(
                CanFrame::new(1, false, &vec![0; n as usize]).unwrap().dlc(),
                n
            );
        }
        for (n, dlc) in [
            (12, 9),
            (16, 10),
            (20, 11),
            (24, 12),
            (32, 13),
            (48, 14),
            (64, 15),
        ] {
            let t = CanFrame::new_fd(1, false, &vec![0; n], false, false).unwrap();
            assert_eq!(t.dlc(), dlc);
        }
    }

    #[test]
    fn fd_porte_brs_et_esi() {
        for (brs, esi) in [(false, false), (false, true), (true, false), (true, true)] {
            let t = CanFrame::new_fd(1, false, &[1], brs, esi).unwrap();
            assert_eq!((t.brs(), t.esi(), t.is_remote()), (brs, esi, false));
        }
        let c = CanFrame::new(1, false, &[1]).unwrap();
        assert!(!c.is_fd() && !c.brs() && !c.esi() && !c.is_remote());
    }

    #[test]
    fn distante_porte_le_dlc_sans_donnees() {
        for dlc in 0..=8 {
            let t = CanFrame::new_remote(1, false, dlc).unwrap();
            assert!(t.data().is_empty() && t.is_remote() && !t.is_fd());
            assert_eq!(t.dlc(), dlc);
        }
        assert!(CanFrame::new_remote(1, false, 9).is_err());
    }

    #[test]
    fn egalite_distingue_les_sortes_de_trame() {
        let c = CanFrame::new(1, false, &[1, 2]).unwrap();
        let fd = CanFrame::new_fd(1, false, &[1, 2], false, false).unwrap();
        assert_ne!(c, fd);
        assert_ne!(
            CanFrame::new(1, false, &[]).unwrap(),
            CanFrame::new_remote(1, false, 0).unwrap()
        );
        assert_ne!(
            CanFrame::new_remote(1, false, 2).unwrap(),
            CanFrame::new_remote(1, false, 3).unwrap()
        );
        assert_ne!(
            fd,
            CanFrame::new_fd(1, false, &[1, 2], true, false).unwrap()
        );
        assert_eq!(c, CanFrame::new(1, false, &[1, 2]).unwrap());
    }

    #[test]
    fn enveloppe_est_copiable_et_comparable() {
        let t = TrameBus {
            bus: IdBus::new(7),
            seq: 1,
            horodatage_us: 10,
            sens: Sens::Recue,
            trame: CanFrame::new(1, false, &[1]).unwrap(),
        };
        let copie = t;
        assert_eq!(t, copie);
        assert_ne!(t, TrameBus { seq: 2, ..t });
        assert_ne!(
            t,
            TrameBus {
                sens: Sens::Emise,
                ..t
            }
        );
        assert_eq!(IdBus::new(7).numero(), 7);
    }

    #[test]
    fn taille_de_la_trame_informative() {
        fn est_copy<T: Copy>() {}
        est_copy::<CanFrame>();
        est_copy::<TrameBus>();
        println!(
            "size_of::<CanFrame>() = {}",
            std::mem::size_of::<CanFrame>()
        );
        println!(
            "size_of::<TrameBus>() = {}",
            std::mem::size_of::<TrameBus>()
        );
    }
}
