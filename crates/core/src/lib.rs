//! Types et contrats partagés. Aucun module métier ni pilote n'est ici.

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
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

/// Trame CAN validée. Construire uniquement via [`CanFrame::new`].
/// `Copy` et sans allocation : une trame se copie à peu de frais entre modules.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CanFrame {
    id: u32,
    extended: bool,
    len: u8,
    data: [u8; 8],
}

impl CanFrame {
    /// ID standard : 11 bits. ID étendu : 29 bits. Données : ≤ 8 octets (CAN classique).
    pub fn new(id: u32, extended: bool, data: &[u8]) -> Result<Self, DriverError> {
        let max_id = if extended { 0x1FFF_FFFF } else { 0x7FF };
        if id > max_id {
            return Err(DriverError::Invalid("id CAN hors plage"));
        }
        if data.len() > 8 {
            return Err(DriverError::Invalid("plus de 8 octets (CAN classique)"));
        }
        let mut contenu = [0u8; 8];
        contenu[..data.len()].copy_from_slice(data);
        Ok(Self {
            id,
            extended,
            len: data.len() as u8,
            data: contenu,
        })
    }

    pub fn id(&self) -> u32 {
        self.id
    }
    pub fn is_extended(&self) -> bool {
        self.extended
    }
    pub fn data(&self) -> &[u8] {
        &self.data[..self.len as usize]
    }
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
pub trait CanDriver: Send {
    fn open(&mut self, bus: &str) -> impl Future<Output = Result<(), DriverError>> + Send;
    fn send(&mut self, frame: CanFrame) -> impl Future<Output = Result<(), DriverError>> + Send;
    fn recv(&mut self) -> impl Future<Output = Result<CanFrame, DriverError>> + Send;
    fn close(&mut self) -> impl Future<Output = ()> + Send;
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
