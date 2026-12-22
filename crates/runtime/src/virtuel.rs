//! Réseau CAN virtuel en mémoire, reproductible à partir d'une graine (aucun port, aucun socket).
//!
//! Simule : latence, gigue, perte, duplication, réordonnancement, altération d'un octet,
//! déconnexion, erreur de pilote injectée, saturation. Ne simule pas : arbitrage, débit binaire,
//! trames d'erreur. Un passage sur ce réseau ne prouve rien sur du matériel.
//!
//! Reproductibilité : même nom, même graine, mêmes réglages, même suite d'appels, horloge tokio en
//! pause, runtime à un seul thread : même suite de trames reçues par chaque nœud, aux mêmes
//! instants. Rien n'est garanti en multi-thread.
//!
//! Précisions : une trame dupliquée partage un seul tirage de gigue (les deux copies ont la même
//! échéance) ; la capacité d'une file est fixée à la création du nœud (`regler` ne la change pas
//! pour les nœuds existants) ; une trame retenue par le réordonnancement n'est remise qu'avec la
//! trame suivante vers le même nœud, ou à `deconnecter()` : la dernière trame d'un essai peut rester
//! retenue ; une trame envoyée à un nœud détruit est abandonnée sans compteur.

use fluxrust_core::{CanDriver, CanFrame, DriverError};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

/// Réglages d'un réseau virtuel. Aucune valeur par défaut. Les taux sont en pour-mille (0 à 1000).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReglagesVirtuels {
    /// Délai fixe entre l'émission et la remise.
    pub latence: Duration,
    /// Délai aléatoire ajouté, de 0 à cette valeur.
    pub gigue: Duration,
    pub perte_pm: u16,
    pub duplication_pm: u16,
    pub reordonnancement_pm: u16,
    pub alteration_pm: u16,
    /// Trames en attente par nœud récepteur ; au moins 1.
    pub capacite: usize,
    /// Le réseau accepte les trames CAN FD.
    pub fd: bool,
}

impl ReglagesVirtuels {
    /// Aucun effet simulé : délais et taux nuls.
    pub const fn neutres(capacite: usize, fd: bool) -> Self {
        Self {
            latence: Duration::ZERO,
            gigue: Duration::ZERO,
            perte_pm: 0,
            duplication_pm: 0,
            reordonnancement_pm: 0,
            alteration_pm: 0,
            capacite,
            fd,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CompteursVirtuels {
    /// Appels `send` acceptés.
    pub emises: u64,
    /// Trames déposées dans la file d'un nœud.
    pub livrees: u64,
    /// Écartées par le réglage de perte.
    pub perdues: u64,
    pub dupliquees: u64,
    pub reordonnees: u64,
    pub alterees: u64,
    /// Écartées parce que la file d'un nœud était pleine.
    pub saturees: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErreurVirtuel {
    /// `capacite` nulle, ou un taux au-dessus de 1000.
    Reglage(&'static str),
}

impl std::fmt::Display for ErreurVirtuel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Reglage(raison) => write!(f, "réglage invalide : {raison}"),
        }
    }
}

impl std::error::Error for ErreurVirtuel {}

fn verifier(r: &ReglagesVirtuels) -> Result<(), ErreurVirtuel> {
    if r.capacite == 0 {
        return Err(ErreurVirtuel::Reglage("capacité nulle"));
    }
    let taux = [
        r.perte_pm,
        r.duplication_pm,
        r.reordonnancement_pm,
        r.alteration_pm,
    ];
    if taux.iter().any(|&t| t > 1000) {
        return Err(ErreurVirtuel::Reglage("taux au-dessus de 1000"));
    }
    Ok(())
}

/// Hachage FNV-1a 64 bits.
pub(crate) fn fnv1a(octets: &[u8]) -> u64 {
    octets.iter().fold(0xcbf2_9ce4_8422_2325, |h, &o| {
        (h ^ u64::from(o)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

/// Générateur SplitMix64.
pub(crate) struct Generateur(pub(crate) u64);

impl Generateur {
    fn prochain(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Tirage au pour-mille.
    pub(crate) fn tire(&mut self, taux: u16) -> bool {
        (self.prochain() % 1000) < u64::from(taux)
    }
}

#[derive(Clone, Copy)]
struct Remise {
    echeance: Instant,
    trame: CanFrame,
}

struct EtatNoeud {
    tx: mpsc::Sender<Remise>,
    /// Remises (copies comprises) mises de côté par le réordonnancement.
    retenue: Option<Vec<Remise>>,
}

struct Etat {
    alea: Generateur,
    reglages: ReglagesVirtuels,
    noeuds: Vec<EtatNoeud>,
    compteurs: CompteursVirtuels,
    erreur: Option<(DriverError, u32)>,
}

struct Partage {
    // Verrou interne à ce fichier : (1) jamais tenu pendant un `.await` ; (2) verrou empoisonné
    // repris par `PoisonError::into_inner` ; (3) rien n'en est visible hors du fichier.
    etat: Mutex<Etat>,
    connexion: watch::Sender<bool>,
}

impl Partage {
    fn verrou(&self) -> MutexGuard<'_, Etat> {
        self.etat.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn deposer(noeud: &EtatNoeud, remise: Remise, c: &mut CompteursVirtuels) {
    match noeud.tx.try_send(remise) {
        Ok(()) => c.livrees += 1,
        Err(mpsc::error::TrySendError::Full(_)) => c.saturees += 1,
        Err(mpsc::error::TrySendError::Closed(_)) => {}
    }
}

/// Un réseau CAN en mémoire. Clonable : les clones désignent le même réseau.
#[derive(Clone)]
pub struct ReseauVirtuel {
    partage: Arc<Partage>,
}

impl ReseauVirtuel {
    pub fn new(nom: &str, graine: u64, reglages: ReglagesVirtuels) -> Result<Self, ErreurVirtuel> {
        verifier(&reglages)?;
        let etat = Etat {
            alea: Generateur(graine ^ fnv1a(nom.as_bytes())),
            reglages,
            noeuds: Vec::new(),
            compteurs: CompteursVirtuels::default(),
            erreur: None,
        };
        Ok(Self {
            partage: Arc::new(Partage {
                etat: Mutex::new(etat),
                connexion: watch::channel(true).0,
            }),
        })
    }

    /// Ajoute un nœud. Il reçoit les trames émises par les autres nœuds, jamais les siennes.
    pub fn noeud(&self) -> NoeudVirtuel {
        let mut e = self.partage.verrou();
        let (tx, rx) = mpsc::channel(e.reglages.capacite);
        e.noeuds.push(EtatNoeud { tx, retenue: None });
        NoeudVirtuel {
            partage: self.partage.clone(),
            indice: e.noeuds.len() - 1,
            rx,
            en_attente: None,
            connexion: self.partage.connexion.subscribe(),
        }
    }

    pub fn regler(&self, reglages: ReglagesVirtuels) -> Result<(), ErreurVirtuel> {
        verifier(&reglages)?;
        self.partage.verrou().reglages = reglages;
        Ok(())
    }

    /// `send` et `recv` de tous les nœuds rendent `Disconnected` jusqu'à `reconnecter`.
    pub fn deconnecter(&self) {
        let mut e = self.partage.verrou();
        let Etat {
            noeuds, compteurs, ..
        } = &mut *e;
        for n in noeuds.iter_mut() {
            for remise in n.retenue.take().into_iter().flatten() {
                deposer(n, remise, compteurs);
            }
        }
        self.partage.connexion.send_replace(false);
    }

    pub fn reconnecter(&self) {
        self.partage.connexion.send_replace(true);
    }

    /// Les `fois` prochains appels `send` ou `recv` (tous nœuds confondus) rendent `erreur`.
    pub fn injecter_erreur(&self, erreur: DriverError, fois: u32) {
        self.partage.verrou().erreur = (fois > 0).then_some((erreur, fois));
    }

    pub fn compteurs(&self) -> CompteursVirtuels {
        self.partage.verrou().compteurs
    }
}

/// Un nœud du réseau. Implémente `CanDriver`.
pub struct NoeudVirtuel {
    partage: Arc<Partage>,
    indice: usize,
    rx: mpsc::Receiver<Remise>,
    /// Trame retirée de la file, échéance pas encore atteinte (sûreté à l'annulation de `recv`).
    en_attente: Option<Remise>,
    connexion: watch::Receiver<bool>,
}

impl NoeudVirtuel {
    /// Consomme une erreur injectée, s'il y en a une.
    fn erreur_injectee(&self) -> Result<(), DriverError> {
        let mut e = self.partage.verrou();
        if let Some((erreur, fois)) = e.erreur.take() {
            if fois > 1 {
                e.erreur = Some((erreur.clone(), fois - 1));
            }
            return Err(erreur);
        }
        Ok(())
    }

    fn connecte(&self) -> bool {
        *self.partage.connexion.borrow()
    }
}

/// Remplace un octet par son complément ; `None` si la trame n'a pas de donnée.
fn alterer(trame: &CanFrame, alea: &mut Generateur) -> Option<CanFrame> {
    let d = trame.data();
    if d.is_empty() {
        return None;
    }
    let mut octets = [0u8; 64];
    octets[..d.len()].copy_from_slice(d);
    let i = (alea.prochain() % d.len() as u64) as usize;
    octets[i] = !octets[i];
    let donnees = &octets[..d.len()];
    if trame.is_fd() {
        CanFrame::new_fd(
            trame.id(),
            trame.is_extended(),
            donnees,
            trame.brs(),
            trame.esi(),
        )
    } else {
        CanFrame::new(trame.id(), trame.is_extended(), donnees)
    }
    .ok()
}

impl CanDriver for NoeudVirtuel {
    async fn open(&mut self, _bus: &str) -> Result<(), DriverError> {
        self.erreur_injectee()?;
        if self.connecte() {
            Ok(())
        } else {
            Err(DriverError::Disconnected)
        }
    }

    async fn send(&mut self, frame: CanFrame) -> Result<(), DriverError> {
        self.erreur_injectee()?;
        if !self.connecte() {
            return Err(DriverError::Disconnected);
        }
        let mut e = self.partage.verrou();
        let Etat {
            alea,
            reglages,
            noeuds,
            compteurs,
            ..
        } = &mut *e;
        if frame.is_fd() && !reglages.fd {
            return Err(DriverError::Invalid("trame FD sur un bus classique"));
        }
        compteurs.emises += 1;
        let maintenant = Instant::now();
        for (i, noeud) in noeuds.iter_mut().enumerate() {
            if i == self.indice {
                continue;
            }
            if alea.tire(reglages.perte_pm) {
                compteurs.perdues += 1;
                continue;
            }
            let mut trame = frame;
            if alea.tire(reglages.alteration_pm) {
                if let Some(t) = alterer(&trame, alea) {
                    trame = t;
                    compteurs.alterees += 1;
                }
            }
            let copies = if alea.tire(reglages.duplication_pm) {
                compteurs.dupliquees += 1;
                2
            } else {
                1
            };
            let retenir = alea.tire(reglages.reordonnancement_pm) && noeud.retenue.is_none();
            let mut delai = reglages.latence;
            if !reglages.gigue.is_zero() {
                let max = u64::try_from(reglages.gigue.as_micros()).unwrap_or(u64::MAX - 1);
                delai += Duration::from_micros(alea.prochain() % (max + 1));
            }
            let remise = Remise {
                echeance: maintenant + delai,
                trame,
            };
            if retenir {
                noeud.retenue = Some(vec![remise; copies]);
                continue;
            }
            for _ in 0..copies {
                deposer(noeud, remise, compteurs);
            }
            if let Some(retenues) = noeud.retenue.take() {
                compteurs.reordonnees += 1;
                for r in retenues {
                    deposer(noeud, r, compteurs);
                }
            }
        }
        Ok(())
    }

    async fn recv(&mut self) -> Result<CanFrame, DriverError> {
        self.erreur_injectee()?;
        if !self.connecte() {
            return Err(DriverError::Disconnected);
        }
        // Chaque `.await` ci-dessous est annulable sans perte : une trame retirée de la file est
        // rangée dans `en_attente` avant tout autre point d'attente.
        let remise = match self.en_attente {
            Some(r) => r,
            None => {
                let r = tokio::select! {
                    biased;
                    () = Self::coupure(&mut self.connexion) => return Err(DriverError::Disconnected),
                    r = self.rx.recv() => r.ok_or(DriverError::Disconnected)?,
                };
                self.en_attente = Some(r);
                r
            }
        };
        // Échéance passée : on évite la minuterie (granularité 1 ms), mais une coupure gagne toujours.
        if remise.echeance > Instant::now() {
            tokio::select! {
                biased;
                () = Self::coupure(&mut self.connexion) => return Err(DriverError::Disconnected),
                () = tokio::time::sleep_until(remise.echeance) => {}
            }
        } else if !*self.connexion.borrow() {
            return Err(DriverError::Disconnected);
        }
        self.en_attente = None;
        Ok(remise.trame)
    }

    async fn close(&mut self) {}
}

impl NoeudVirtuel {
    /// Rend la main dès que le réseau est déconnecté.
    async fn coupure(connexion: &mut watch::Receiver<bool>) {
        // Le garde de `wait_for` est abandonné ici, avant toute suite.
        let _ = connexion.wait_for(|c| !*c).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::{advance, sleep, timeout};

    const MS: Duration = Duration::from_millis(1);

    fn base() -> ReglagesVirtuels {
        ReglagesVirtuels::neutres(64, false)
    }

    fn trame(id: u32, d: &[u8]) -> CanFrame {
        CanFrame::new(id, false, d).unwrap()
    }

    async fn vider(n: &mut NoeudVirtuel) -> Vec<CanFrame> {
        let mut v = Vec::new();
        while let Ok(Ok(t)) = timeout(1000 * MS, n.recv()).await {
            v.push(t);
        }
        v
    }

    #[tokio::test(start_paused = true)]
    async fn une_trame_arrive_aux_autres_noeuds() {
        let r = ReseauVirtuel::new("a", 1, base()).unwrap();
        let (mut a, mut b, mut c) = (r.noeud(), r.noeud(), r.noeud());
        a.send(trame(1, &[9])).await.unwrap();
        assert_eq!(b.recv().await.unwrap(), trame(1, &[9]));
        assert_eq!(c.recv().await.unwrap(), trame(1, &[9]));
        assert!(vider(&mut a).await.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn deux_reseaux_ne_se_melangent_pas() {
        let r1 = ReseauVirtuel::new("x", 1, base()).unwrap();
        let r2 = ReseauVirtuel::new("y", 1, base()).unwrap();
        let (mut a1, mut b1) = (r1.noeud(), r1.noeud());
        let mut b2 = r2.noeud();
        a1.send(trame(1, &[1])).await.unwrap();
        assert_eq!(b1.recv().await.unwrap(), trame(1, &[1]));
        assert!(vider(&mut b2).await.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn latence_nulle_ne_fait_pas_avancer_l_horloge() {
        let r = ReseauVirtuel::new("a", 1, base()).unwrap();
        let (mut a, mut b) = (r.noeud(), r.noeud());
        // Hors d'un multiple de 1 ms : la minuterie arrondirait l'échéance à la milliseconde suivante.
        advance(Duration::from_micros(500)).await;
        a.send(trame(1, &[])).await.unwrap();
        let avant = Instant::now();
        b.recv().await.unwrap();
        assert_eq!(Instant::now(), avant);
    }

    #[tokio::test(start_paused = true)]
    async fn echeance_passee_et_reseau_coupe_rend_disconnected() {
        let r = ReseauVirtuel::new(
            "a",
            1,
            ReglagesVirtuels {
                latence: 20 * MS,
                ..base()
            },
        )
        .unwrap();
        let (mut a, mut b) = (r.noeud(), r.noeud());
        a.send(trame(1, &[])).await.unwrap();
        assert!(timeout(5 * MS, b.recv()).await.is_err());
        advance(30 * MS).await;
        r.deconnecter();
        assert_eq!(b.recv().await, Err(DriverError::Disconnected));
        r.reconnecter();
        assert_eq!(b.recv().await.unwrap(), trame(1, &[]));
    }

    #[tokio::test(start_paused = true)]
    async fn latence_est_respectee() {
        let r = ReseauVirtuel::new(
            "a",
            1,
            ReglagesVirtuels {
                latence: 20 * MS,
                ..base()
            },
        )
        .unwrap();
        let (mut a, mut b) = (r.noeud(), r.noeud());
        let debut = Instant::now();
        a.send(trame(1, &[])).await.unwrap();
        assert!(timeout(19 * MS, b.recv()).await.is_err());
        b.recv().await.unwrap();
        assert_eq!(Instant::now() - debut, 20 * MS);
    }

    #[tokio::test(start_paused = true)]
    async fn gigue_reste_dans_sa_borne_et_garde_l_ordre() {
        let reg = ReglagesVirtuels {
            latence: 5 * MS,
            gigue: 10 * MS,
            ..base()
        };
        let r = ReseauVirtuel::new("a", 3, reg).unwrap();
        let (mut a, mut b) = (r.noeud(), r.noeud());
        let debut = Instant::now();
        for i in 0..20 {
            a.send(trame(i, &[])).await.unwrap();
        }
        for i in 0..20 {
            assert_eq!(b.recv().await.unwrap().id(), i);
            let d = Instant::now() - debut;
            assert!(d >= 5 * MS && d <= 15 * MS, "{d:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn perte_totale_ne_livre_rien() {
        let r = ReseauVirtuel::new(
            "a",
            1,
            ReglagesVirtuels {
                perte_pm: 1000,
                ..base()
            },
        )
        .unwrap();
        let (mut a, mut b) = (r.noeud(), r.noeud());
        for i in 0..5 {
            a.send(trame(i, &[])).await.unwrap();
        }
        assert!(vider(&mut b).await.is_empty());
        let c = r.compteurs();
        assert_eq!((c.emises, c.perdues, c.livrees), (5, 5, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn duplication_totale_livre_deux_fois() {
        let r = ReseauVirtuel::new(
            "a",
            1,
            ReglagesVirtuels {
                duplication_pm: 1000,
                ..base()
            },
        )
        .unwrap();
        let (mut a, mut b) = (r.noeud(), r.noeud());
        a.send(trame(1, &[7])).await.unwrap();
        assert_eq!(vider(&mut b).await, vec![trame(1, &[7]); 2]);
    }

    #[tokio::test(start_paused = true)]
    async fn reordonnancement_inverse_deux_trames() {
        let r = ReseauVirtuel::new(
            "a",
            1,
            ReglagesVirtuels {
                reordonnancement_pm: 1000,
                ..base()
            },
        )
        .unwrap();
        let (mut a, mut b) = (r.noeud(), r.noeud());
        a.send(trame(1, &[])).await.unwrap();
        a.send(trame(2, &[])).await.unwrap();
        let ids: Vec<u32> = vider(&mut b).await.iter().map(|t| t.id()).collect();
        assert_eq!(ids, vec![2, 1]);
    }

    #[tokio::test(start_paused = true)]
    async fn alteration_change_un_octet_et_garde_la_longueur() {
        let r = ReseauVirtuel::new(
            "a",
            1,
            ReglagesVirtuels {
                alteration_pm: 1000,
                fd: true,
                ..base()
            },
        )
        .unwrap();
        let (mut a, mut b) = (r.noeud(), r.noeud());
        let orig = CanFrame::new_fd(
            0x12,
            true,
            &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12],
            true,
            false,
        )
        .unwrap();
        a.send(orig).await.unwrap();
        let t = b.recv().await.unwrap();
        let diff = orig
            .data()
            .iter()
            .zip(t.data())
            .filter(|(x, y)| x != y)
            .count();
        assert_eq!(diff, 1);
        assert_eq!(t.data().len(), 12);
        assert_eq!(
            (t.id(), t.is_extended(), t.is_fd(), t.brs(), t.esi()),
            (0x12, true, true, true, false)
        );
        a.send(trame(5, &[])).await.unwrap();
        assert_eq!(b.recv().await.unwrap(), trame(5, &[]));
        assert_eq!(r.compteurs().alterees, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn saturation_ecarte_sans_freiner_l_emetteur() {
        let r = ReseauVirtuel::new(
            "a",
            1,
            ReglagesVirtuels {
                capacite: 2,
                ..base()
            },
        )
        .unwrap();
        let (mut a, mut b) = (r.noeud(), r.noeud());
        let debut = Instant::now();
        for i in 0..4 {
            a.send(trame(i, &[])).await.unwrap();
        }
        assert_eq!(Instant::now(), debut);
        assert_eq!(vider(&mut b).await.len(), 2);
        assert_eq!(r.compteurs().saturees, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn deconnexion_puis_reconnexion() {
        let r = ReseauVirtuel::new("a", 1, base()).unwrap();
        let (mut a, mut b) = (r.noeud(), r.noeud());
        r.deconnecter();
        assert_eq!(a.send(trame(1, &[])).await, Err(DriverError::Disconnected));
        assert_eq!(b.recv().await, Err(DriverError::Disconnected));
        assert_eq!(a.open("x").await, Err(DriverError::Disconnected));
        r.reconnecter();
        a.open("x").await.unwrap();
        a.send(trame(1, &[])).await.unwrap();
        assert_eq!(b.recv().await.unwrap(), trame(1, &[]));
    }

    #[tokio::test(start_paused = true)]
    async fn recv_en_attente_se_reveille_a_la_deconnexion() {
        let r = ReseauVirtuel::new("a", 1, base()).unwrap();
        let _a = r.noeud();
        let mut b = r.noeud();
        let tache = tokio::spawn(async move { b.recv().await });
        sleep(MS).await;
        r.deconnecter();
        assert_eq!(tache.await.unwrap(), Err(DriverError::Disconnected));
    }

    #[tokio::test(start_paused = true)]
    async fn erreur_injectee_est_rendue_le_bon_nombre_de_fois() {
        let r = ReseauVirtuel::new("a", 1, base()).unwrap();
        let (mut a, mut b) = (r.noeud(), r.noeud());
        r.injecter_erreur(DriverError::Timeout, 2);
        assert_eq!(a.send(trame(1, &[])).await, Err(DriverError::Timeout));
        assert_eq!(b.recv().await, Err(DriverError::Timeout));
        a.send(trame(1, &[])).await.unwrap();
        assert_eq!(b.recv().await.unwrap(), trame(1, &[]));
    }

    #[tokio::test(start_paused = true)]
    async fn trame_fd_refusee_sur_reseau_classique() {
        let fd = CanFrame::new_fd(1, false, &[1; 12], false, false).unwrap();
        let r = ReseauVirtuel::new("a", 1, base()).unwrap();
        let mut a = r.noeud();
        assert!(matches!(a.send(fd).await, Err(DriverError::Invalid(_))));
        r.regler(ReglagesVirtuels { fd: true, ..base() }).unwrap();
        a.send(fd).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn recv_abandonne_ne_perd_pas_de_trame() {
        let r = ReseauVirtuel::new(
            "a",
            1,
            ReglagesVirtuels {
                latence: 10 * MS,
                ..base()
            },
        )
        .unwrap();
        let (mut a, mut b) = (r.noeud(), r.noeud());
        let debut = Instant::now();
        a.send(trame(1, &[4])).await.unwrap();
        tokio::select! {
            () = sleep(5 * MS) => {}
            _ = b.recv() => panic!("remise trop tôt"),
        }
        assert_eq!(b.recv().await.unwrap(), trame(1, &[4]));
        assert_eq!(Instant::now() - debut, 10 * MS);
        assert!(timeout(100 * MS, b.recv()).await.is_err());
    }

    /// Trames reçues par b et c avec leur instant, pour un réseau à taux intermédiaires.
    async fn scenario(nom: &str, graine: u64) -> Vec<(Duration, u32, Vec<u8>)> {
        let reg = ReglagesVirtuels {
            latence: 5 * MS,
            gigue: 10 * MS,
            perte_pm: 300,
            duplication_pm: 300,
            reordonnancement_pm: 300,
            alteration_pm: 300,
            ..base()
        };
        let r = ReseauVirtuel::new(nom, graine, reg).unwrap();
        let (mut a, mut b, mut c) = (r.noeud(), r.noeud(), r.noeud());
        let debut = Instant::now();
        for i in 0..50u8 {
            a.send(trame(u32::from(i), &[i, i])).await.unwrap();
            advance(MS).await;
        }
        let mut sortie = Vec::new();
        for n in [&mut b, &mut c] {
            while let Ok(Ok(t)) = timeout(100 * MS, n.recv()).await {
                sortie.push((Instant::now() - debut, t.id(), t.data().to_vec()));
            }
        }
        sortie
    }

    #[tokio::test(start_paused = true)]
    async fn meme_graine_meme_suite() {
        let (x, y) = (scenario("n", 42).await, scenario("n", 42).await);
        assert!(!x.is_empty());
        assert_eq!(x, y);
    }

    #[tokio::test(start_paused = true)]
    async fn graine_differente_suite_differente() {
        assert_ne!(scenario("n", 42).await, scenario("n", 43).await);
    }

    #[tokio::test(start_paused = true)]
    async fn nom_different_suite_differente() {
        assert_ne!(scenario("n1", 42).await, scenario("n2", 42).await);
    }

    #[tokio::test(start_paused = true)]
    async fn reglages_invalides_sont_refuses() {
        let mauvais = [
            ReglagesVirtuels {
                capacite: 0,
                ..base()
            },
            ReglagesVirtuels {
                perte_pm: 1001,
                ..base()
            },
            ReglagesVirtuels {
                duplication_pm: 1001,
                ..base()
            },
            ReglagesVirtuels {
                reordonnancement_pm: 1001,
                ..base()
            },
            ReglagesVirtuels {
                alteration_pm: 1001,
                ..base()
            },
        ];
        let r = ReseauVirtuel::new("a", 1, base()).unwrap();
        for m in mauvais {
            assert!(matches!(
                ReseauVirtuel::new("a", 1, m),
                Err(ErreurVirtuel::Reglage(_))
            ));
            assert!(matches!(r.regler(m), Err(ErreurVirtuel::Reglage(_))));
        }
        assert!(!ErreurVirtuel::Reglage("x").to_string().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn compteurs_suivent_le_trafic() {
        let r = ReseauVirtuel::new("a", 1, base()).unwrap();
        let (mut a, _b) = (r.noeud(), r.noeud());
        for i in 0..3 {
            a.send(trame(i, &[])).await.unwrap();
        }
        r.regler(ReglagesVirtuels {
            perte_pm: 1000,
            ..base()
        })
        .unwrap();
        for i in 0..2 {
            a.send(trame(i, &[])).await.unwrap();
        }
        r.regler(ReglagesVirtuels {
            duplication_pm: 1000,
            ..base()
        })
        .unwrap();
        a.send(trame(1, &[])).await.unwrap();
        r.regler(ReglagesVirtuels {
            alteration_pm: 1000,
            ..base()
        })
        .unwrap();
        a.send(trame(1, &[1, 2])).await.unwrap();
        a.send(trame(1, &[])).await.unwrap();
        r.regler(ReglagesVirtuels {
            reordonnancement_pm: 1000,
            ..base()
        })
        .unwrap();
        a.send(trame(1, &[])).await.unwrap();
        a.send(trame(2, &[])).await.unwrap();
        let c = r.compteurs();
        assert_eq!(
            c,
            CompteursVirtuels {
                emises: 10,
                livrees: 9,
                perdues: 2,
                dupliquees: 1,
                reordonnees: 1,
                alterees: 1,
                saturees: 0
            }
        );
    }

    #[tokio::test(start_paused = true)]
    async fn scenario_dans_le_temps() {
        let r = ReseauVirtuel::new(
            "a",
            1,
            ReglagesVirtuels {
                perte_pm: 1000,
                ..base()
            },
        )
        .unwrap();
        let (mut a, mut b) = (r.noeud(), r.noeud());
        a.send(trame(1, &[])).await.unwrap();
        advance(10 * MS).await;
        r.regler(ReglagesVirtuels {
            latence: 5 * MS,
            ..base()
        })
        .unwrap();
        let debut = Instant::now();
        a.send(trame(2, &[])).await.unwrap();
        assert_eq!(b.recv().await.unwrap().id(), 2);
        assert_eq!(Instant::now() - debut, 5 * MS);
        advance(10 * MS).await;
        r.deconnecter();
        assert_eq!(a.send(trame(3, &[])).await, Err(DriverError::Disconnected));
        r.reconnecter();
        a.send(trame(4, &[])).await.unwrap();
        assert_eq!(b.recv().await.unwrap().id(), 4);
        assert_eq!(r.compteurs().perdues, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn deconnexion_l_emporte_sur_une_trame_prete() {
        let r = ReseauVirtuel::new("a", 1, base()).unwrap();
        let mut a = r.noeud();
        let mut b = r.noeud();
        for tour in 0..5u32 {
            let attente = tokio::spawn(async move {
                let res = b.recv().await;
                (b, res)
            });
            sleep(MS).await;
            // Sans rendre la main : la trame et la déconnexion arrivent ensemble.
            a.send(trame(tour, &[])).await.unwrap();
            r.deconnecter();
            let (n, res) = attente.await.unwrap();
            b = n;
            assert_eq!(res, Err(DriverError::Disconnected));
            r.reconnecter();
            assert_eq!(b.recv().await.unwrap(), trame(tour, &[]));
        }
    }
}
